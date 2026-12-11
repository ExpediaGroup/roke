/**
 * Copyright 2026 Expedia, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import type { ExecutionContext, ExecutionMetadata, ProducerRef, RuntimeError, RuntimeEvent } from '../../core/index.js';
import { CoreErrors, eventsFor } from '../../core/index.js';
import type { Exit } from '../kernel/exit.js';
import { fail, interrupted, withSuppressed } from '../kernel/exit.js';
import type { Scope } from '../kernel/scope.js';
import { rootScope } from '../kernel/scope.js';
import { execute } from '../kernel/execute.js';
import { watched } from '../kernel/run.js';

/** The kernel's `Exit` is assignable to it, so the kernel type never reaches a public signature. */
export type Outcome<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: RuntimeError };

export type InterruptedError = Extract<RuntimeError, { kind: 'interrupted' }>;

export interface LifecycleOptions<O> {
  readonly input?: unknown;
  readonly actionId?: string;
  readonly metadata?: (value: O) => ExecutionMetadata | undefined;
  readonly interrupted?: (error: InterruptedError) => RuntimeError;
}

/**
 * Yields `execution.started`, then exactly one terminal. `body` maps its special-cased throws to
 * the `RokeError` they should classify as, since `toRuntimeError` is generic over any throw.
 */
export function lifecycle<O>(
  ref: ProducerRef,
  ctx: ExecutionContext,
  body: (ctx: ExecutionContext, scope: Scope) => AsyncGenerator<RuntimeEvent, O>,
  options?: LifecycleOptions<O>,
): AsyncGenerator<RuntimeEvent, Outcome<O>> {
  // The one brand site: every pull below reaches execute's own loop through nothing that awaits unbounded.
  return watched(steps(ref, ctx, body, options), ctx.signal);
}

// Hand-written rather than an async generator: yields `execution.started` once, then forwards
// every pull straight to `execute` without an extra generator resume and promise per event.
function steps<O>(
  ref: ProducerRef,
  ctx: ExecutionContext,
  body: (ctx: ExecutionContext, scope: Scope) => AsyncGenerator<RuntimeEvent, O>,
  options: LifecycleOptions<O> | undefined,
): AsyncGenerator<RuntimeEvent, Outcome<O>> {
  let scope: Scope | undefined;
  let drive: AsyncGenerator<RuntimeEvent, Exit<O>> | undefined;
  let announced = false;
  let done = false;
  let closePromise: Promise<void> | undefined;

  function close(): Promise<void> {
    if (closePromise !== undefined) {
      return closePromise;
    }

    if (done) {
      return Promise.resolve();
    }

    done = true;

    if (drive) {
      closePromise = drive.return(undefined as never).then(function () { });
      return closePromise;
    }

    if (scope) {
      closePromise = scope.close(interrupted(CoreErrors.CANCELLED.code, 'local')).then(function () { });
      return closePromise;
    }

    return Promise.resolve();
  }

  function withoutSuppressed(error: InterruptedError): InterruptedError {
    if (error.suppressed === undefined) {
      return error;
    }

    const copy = { ...error };
    delete (copy as { suppressed?: readonly RuntimeError[] }).suppressed;

    return copy;
  }

  function describe(exit: Exit<O>): Exit<O> {
    if (!exit.ok && exit.error.kind === 'interrupted' && options?.interrupted) {
      return withSuppressed(fail(options.interrupted(withoutSuppressed(exit.error))), exit.error.suppressed);
    }

    return exit;
  }

  function mapResult(result: IteratorResult<RuntimeEvent, Exit<O>>): IteratorResult<RuntimeEvent, Outcome<O>> {
    if (!result.done) {
      return result;
    }

    done = true;
    return { done: true, value: describe(result.value) };
  }

  function startDrive(): AsyncGenerator<RuntimeEvent, Exit<O>> {
    const emit = eventsFor(ctx.executionId, ref, options?.actionId);

    return execute<O>(scope!, function (s) { return body({ ...ctx, signal: s.signal }, s); }, {
      executionId: ctx.executionId,
      terminal(raw) {
        const described = describe(raw);
        return [described.ok
          ? emit.completed(described.value, options?.metadata?.(described.value))
          : emit.failed(described.error)];
      },
    });
  }

  return {
    next() {
      if (done) {
        return Promise.resolve({ done: true as const, value: describe(interrupted(CoreErrors.CANCELLED.code, 'local')) });
      }

      if (!announced) {
        announced = true;
        // Before `execution.started` leaves, so a guard firing on that event finds this execution in the tree.
        scope = rootScope({ signal: ctx.signal, owner: { executionId: ctx.executionId, producer: ref, actionId: options?.actionId } });
        const emit = eventsFor(ctx.executionId, ref, options?.actionId);

        return Promise.resolve({ done: false as const, value: emit.started(options?.input) });
      }

      drive ??= startDrive();

      return drive.next().then(mapResult);
    },
    return(value) {
      return close().then(function () {
        return { done: true as const, value: value as Outcome<O> };
      });
    },
    throw(error) {
      return close().then(function () {
        return Promise.reject(error);
      });
    },
    [Symbol.asyncIterator]() {
      return this;
    },
    async [Symbol.asyncDispose]() {
      await this.return(undefined as unknown as Outcome<O>);
    },
  };
}
