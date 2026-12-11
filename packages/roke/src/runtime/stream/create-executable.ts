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

import type {
  RuntimeEvent,
  Executable,
  ExecutionContext,
  ProducerRef,
  ProducerKind,
  SuspendDirective,
  RuntimeError,
  ControlSuspendedEvent,
  JsonObject,
  JsonValue,
} from '../../core/index.js';
import { CoreErrors, eventsFor } from '../../core/index.js';
import type { ZodType } from 'zod';
import { fromJSONSchema, z } from 'zod';
import type { Scope } from '../kernel/scope.js';
import { delegates } from '../kernel/run.js';
import { lifecycle } from './lifecycle.js';
import type { InterruptedError } from './lifecycle.js';

export interface ExecutableContext extends ExecutionContext {
  readonly producer: ProducerRef;
  progress(message: string, details?: Readonly<Record<string, unknown>>): RuntimeEvent;
  partial(value: unknown): RuntimeEvent;
  /** Always derive a nested context here: a hand-built one roots a scope the runtime cannot interrupt or repair. */
  child(): ExecutionContext;
}

interface CreateExecutableBase<I> {
  readonly name: string;
  readonly kind: ProducerKind;
  readonly description?: string;
  readonly schema?: ZodType<I>;
  readonly rawJsonSchema?: Record<string, unknown>;
  readonly suspend?: SuspendDirective<I>;
  readonly idempotent?: boolean;
  readonly labels?: Readonly<Record<string, string>>;
  readonly timeoutMs?: number;
  readonly transientData?: readonly unknown[];
  /** Every subscriber, hook and replay ring holds `execution.started`, so an input holding live objects announces plain data. */
  readonly announce?: (input: I) => unknown;
}

export type CreateExecutableOptions<I = unknown, O = unknown> = CreateExecutableBase<I> & (
  | { readonly execute: (input: I, ctx: ExecutableContext) => O | Promise<O>; readonly outputSchema?: ZodType<O>; readonly stream?: never }
  | { readonly stream: (input: I, ctx: ExecutableContext) => AsyncIterable<RuntimeEvent>; readonly execute?: never; readonly outputSchema?: never }
);

export interface Suspension {
  /** Shown while paused. */
  readonly value?: JsonValue;
  /** Handed back as `ctx.resume.state` on re-entry. */
  readonly state?: JsonValue;
}

// Realm-global so a second loaded copy of the runtime still recognises a suspension (as `isRokeError` does).
const SUSPENSION_BRAND = Symbol.for('roke/Suspension');

/** On resume the body runs again from the top with the same input. Only an action can suspend. */
export function suspension(options: Suspension = {}): Suspension {
  const issued: Suspension = { value: options.value, state: options.state };
  Object.defineProperty(issued, SUSPENSION_BRAND, { value: true, enumerable: false });

  return Object.freeze(issued);
}

function isSuspension(value: unknown): value is Suspension {
  return typeof value === 'object' && value !== null && (value as Record<PropertyKey, unknown>)[SUSPENSION_BRAND] === true;
}

function enrichContext(ctx: ExecutionContext, ref: ProducerRef): ExecutableContext {
  const emit = eventsFor(ctx.executionId, ref);

  return {
    producer: ref,
    executionId: ctx.executionId,
    parentExecutionId: ctx.parentExecutionId,
    signal: ctx.signal,
    metadata: ctx.metadata,
    sessionId: ctx.sessionId,
    ownerId: ctx.ownerId,
    harnessId: ctx.harnessId,
    actionId: ctx.actionId,
    intentSeq: ctx.intentSeq,
    resume: ctx.resume,
    progress: emit.progress,
    partial: emit.partial,
    child(): ExecutionContext {
      return {
        executionId: crypto.randomUUID(),
        parentExecutionId: ctx.executionId,
        signal: ctx.signal,
        metadata: ctx.metadata,
        sessionId: ctx.sessionId,
        ownerId: ctx.ownerId,
        harnessId: ctx.harnessId,
      };
    },
  };
}

function describeInterrupted(ref: ProducerRef): (error: InterruptedError) => RuntimeError {
  return function (error) {
    return {
      ...error,
      message: `${ref.kind} '${ref.name}' interrupted: ${error.message}`,
      // An action's own deadline or a locally scoped child interruption ends only this execution; anything else came from above.
      scope: error.code === CoreErrors.ACTION_TIMEOUT.code || error.scope === 'local' ? 'local' : 'all',
    };
  };
}

function formatIssues(issues: readonly { path: PropertyKey[]; message: string }[]): string {
  return issues.map((issue) => `${issue.path.join('.')}: ${issue.message}`).join('; ');
}

function suspendedEvent(
  ctx: ExecutableContext,
  ref: ProducerRef,
  name: string,
  input: unknown,
  suspended: Suspension,
): ControlSuspendedEvent {
  if (ctx.actionId === undefined) {
    throw CoreErrors.SUSPEND_DIRECTIVE_INVALID.create(
      `Executable "${name}" returned a suspension outside an action: a suspension resumes by action id, so only an action can suspend.`,
      { executableName: name, mode: 'reenter' },
    );
  }

  return eventsFor(ctx.executionId, ref).suspended(`Action '${name}' is waiting for input`, {
    mode: 'reenter',
    actionId: ctx.actionId,
    actionName: name,
    // The loop restamps this with the model's raw call, which the decision held to JSON; the parsed input here may not be.
    actionInput: input as JsonObject,
    value: suspended.value,
    state: suspended.state,
  });
}

export function createExecutable<I = unknown, O = unknown>(
  options: CreateExecutableOptions<I, O>,
): Executable<I, O> {
  const { name, kind } = options;
  const zodSchema = options.schema
    ?? (options.rawJsonSchema ? fromJSONSchema(options.rawJsonSchema) as ZodType<I> : undefined);
  const derivedInputSchema = options.rawJsonSchema
    ?? (zodSchema ? z.toJSONSchema(zodSchema) as Record<string, unknown> : undefined);

  return {
    name,
    description: options.description,
    schema: zodSchema,
    inputSchema: derivedInputSchema,
    timeoutMs: options.timeoutMs,
    suspend: options.suspend,
    idempotent: options.idempotent,
    labels: options.labels,
    transientData: options.transientData,
    execute(input: I, rawCtx: ExecutionContext): AsyncIterable<RuntimeEvent> {
      const ref: ProducerRef = { id: `${kind}:${name}`, kind, name, parentExecutionId: rawCtx.parentExecutionId };

      function streamBody(scopedCtx: ExecutionContext): AsyncGenerator<RuntimeEvent, O> {
        const ctx = enrichContext(scopedCtx, ref);
        const source = options.stream!(input, ctx)[Symbol.asyncIterator]() as AsyncIterator<RuntimeEvent, O>;
        let pendingReturn: { readonly value: O } | undefined;

        function onNext(result: IteratorResult<RuntimeEvent, O>): IteratorResult<RuntimeEvent, O> | Promise<IteratorResult<RuntimeEvent, O>> {
          if (!result.done) {
            return result;
          }

          // Bun hands back a Promise returned from an async generator unawaited, against the spec.
          const resolved = result.value;

          if (resolved !== null && typeof resolved === 'object' && 'then' in resolved && typeof (resolved as PromiseLike<O>).then === 'function') {
            return Promise.resolve(resolved).then(finish);
          }

          return finish(resolved);
        }

        function finish(streamed: O): IteratorResult<RuntimeEvent, O> {
          if (isSuspension(streamed)) {
            pendingReturn = { value: streamed };
            return { done: false, value: suspendedEvent(ctx, ref, name, input, streamed) };
          }

          return { done: true, value: streamed };
        }

        const wrapper: AsyncGenerator<RuntimeEvent, O> = {
          next() {
            if (pendingReturn !== undefined) {
              const value = pendingReturn.value;
              pendingReturn = undefined;
              return Promise.resolve({ done: true as const, value });
            }

            return Promise.resolve(source.next()).then(onNext);
          },
          return(value) {
            return source.return ? Promise.resolve(source.return(value as never)) : Promise.resolve({ done: true as const, value: value as O });
          },
          throw(error) {
            return source.throw ? Promise.resolve(source.throw(error)) : Promise.reject(error);
          },
          [Symbol.asyncIterator]() {
            return wrapper;
          },
          async [Symbol.asyncDispose]() {
            await wrapper.return(undefined as unknown as O);
          },
        };

        delegates(wrapper, source);

        return wrapper;
      }

      async function* executeBody(scopedCtx: ExecutionContext, scope: Scope): AsyncGenerator<RuntimeEvent, O> {
        const ctx = enrichContext(scopedCtx, ref);
        const returned = await scope.await(Promise.resolve(options.execute!(input, ctx)));

        if (isSuspension(returned)) {
          yield suspendedEvent(ctx, ref, name, input, returned);

          return returned as O;
        }

        if (options.outputSchema === undefined) {
          return returned;
        }

        const parsed = options.outputSchema.safeParse(returned);

        if (!parsed.success) {
          throw CoreErrors.OUTPUT_SCHEMA_INVALID.create(`Output schema validation failed for '${name}': ${formatIssues(parsed.error.issues)}`);
        }

        return parsed.data;
      }

      return lifecycle(ref, rawCtx, options.stream ? streamBody : executeBody, { input: options.announce ? options.announce(input) : input, actionId: rawCtx.actionId, interrupted: describeInterrupted(ref) });
    },
  };
}
