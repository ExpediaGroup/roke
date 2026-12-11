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
  ExecutionContext,
  Decision,
  RuntimeError,
  ExecutionFailedEvent,
  ControlWarningEvent,
} from '../../core/index.js';
import type { ErrorCode } from '../../core/index.js';
import { CoreErrors, eventsFor, toRuntimeError } from '../../core/index.js';
import { exponentialSchedule } from '../cancel.js';
import type { Exit } from '../kernel/exit.js';
import { fail, succeed } from '../kernel/exit.js';
import { execute } from '../kernel/execute.js';
import type { ChildIdentity } from '../kernel/identity.js';
import { delegates, watched } from '../kernel/run.js';
import type { ExecutionOwner, Scope } from '../kernel/scope.js';
import { rootScope } from '../kernel/scope.js';
import { closeSource } from './operators.js';
import { MAX_HELD_BEFORE_CONTENT, isContentEvent } from './hold-until-commit.js';
import type { Outcome } from './lifecycle.js';

export interface RetryConfig {
  readonly maxRetries: number;
  readonly baseDelayMs?: number;
  readonly maxDelayMs?: number;
  readonly jitter?: boolean;
}

export interface WithModelRetryOptions {
  /** An attempt that throws, ends with no terminal, or is interrupted is closed with a failed terminal for it. */
  readonly owner: ExecutionOwner;
  /** Ids the process must never speak as (the loop's and its ancestors'); an event claiming one fails the call. */
  readonly forbidden?: ReadonlySet<string>;
  /** Bounds the whole call, attempts and backoff together. */
  readonly timeout?: { readonly ms: number; readonly reason: ErrorCode };
}

type AttemptFactory = (signal: AbortSignal | undefined) => AsyncIterable<RuntimeEvent>;

const NO_IDS: ReadonlySet<string> = new Set();
// `observe` runs on every event and almost never reacts: one empty array for all.
const NO_REACTION: readonly RuntimeEvent[] = Object.freeze([]);

// Keyed on the owner's execution id, so a nested call's forwarded terminal is not read as this call's.
function isRetryableModelFailure(event: RuntimeEvent, owner: ExecutionOwner): event is ExecutionFailedEvent {
  return (
    event.type === 'execution.failed'
    && event.executionId === owner.executionId
    && event.error.retryable === true
    // An overflow overflows again on resend; the net above compacts first.
    && event.error.code !== CoreErrors.CONTEXT_OVERFLOW.code
  );
}

function abortedError(code: string, message: string, attempt: number, originalCode: string): RuntimeError {
  return {
    code,
    message,
    retryable: false,
    kind: 'interrupted',
    reason: code,
    scope: 'local',
    details: { abortedAtAttempt: attempt, originalCode },
  };
}

/**
 * Everything before the attempt's first content event (`isContentEvent`: the loop's overflow-net
 * rule) is held: its `execution.started` and any progress. A retryable failure in that prefix retries
 * and the discarded attempt yields nothing; the one that counts yields its own. Once committed, a
 * retryable failure is terminal, since output already reached the consumer; a `midStream` warning
 * precedes it.
 */
export function withModelRetry(
  factory: AttemptFactory,
  config: RetryConfig | undefined,
  ctx: ExecutionContext,
  options: WithModelRetryOptions,
): AsyncGenerator<RuntimeEvent, Outcome<Decision>> {
  const maxRetries = config?.maxRetries ?? 0;
  const identity: ChildIdentity = { owner: options.owner, forbidden: options.forbidden ?? NO_IDS };

  if (maxRetries === 0) {
    return watched(
      driveAttempt(
        function () {
          return options.timeout
            ? rootScope({ signal: ctx.signal, timeoutMs: options.timeout.ms, reason: options.timeout.reason, owner: identity.owner })
            : rootScope({ signal: ctx.signal, owner: identity.owner });
        },
        factory,
        identity,
      ),
      ctx.signal,
    );
  }

  return attempts(factory, config!, maxRetries, ctx, options, identity);
}

// Exactly as it went out, so the return matches the terminal event.
function spoken(error: RuntimeError): Outcome<never> {
  return { ok: false, error };
}

// Hand-written so the common no-retry path passes each token straight from `execute` without
// stacking async generators over every streamed event, while lazily opening its scope on first pull.
function driveAttempt(
  openScope: () => Scope,
  factory: AttemptFactory,
  identity: ChildIdentity,
): AsyncGenerator<RuntimeEvent, Outcome<Decision>> {
  const { owner } = identity;
  const emit = eventsFor(owner.executionId, owner.producer);
  let started = false;
  let ownTerminal: ExecutionFailedEvent | undefined;
  let completed: Decision | undefined;
  let closed = false;
  let scope: Scope | undefined;
  let drive: AsyncGenerator<RuntimeEvent, Exit<unknown>> | undefined;

  function finish(result: IteratorResult<RuntimeEvent, Exit<unknown>>): IteratorResult<RuntimeEvent, Outcome<Decision>> {
    if (!result.done) {
      return result;
    }

    closed = true;
    const exit = result.value;
    const outcome = ownTerminal
      ? spoken(ownTerminal.error)
      : completed !== undefined
        ? succeed(completed)
        : !exit.ok
          ? fail(exit.error)
          : fail(toRuntimeError(CoreErrors.UNHANDLED.create('Model call ended without a terminal event')));

    return { done: true, value: outcome };
  }

  function onError(error: unknown): Promise<never> {
    closed = true;
    return scope!.close(succeed(undefined)).then(function () { throw error; });
  }

  async function closeDrive(): Promise<void> {
    closed = true;

    if (drive !== undefined) {
      try {
        await drive.return(undefined as never);
      }
      finally {
        await scope!.close(succeed(undefined));
      }
    }
  }

  const gen: AsyncGenerator<RuntimeEvent, Outcome<Decision>> = {
    next() {
      if (closed) {
        return Promise.resolve({ done: true as const, value: fail(toRuntimeError(CoreErrors.UNHANDLED.create('Model call closed'))) });
      }

      if (drive === undefined) {
        scope = openScope();
        drive = execute(scope, function (attempt) { return factory(attempt.signal); }, {
          executionId: owner.executionId,
          identity,
          observe(event) {
            if (event.type === 'execution.partial' || event.executionId !== owner.executionId) {
              return NO_REACTION;
            }

            if (event.type === 'execution.started') {
              started = true;
            }
            else if (event.type === 'execution.failed') {
              ownTerminal = event;
            }
            else if (event.type === 'execution.completed') {
              completed = event.result as Decision;
            }

            return NO_REACTION;
          },
          terminal(exit) {
            const failed = emit.failed(exit.ok ? toRuntimeError(CoreErrors.UNHANDLED.create('Model call ended without a terminal event')) : exit.error);
            ownTerminal = failed;

            return started ? [failed] : [emit.started(), failed];
          },
        });
        delegates(gen, drive);
      }

      return drive.next().then(finish, onError);
    },
    async return(value?: Outcome<Decision> | PromiseLike<Outcome<Decision>>): Promise<IteratorResult<RuntimeEvent, Outcome<Decision>>> {
      await closeDrive();
      return { done: true, value: (await value) as Outcome<Decision> };
    },
    async throw(error?: unknown): Promise<IteratorResult<RuntimeEvent, Outcome<Decision>>> {
      await closeDrive();
      throw error;
    },
    [Symbol.asyncIterator]() {
      return gen;
    },
    async [Symbol.asyncDispose]() {
      await gen.return(undefined as unknown as Outcome<Decision>);
    },
  };

  return gen;
}

// Not retried: another attempt would hold the same prefix. A fresh start and failure, never the held
// events, since `callModel` reads its result from the call's own terminal only.
function* heldPrefixOverflow(owner: ExecutionOwner): Generator<RuntimeEvent, Outcome<never>> {
  const emit = eventsFor(owner.executionId, owner.producer);
  const error = toRuntimeError(CoreErrors.MODEL_REQUEST_FAILED.create(
    `Model call held more than ${MAX_HELD_BEFORE_CONTENT} events before its first content`,
    { reason: 'held-prefix-limit', limit: MAX_HELD_BEFORE_CONTENT },
  ));

  yield emit.started();
  yield emit.failed(error);

  return spoken(error);
}

// Stamped with the failed attempt's executionId: it elevates that failure, it is not a new execution.
function* failWithHeld(
  held: readonly RuntimeEvent[],
  lastFailedEvent: ExecutionFailedEvent,
  error: RuntimeError,
): Generator<RuntimeEvent, Outcome<never>> {
  yield* held;
  yield { type: 'execution.failed', executionId: lastFailedEvent.executionId, timestamp: Date.now(), producer: lastFailedEvent.producer, error } satisfies ExecutionFailedEvent;
  return fail(error);
}

async function* attempts(
  factory: AttemptFactory,
  config: RetryConfig,
  maxRetries: number,
  ctx: ExecutionContext,
  options: WithModelRetryOptions,
  identity: ChildIdentity,
): AsyncGenerator<RuntimeEvent, Outcome<Decision>> {
  const { owner } = identity;
  // One scope, so the same deadline interrupts a live attempt and wakes a backoff sleep.
  const scope = options.timeout
    ? rootScope({ signal: ctx.signal, timeoutMs: options.timeout.ms, reason: options.timeout.reason })
    : rootScope({ signal: ctx.signal });

  // Not `holdUntilCommit`: after the commit a retryable failure is rewritten, which one commit
  // predicate cannot say. `stream` is driven by hand, so the `finally` closes whichever is live.
  let stream: AsyncGenerator<RuntimeEvent, Outcome<Decision>> | undefined;
  const schedule = exponentialSchedule({
    maxRetries,
    baseDelayMs: config.baseDelayMs,
    maxDelayMs: config.maxDelayMs,
    jitter: config.jitter,
  });

  try {
    for (let attempt = 0; attempt <= maxRetries; ++attempt) {
      stream = driveAttempt(function () { return scope.child({ owner }); }, factory, identity);
      const held: RuntimeEvent[] = [];
      let committed = false;
      let committedFailure: RuntimeError | undefined;
      let lastFailedEvent: ExecutionFailedEvent | undefined;
      let result = await stream.next();

      while (!result.done) {
        const event = result.value;

        if (committed) {
          if (isRetryableModelFailure(event, owner)) {
            yield {
              type: 'control.warning',
              executionId: owner.executionId,
              timestamp: Date.now(),
              producer: owner.producer,
              guardName: 'modelRetry',
              message: `Model call failed mid-stream (${event.error.message}); not retrying, partial output already delivered`,
              details: { midStream: true, errorCode: event.error.code },
            } satisfies ControlWarningEvent;

            committedFailure = { ...event.error, retryable: false };
            yield { ...event, error: committedFailure } satisfies ExecutionFailedEvent;
            result = await stream.next();
            continue;
          }

          yield event;
          result = await stream.next();
          continue;
        }

        if (isRetryableModelFailure(event, owner)) {
          lastFailedEvent = event;
          result = await stream.next();
          continue;
        }

        if (!isContentEvent(event)) {
          if (held.length === MAX_HELD_BEFORE_CONTENT) {
            await closeSource(stream);

            return yield* heldPrefixOverflow(owner);
          }

          held.push(event);
          result = await stream.next();
          continue;
        }

        committed = true;
        yield* held;
        yield event;
        result = await stream.next();
      }

      if (committed) {
        return committedFailure ? spoken(committedFailure) : result.value;
      }

      if (!lastFailedEvent) {
        yield* held;
        return result.value;
      }

      if (attempt >= maxRetries) {
        const error: RuntimeError = {
          code: CoreErrors.MODEL_REQUEST_FAILED.code,
          message: `Model call failed after ${maxRetries} retries: ${lastFailedEvent.error.message}`,
          retryable: false,
          kind: 'failure',
          details: { exhaustedRetries: maxRetries, originalCode: lastFailedEvent.error.code },
        };
        return yield* failWithHeld(held, lastFailedEvent, error);
      }

      // Reported on the attempt that just failed, so its held prefix goes out first.
      if (scope.signal.aborted) {
        const error = abortedError(
          toRuntimeError(scope.signal.reason).code,
          `Model call aborted: ${lastFailedEvent.error.message}`,
          attempt + 1,
          lastFailedEvent.error.code,
        );
        return yield* failWithHeld(held, lastFailedEvent, error);
      }

      const delay = schedule(attempt)!;

      yield {
        type: 'control.warning',
        executionId: owner.executionId,
        timestamp: Date.now(),
        producer: owner.producer,
        guardName: 'modelRetry',
        message: `Model call failed (${lastFailedEvent.error.message}), retrying in ${delay}ms (attempt ${attempt + 1}/${maxRetries})`,
        details: {
          attempt: attempt + 1,
          maxRetries,
          delayMs: delay,
          errorCode: lastFailedEvent.error.code,
        },
      } satisfies ControlWarningEvent;

      try {
        await scope.sleep(delay);
      }
      catch (reason) {
        const error = abortedError(
          toRuntimeError(reason).code,
          `Model call aborted during retry backoff: ${lastFailedEvent.error.message}`,
          attempt + 1,
          lastFailedEvent.error.code,
        );
        return yield* failWithHeld(held, lastFailedEvent, error);
      }
    }

    throw new Error('unreachable: retry loop exited without result');
  }
  finally {
    if (stream) {
      await closeSource(stream);
    }

    await scope.close(succeed(undefined));
  }
}
