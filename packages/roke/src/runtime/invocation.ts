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

import type { ErrorCode, RuntimeError } from '../core/index.js';
import { RokeError, isRokeError, toRuntimeError } from '../core/index.js';
import type { Clock } from './kernel/clock.js';
import { abandonedKind, fail, succeed } from './kernel/exit.js';
import { isWatchedBy } from './kernel/run.js';
import { bounded } from './kernel/scope.js';
import type { Scope } from './kernel/scope.js';
import { rootScope } from './kernel/scope.js';

const DEFAULT_BOUNDARY_MS = 5_000;
const DEFAULT_FINALIZER_BUDGET_MS = 5_000;
const WIND_DOWN_WINDOWS = 3;

export interface InvocationBounds {
  readonly deadlineMs: number;
  readonly reason: ErrorCode;
  /** Also the grace under a signal already aborted when the invocation opened. */
  readonly boundaryMs?: number;
  readonly finalizerBudgetMs?: number;
  /** Must be open. The caller's signal is a second edge beside it. */
  readonly within?: Scope;
}

export interface Invocation {
  readonly signal: AbortSignal;
  /** Under a signal already aborted at open, the work runs detached under `boundaryMs` so a fast call still settles. */
  boundary<T>(label: string, work: () => Promise<T>): Promise<T>;
  /** The returned function runs the finalizer now instead of at close; either way it runs once and reports once. */
  defer(finalizer: () => Promise<void> | void): () => Promise<{ readonly error: unknown } | undefined>;
}

interface OpenedInvocation {
  readonly invocation: Invocation;
  readonly scope: Scope;
  readonly detachedAtOpen: boolean;
  /** A body that ignores its signal is detached at the deadline, not waited for. */
  await<T>(pending: Promise<T>): Promise<T>;
  readonly finalizerBudgetMs: number;
  readonly clock: Clock;
  /** The body's throw wins and carries the first finalizer failure as `cause`; a finalizer failure alone is thrown. */
  close(thrown: { readonly error: unknown } | undefined): Promise<readonly RuntimeError[]>;
}

function describeInterruption(error: unknown, label: string, deadlineCode: ErrorCode): unknown {
  if (!isRokeError(error) || error.kind !== 'interrupted') {
    return error;
  }

  const message = error.code === deadlineCode
    ? 'Pipeline deadline exceeded'
    : `Execution cancelled ${label} (${error.code})`;

  return new RokeError(message, { code: error.code, kind: 'interrupted' });
}

// An abandoned child or source was already reported on the run's own terminal.
function isFinalizerFailure(failure: RuntimeError): boolean {
  const kind = abandonedKind(failure);
  return kind === undefined || kind === 'finalizer';
}

function settledWithin<T>(pending: Promise<T>, budgetMs: number, clock: Clock): Promise<{ readonly value: T } | undefined> {
  let cancel: (() => void) | undefined;
  const expired = new Promise<undefined>(function (resolve) {
    cancel = clock.schedule(function () { resolve(undefined); }, budgetMs);
  });

  return Promise.race([pending.then(function (value) { return { value }; }), expired]).finally(function () {
    cancel?.();
    pending.catch(function () { });
  });
}

function open(signal: AbortSignal | undefined, bounds: InvocationBounds): OpenedInvocation {
  const boundaryMs = bounds.boundaryMs ?? DEFAULT_BOUNDARY_MS;
  const finalizerBudgetMs = bounds.finalizerBudgetMs ?? DEFAULT_FINALIZER_BUDGET_MS;
  const scope = bounds.within
    ? bounds.within.child({ signal, timeoutMs: bounds.deadlineMs, reason: bounds.reason })
    : rootScope({ signal, timeoutMs: bounds.deadlineMs, reason: bounds.reason });
  const { clock } = scope;
  const rawFailures: unknown[] = [];

  async function boundary<T>(label: string, work: () => Promise<T>): Promise<T> {
    const bound: Scope = scope.signal.aborted
      ? rootScope({ clock, timeoutMs: boundaryMs, reason: bounds.reason })
      : scope.child({ timeoutMs: boundaryMs, reason: bounds.reason });

    try {
      return await bound.await(work());
    }
    catch (error) {
      throw describeInterruption(error, label, bounds.reason);
    }
    finally {
      await bound.close(succeed(undefined));
    }
  }

  function defer(finalizer: () => Promise<void> | void): () => Promise<{ readonly error: unknown } | undefined> {
    let fn: (() => Promise<void> | void) | undefined = finalizer;
    let started = false;
    let settledEarly = false;

    async function once(): Promise<void> {
      if (started) {
        return;
      }

      started = true;
      const run = fn;
      fn = undefined;
      await run!();
    }

    scope.defer(async function () {
      if (settledEarly) {
        return;
      }

      try {
        await once();
      }
      catch (error) {
        rawFailures.push(error);
        throw error;
      }
    }, { budgetMs: finalizerBudgetMs });

    return async function () {
      let raw: { readonly error: unknown } | undefined;
      settledEarly = true;

      const failure = await bounded(async function () {
        try {
          await once();
        }
        catch (error) {
          raw = { error };
          throw error;
        }
      }, finalizerBudgetMs, clock, 'finalizer');

      if (!failure) {
        return undefined;
      }

      return abandonedKind(failure) === 'finalizer'
        ? { error: new RokeError(failure.message, { code: bounds.reason, kind: 'interrupted' }) }
        : raw;
    };
  }

  // An abandoned finalizer is the deadline firing on cleanup and outranks a thrown one. An abandoned
  // child or source was already reported on the run's own terminal.
  function firstFailure(suppressed: readonly RuntimeError[]): { readonly error: unknown } | undefined {
    const abandoned = suppressed.find(function (failure) { return abandonedKind(failure) === 'finalizer'; });

    if (abandoned) {
      return { error: new RokeError(abandoned.message, { code: bounds.reason, kind: 'interrupted' }) };
    }

    return rawFailures.length > 0 ? { error: rawFailures[0] } : undefined;
  }

  async function close(thrown: { readonly error: unknown } | undefined): Promise<readonly RuntimeError[]> {
    const exit = await scope.close(thrown ? fail(toRuntimeError(thrown.error)) : succeed(undefined));
    const suppressed = exit.ok ? exit.suppressed : exit.error.suppressed;

    if (suppressed.length === 0) {
      return suppressed;
    }

    const first = firstFailure(suppressed);

    if (!first) {
      return suppressed;
    }

    if (!thrown) {
      throw first.error;
    }

    if (thrown.error instanceof Error) {
      thrown.error.cause = first.error;
    }

    return suppressed;
  }

  // Once interrupted, a cooperative body gets a finalizer budget to report in its own words before it is detached.
  const detachedAtOpen = scope.signal.aborted;
  let windDownEndsAt: number | undefined;

  async function onBodyError<T>(pending: Promise<T>, error: unknown): Promise<T> {
    if (!scope.signal.aborted) {
      throw error;
    }

    // The same hard stop the kernel's run() applies, so a body that keeps producing is still cut.
    windDownEndsAt ??= clock.now() + finalizerBudgetMs * WIND_DOWN_WINDOWS;
    const remaining = Math.min(finalizerBudgetMs, windDownEndsAt - clock.now());
    const own = remaining > 0 ? await settledWithin(pending, remaining, clock) : undefined;

    if (own) {
      return own.value;
    }

    throw describeInterruption(error, 'during the run', bounds.reason);
  }

  function awaitBody<T>(pending: Promise<T>): Promise<T> {
    if (detachedAtOpen) {
      return settledWithin(pending, boundaryMs, clock).then(function (own) {
        if (own) {
          return own.value;
        }

        throw new RokeError('Pipeline deadline exceeded', { code: bounds.reason, kind: 'interrupted' });
      });
    }

    return scope.await(pending).catch(function (error) {
      return onBodyError(pending, error);
    });
  }

  return { invocation: { signal: scope.signal, boundary, defer }, await: awaitBody, close, finalizerBudgetMs, clock, scope, detachedAtOpen };
}

/** When the body threw and a finalizer also failed, `onSuppressed` yields one last event before the rethrow. */
export function withInvocationStream<T>(
  signal: AbortSignal | undefined,
  bounds: InvocationBounds,
  body: (inv: Invocation) => AsyncIterable<T> | Promise<AsyncIterable<T>>,
  onSuppressed?: (failures: readonly RuntimeError[]) => T,
): AsyncGenerator<T> {
  let opened: OpenedInvocation | undefined;
  let iterator: AsyncIterator<T> | undefined;
  let trusted = false;
  let closed = false;
  let pendingThrow: { readonly error: unknown } | undefined;

  async function finishNormal(): Promise<IteratorResult<T>> {
    closed = true;
    await opened!.close(undefined);
    return { done: true, value: undefined };
  }

  async function handleError(error: unknown): Promise<IteratorResult<T>> {
    const iter = iterator;
    iterator = undefined;

    if (iter?.return) {
      try {
        Promise.resolve(iter.return(undefined)).catch(function () { });
      }
      catch {
        // A custom iterator's synchronous throw from return() must not skip opened.close().
      }
    }

    const suppressed = await opened!.close({ error });
    const finalizerFailures = suppressed.filter(isFinalizerFailure);

    if (finalizerFailures.length > 0 && onSuppressed) {
      pendingThrow = { error };
      return { done: false, value: onSuppressed(finalizerFailures) };
    }

    closed = true;
    throw error;
  }

  function onPull(result: IteratorResult<T>): IteratorResult<T> | Promise<IteratorResult<T>> {
    if (result.done) {
      return finishNormal();
    }

    return result;
  }

  function pull(): Promise<IteratorResult<T>> {
    let next: Promise<IteratorResult<T>>;

    try {
      next = iterator!.next();
    }
    catch (error) {
      return handleError(error);
    }

    const awaited = trusted ? next : opened!.await(next);
    return awaited.then(onPull, handleError);
  }

  async function start(): Promise<IteratorResult<T>> {
    opened = open(signal, bounds);

    try {
      const raw = body(opened.invocation);
      const stream = raw instanceof Promise ? await opened.await(raw) : raw;
      iterator = stream[Symbol.asyncIterator]();
      trusted = !opened.detachedAtOpen && isWatchedBy(opened.scope, iterator);
    }
    catch (error) {
      return handleError(error);
    }

    return pull();
  }

    let closePromise: Promise<void> | undefined;

    function closeOnce(): Promise<void> {
      if (closePromise !== undefined) {
        return closePromise;
      }

      closed = true;
      const iter = iterator;
      iterator = undefined;
      closePromise = (async function () {
        if (opened) {
          if (iter?.return) {
            await bounded(function () { return iter.return!(undefined); }, opened.finalizerBudgetMs, opened.clock, 'source');
          }
          await opened.close(undefined);
        }
      })();
      return closePromise;
    }

    const gen: AsyncGenerator<T> = {
      next() {
        if (pendingThrow !== undefined) {
          const { error } = pendingThrow;
          pendingThrow = undefined;
          closed = true;
          return Promise.reject(error);
        }

        if (closed) {
          return Promise.resolve({ done: true as const, value: undefined });
        }

        if (!opened) {
          return start();
        }

        return pull();
      },
      async return(value?: unknown): Promise<IteratorResult<T>> {
        pendingThrow = undefined;

        if (!closed || closePromise !== undefined) {
          await closeOnce();
        }

        return { done: true, value };
      },
      async throw(error?: unknown): Promise<IteratorResult<T>> {
        pendingThrow = undefined;

        if (!closed || closePromise !== undefined) {
          await closeOnce();
        }

        throw error;
      },
    [Symbol.asyncIterator]() {
      return gen;
    },
    async [Symbol.asyncDispose]() {
      await gen.return(undefined);
    },
  };

  return gen;
}
