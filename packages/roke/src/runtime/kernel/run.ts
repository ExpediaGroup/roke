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

import type { RuntimeError } from '../../core/index.js';
import { CoreErrors, isRokeError, toRuntimeError } from '../../core/index.js';
import type { Exit } from './exit.js';
import { fail, interrupted, succeed, withSuppressed } from './exit.js';
import type { Scope } from './scope.js';
import { abandonment, bounded, encloses, interruptError } from './scope.js';

function toIterator<T, R>(source: AsyncIterable<T> | AsyncIterator<T, R>): AsyncIterator<T, R> {
  if (Symbol.asyncIterator in source) {
    return source[Symbol.asyncIterator]() as AsyncIterator<T, R>;
  }

  return source;
}

// An outer `run` over a branded source needs no waiter: the interrupt cascades to the inner one.
// A brand is sound only if nothing between it and the inner `run` awaits without a bound.
const watchedBy = new WeakMap<object, AbortSignal>();

export function watched<S extends object>(source: S, rootedOn: AbortSignal | undefined): S {
  if (rootedOn !== undefined) {
    watchedBy.set(source, rootedOn);
  }

  return source;
}

/** Sound only when `outer` passes each pull straight to `inner`. */
export function delegates(outer: object, inner: object): void {
  watched(outer, watchedBy.get(inner));
}

export function isWatchedBy(scope: Scope, source: object): boolean {
  return encloses(scope, watchedBy.get(source));
}

const DRAIN_WINDOWS = 3;

type DrainPull<T, R> =
  | { readonly kind: 'value'; readonly result: IteratorResult<T, R> }
  | { readonly kind: 'threw'; readonly error: RuntimeError }
  | { readonly kind: 'expired' };

function interruptOf(scope: Scope): RuntimeError {
  return toRuntimeError(interruptError(scope.interruption!));
}

async function drainPull<T, R>(pending: Promise<IteratorResult<T, R>>, expired: Promise<undefined>): Promise<DrainPull<T, R>> {
  try {
    const result = await Promise.race([pending, expired]);
    return result === undefined ? { kind: 'expired' } : { kind: 'value', result };
  }
  catch (error) {
    return { kind: 'threw', error: toRuntimeError(error) };
  }
}

function pullNext<T, R>(iter: AsyncIterator<T, R>): Promise<IteratorResult<T, R>> {
  try {
    return Promise.resolve(iter.next());
  }
  catch (error) {
    return Promise.reject(error);
  }
}

/**
 * After an interrupt the source is drained, not dropped, and a source still parked past the budget
 * is detached. An interrupted run's exit is always `interrupted`. Never throws.
 */
export function run<T, R>(
  scope: Scope,
  source: AsyncIterable<T> | AsyncIterator<T, R>,
): AsyncGenerator<T, Exit<R>> {
  let iterator: AsyncIterator<T, R> | undefined;
  let openError: { readonly error: unknown } | undefined;

  try {
    iterator = toIterator(source);
  }
  catch (error) {
    openError = { error };
  }

  let exit: Exit<R> = interrupted(CoreErrors.CANCELLED.code, 'local');
  let started = false;
  let finished = false;
  let closed = false;
  let abandoned = false;
  let draining = false;
  let yieldedWhileDraining = false;
  let hardStop = 0;
  let pending: Promise<IteratorResult<T, R>> | undefined;
  let pulledSinceArm = false;
  let expired: Promise<undefined> | undefined;
  let cancelExpiry: (() => void) | undefined;
  let trusted: boolean | undefined;
  let cleanedUp: Promise<void> | undefined;

  // Per pull, so a wind-down burst is never cut mid-burst; capped in all, so a source that ignores the interrupt is.
  function armWindow(): boolean {
    cancelExpiry?.();
    const remaining = Math.min(scope.finalizerBudgetMs, hardStop - scope.clock.now());

    if (remaining <= 0) {
      return false;
    }

    expired = new Promise<undefined>(function (resolve) {
      cancelExpiry = scope.clock.schedule(function () { resolve(undefined); }, remaining);
    });

    return true;
  }

  function startDrain(): void {
    draining = true;
    hardStop = scope.clock.now() + scope.finalizerBudgetMs * DRAIN_WINDOWS;
    armWindow();
  }

  function cleanup(): Promise<void> {
    if (cleanedUp !== undefined) {
      return cleanedUp;
    }

    cleanedUp = (async function () {
      cancelExpiry?.();
      cancelExpiry = undefined;

      if (!finished) {
        scope.interrupt(CoreErrors.CANCELLED.code);
      }

      if (abandoned) {
        pending?.catch(function () { });
        exit = withSuppressed(exit, [abandonment('source', scope.finalizerBudgetMs)]);
      }
      else if (iterator?.return !== undefined) {
        const returnFn = iterator.return;
        const iter = iterator;
        const late = await bounded(function () { return returnFn.call(iter); }, scope.finalizerBudgetMs, scope.clock, 'source');
        exit = late ? withSuppressed(exit, [late]) : exit;
      }
    })();

    return cleanedUp;
  }

  function finish(): Promise<IteratorResult<T, Exit<R>>> {
    return cleanup().then(function () {
      closed = true;
      return { done: true as const, value: exit };
    });
  }

  function onPull(result: IteratorResult<T, R>): IteratorResult<T, Exit<R>> | Promise<IteratorResult<T, Exit<R>>> {
    // A trusted pull always settles, and an awaited one can when the source won the race.
    if (scope.signal.aborted) {
      exit = fail(interruptOf(scope));
      startDrain();
    }

    if (result.done) {
      exit = draining ? exit : succeed(result.value);
      finished = true;
      return finish();
    }

    if (draining) {
      yieldedWhileDraining = true;
    }

    return { done: false, value: result.value };
  }

  function onPullError(error: unknown): Promise<IteratorResult<T, Exit<R>>> {
    const runtimeError = toRuntimeError(error);

    if (isRokeError(error) && error.kind === 'interrupted') {
      exit = fail(runtimeError);
      startDrain();
      return pullDraining();
    }

    exit = fail(runtimeError);
    finished = true;
    return finish();
  }

  async function pullDraining(): Promise<IteratorResult<T, Exit<R>>> {
    while (true) {
      if (pulledSinceArm) {
        pending = pullNext(iterator!);
        pulledSinceArm = false;
      }

      const pulled = await drainPull(pending!, expired!);

      // Open children need this level to keep pulling to close; equal budgets would otherwise expire
      // together and a hostile leaf would take every level above it down.
      if (pulled.kind === 'expired' && scope.openChildren() > 0 && armWindow()) {
        continue;
      }

      if (pulled.kind === 'expired') {
        abandoned = true;
        finished = true;
        return finish();
      }

      if (pulled.kind === 'threw') {
        exit = withSuppressed(exit, pulled.error.kind === 'interrupted' ? [] : [pulled.error]);
        finished = true;
        return finish();
      }

      if (pulled.result.done) {
        finished = true;
        return finish();
      }

      cancelExpiry?.();
      cancelExpiry = undefined;
      yieldedWhileDraining = true;
      return { done: false, value: pulled.result.value };
    }
  }

  const gen: AsyncGenerator<T, Exit<R>> = {
    next() {
      if (closed) {
        return Promise.resolve({ done: true as const, value: exit });
      }

      started = true;

      if (openError !== undefined) {
        const { error } = openError;
        openError = undefined;
        exit = fail(toRuntimeError(error));
        finished = true;
        return finish();
      }

      if (yieldedWhileDraining) {
        yieldedWhileDraining = false;

        // Suspended, not parked, so it is closed through return() rather than detached.
        if (!armWindow()) {
          exit = withSuppressed(exit, [abandonment('source', scope.finalizerBudgetMs)]);
          finished = true;
          return finish();
        }

        pulledSinceArm = true;
      }

      if (!draining) {
        if (scope.signal.aborted) {
          exit = fail(interruptOf(scope));

          if (!pending) {
            finished = true;
            return finish();
          }

          startDrain();
          pulledSinceArm = true;
          return pullDraining();
        }

        pending = pullNext(iterator!);
        // After the first next(): a lazily started source learns what it delegates to only then.
        trusted ??= isWatchedBy(scope, iterator!);

        return (trusted ? pending : scope.await(pending)).then(onPull, onPullError);
      }

      return pullDraining();
    },
    async return(value?: Exit<R> | PromiseLike<Exit<R>>): Promise<IteratorResult<T, Exit<R>>> {
      if (started && (!closed || cleanedUp !== undefined)) {
        await cleanup();
      }

      closed = true;
      return { done: true, value: (await value) as Exit<R> };
    },
    async throw(error?: unknown): Promise<IteratorResult<T, Exit<R>>> {
      if (started && (!closed || cleanedUp !== undefined)) {
        await cleanup();
      }

      closed = true;
      throw error;
    },
    [Symbol.asyncIterator]() {
      return gen;
    },
    async [Symbol.asyncDispose]() {
      await gen.return(undefined as unknown as Exit<R>);
    },
  };

  return gen;
}
