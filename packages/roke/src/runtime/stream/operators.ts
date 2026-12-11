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

import { delegates } from '../kernel/run.js';

// Awaited, so an outer `.return()` resolves after the source's `finally`, as `yield*` guarantees.
// Safe: a sequential driver never reaches its `finally` while a `next()` is pending.
export async function closeSource<T, TReturn>(iterator: AsyncIterator<T, TReturn>): Promise<void> {
  await iterator.return?.();
}

export interface WrapStreamHooks<A, Ra, B = A, Rb = Ra> {
  /** Checked before each pull; returning a result closes `source` and yields/returns it. */
  readonly beforePull?: () => IteratorResult<B, Rb> | undefined;
  /** Maps a yielded item synchronously; returning `undefined` skips it and pulls again. */
  readonly onNext: (result: IteratorYieldResult<A>) => IteratorYieldResult<B> | undefined;
}

// Hand-written rather than an async generator: hot-path operators (`tap`, `takeUntil`, `driveNotes`)
// avoid an extra async-generator resume and promise per event while keeping `delegates` branding.
export function wrapStream<A, Ra, B = A, Rb = Ra>(
  source: AsyncGenerator<A, Ra>,
  hooks: WrapStreamHooks<A, Ra, B, Rb>,
): AsyncGenerator<B, Rb> {
  let closed = false;
  let closePromise: Promise<void> | undefined;

  function close(): Promise<void> {
    if (closePromise !== undefined) {
      return closePromise;
    }

    if (closed) {
      return Promise.resolve();
    }

    closed = true;
    closePromise = closeSource(source);
    return closePromise;
  }

  function onError(error: unknown): Promise<never> {
    return close().then(function () { throw error; });
  }

  function handleResult(result: IteratorResult<A, Ra>): IteratorResult<B, Rb> | Promise<IteratorResult<B, Rb>> {
    if (result.done) {
      return close().then(function () { return result as unknown as IteratorReturnResult<Rb>; });
    }

    try {
      const mapped = hooks.onNext(result);

      if (mapped === undefined) {
        return pull();
      }

      return mapped;
    }
    catch (error) {
      return close().then(function () { throw error; });
    }
  }

  function pull(): Promise<IteratorResult<B, Rb>> {
    if (closed) {
      return Promise.resolve({ done: true as const, value: undefined as Rb });
    }

    if (hooks.beforePull !== undefined) {
      let early: IteratorResult<B, Rb> | undefined;

      try {
        early = hooks.beforePull();
      }
      catch (error) {
        return close().then(function () { throw error; });
      }

      if (early !== undefined) {
        return close().then(function () { return early; });
      }
    }

    return source.next().then(handleResult, onError);
  }

  const iterator: AsyncGenerator<B, Rb> = {
    next: pull,
    return(value) {
      return close().then(function () { return { done: true as const, value: value as Rb }; });
    },
    throw(error) {
      return close().then(function () { return Promise.reject(error); });
    },
    [Symbol.asyncIterator]() {
      return this;
    },
    async [Symbol.asyncDispose]() {
      await this.return(undefined as unknown as Rb);
    },
  };

  delegates(iterator, source);

  return iterator;
}

/** Generic over the return type too, so `pipe` never discards what the source returns. */
export type Operator<A, Ra, B, Rb> = (source: AsyncGenerator<A, Ra>) => AsyncGenerator<B, Rb>;

export function pipe<A, Ra>(source: AsyncGenerator<A, Ra>): AsyncGenerator<A, Ra>;
export function pipe<A, Ra, B, Rb>(source: AsyncGenerator<A, Ra>, a: Operator<A, Ra, B, Rb>): AsyncGenerator<B, Rb>;
export function pipe<A, Ra, B, Rb, C, Rc>(source: AsyncGenerator<A, Ra>, a: Operator<A, Ra, B, Rb>, b: Operator<B, Rb, C, Rc>): AsyncGenerator<C, Rc>;
export function pipe<A, Ra, B, Rb, C, Rc, D, Rd>(source: AsyncGenerator<A, Ra>, a: Operator<A, Ra, B, Rb>, b: Operator<B, Rb, C, Rc>, c: Operator<C, Rc, D, Rd>): AsyncGenerator<D, Rd>;
export function pipe<A, Ra, B, Rb, C, Rc, D, Rd, E, Re>(source: AsyncGenerator<A, Ra>, a: Operator<A, Ra, B, Rb>, b: Operator<B, Rb, C, Rc>, c: Operator<C, Rc, D, Rd>, d: Operator<D, Rd, E, Re>): AsyncGenerator<E, Re>;
export function pipe(
  source: AsyncGenerator<unknown, unknown>,
  ...transforms: Array<Operator<unknown, unknown, unknown, unknown>>
): AsyncGenerator<unknown, unknown> {
  return transforms.reduce<AsyncGenerator<unknown, unknown>>(function (acc, fn) {
    return fn(acc);
  }, source);
}

export function compose<A>(f: (a: A) => A): (a: A) => A;
export function compose<A>(f: (a: A) => A, g: (a: A) => A): (a: A) => A;
export function compose<A>(f: (a: A) => A, g: (a: A) => A, h: (a: A) => A): (a: A) => A;
export function compose<A>(f: (a: A) => A, g: (a: A) => A, h: (a: A) => A, i: (a: A) => A): (a: A) => A;
export function compose<A>(f: (a: A) => A, g: (a: A) => A, h: (a: A) => A, i: (a: A) => A, j: (a: A) => A): (a: A) => A;
export function compose<A>(...fns: Array<(a: A) => A>): (a: A) => A {
  return function (a: A) {
    return fns.reduce(function (acc, fn) {
      return fn(acc);
    }, a);
  };
}

/** The first middleware is innermost. `compose`'s overloads are fixed-arity, so a runtime array needs this cast. */
export function composeMiddleware<Fn>(
  middleware: ReadonlyArray<(next: Fn) => Fn> | undefined,
  base: Fn,
): Fn {
  if (!middleware || middleware.length === 0) {
    return base;
  }

  return (compose as (...fns: Array<(next: Fn) => Fn>) => (next: Fn) => Fn)(...middleware)(base);
}

export function tap<A, R>(fn: (event: A) => void): Operator<A, R, A, R> {
  return function (source) {
    return wrapStream(source, {
      onNext(result) {
        fn(result.value);
        return result;
      },
    });
  };
}

/** Inclusive: the matching event is yielded. Returns `undefined` on an early stop, `source`'s own `R` otherwise. */
export function takeUntil<A, R>(
  predicate: (event: A) => boolean,
): Operator<A, R, A, R | undefined> {
  return function (source) {
    let stopped = false;

    return wrapStream<A, R, A, R | undefined>(source, {
      beforePull() {
        return stopped ? { done: true, value: undefined } : undefined;
      },
      onNext(result) {
        if (predicate(result.value)) {
          stopped = true;
        }

        return result;
      },
    });
  };
}
