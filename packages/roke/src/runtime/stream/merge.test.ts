import { describe, test, expect } from 'bun:test';
import { merge } from './merge.js';
import type { MergeOptions } from './merge.js';
import type { Clock } from '../kernel/clock.js';
import { testClock } from '../kernel/clock.fixtures.js';
import { CoreErrors } from '../../core/index.js';
import { FINALIZER_BUDGET_MS, rootScope } from '../kernel/scope.js';
import { collect } from './stream.fixtures.js';

async function* fromArray<T>(items: T[], delayMs = 0): AsyncGenerator<T> {
  for (const item of items) {
    if (delayMs > 0) {
      await new Promise((r) => setTimeout(r, delayMs));
    }
    yield item;
  }
}

function concat<T>(sources: AsyncIterable<T>[], options?: Partial<Omit<MergeOptions<T>, 'order'>>): AsyncGenerator<T> {
  return merge(sources, { concurrency: Infinity, order: { kind: 'source' }, ...options });
}

// The merge's scope opens under the caller's, so it runs on the caller's clock.
function callerOn(clock: Clock): { readonly signal: AbortSignal; abort(): void } {
  const scope = rootScope({ clock });

  return { signal: scope.signal, abort: () => scope.interrupt(CoreErrors.CANCELLED.code) };
}

describe('merge (source order)', () => {
  test('yields events in source order', async () => {
    const a = fromArray([1, 2, 3]);
    const b = fromArray([4, 5]);
    const c = fromArray([6]);

    const result = await collect(concat([a, b, c]));
    expect(result).toEqual([1, 2, 3, 4, 5, 6]);
  });

  test('handles empty sources array', async () => {
    const result = await collect(concat([]));
    expect(result).toEqual([]);
  });

  test('handles sources that produce no events', async () => {
    const a = fromArray([1]);
    const b = fromArray<number>([]);
    const c = fromArray([2]);

    const result = await collect(concat([a, b, c]));
    expect(result).toEqual([1, 2]);
  });

  test('preserves order even when later sources finish first', async () => {
    const slow = fromArray(['a', 'b'], 20);
    const fast = fromArray(['x', 'y'], 1);

    const result = await collect(concat([slow, fast]));
    expect(result).toEqual(['a', 'b', 'x', 'y']);
  });

  test('surfaces error promptly when a source throws', async () => {
    async function* failing(): AsyncGenerator<number> {
      yield 1;
      throw new Error('source failed');
    }

    await expect(async () => {
      for await (const _item of concat([failing(), fromArray([2, 3])])) {
        // consume
      }
    }).toThrow('source failed');
  });

  test('surfaces error from source that fails without producing events', async () => {
    async function* failing(): AsyncGenerator<number> {
      throw new Error('immediate failure');
    }

    // Single source, no events — while-loop exits without entering body,
    // so drainError must be checked after the loop.
    await expect(
      collect(concat([failing()])),
    ).rejects.toThrow('immediate failure');
  });

  test('surfaces error from later source that fails without producing events', async () => {
    async function* failing(): AsyncGenerator<number> {
      throw new Error('later source failed');
    }

    await expect(async () => {
      for await (const _item of concat([fromArray([1, 2]), failing()])) {
        // consume
      }
    }).toThrow('later source failed');
  });

  test('starts all sources eagerly', async () => {
    const started: number[] = [];

    async function* tracked(id: number, items: string[]): AsyncGenerator<string> {
      started.push(id);
      for (const item of items) {
        yield item;
      }
    }

    const gen = concat([tracked(0, ['a']), tracked(1, ['b']), tracked(2, ['c'])]);
    // Consume one event to kick off iteration
    const first = await gen.next();
    expect(first.value).toBe('a');
    // Admission runs alongside yielding, so let it settle
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(started).toEqual([0, 1, 2]);
  });

  test('cancels source iterators on early consumer return', async () => {
    let secondSourceYields = 0;

    async function* counted(): AsyncGenerator<number> {
      for (let i = 100; i < 110; i++) {
        await new Promise((r) => setTimeout(r, 50));
        secondSourceYields++;
        yield i;
      }
    }

    const gen = concat([fromArray([10, 20]), counted()]);

    // Consume only the first source's items then break
    const items: number[] = [];
    for await (const item of gen) {
      items.push(item);
      if (items.length === 2) break;
    }

    // Should have consumed source[0] items and exited without blocking
    expect(items).toEqual([10, 20]);
    // The second source may have produced 0-1 items before cancellation,
    // but should not have run all 10 iterations
    expect(secondSourceYields).toBeLessThan(3);
  });

  test('nulls consumed buffer slots for GC (functional correctness)', async () => {
    // This verifies that the merge generator continues to yield all items
    // correctly after the internal buffer-nulling optimization. The null assignment
    // is an internal GC optimization not directly observable from the consumer.
    const objects = [{ id: 1 }, { id: 2 }, { id: 3 }];
    const a = fromArray(objects);
    const b = fromArray([{ id: 4 }, { id: 5 }]);

    const result = await collect(concat([a, b]));

    expect(result).toEqual([{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }, { id: 5 }]);
    expect(result).toHaveLength(5);
  });

  test('bounds a fast source\'s unread buffer while an earlier source stalls', async () => {
    async function* stalled(): AsyncGenerator<string> {
      yield 'slow-first';
      await new Promise(() => {}); // never resolves — source 0 stalls forever
    }

    async function* fast(): AsyncGenerator<number> {
      for (let i = 0; i < 50; ++i) {
        yield i;
      }
    }

    const thresholdCalls: Array<{ sourceIndex: number; depth: number }> = [];

    const clock = testClock();
    const controller = callerOn(clock);
    const gen = concat<string | number>([stalled(), fast()], {
      signal: controller.signal,
      maxBufferedPerSource: 5,
      onBufferThreshold: (sourceIndex, depth) => thresholdCalls.push({ sourceIndex, depth }),
    });

    const first = await gen.next();
    expect(first.value).toBe('slow-first');

    // Give the fast source's background drain time to run well past the cap
    // if backpressure were not applied.
    await new Promise((r) => setTimeout(r, 50));

    expect(thresholdCalls.length).toBeGreaterThan(0);
    expect(thresholdCalls[0]!.sourceIndex).toBe(1);
    expect(thresholdCalls[0]!.depth).toBe(5);

    controller.abort();
    const closing = gen.return(undefined);
    await clock.advance(FINALIZER_BUDGET_MS);
    await closing;
  });

  test('default cap does not affect small/typical streams (no threshold callback)', async () => {
    const a = fromArray([1, 2, 3]);
    const b = fromArray([4, 5]);

    const thresholdCalls: number[] = [];
    const result = await collect(concat([a, b], {
      onBufferThreshold: (sourceIndex) => thresholdCalls.push(sourceIndex),
    }));

    expect(result).toEqual([1, 2, 3, 4, 5]);
    expect(thresholdCalls).toEqual([]);
  });

  test('resumes a paused source once the consumer drains through the earlier source', async () => {
    async function* slow(): AsyncGenerator<string> {
      yield 'a';
      await new Promise((r) => setTimeout(r, 20));
      yield 'b';
    }

    async function* fast(): AsyncGenerator<number> {
      for (let i = 0; i < 20; ++i) {
        yield i;
      }
    }

    const thresholdCalls: number[] = [];
    const result = await collect(concat<string | number>([slow(), fast()], {
      maxBufferedPerSource: 3,
      onBufferThreshold: (sourceIndex) => thresholdCalls.push(sourceIndex),
    }));

    // Source 1 hits the cap while source 0 is still draining slowly (proving the pause
    // fired), then resumes and delivers every item, in order, once the consumer frees
    // slots by reading through it — proving the resume path actually ran, not just pause.
    expect(thresholdCalls.length).toBeGreaterThan(0);
    expect(result).toEqual(['a', 'b', ...Array.from({ length: 20 }, (_, i) => i)]);
  });

  test('abort while a source is parked on the space waiter returns without hanging', async () => {
    async function* stalled(): AsyncGenerator<string> {
      yield 'slow-first';
      await new Promise(() => {}); // never resolves — source 0 stalls forever, consumer never advances past it
    }

    async function* fast(): AsyncGenerator<number> {
      for (let i = 0; i < 50; ++i) {
        yield i;
      }
    }

    const clock = testClock();
    const controller = callerOn(clock);
    const gen = concat<string | number>([stalled(), fast()], { signal: controller.signal, maxBufferedPerSource: 2 });

    const first = await gen.next();
    expect(first.value).toBe('slow-first');

    // Give the fast source's background drain time to fill its cap and park on the
    // space waiter before we abort.
    await new Promise((r) => setTimeout(r, 20));

    controller.abort();
    let settled = false;
    const closing = gen.return(undefined).then(() => { settled = true; });
    // The parked source is abandoned at the finalizer budget; the space waiter must
    // have been woken by then or the drain would still be holding this close.
    await clock.advance(FINALIZER_BUDGET_MS - 1);
    expect(settled).toBe(false);
    await clock.advance(1);
    await closing;
    expect(settled).toBe(true);
  });

  test('early return does not block on slow sources', async () => {
    async function* neverEnds(): AsyncGenerator<string> {
      while (true) {
        await new Promise((r) => setTimeout(r, 10));
        yield 'tick';
      }
    }

    const gen = concat([fromArray(['a', 'b']), neverEnds()]);
    const first = await gen.next();
    expect(first.value).toBe('a');

    // Returning the generator should complete promptly (not hang)
    const before = Date.now();
    await gen.return(undefined);
    const elapsed = Date.now() - before;
    expect(elapsed).toBeLessThan(500);
  });
});

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function* range(n: number): AsyncGenerator<number> {
  for (let i = 0; i < n; i++) {
    yield i;
  }
}

async function* streamsOf<In, Out>(rows: AsyncIterable<In>, worker: (item: In) => AsyncIterable<Out>): AsyncGenerator<AsyncIterable<Out>> {
  for await (const row of rows) {
    yield worker(row);
  }
}

function single<In, Out>(fn: (item: In) => Promise<Out>): (item: In) => AsyncIterable<Out> {
  return async function* worker(item) {
    yield await fn(item);
  };
}

function withTerminals<In, Out>(
  rows: AsyncIterable<In>,
  worker: (item: In) => AsyncIterable<Out>,
  concurrency: number,
  isTerminal: (event: Out) => boolean = () => true,
  signal?: AbortSignal,
): AsyncGenerator<Out> {
  return merge(streamsOf(rows, worker), { concurrency, signal, order: { kind: 'terminals', isTerminal } });
}

describe('merge (admission)', () => {
  test('a run of empty sources reopens admission even when there was nothing to deliver', async () => {
    const sources = Array.from({ length: 10 }, () => fromArray<number>([]));
    expect(await collect(merge(sources, { concurrency: 2, order: { kind: 'source' } }))).toEqual([]);
  });

  test('a parked head bounds finished sources waiting for their turn, then drains them in order', async () => {
    const head = Promise.withResolvers<void>();
    const ready = Promise.withResolvers<void>();
    const started: number[] = [];
    const gen = withTerminals(range(40), single(async (n) => {
      started.push(n);

      if (n === 0) {
        await head.promise;
      }

      if (n === 3) {
        ready.resolve();
      }

      return n;
    }), 2);

    const all = collect(gen);
    await ready.promise;
    await sleep(0);
    const held = started.length;
    head.resolve();
    expect(await all).toEqual(Array.from({ length: 40 }, (_, n) => n));
    expect(held).toBe(4);
  });

  test('a consumer that stops reading holds admission at `concurrency` once sources have finished', async () => {
    let started = 0;

    async function* source(): AsyncGenerator<string> {
      started++;
      yield 'a';
      yield 'b';
    }

    const gen = merge(streamsOf(range(40), () => source()), { concurrency: 5, order: { kind: 'terminals', isTerminal: () => false } });

    await gen.next();
    await sleep(20);

    expect(started).toBe(5);
    await gen.return(undefined);
  });

  test('source order starts only `concurrency` sources until one is finished and read', async () => {
    const started: number[] = [];

    async function* source(id: number): AsyncGenerator<number> {
      started.push(id);
      yield id;
    }

    const gen = merge([source(0), source(1), source(2)], { concurrency: 1, order: { kind: 'source' } });

    expect((await gen.next()).value).toBe(0);
    expect(started).toEqual([0]);
    expect(await collect(gen)).toEqual([1, 2]);
  });
});

describe('merge (lazy admission)', () => {
  const GAP_MS = 300;

  async function* gappedSources(): AsyncGenerator<AsyncIterable<string>> {
    yield fromArray(['first']);
    await sleep(GAP_MS);
    yield fromArray(['second']);
  }

  test.each<[string, MergeOptions<string>['order']]>([
    ['source', { kind: 'source' }],
    ['terminals', { kind: 'terminals', isTerminal: () => false }],
  ])('%s order: an admitted source\'s events are yielded while the next source is still being admitted', async (_name, order) => {
    const startedAt = Date.now();
    const gen = merge(gappedSources(), { concurrency: 2, order });

    const first = await gen.next();
    const firstAfterMs = Date.now() - startedAt;

    expect(first.value).toBe('first');
    expect(firstAfterMs).toBeLessThan(GAP_MS / 2);
    expect(await collect(gen)).toEqual(['second']);
  });

  test('an error from the sources iterable surfaces after already-admitted events are yielded', async () => {
    async function* failingSources(): AsyncGenerator<AsyncIterable<string>> {
      yield fromArray(['first']);
      await sleep(10);
      throw new Error('pull failed');
    }

    const gen = merge(failingSources(), { concurrency: 2, order: { kind: 'source' } });

    await expect(collect(gen)).rejects.toThrow('pull failed');
  });
});

describe('merge (terminals order)', () => {
  test.each([0, -1, Number.NaN, 1.5])('rejects concurrency %p instead of silently running nothing', async (bad) => {
    await expect(collect(withTerminals(range(3), single(async (n) => n), bad))).rejects.toThrow(/positive integer/);
  });

  test('accepts Infinity as unbounded concurrency', async () => {
    const results = await collect(withTerminals(range(4), single(async (n) => n), Infinity));

    expect(results).toEqual([0, 1, 2, 3]);
  });

  test('never runs more than `concurrency` workers at once', async () => {
    let active = 0;
    let max = 0;

    const results = await collect(withTerminals(range(10), single(async (n) => {
      active++;
      max = Math.max(max, active);
      await sleep(10);
      active--;
      return n;
    }), 3));

    expect(max).toBeLessThanOrEqual(3);
    expect(results).toHaveLength(10);
  });

  test('yields terminal events in input order regardless of completion order', async () => {
    const results = await collect(withTerminals(range(5), single(async (n) => {
      await sleep((5 - n) * 10);
      return n;
    }), 5));

    expect(results).toEqual([0, 1, 2, 3, 4]);
  });

  test('non-terminal events are yielded live, interleaved in wall-clock order, while terminals are held for input order', async () => {
    type Ev = { item: number; kind: 'started' | 'done' };

    const seen = await collect(withTerminals(range(2), async function* (n: number): AsyncIterable<Ev> {
      yield { item: n, kind: 'started' };
      await sleep(n === 0 ? 40 : 1);
      yield { item: n, kind: 'done' };
    }, 2, (e) => e.kind === 'done'));

    expect(seen).toEqual([
      { item: 0, kind: 'started' },
      { item: 1, kind: 'started' },
      { item: 0, kind: 'done' },
      { item: 1, kind: 'done' },
    ]);
  });

  test('a source that ends without a terminal releases its place in the order', async () => {
    const seen = await collect(withTerminals(range(3), async function* (n: number): AsyncIterable<number> {
      if (n !== 1) {
        yield n;
      }
    }, 3));

    expect(seen).toEqual([0, 2]);
  });

  test('a slow head does not block admission of later work once other slots free up', async () => {
    const started: number[] = [];
    const HEAD_DELAY_MS = 50;

    const gen = withTerminals(range(19), single(async (n) => {
      started.push(n);

      if (n === 0) {
        await sleep(HEAD_DELAY_MS);
      }

      return n;
    }), 10);

    const firstResult = gen.next();
    await sleep(HEAD_DELAY_MS / 2);

    expect(started).toHaveLength(19);
    expect((await firstResult).value).toBe(0);
  });

  test('a source rejection propagates out of the generator', async () => {
    await expect(collect(withTerminals(range(5), single(async (n) => {
      if (n === 2) {
        throw new Error('worker exploded');
      }

      await sleep(1);
      return n;
    }), 3))).rejects.toThrow('worker exploded');
  });

  test('on abort, admits nothing more and completes without throwing', async () => {
    const controller = new AbortController();
    let pulls = 0;

    async function* countedRange(n: number): AsyncGenerator<number> {
      for (let i = 0; i < n; i++) {
        pulls++;
        yield i;
      }
    }

    const seen = await collect(withTerminals(countedRange(20), single(async (n) => {
      if (n === 2) {
        controller.abort();
      }

      await sleep(5);
      return n;
    }), 2, () => true, controller.signal));

    expect(pulls).toBeLessThan(20);
    expect(seen.length).toBeLessThan(20);
  });
});

describe.each<[string, MergeOptions<unknown>['order']]>([
  ['source', { kind: 'source' }],
  ['terminals', { kind: 'terminals', isTerminal: () => false }],
])('merge close contract (%s order)', (_name, order) => {
  interface Tracked {
    readonly sources: AsyncIterable<number>[];
    readonly closed: boolean[];
  }

  function tracked(count: number, failing?: number): Tracked {
    const closed = Array.from({ length: count }, () => false);

    const sources = closed.map(function (_flag, index) {
      return (async function* (): AsyncGenerator<number> {
        try {
          while (true) {
            await sleep(1);

            if (index === failing) {
              throw new Error('source exploded');
            }

            yield index;
          }
        }
        finally {
          await sleep(5);
          closed[index] = true;
        }
      })();
    });

    return { sources, closed };
  }

  test('early consumer return closes every started source before return() resolves', async () => {
    const { sources, closed } = tracked(3);
    const gen = merge(sources, { concurrency: Infinity, order });

    await gen.next();
    await gen.return(undefined);

    expect(closed).toEqual([true, true, true]);
  });

  test('a source throwing closes its siblings before the error reaches the consumer', async () => {
    const { sources, closed } = tracked(3, 1);
    const gen = merge(sources, { concurrency: Infinity, order });

    await expect(collect(gen)).rejects.toThrow('source exploded');

    expect(closed).toEqual([true, true, true]);
  });

  test('closes the sources iterator on early return', async () => {
    let sourcesClosed = false;

    async function* lazySources(): AsyncGenerator<AsyncIterable<number>> {
      try {
        while (true) {
          yield range(1000);
        }
      }
      finally {
        await sleep(5);
        sourcesClosed = true;
      }
    }

    const gen = merge(lazySources(), { concurrency: 2, order });

    await gen.next();
    await gen.return(undefined);

    expect(sourcesClosed).toBe(true);
  });

  test('on abort, what a started source yields while winding down is still delivered', async () => {
    const clock = testClock();
    const controller = callerOn(clock);
    let release: () => void = () => { };
    const released = new Promise<void>(function (resolve) { release = resolve; });

    async function* windsDown(): AsyncGenerator<string> {
      yield 'live';
      await released;
      yield 'wound-down-terminal';
    }

    const gen = merge([windsDown()], { concurrency: Infinity, order, signal: controller.signal });

    expect((await gen.next()).value).toBe('live');
    const pending = gen.next();
    controller.abort();
    release();

    expect((await pending).value).toBe('wound-down-terminal');
    expect(await gen.next()).toEqual({ done: true, value: undefined });
  });

  test('on abort, a source parked at the buffer cap still delivers its wind-down', async () => {
    const clock = testClock();
    const controller = callerOn(clock);

    async function* atCap(): AsyncGenerator<string> {
      try {
        yield 'a';
        yield 'b';

        if (!controller.signal.aborted) {
          await new Promise<void>(function (resolve) { controller.signal.addEventListener('abort', function () { resolve(); }, { once: true }); });
        }
      }
      finally {
        yield 'terminal';
      }
    }

    const gen = merge([atCap()], { concurrency: Infinity, order, signal: controller.signal, maxBufferedPerSource: 1 });

    expect((await gen.next()).value).toBe('a');
    // Let the lane refill its one slot and park on the space wait before the abort lands.
    await sleep(5);
    controller.abort();

    expect(await collect(gen)).toEqual(['b', 'terminal']);
  });

  test('a consumer return while a source is parked at the buffer cap settles without hanging', async () => {
    async function* chatty(): AsyncGenerator<number> {
      for (let i = 0; i < 50; ++i) {
        yield i;
      }
    }

    const clock = testClock();
    const gen = merge([chatty()], { concurrency: Infinity, order, signal: callerOn(clock).signal, maxBufferedPerSource: 1 });

    expect((await gen.next()).value).toBe(0);
    await sleep(5);

    expect(await gen.return(undefined)).toEqual({ done: true, value: undefined });
  });

  test('on abort, completes without throwing once a source that never settles is abandoned at the budget', async () => {
    const clock = testClock();
    const controller = callerOn(clock);

    async function* parked(): AsyncGenerator<number> {
      await new Promise(() => { });
      yield 0;
    }

    const gen = merge([parked()], { concurrency: Infinity, order, signal: controller.signal });
    const pending = gen.next();

    await sleep(5);
    controller.abort();
    await clock.advance(FINALIZER_BUDGET_MS);

    expect(await pending).toEqual({ done: true, value: undefined });
  });
});

describe('merge: buffer cap', () => {
  test('rejects a maxBufferedPerSource below 1 instead of parking every lane', async () => {
    await expect(collect(concat([fromArray([1])], { maxBufferedPerSource: 0 }))).rejects.toThrow(/maxBufferedPerSource/);
  });

  test('a throw in order.isTerminal surfaces cleanly and closes sibling lanes and admission', async () => {
    let siblingClosed = false;
    let admissionClosed = false;
    let siblingStarted!: () => void;
    const ready = new Promise<void>((resolve) => { siblingStarted = resolve; });

    async function* slowSibling(): AsyncGenerator<string> {
      try {
        siblingStarted();
        yield 'alive';
        await sleep(50);
        yield 'late';
      }
      finally {
        siblingClosed = true;
      }
    }

    async function* failingCheck(): AsyncGenerator<string> {
      await ready;
      yield 'boom';
    }

    async function* sources(): AsyncGenerator<AsyncIterable<string>> {
      try {
        yield slowSibling();
        yield failingCheck();
        await sleep(50);
      }
      finally {
        admissionClosed = true;
      }
    }

    const gen = merge(sources(), {
      concurrency: 2,
      order: {
        kind: 'terminals',
        isTerminal(value) {
          if (value === 'boom') {
            throw new Error('isTerminal defect');
          }

          return false;
        },
      },
    });

    await expect(collect(gen)).rejects.toThrow('isTerminal defect');
    expect(siblingClosed).toBe(true);
    expect(admissionClosed).toBe(true);
  });

  test('a throw in onBufferThreshold surfaces cleanly and tears down sibling lanes', async () => {
    let siblingClosed = false;
    let siblingStarted!: () => void;
    const ready = new Promise<void>((resolve) => { siblingStarted = resolve; });

    async function* slowSibling(): AsyncGenerator<number> {
      try {
        siblingStarted();
        await sleep(50);
        yield 0;
      }
      finally {
        siblingClosed = true;
      }
    }

    async function* chatty(): AsyncGenerator<number> {
      await ready;
      yield 1;
      yield 2;
      yield 3;
    }

    const gen = merge([slowSibling(), chatty()], {
      concurrency: 2,
      order: { kind: 'source' },
      maxBufferedPerSource: 1,
      onBufferThreshold() {
        throw new Error('threshold defect');
      },
    });

    await expect(collect(gen)).rejects.toThrow('threshold defect');
    expect(siblingClosed).toBe(true);
  });
});
