import { describe, test, expect } from 'bun:test';
import type { RuntimeEvent } from '../../core/index.js';
import { isWatchedBy, watched } from '../kernel/run.js';
import { rootScope } from '../kernel/scope.js';
import { holdUntilCommit } from './hold-until-commit.js';
import { compose, composeMiddleware, pipe, takeUntil, tap, wrapStream } from './operators.js';
import type { Operator } from './operators.js';
import { partial, completed, fromArray, fromArrayReturning, collect, collectWithReturn } from './stream.fixtures.js';

interface Tracked {
  readonly source: AsyncGenerator<number, string>;
  closed(): boolean;
}

function trackedSource(): Tracked {
  let closed = false;

  async function* source(): AsyncGenerator<number, string> {
    try {
      let n = 0;

      while (true) {
        yield n++;
      }
    }
    finally {
      await new Promise((resolve) => setTimeout(resolve, 5));
      closed = true;
    }
  }

  return { source: source(), closed: () => closed };
}

const operators: ReadonlyArray<[string, (source: AsyncGenerator<number, string>) => AsyncGenerator<unknown, unknown>]> = [
  ['tap', (source) => tap<number, string>(() => { })(source)],
  ['takeUntil', (source) => takeUntil<number, string>(() => false)(source)],
  ['holdUntilCommit', (source) => holdUntilCommit(source, () => true)],
];

describe('operators close their source before an outer .return() resolves', () => {
  for (const [name, apply] of operators) {
    test(name, async () => {
      const tracked = trackedSource();
      const outer = apply(tracked.source);

      await outer.next();
      await outer.return(undefined);

      expect(tracked.closed()).toBe(true);
    });
  }
});

describe('wrapStream', () => {
  test('propagates the source watched brand via delegates', () => {
    const scope = rootScope();
    const source = watched(fromArray([partial('a')]), scope.signal);
    const wrapped = wrapStream(source, { onNext: (result) => result });

    expect(isWatchedBy(scope, wrapped)).toBe(true);
  });

  test('skips items when onNext returns undefined and preserves return value', async () => {
    async function* numbers(): AsyncGenerator<number, string> {
      yield 1;
      yield 2;
      yield 3;
      yield 4;
      return 'done';
    }

    const wrapped = wrapStream<number, string, number, string>(numbers(), {
      onNext(result) {
        return result.value % 2 === 0 ? { done: false, value: result.value * 10 } : undefined;
      },
    });
    const yielded: number[] = [];
    let step = await wrapped.next();

    while (!step.done) {
      yielded.push(step.value);
      step = await wrapped.next();
    }

    expect(yielded).toEqual([20, 40]);
    expect(step.value).toBe('done');
  });

  test('beforePull returning a result closes the source and resolves with that result', async () => {
    const tracked = trackedSource();
    let pulls = 0;

    const wrapped = wrapStream<number, string, number, string | undefined>(tracked.source, {
      beforePull() {
        return pulls >= 2 ? { done: true, value: 'early-stop' } : undefined;
      },
      onNext(result) {
        pulls += 1;
        return result;
      },
    });

    expect(await wrapped.next()).toEqual({ done: false, value: 0 });
    expect(await wrapped.next()).toEqual({ done: false, value: 1 });
    expect(await wrapped.next()).toEqual({ done: true, value: 'early-stop' });
    expect(tracked.closed()).toBe(true);
  });

  test('beforePull throwing closes the source before rejecting', async () => {
    const tracked = trackedSource();
    let pulls = 0;

    const wrapped = wrapStream(tracked.source, {
      beforePull() {
        if (pulls >= 1) {
          throw new Error('aborted before pull');
        }

        return undefined;
      },
      onNext(result) {
        pulls += 1;
        return result;
      },
    });

    expect(await wrapped.next()).toEqual({ done: false, value: 0 });
    await expect(wrapped.next()).rejects.toThrow('aborted before pull');
    expect(tracked.closed()).toBe(true);
  });

  test('onNext throwing closes the source before rejecting', async () => {
    const tracked = trackedSource();

    const wrapped = wrapStream(tracked.source, {
      onNext() {
        throw new Error('bad item');
      },
    });

    await expect(wrapped.next()).rejects.toThrow('bad item');
    expect(tracked.closed()).toBe(true);
  });
});

function map<A, B, R>(fn: (event: A) => B): Operator<A, R, B, R> {
  return async function* (source) {
    let result = await source.next();

    while (!result.done) {
      yield fn(result.value);
      result = await source.next();
    }

    return result.value;
  };
}

describe('pipe', () => {
  test('pipe(source) returns source unchanged (identity)', async () => {
    const events = [partial('a'), partial('b')];
    const source = fromArray(events);

    const result = await collect(pipe(source));

    expect(result).toHaveLength(2);
  });

  test('pipe(source, op1) applies one transform', async () => {
    const events = [partial('a'), partial('b'), partial('c')];
    const isCompleted = function (event: RuntimeEvent) {
      return event.type === 'execution.completed';
    };

    // takeUntil with never-true should pass all through
    const result = await collect(pipe(fromArray(events), takeUntil(isCompleted)));

    expect(result).toHaveLength(3);
  });

  test('pipe(source, op1, op2) chains two transforms left-to-right', async () => {
    const events = [partial('a'), completed('done'), partial('c')];

    const identity = map(function (event: RuntimeEvent) { return event; });
    const stopAtComplete = takeUntil(function (event: RuntimeEvent) {
      return event.type === 'execution.completed';
    });

    const result = await collect(pipe(fromArray(events), identity, stopAtComplete));

    expect(result).toHaveLength(2);
    expect(result[0]!.type).toBe('execution.partial');
    expect(result[1]!.type).toBe('execution.completed');
  });

  test('pipe is lazy -- transforms do not eagerly consume source', async () => {
    let consumed = false;

    async function* tracked(): AsyncGenerator<RuntimeEvent, void> {
      consumed = true;
      yield partial('a');
    }

    const identity = function (source: AsyncGenerator<RuntimeEvent, void>) {
      return source;
    };

    const piped = pipe(tracked(), identity);

    // Not consumed yet -- pipe just wires transforms, doesn't iterate
    expect(consumed).toBe(false);

    // Now consume
    await collect(piped);
    expect(consumed).toBe(true);
  });

  test('pipe with map and takeUntil composes correctly (integration)', async () => {
    const events = [partial(1), partial(2), partial(3), partial(4)];

    let count = 0;
    const counter = map(function (_event: RuntimeEvent) {
      count += 1;
      return partial(count);
    });

    const stopAtThree = takeUntil(function (event: RuntimeEvent) {
      if (event.type === 'execution.partial') {
        return (event.value as number) >= 3;
      }

      return false;
    });

    const result = await collect(pipe(fromArray(events), counter, stopAtThree));

    expect(result).toHaveLength(3);
    expect((result[0] as RuntimeEvent & { type: 'execution.partial' }).value).toBe(1);
    expect((result[1] as RuntimeEvent & { type: 'execution.partial' }).value).toBe(2);
    expect((result[2] as RuntimeEvent & { type: 'execution.partial' }).value).toBe(3);
  });

  test('preserves the return value through a chain of transforms', async () => {
    const events = [partial('a'), partial('b')];
    const source = fromArrayReturning(events, 'the-return-value');

    const identity = map(function (event: RuntimeEvent) { return event; });
    const { events: yielded, returned } = await collectWithReturn(pipe(source, identity));

    expect(yielded).toHaveLength(2);
    expect(returned).toBe('the-return-value');
  });
});

describe('compose', () => {
  test('compose(f)(x) applies f', () => {
    const double = function (x: number) { return x * 2; };

    const result = compose(double)(3);

    expect(result).toBe(6);
  });

  test('compose(f, g)(x) applies f then g (left-to-right)', () => {
    const addOne = function (x: number) { return x + 1; };
    const double = function (x: number) { return x * 2; };

    // Left-to-right: addOne first, then double -> (3 + 1) * 2 = 8
    const result = compose(addOne, double)(3);

    expect(result).toBe(8);
  });

  test('compose(f, g, h)(x) applies f, then g, then h', () => {
    const addOne = function (x: number) { return x + 1; };
    const double = function (x: number) { return x * 2; };
    const square = function (x: number) { return x * x; };

    // Left-to-right: addOne -> double -> square -> (((3 + 1) * 2) ^ 2) = 64
    const result = compose(addOne, double, square)(3);

    expect(result).toBe(64);
  });

  test('compose with number transforms verifies ordering', () => {
    const log: string[] = [];

    const first = function (x: number) {
      log.push('first');

      return x + 10;
    };

    const second = function (x: number) {
      log.push('second');

      return x + 100;
    };

    const result = compose(first, second)(1);

    expect(result).toBe(111);
    expect(log).toEqual(['first', 'second']);
  });
});

describe('composeMiddleware', () => {
  type Fn = (x: number) => number;

  test('returns base unchanged when middleware is undefined or empty', () => {
    const base: Fn = (x) => x + 1;

    expect(composeMiddleware(undefined, base)(1)).toBe(2);
    expect(composeMiddleware([], base)(1)).toBe(2);
  });

  test('wraps an arbitrary-length runtime array of middleware around base, left-to-right (first is innermost)', () => {
    const log: string[] = [];
    const base: Fn = (x) => { log.push('base'); return x; };

    function tracking(label: string): (next: Fn) => Fn {
      return (next) => (x) => {
        log.push(`${label}:enter`);
        const result = next(x);
        log.push(`${label}:exit`);
        return result;
      };
    }

    const wrapped = composeMiddleware([tracking('inner'), tracking('outer')], base);
    wrapped(1);

    expect(log).toEqual(['outer:enter', 'inner:enter', 'base', 'inner:exit', 'outer:exit']);
  });
});

describe('tap', () => {
  test('runs fn for every event without changing them', async () => {
    const events = [partial('a'), partial('b'), completed('done')];
    const seen: RuntimeEvent[] = [];

    const result = await collect(tap<RuntimeEvent, void>((event) => seen.push(event))(fromArray(events)));

    expect(result).toEqual(events);
    expect(seen).toEqual(events);
  });

  test('preserves the source\'s return value', async () => {
    const events = [partial('a')];

    const { returned } = await collectWithReturn(tap<RuntimeEvent, string>(() => { })(fromArrayReturning(events, 'the-return-value')));

    expect(returned).toBe('the-return-value');
  });

  test('closes the source generator when driven to completion', async () => {
    let cleanedUp = false;

    async function* tracked(): AsyncGenerator<RuntimeEvent, void> {
      try {
        yield partial('a');
      }
      finally {
        cleanedUp = true;
      }
    }

    await collect(tap<RuntimeEvent, void>(() => { })(tracked()));

    expect(cleanedUp).toBe(true);
  });

  test('closes the source generator when this generator is itself returned early', async () => {
    let cleanedUp = false;

    async function* neverEnds(): AsyncGenerator<RuntimeEvent, void> {
      try {
        while (true) {
          yield partial('a');
        }
      }
      finally {
        cleanedUp = true;
      }
    }

    const tapped = tap<RuntimeEvent, void>(() => { })(neverEnds());
    await tapped.next();
    await tapped.return(undefined);

    expect(cleanedUp).toBe(true);
  });

  test('a thrown error from the source propagates and still closes it', async () => {
    let cleanedUp = false;

    async function* failing(): AsyncGenerator<RuntimeEvent, void> {
      try {
        yield partial('a');
        throw new Error('boom');
      }
      finally {
        cleanedUp = true;
      }
    }

    await expect(collect(tap<RuntimeEvent, void>(() => { })(failing()))).rejects.toThrow('boom');
    expect(cleanedUp).toBe(true);
  });
});

describe('takeUntil', () => {
  test('never-true predicate passes all events through', async () => {
    const events = [partial('a'), partial('b'), partial('c')];
    const neverTrue: (event: RuntimeEvent) => boolean = function () { return false; };

    const result = await collect(takeUntil(neverTrue)(fromArray(events)));

    expect(result).toHaveLength(3);
    expect(result[0]).toBe(events[0]);
    expect(result[1]).toBe(events[1]);
    expect(result[2]).toBe(events[2]);
  });

  test('yields the triggering event then stops (inclusive)', async () => {
    const events = [partial('a'), completed('done'), partial('c')];
    const isCompleted = function (event: RuntimeEvent) {
      return event.type === 'execution.completed';
    };

    const result = await collect(takeUntil(isCompleted)(fromArray(events)));

    expect(result).toHaveLength(2);
    expect(result[0]).toBe(events[0]);
    expect(result[1]).toBe(events[1]);
  });

  test('immediately-true predicate yields only first event', async () => {
    const events = [partial('a'), partial('b'), partial('c')];
    const alwaysTrue: (event: RuntimeEvent) => boolean = function () { return true; };

    const result = await collect(takeUntil(alwaysTrue)(fromArray(events)));

    expect(result).toHaveLength(1);
    expect(result[0]).toBe(events[0]);
  });

  test('empty source emits nothing', async () => {
    const alwaysTrue: (event: RuntimeEvent) => boolean = function () { return true; };

    const result = await collect(takeUntil(alwaysTrue)(fromArray([])));

    expect(result).toHaveLength(0);
  });

  test('properly cleans up source generator', async () => {
    let cleanedUp = false;

    async function* tracked(): AsyncGenerator<RuntimeEvent, void> {
      try {
        yield partial('a');
        yield completed('done');
        yield partial('c');
      }
      finally {
        cleanedUp = true;
      }
    }

    const isCompleted = function (event: RuntimeEvent) {
      return event.type === 'execution.completed';
    };

    await collect(takeUntil(isCompleted)(tracked()));

    expect(cleanedUp).toBe(true);
  });

  test('returns the source\'s own return value on natural completion', async () => {
    const events = [partial('a')];
    const alwaysFalse: (event: RuntimeEvent) => boolean = function () { return false; };

    const { returned } = await collectWithReturn(takeUntil(alwaysFalse)(fromArrayReturning(events, 'natural-return')));

    expect(returned).toBe('natural-return');
  });

  test('returns undefined when it stops the stream early -- there was no natural completion', async () => {
    const events = [partial('a'), completed('done'), partial('c')];
    const isCompleted = function (event: RuntimeEvent) {
      return event.type === 'execution.completed';
    };

    const { returned } = await collectWithReturn(takeUntil(isCompleted)(fromArrayReturning(events, 'never-reached')));

    expect(returned).toBeUndefined();
  });
});
