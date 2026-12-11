import { describe, test, expect } from 'bun:test';
import type { ExecutionContext, ProducerRef, RuntimeEvent } from '../../core/index.js';
import { CoreErrors, eventsFor } from '../../core/index.js';
import { lifecycle } from '../stream/lifecycle.js';
import { testClock } from './clock.fixtures.js';
import type { Exit } from './exit.js';
import { succeed } from './exit.js';
import { run } from './run.js';
import type { Scope } from './scope.js';
import { FINALIZER_BUDGET_MS, rootScope } from './scope.js';

const ACTION_TIMEOUT = CoreErrors.ACTION_TIMEOUT.code;

async function* fromArray<T>(items: T[]): AsyncGenerator<T, string> {
  for (const item of items) {
    yield item;
  }

  return 'natural-return';
}

async function valuesAndExit<T, R>(gen: AsyncGenerator<T, Exit<R>>): Promise<{ values: T[]; exit: Exit<R> }> {
  const values: T[] = [];
  let result = await gen.next();

  while (!result.done) {
    values.push(result.value);
    result = await gen.next();
  }

  return { values, exit: result.value };
}

describe('run', () => {
  test('yields values through and returns a succeeded Exit with the source return value', async () => {
    const scope = rootScope({ clock: testClock() });

    const { values, exit } = await valuesAndExit(run(scope, fromArray([1, 2, 3])));

    expect(values).toEqual([1, 2, 3]);
    expect(exit).toEqual({ ok: true, value: 'natural-return', suppressed: [] });
  });

  test('accepts a bare AsyncIterator and closes it on completion', async () => {
    let returned = false;
    const iterator: AsyncIterator<number, string> = {
      async next() {
        return { done: true, value: 'done-value' };
      },
      async return() {
        returned = true;
        return { done: true, value: 'returned' };
      },
    };

    const { exit } = await valuesAndExit(run(rootScope({ clock: testClock() }), iterator));

    expect(exit).toMatchObject({ ok: true, value: 'done-value' });
    expect(returned).toBe(true);
  });

  test('classifies a source throw into a failed Exit instead of throwing', async () => {
    async function* failing(): AsyncGenerator<number, string> {
      throw new Error('real failure');
    }

    const { exit } = await valuesAndExit(run(rootScope({ clock: testClock() }), failing()));

    expect(exit).toMatchObject({ ok: false, error: { code: 'UNHANDLED', kind: 'defect', message: 'real failure' } });
  });

  test('after an interrupt a cooperative source is drained: its remaining events are delivered and the exit stays interrupted', async () => {
    const clock = testClock();
    const scope = rootScope({ clock });
    const order: string[] = [];
    let release: (() => void) | undefined;
    async function* cooperative(): AsyncGenerator<string, string> {
      yield 'first';
      await new Promise<void>((resolve) => { release = resolve; });
      order.push('woke');
      yield 'winding-down';
      yield 'terminal';
      return 'late-return';
    }

    scope.signal.addEventListener('abort', () => { order.push('signal'); release?.(); });
    const drive = run(scope, cooperative());
    expect((await drive.next()).value).toBe('first');

    const pendingNext = drive.next();
    scope.interrupt(ACTION_TIMEOUT);

    expect((await pendingNext).value).toBe('winding-down');
    expect((await drive.next()).value).toBe('terminal');
    const done = await drive.next();

    expect(done.done).toBe(true);
    expect(done.value).toMatchObject({ ok: false, error: { code: ACTION_TIMEOUT, kind: 'interrupted', suppressed: [] } });
    expect(order).toEqual(['signal', 'woke']);
    expect(clock.pending()).toBe(0);
  });

  test('a source that yields once after the interrupt and then parks is abandoned at exactly the budget', async () => {
    const clock = testClock();
    const scope = rootScope({ clock, finalizerBudgetMs: 1_000 });
    let release: (() => void) | undefined;
    async function* halfCooperative(): AsyncGenerator<string, string> {
      yield 'first';
      await new Promise<void>((resolve) => { release = resolve; });
      yield 'winding-down';
      await new Promise<void>(() => { });
      return 'never';
    }

    scope.signal.addEventListener('abort', () => release?.());
    const drive = run(scope, halfCooperative());
    await drive.next();

    const pendingNext = drive.next();
    scope.interrupt(ACTION_TIMEOUT);
    expect((await pendingNext).value).toBe('winding-down');

    let settled: IteratorResult<string, Exit<string>> | undefined;
    const last = drive.next().then((result) => { settled = result; return result; });
    await clock.advance(999);
    expect(settled).toBeUndefined();
    await clock.advance(1);

    const result = await last;
    expect(result.done).toBe(true);
    expect(result.value).toMatchObject({
      ok: false,
      error: { code: ACTION_TIMEOUT, kind: 'interrupted', suppressed: [{ code: 'UNHANDLED', details: { abandoned: 'source', budgetMs: 1_000 } }] },
    });
  });

  test('a source parked in next() is abandoned at exactly the finalizer budget after an interrupt', async () => {
    const clock = testClock();
    const scope = rootScope({ clock, finalizerBudgetMs: 1_000 });
    let returnRequested = false;
    const iterator: AsyncIterator<number, string> = {
      next() {
        return new Promise<IteratorResult<number, string>>(() => { });
      },
      return() {
        returnRequested = true;
        return new Promise<IteratorResult<number, string>>(() => { });
      },
    };
    const drive = run(scope, iterator);
    let settled: IteratorResult<number, Exit<string>> | undefined;
    const pendingNext = drive.next().then((result) => { settled = result; return result; });

    scope.interrupt(ACTION_TIMEOUT);
    await clock.advance(999);
    expect(settled).toBeUndefined();

    await clock.advance(1);
    const result = await pendingNext;

    expect(result.done).toBe(true);
    expect(returnRequested).toBe(false);
    const exit = result.value as Exit<string>;
    expect(exit).toMatchObject({
      ok: false,
      error: {
        code: ACTION_TIMEOUT,
        kind: 'interrupted',
        suppressed: [{ code: 'UNHANDLED', details: { abandoned: 'source', budgetMs: 1_000 } }],
      },
    });
  });

  test('never starts a source on an already interrupted scope', async () => {
    const scope = rootScope({ clock: testClock() });
    scope.interrupt(ACTION_TIMEOUT);
    let nextCalled = false;
    const iterator: AsyncIterator<number, string> = {
      async next() {
        nextCalled = true;
        return { done: true, value: 'x' };
      },
    };

    const { values, exit } = await valuesAndExit(run(scope, iterator));

    expect(nextCalled).toBe(false);
    expect(values).toEqual([]);
    expect(exit).toMatchObject({ ok: false, error: { code: ACTION_TIMEOUT, kind: 'interrupted' } });
  });

  test('a late rejection of the abandoned next() is not an unhandled rejection', async () => {
    const clock = testClock();
    const scope = rootScope({ clock });
    let rejectPending: ((error: Error) => void) | undefined;
    const iterator: AsyncIterator<number, string> = {
      next() {
        return new Promise<IteratorResult<number, string>>((_resolve, reject) => { rejectPending = reject; });
      },
      async return() {
        return { done: true, value: 'returned' };
      },
    };
    const drive = run(scope, iterator);
    const pendingNext = drive.next();

    scope.interrupt(ACTION_TIMEOUT);
    await clock.advance(FINALIZER_BUDGET_MS);
    expect((await pendingNext).done).toBe(true);

    rejectPending!(new Error('late rejection'));
    await new Promise((resolve) => setTimeout(resolve, 5));
  });

  test('the consumer\'s own early return interrupts the scope with CANCELLED and closes the source', async () => {
    const scope = rootScope({ clock: testClock() });
    let finallyRan = false;
    async function* neverEnds(): AsyncGenerator<number, string> {
      try {
        while (true) {
          yield 1;
        }
      }
      finally {
        finallyRan = true;
      }
    }

    const drive = run(scope, neverEnds());
    expect((await drive.next()).value).toBe(1);

    await drive.return(undefined as never);

    expect(finallyRan).toBe(true);
    expect(scope.signal.reason).toBe(CoreErrors.CANCELLED.code);
  });

  test('a natural completion leaves the scope signal untouched', async () => {
    const scope = rootScope({ clock: testClock() });

    await valuesAndExit(run(scope, fromArray(['a'])));

    expect(scope.signal.aborted).toBe(false);
  });

  test('a source that keeps producing after the interrupt is cut at the hard stop and still closed', async () => {
    const clock = testClock();
    const scope = rootScope({ clock, finalizerBudgetMs: 100 });
    let cleaned = false;
    async function* chatty(): AsyncGenerator<number, string> {
      try {
        while (true) {
          await scope.clock.now();
          yield 1;
        }
      }
      finally {
        cleaned = true;
      }
    }

    const drive = run(scope, chatty());
    expect((await drive.next()).value).toBe(1);
    scope.interrupt(ACTION_TIMEOUT);

    const delivered: number[] = [];
    let result = await drive.next();

    while (!result.done) {
      delivered.push(result.value);
      await clock.advance(40);
      result = await drive.next();
    }

    expect(delivered.length).toBeGreaterThan(1);
    expect(cleaned).toBe(true);
    expect(result.value).toMatchObject({ ok: false, error: { code: ACTION_TIMEOUT, suppressed: [{ details: { abandoned: 'source', budgetMs: 100 } }] } });
  });

  test('a level whose scope still has open children re-arms its window instead of abandoning, until the hard stop', async () => {
    const clock = testClock();
    const parent = rootScope({ clock, finalizerBudgetMs: 100 });
    const child = parent.child();
    let closed = false;
    async function* withChild(): AsyncGenerator<string, string> {
      try {
        yield 'first';
        await new Promise<void>(() => { });
        return 'never';
      }
      finally {
        closed = true;
      }
    }

    const drive = run(parent, withChild());
    expect((await drive.next()).value).toBe('first');

    const pendingNext = drive.next();
    parent.interrupt(ACTION_TIMEOUT);

    let settled = false;
    void pendingNext.then(() => { settled = true; });
    await clock.advance(100);
    expect(settled).toBe(false);
    await clock.advance(100);
    expect(settled).toBe(false);
    await child.close(succeed(undefined));
    await clock.advance(100);

    const result = await pendingNext;
    expect(settled).toBe(true);
    expect(result.done).toBe(true);
    expect(result.value).toMatchObject({ ok: false, error: { code: ACTION_TIMEOUT, suppressed: [{ details: { abandoned: 'source' } }] } });
    expect(closed).toBe(false);
  });
});

describe('run over a watched source', () => {
  const ref: ProducerRef = { id: 'action:p', kind: 'action', name: 'p' };

  // Parked for good and deaf to its signal: only a waiter's drain window ever cuts it.
  async function* hostile(): AsyncGenerator<RuntimeEvent, string> {
    await new Promise<void>(() => { });
    return 'never';
  }

  function settledFlag<T>(pending: Promise<T>): { readonly settled: () => boolean } {
    let settled = false;
    void pending.then(() => { settled = true; });
    return { settled: () => settled };
  }

  test('an outer interrupt during a pending trusted pull settles at the budget, interrupted, with the inner terminal delivered', async () => {
    const clock = testClock();
    const outer = rootScope({ clock, finalizerBudgetMs: 1_000 });
    const drive = run(outer, lifecycle(ref, { executionId: 'exe', signal: outer.signal }, hostile));
    expect((await drive.next()).value).toMatchObject({ type: 'execution.started' });

    const rest = valuesAndExit(drive);
    const flag = settledFlag(rest);
    await clock.advance(0);
    outer.interrupt(ACTION_TIMEOUT);
    await clock.advance(999);
    expect(flag.settled()).toBe(false);

    await clock.advance(1);
    const { values, exit } = await rest;

    expect(values).toMatchObject([{
      type: 'execution.failed',
      executionId: 'exe',
      error: { code: ACTION_TIMEOUT, kind: 'interrupted', suppressed: [{ code: 'UNHANDLED', details: { abandoned: 'source', budgetMs: 1_000 } }] },
    }]);
    expect(exit).toMatchObject({ ok: false, error: { code: ACTION_TIMEOUT, kind: 'interrupted' } });
  });

  test('a trusted pull that settles done after the interrupt, the inner still closing its scope, ends the run interrupted', async () => {
    const clock = testClock();
    const outer = rootScope({ clock });
    async function* closesSlowly(ctx: ExecutionContext, scope: Scope): AsyncGenerator<RuntimeEvent, string> {
      scope.defer(() => new Promise<void>((resolve) => { clock.schedule(resolve, 500); }));
      yield eventsFor(ctx.executionId, ref).completed('done');
      return 'done';
    }
    const drive = run(outer, lifecycle(ref, { executionId: 'exe', signal: outer.signal }, closesSlowly));
    expect((await drive.next()).value).toMatchObject({ type: 'execution.started' });
    expect((await drive.next()).value).toMatchObject({ type: 'execution.completed' });

    const rest = valuesAndExit(drive);
    await clock.advance(0);
    outer.interrupt(ACTION_TIMEOUT);
    await clock.advance(500);
    const { values, exit } = await rest;

    expect(values).toEqual([]);
    expect(exit).toMatchObject({ ok: false, error: { code: ACTION_TIMEOUT, kind: 'interrupted' } });
  });

  test('a trusted pull that settles after an external abort ends the run interrupted with the abort\'s reason', async () => {
    const clock = testClock();
    const controller = new AbortController();
    const outer = rootScope({ clock, signal: controller.signal });
    async function* closesSlowly(ctx: ExecutionContext, scope: Scope): AsyncGenerator<RuntimeEvent, string> {
      scope.defer(() => new Promise<void>((resolve) => { clock.schedule(resolve, 500); }));
      yield eventsFor(ctx.executionId, ref).completed('done');
      return 'done';
    }
    const drive = run(outer, lifecycle(ref, { executionId: 'exe', signal: outer.signal }, closesSlowly));
    await drive.next();
    await drive.next();

    const rest = valuesAndExit(drive);
    await clock.advance(0);
    controller.abort('operator');
    await clock.advance(500);
    const { exit } = await rest;

    expect(exit).toMatchObject({ ok: false, error: { code: CoreErrors.CANCELLED.code, kind: 'interrupted', message: 'Execution cancelled: operator' } });
  });

  test('a source watched from a sibling scope is not trusted: an interrupt cuts it at one budget', async () => {
    const clock = testClock();
    const outer = rootScope({ clock, finalizerBudgetMs: 1_000 });
    const sibling = rootScope({ clock, finalizerBudgetMs: 1_000 });
    const drive = run(outer, lifecycle(ref, { executionId: 'exe', signal: sibling.signal }, hostile));
    await drive.next();

    const rest = valuesAndExit(drive);
    const flag = settledFlag(rest);
    await clock.advance(0);
    outer.interrupt(ACTION_TIMEOUT);
    await clock.advance(999);
    expect(flag.settled()).toBe(false);

    await clock.advance(1);
    expect(flag.settled()).toBe(true);
    const { values, exit } = await rest;

    expect(values).toEqual([]);
    expect(exit).toMatchObject({
      ok: false,
      error: { code: ACTION_TIMEOUT, kind: 'interrupted', suppressed: [{ code: 'UNHANDLED', details: { abandoned: 'source', budgetMs: 1_000 } }] },
    });
    expect(sibling.signal.aborted).toBe(false);
  });

  test('three nested lifecycles over a hostile leaf are cut at one budget, the abandonment on the leaf\'s terminal', async () => {
    const clock = testClock();
    const outer = rootScope({ clock, finalizerBudgetMs: 1_000 });
    function nested(executionId: string, inner: (ctx: ExecutionContext) => AsyncGenerator<RuntimeEvent, unknown>) {
      return function (ctx: ExecutionContext): AsyncGenerator<RuntimeEvent, unknown> {
        return lifecycle(ref, { ...ctx, executionId }, inner);
      };
    }
    const drive = run(outer, nested('one', nested('two', nested('three', hostile)))({ executionId: 'root', signal: outer.signal }));

    for (let i = 0; i < 3; ++i) {
      expect((await drive.next()).value).toMatchObject({ type: 'execution.started' });
    }

    const rest = valuesAndExit(drive);
    const flag = settledFlag(rest);
    await clock.advance(0);
    outer.interrupt(ACTION_TIMEOUT);
    await clock.advance(999);
    expect(flag.settled()).toBe(false);

    await clock.advance(1);
    expect(flag.settled()).toBe(true);
    const { values, exit } = await rest;

    expect(values.map((event) => [event.type, event.executionId])).toEqual([
      ['execution.failed', 'three'],
      ['execution.failed', 'two'],
      ['execution.failed', 'one'],
    ]);
    expect(values[0]).toMatchObject({ error: { kind: 'interrupted', suppressed: [{ code: 'UNHANDLED', details: { abandoned: 'source', budgetMs: 1_000 } }] } });
    expect(exit).toMatchObject({ ok: false, error: { code: ACTION_TIMEOUT, kind: 'interrupted' } });
  });
});

describe('run(): synchronous iterator throws and wind-down timer disarm', () => {
  test('a synchronous throw from [Symbol.asyncIterator]() never throws from run() and settles as a failed Exit', async () => {
    const scope = rootScope({ clock: testClock() });
    const badSource: AsyncIterable<number> = {
      [Symbol.asyncIterator]() {
        throw new Error('open exploded');
      },
    };

    const drive = run(scope, badSource);
    const result = await drive.next();

    expect(result.done).toBe(true);
    expect(result.value).toMatchObject({ ok: false, error: { code: 'UNHANDLED', message: 'open exploded' } });
    await scope.close(succeed(undefined));
  });

  test('a synchronous throw from iterator.next() runs cleanup() and settles as a failed Exit', async () => {
    const scope = rootScope({ clock: testClock() });
    let returned = false;
    const badIter: AsyncIterator<number, void> = {
      next() {
        throw new Error('sync next exploded');
      },
      async return() {
        returned = true;
        return { done: true, value: undefined };
      },
    };

    const drive = run(scope, badIter);
    const result = await drive.next();

    expect(result.done).toBe(true);
    expect(result.value).toMatchObject({ ok: false, error: { code: 'UNHANDLED', message: 'sync next exploded' } });
    expect(returned).toBe(true);
    await scope.close(succeed(undefined));
  });

  test('yielding an event during wind-down disarms cancelExpiry while the consumer pauses between pulls', async () => {
    const clock = testClock();
    const scope = rootScope({ clock, finalizerBudgetMs: 100 });
    let releaseSecond!: () => void;

    async function* windDownSource(): AsyncGenerator<string, void> {
      try {
        await new Promise<void>((_, reject) => {
          scope.signal.addEventListener('abort', () => { reject(scope.signal.reason); }, { once: true });
        });
      }
      finally {
        yield 'wind-down-1';
        await new Promise<void>((resolve) => { releaseSecond = resolve; });
        yield 'wind-down-2';
      }
    }

    const drive = run(scope, windDownSource());
    const firstPull = drive.next();
    await clock.advance(0);
    scope.interrupt(ACTION_TIMEOUT);

    // Source yields wind-down-1 during draining.
    const first = await firstPull;
    expect(first).toEqual({ done: false, value: 'wind-down-1' });

    // While the consumer hasn't pulled again yet, cancelExpiry must be disarmed (not firing at t=100).
    // Advancing 150ms (> 100ms window, < 300ms hardStop) must still allow the next pull to receive wind-down-2.
    await clock.advance(150);
    const secondPull = drive.next();
    await clock.advance(50);
    releaseSecond();
    const second = await secondPull;
    expect(second).toEqual({ done: false, value: 'wind-down-2' });

    const done = await drive.next();
    expect(done.done).toBe(true);
    await scope.close(succeed(undefined));
  });
});
