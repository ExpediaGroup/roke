import { describe, test, expect } from 'bun:test';
import { CoreErrors, isRokeError } from '../../core/index.js';
import { testClock } from './clock.fixtures.js';
import { fail, interrupted, succeed } from './exit.js';
import { MAX_TIMEOUT_MS, bounded, encloses, rootScope } from './scope.js';

const ACTION_TIMEOUT = CoreErrors.ACTION_TIMEOUT.code;
const DEADLINE_EXCEEDED = CoreErrors.DEADLINE_EXCEEDED.code;

function never<T>(): Promise<T> {
  return new Promise<T>(() => { });
}

describe('Scope deadlines', () => {
  test('a child inherits the earlier of the parent deadline and its own', () => {
    const clock = testClock(1_000);
    const parent = rootScope({ clock, timeoutMs: 100, reason: DEADLINE_EXCEEDED });
    const later = parent.child({ timeoutMs: 500, reason: ACTION_TIMEOUT });
    const sooner = parent.child({ timeoutMs: 40, reason: ACTION_TIMEOUT });
    const unbounded = parent.child();

    expect(parent.deadline).toBe(1_100);
    expect(later.deadline).toBe(1_100);
    expect(sooner.deadline).toBe(1_040);
    expect(unbounded.deadline).toBe(1_100);
    expect(rootScope({ clock }).remaining()).toBe(Infinity);
    expect(sooner.remaining()).toBe(40);
  });

  test('a child with a later deadline rides the parent timer and carries the parent reason', async () => {
    const clock = testClock();
    const parent = rootScope({ clock, timeoutMs: 100, reason: DEADLINE_EXCEEDED });
    const child = parent.child({ timeoutMs: 500, reason: ACTION_TIMEOUT });

    expect(clock.pending()).toBe(1);

    await clock.advance(100);

    expect(child.signal.aborted).toBe(true);
    expect(child.signal.reason).toBe(DEADLINE_EXCEEDED);
    expect(parent.signal.reason).toBe(DEADLINE_EXCEEDED);
  });

  test('a child with an earlier deadline fires its own reason without touching the parent', async () => {
    const clock = testClock();
    const parent = rootScope({ clock, timeoutMs: 100, reason: DEADLINE_EXCEEDED });
    const child = parent.child({ timeoutMs: 30, reason: ACTION_TIMEOUT });

    await clock.advance(29);
    expect(child.signal.aborted).toBe(false);

    await clock.advance(1);
    expect(child.signal.reason).toBe(ACTION_TIMEOUT);
    expect(parent.signal.aborted).toBe(false);
  });

  test('closing a scope cancels its deadline timer', async () => {
    const clock = testClock();
    const scope = rootScope({ clock, timeoutMs: 100, reason: DEADLINE_EXCEEDED });

    await scope.close(succeed('done'));

    expect(clock.pending()).toBe(0);
  });
});

describe('Scope interruption', () => {
  test('cascade order: own signal, then children, then pending awaits', async () => {
    const clock = testClock();
    const parent = rootScope({ clock });
    const child = parent.child();
    const order: string[] = [];

    parent.signal.addEventListener('abort', () => order.push('parent-signal'));
    child.signal.addEventListener('abort', () => order.push('child-signal'));
    const pending = parent.await(never()).catch(() => order.push('await-rejected'));

    parent.interrupt(ACTION_TIMEOUT);
    await pending;

    expect(order).toEqual(['parent-signal', 'child-signal', 'await-rejected']);
  });

  test('is idempotent: the first reason wins', () => {
    const scope = rootScope({ clock: testClock() });

    scope.interrupt(ACTION_TIMEOUT);
    scope.interrupt(DEADLINE_EXCEEDED);

    expect(scope.signal.reason).toBe(ACTION_TIMEOUT);
  });

  test('await() rejects with an interrupted RokeError carrying the reason as code', async () => {
    const scope = rootScope({ clock: testClock() });
    const pending = scope.await(never());

    scope.interrupt(ACTION_TIMEOUT);

    const error = await pending.catch((e: unknown) => e);
    expect(isRokeError(error)).toBe(true);
    expect(error).toMatchObject({ code: ACTION_TIMEOUT, kind: 'interrupted' });
  });

  test('await() on an already interrupted scope rejects without waiting on pending', async () => {
    const scope = rootScope({ clock: testClock() });
    scope.interrupt(ACTION_TIMEOUT);

    await expect(scope.await(never())).rejects.toMatchObject({ code: ACTION_TIMEOUT });
  });

  test('await() passes through settlement when nothing interrupts', async () => {
    const scope = rootScope({ clock: testClock() });

    expect(await scope.await(Promise.resolve(42))).toBe(42);
    await expect(scope.await(Promise.reject(new Error('own')))).rejects.toThrow('own');
  });

  test('a late rejection of an abandoned await is not an unhandled rejection', async () => {
    const scope = rootScope({ clock: testClock() });
    let rejectLate: ((error: Error) => void) | undefined;
    const pending = scope.await(new Promise<void>((_resolve, reject) => { rejectLate = reject; }));

    scope.interrupt(ACTION_TIMEOUT);
    await pending.catch(() => undefined);

    rejectLate!(new Error('late'));
    await new Promise((resolve) => setTimeout(resolve, 5));
  });

  test('a child born under an interrupted parent is interrupted with the parent reason', () => {
    const parent = rootScope({ clock: testClock() });
    parent.interrupt(ACTION_TIMEOUT);

    const child = parent.child();

    expect(child.signal.reason).toBe(ACTION_TIMEOUT);
  });

  test('a known code interrupts with its own phrase and keeps signal.reason the code', async () => {
    const scope = rootScope({ clock: testClock() });
    const pending = scope.await(never());

    scope.interrupt(ACTION_TIMEOUT);

    await expect(pending).rejects.toMatchObject({ code: ACTION_TIMEOUT, message: CoreErrors.ACTION_TIMEOUT.clientMessage });
    expect(scope.interruption).toEqual({ code: ACTION_TIMEOUT, message: CoreErrors.ACTION_TIMEOUT.clientMessage });
    expect(scope.signal.reason).toBe(ACTION_TIMEOUT);
  });

  test('a code outside the SDK set keeps its code', () => {
    const scope = rootScope({ clock: testClock() });

    scope.interrupt('APP_STOPPED');

    expect(scope.interruption?.code).toBe('APP_STOPPED');
    expect(scope.signal.reason).toBe('APP_STOPPED');
  });

  test('a classification is kept whole and its code becomes signal.reason', async () => {
    const scope = rootScope({ clock: testClock() });
    const reason = { code: CoreErrors.CANCELLED.code, message: 'stopped by the operator' };
    const pending = scope.await(never());

    scope.interrupt(reason);

    await expect(pending).rejects.toMatchObject({ code: CoreErrors.CANCELLED.code, message: 'stopped by the operator' });
    expect(scope.interruption).toEqual(reason);
    expect(scope.signal.reason).toBe(CoreErrors.CANCELLED.code);
  });

  test('a deadline interrupts with its reason and that code\'s phrase', async () => {
    const clock = testClock();
    const scope = rootScope({ clock, timeoutMs: 10, reason: DEADLINE_EXCEEDED });
    const pending = scope.await(never()).catch((e: unknown) => e);

    await clock.advance(10);

    expect(await pending).toMatchObject({ code: DEADLINE_EXCEEDED, kind: 'interrupted', message: CoreErrors.DEADLINE_EXCEEDED.clientMessage });
    expect(scope.signal.reason).toBe(DEADLINE_EXCEEDED);
  });
});

describe('encloses', () => {
  test('is true for the scope itself and for every open descendant, a child opened from a signal included', () => {
    const root = rootScope({ clock: testClock() });
    const child = root.child();
    const grandchild = rootScope({ signal: child.signal });

    expect(encloses(root, root.signal)).toBe(true);
    expect(encloses(root, child.signal)).toBe(true);
    expect(encloses(root, grandchild.signal)).toBe(true);
    expect(encloses(child, grandchild.signal)).toBe(true);
  });

  test('is false for an ancestor, a sibling, a foreign signal and no signal', () => {
    const root = rootScope({ clock: testClock() });
    const left = root.child();
    const right = root.child();

    expect(encloses(left, root.signal)).toBe(false);
    expect(encloses(left, right.signal)).toBe(false);
    expect(encloses(root, rootScope({ clock: testClock() }).signal)).toBe(false);
    expect(encloses(root, new AbortController().signal)).toBe(false);
    expect(encloses(root, undefined)).toBe(false);
  });

  test('is false once the scope or one between them has closed', async () => {
    const root = rootScope({ clock: testClock() });
    const child = root.child();
    const grandchild = child.child();
    const closing = child.close(succeed(undefined));

    expect(encloses(root, grandchild.signal)).toBe(false);

    await grandchild.close(succeed(undefined));
    await closing;
    expect(encloses(root, child.signal)).toBe(false);
  });
});

describe('Scope sleep', () => {
  test('resolves on the clock and wakes early on interrupt with the timer cancelled', async () => {
    const clock = testClock();
    const scope = rootScope({ clock });
    let slept = false;
    const sleeping = scope.sleep(50).then(() => { slept = true; });

    await clock.advance(49);
    expect(slept).toBe(false);
    await clock.advance(1);
    await sleeping;
    expect(slept).toBe(true);

    const woken = scope.sleep(100);
    scope.interrupt(ACTION_TIMEOUT);
    await expect(woken).rejects.toMatchObject({ code: ACTION_TIMEOUT });
    expect(clock.pending()).toBe(0);
  });
});

describe('Scope external signal', () => {
  test('an already-aborted signal births an interrupted scope with the classified code', () => {
    const controller = new AbortController();
    controller.abort(new Error('caller gave up'));

    const scope = rootScope({ clock: testClock(), signal: controller.signal });

    expect(scope.signal.aborted).toBe(true);
    expect(scope.signal.reason).toBe(CoreErrors.CANCELLED.code);
  });

  test('an abort after creation interrupts, and close removes the one listener', async () => {
    const controller = new AbortController();
    const originalAdd = controller.signal.addEventListener.bind(controller.signal);
    const originalRemove = controller.signal.removeEventListener.bind(controller.signal);
    let added = 0;
    let removed = 0;
    controller.signal.addEventListener = ((...args: Parameters<typeof originalAdd>) => {
      ++added;
      return originalAdd(...args);
    }) as typeof originalAdd;
    controller.signal.removeEventListener = ((...args: Parameters<typeof originalRemove>) => {
      ++removed;
      return originalRemove(...args);
    }) as typeof originalRemove;

    const first = rootScope({ clock: testClock(), signal: controller.signal });
    await first.await(Promise.resolve());
    await first.await(Promise.resolve());
    await first.close(succeed(undefined));

    const second = rootScope({ clock: testClock(), signal: controller.signal });
    controller.abort(DEADLINE_EXCEEDED);

    expect(second.signal.reason).toBe(DEADLINE_EXCEEDED);
    expect(added).toBe(2);
    expect(removed).toBe(1);
  });

  test('an external reason reaches pending awaits and every child, open or born after', async () => {
    const controller = new AbortController();
    const scope = rootScope({ clock: testClock(), signal: controller.signal });
    const open = scope.child();
    const pending = scope.await(never());
    const expected = { code: CoreErrors.CANCELLED.code, message: 'Execution cancelled: operator' };

    controller.abort('operator');

    await expect(pending).rejects.toMatchObject({ ...expected, kind: 'interrupted' });
    expect(scope.interruption).toEqual(expected);
    expect(open.interruption).toEqual(expected);
    expect(scope.child().interruption).toEqual(expected);
    expect(scope.signal.reason).toBe(CoreErrors.CANCELLED.code);
  });

  test('an already-aborted signal with a free-text reason births a scope carrying that reason', () => {
    const controller = new AbortController();
    controller.abort('operator');

    const scope = rootScope({ clock: testClock(), signal: controller.signal });

    expect(scope.interruption).toEqual({ code: CoreErrors.CANCELLED.code, message: 'Execution cancelled: operator' });
  });

  test('an external abort with a known code reads that code\'s phrase', () => {
    const controller = new AbortController();
    const scope = rootScope({ clock: testClock(), signal: controller.signal });

    controller.abort(ACTION_TIMEOUT);

    expect(scope.interruption).toEqual({ code: ACTION_TIMEOUT, message: CoreErrors.ACTION_TIMEOUT.clientMessage });
    expect(scope.signal.reason).toBe(ACTION_TIMEOUT);
  });
});

describe('Scope close', () => {
  test('runs finalizers LIFO, records a throwing one and keeps going', async () => {
    const clock = testClock();
    const scope = rootScope({ clock });
    const order: string[] = [];

    scope.defer(() => { order.push('first'); });
    scope.defer(async () => { order.push('second'); throw new Error('cleanup failed'); });
    scope.defer(() => { order.push('third'); });

    const exit = await scope.close(succeed('value'));

    expect(order).toEqual(['third', 'second', 'first']);
    expect(exit.ok).toBe(true);
    expect(exit.ok && exit.suppressed).toMatchObject([{ code: 'UNHANDLED', message: 'cleanup failed' }]);
  });

  test('a hung finalizer is abandoned at exactly the budget and recorded', async () => {
    const clock = testClock();
    const scope = rootScope({ clock, finalizerBudgetMs: 1_000 });
    let closed = false;

    scope.defer(never);
    const closing = scope.close(fail({ code: 'X', message: 'primary', kind: 'failure' })).then((exit) => { closed = true; return exit; });

    await clock.advance(999);
    expect(closed).toBe(false);

    await clock.advance(1);
    expect(closed).toBe(true);

    const exit = await closing;
    expect(exit.ok).toBe(false);
    expect(!exit.ok && exit.error).toMatchObject({
      code: 'X',
      suppressed: [{ code: 'UNHANDLED', details: { abandoned: 'finalizer', budgetMs: 1_000 } }],
    });
  });

  test('is idempotent: a second close returns the first exit and runs nothing again', async () => {
    const scope = rootScope({ clock: testClock() });
    let runs = 0;
    scope.defer(() => { ++runs; });

    const first = await scope.close(succeed('one'));
    const second = await scope.close(succeed('two'));

    expect(second).toBe(first);
    expect(runs).toBe(1);
  });

  test('interrupts open children with CANCELLED on an ok exit and with the cause on an interrupted exit', async () => {
    const clock = testClock();
    const okParent = rootScope({ clock });
    const okChild = okParent.child();
    const closingOk = okParent.close(succeed(undefined));
    await okChild.close(succeed(undefined));
    await closingOk;

    const failedParent = rootScope({ clock });
    const failedChild = failedParent.child();
    const closingFailed = failedParent.close(interrupted(DEADLINE_EXCEEDED, 'all'));
    await failedChild.close(succeed(undefined));
    await closingFailed;

    expect(okChild.signal.reason).toBe(CoreErrors.CANCELLED.code);
    expect(failedChild.signal.reason).toBe(DEADLINE_EXCEEDED);
  });

  test('waits for an open child to close, and abandons one that never does at the budget', async () => {
    const clock = testClock();
    const parent = rootScope({ clock, finalizerBudgetMs: 200 });
    const cooperative = parent.child();
    parent.child();
    let closed = false;

    const closing = parent.close(succeed(undefined)).then((exit) => { closed = true; return exit; });
    await cooperative.close(succeed(undefined));
    await clock.advance(199);
    expect(closed).toBe(false);

    await clock.advance(1);
    const exit = await closing;

    expect(closed).toBe(true);
    expect(exit.ok && exit.suppressed).toMatchObject([{ details: { abandoned: 'child', budgetMs: 200 } }]);
  });

  test('defer() and child() on a closed scope are precondition violations', async () => {
    const scope = rootScope({ clock: testClock() });
    await scope.close(succeed(undefined));

    expect(() => scope.defer(() => undefined)).toThrow('closed scope');
    expect(() => scope.child()).toThrow('closed scope');
  });
});

describe('rootScope on a scope signal', () => {
  test('is a child of the scope that owns the signal: inherits the deadline and cascades without a listener', () => {
    const clock = testClock(500);
    const parent = rootScope({ clock, timeoutMs: 100, reason: DEADLINE_EXCEEDED });
    let listeners = 0;
    const originalAdd = parent.signal.addEventListener.bind(parent.signal);
    parent.signal.addEventListener = ((...args: Parameters<typeof originalAdd>) => {
      ++listeners;
      return originalAdd(...args);
    }) as typeof originalAdd;

    const child = rootScope({ signal: parent.signal, timeoutMs: 1_000, reason: ACTION_TIMEOUT });

    expect(child.deadline).toBe(600);
    expect(child.clock).toBe(clock);
    expect(listeners).toBe(0);

    parent.interrupt(ACTION_TIMEOUT);
    expect(child.signal.reason).toBe(ACTION_TIMEOUT);
  });

  test('a closed scope\'s signal opens a fresh root instead of a child', async () => {
    const clock = testClock();
    const parent = rootScope({ clock, timeoutMs: 100, reason: DEADLINE_EXCEEDED });
    await parent.close(succeed(undefined));

    const scope = rootScope({ signal: parent.signal, clock });

    expect(scope.deadline).toBeUndefined();
    expect(scope.signal.aborted).toBe(false);
  });
});

describe('Scope.drained', () => {
  test('settles at once with no children', async () => {
    const scope = rootScope({ clock: testClock() });
    let settled = false;

    void scope.drained().then(() => { settled = true; });
    await Promise.resolve();

    expect(settled).toBe(true);
  });

  test('settles after the last child closes, and not before', async () => {
    const scope = rootScope({ clock: testClock() });
    const first = scope.child();
    const second = scope.child();
    let settled = false;

    void scope.drained().then(() => { settled = true; });
    await first.close(succeed(undefined));
    await Promise.resolve();

    expect(settled).toBe(false);

    await second.close(succeed(undefined));
    await Promise.resolve();

    expect(settled).toBe(true);
  });

  test('closed is false until close() is called, then true', async () => {
    const scope = rootScope({ clock: testClock() });

    expect(scope.closed).toBe(false);

    const closing = scope.close(succeed(undefined));

    expect(scope.closed).toBe(true);
    await closing;
  });
});

describe('Scope.child with a signal', () => {
  test('is the parent\'s child, inheriting its clock and deadline, and the parent\'s interrupt reaches it', () => {
    const clock = testClock(200);
    const parent = rootScope({ clock, timeoutMs: 100, reason: DEADLINE_EXCEEDED });
    const foreign = new AbortController();
    const scope = parent.child({ signal: foreign.signal });

    expect(parent.openChildren()).toBe(1);
    expect(scope.deadline).toBe(300);
    expect(scope.clock).toBe(clock);

    parent.interrupt(ACTION_TIMEOUT);

    expect(scope.signal.reason).toBe(ACTION_TIMEOUT);
  });

  test('the signal is a second cancellation edge: its abort interrupts the child and not the parent', () => {
    const parent = rootScope({ clock: testClock() });
    const foreign = new AbortController();
    const scope = parent.child({ signal: foreign.signal });

    foreign.abort();

    expect(scope.signal.aborted).toBe(true);
    expect(parent.signal.aborted).toBe(false);
  });

  test('an already-aborted signal births an interrupted child', () => {
    const parent = rootScope({ clock: testClock() });
    const scope = parent.child({ signal: AbortSignal.abort(ACTION_TIMEOUT) });

    expect(scope.signal.reason).toBe(ACTION_TIMEOUT);
    expect(parent.signal.aborted).toBe(false);
  });
});

describe('Scope.claimOrphans', () => {
  const owner = (executionId: string) => ({ executionId, producer: { id: `action:${executionId}`, kind: 'action' as const, name: executionId } });

  test('returns open executions innermost first, walking through owner-less scopes', () => {
    const root = rootScope({ clock: testClock(), owner: owner('root') });
    const guard = root.child();
    const tool = guard.child({ owner: owner('tool') });
    tool.child({ owner: owner('model') });
    guard.child();

    expect(root.claimOrphans().map((o) => o.executionId)).toEqual(['model', 'tool']);
  });

  test('each execution is claimed once across calls on any ancestor', () => {
    const root = rootScope({ clock: testClock() });
    const mid = root.child({ owner: owner('mid') });
    mid.child({ owner: owner('leaf') });

    expect(mid.claimOrphans().map((o) => o.executionId)).toEqual(['leaf']);
    // mid spoke for its orphans, which is mid speaking: no ancestor repeats either.
    expect(root.claimOrphans()).toEqual([]);
    expect(root.openChildren()).toBe(1);
  });

  test('a scope that has spoken is skipped, and so is the caller\'s own execution id', () => {
    const root = rootScope({ clock: testClock() });
    const spoke = root.child({ owner: owner('spoke') });
    const stacked = root.child({ owner: owner('root-id') });
    stacked.child({ owner: owner('leaf') });
    // Speaking for one's orphans (here: none) is speaking.
    expect(spoke.claimOrphans()).toEqual([]);

    expect(root.claimOrphans('root-id').map((o) => o.executionId)).toEqual(['leaf']);
    expect(root.claimOrphans().map((o) => o.executionId)).toEqual(['root-id']);
  });

  test('two stacked scopes running one execution are claimed as one orphan', () => {
    const root = rootScope({ clock: testClock() });
    const outer = root.child({ owner: owner('tool') });
    outer.child({ owner: owner('tool') });

    expect(root.claimOrphans().map((o) => o.executionId)).toEqual(['tool']);
    expect(root.claimOrphans()).toEqual([]);
  });

  test('a closed child is no longer an orphan', async () => {
    const root = rootScope({ clock: testClock() });
    const child = root.child({ owner: owner('child') });
    await child.close(succeed(undefined));

    expect(root.claimOrphans()).toEqual([]);
  });

  test('the owner survives recovery through rootScope({ signal })', () => {
    const root = rootScope({ clock: testClock() });
    const recovered = rootScope({ signal: root.signal, owner: owner('via-signal') });

    expect(root.claimOrphans().map((o) => o.executionId)).toEqual(['via-signal']);
    expect(recovered.openChildren()).toBe(0);
  });
});

describe('Scope deadlines: what a timeout may be', () => {
  test('Infinity is no deadline, and the signal stays live however far the clock runs', async () => {
    const clock = testClock();
    const scope = rootScope({ clock, timeoutMs: Infinity, reason: CoreErrors.DEADLINE_EXCEEDED.code });

    await clock.advance(2 ** 40);

    expect(scope.signal.aborted).toBe(false);
    expect(scope.remaining()).toBe(Infinity);
    await scope.close(succeed(undefined));
  });

  test('a timeout past what a timer can hold fires at that ceiling, not at once', async () => {
    const clock = testClock();
    const scope = rootScope({ clock, timeoutMs: 2 ** 40, reason: CoreErrors.DEADLINE_EXCEEDED.code });

    await clock.advance(MAX_TIMEOUT_MS - 1);
    expect(scope.signal.aborted).toBe(false);
    await clock.advance(1);
    expect(scope.signal.aborted).toBe(true);
    await scope.close(succeed(undefined));
  });

  test('NaN and a negative timeout are a caller bug and throw at open', () => {
    expect(() => rootScope({ timeoutMs: Number.NaN, reason: CoreErrors.DEADLINE_EXCEEDED.code })).toThrow(/timeoutMs/);
    expect(() => rootScope({ timeoutMs: -1, reason: CoreErrors.DEADLINE_EXCEEDED.code })).toThrow(/timeoutMs/);
  });
});

describe('bounded() synchronous fast path', () => {
  test('skips clock scheduling when work returns synchronously without a thenable', async () => {
    let scheduled = 0;
    const base = testClock();
    const countingClock = {
      now: () => base.now(),
      schedule(fn: () => void, ms: number): () => void {
        scheduled += 1;
        return base.schedule(fn, ms);
      },
    };

    const result = await bounded(() => 42, 100, countingClock, 'finalizer');

    expect(result).toBeUndefined();
    expect(scheduled).toBe(0);
  });

  test('captures synchronous throws as a RuntimeError without scheduling a timer', async () => {
    let scheduled = 0;
    const base = testClock();
    const countingClock = {
      now: () => base.now(),
      schedule(fn: () => void, ms: number): () => void {
        scheduled += 1;
        return base.schedule(fn, ms);
      },
    };

    const result = await bounded(() => {
      throw new Error('sync boom');
    }, 100, countingClock, 'finalizer');

    expect(result).toBeDefined();
    expect(result?.kind).toBe('defect');
    expect(result?.message).toContain('sync boom');
    expect(scheduled).toBe(0);
  });
});
