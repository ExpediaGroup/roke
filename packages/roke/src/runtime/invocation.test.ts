import { describe, test, expect } from 'bun:test';
import { CoreErrors } from '../core/index.js';
import type { Invocation, InvocationBounds } from './invocation.js';
import { withInvocationStream } from './invocation.js';
import type { Clock } from './kernel/clock.js';
import { testClock } from './kernel/clock.fixtures.js';
import { rootScope } from './kernel/scope.js';
import { collect } from './stream/stream.fixtures.js';

const DEADLINE = CoreErrors.DEADLINE_EXCEEDED.code;
const bounds: InvocationBounds = { deadlineMs: 60_000, reason: DEADLINE, boundaryMs: 5_000, finalizerBudgetMs: 1_000 };

function never<T>(): Promise<T> {
  return new Promise<T>(() => { });
}

// A body that settles on one value, run through the stream form as the kernel runs every invocation.
async function invoke<T>(signal: AbortSignal | undefined, invocationBounds: InvocationBounds, body: (inv: Invocation) => Promise<T>): Promise<T> {
  const results = await collect(withInvocationStream(signal, invocationBounds, async function* (inv) {
    yield await body(inv);
  }));

  return results[0]!;
}

// The invocation's scope opens under the signal's, so it runs on that scope's clock.
function signalOn(clock: Clock): AbortSignal {
  return rootScope({ clock }).signal;
}

function abortedOn(clock: Clock): AbortSignal {
  const root = rootScope({ clock });
  root.interrupt(CoreErrors.CANCELLED.code);
  return root.signal;
}

describe('an invocation', () => {
  test('a hung boundary under a pre-aborted signal is cut off at exactly boundaryMs with DEADLINE_EXCEEDED', async () => {
    const clock = testClock();
    let settled = false;
    const pending = invoke(abortedOn(clock), bounds, (inv) => inv.boundary('during session hydration', never<string>))
      .catch((error: unknown) => { settled = true; return error; });

    await clock.advance(4_999);
    expect(settled).toBe(false);
    await clock.advance(1);

    expect(await pending).toMatchObject({ code: DEADLINE, kind: 'interrupted' });
  });

  test('a fast boundary under a pre-aborted signal still settles and hands the aborted signal to the body', async () => {
    const clock = testClock();

    const seen = await invoke(abortedOn(clock), bounds, async (inv) => {
      const hydrated = await inv.boundary('during session hydration', async () => 'session');
      return { hydrated, aborted: inv.signal.aborted };
    });

    expect(seen).toEqual({ hydrated: 'session', aborted: true });
  });

  test('a boundary under a live signal is bounded by the deadline and names the boundary on a cancel', async () => {
    const clock = testClock();
    const caller = rootScope({ clock });
    const pending = invoke(caller.signal, bounds, (inv) => inv.boundary('during compaction', never<string>));

    caller.interrupt(CoreErrors.CANCELLED.code);

    const error = await pending.catch((e: unknown) => e);
    expect(error).toMatchObject({ code: CoreErrors.CANCELLED.code, kind: 'interrupted' });
    expect((error as Error).message).toContain('during compaction');
    expect((error as Error).message).not.toContain('before start');
  });

  test('the deadline interrupts a boundary with the pipeline deadline message', async () => {
    const clock = testClock();
    const pending = invoke(signalOn(clock), { ...bounds, deadlineMs: 30 }, (inv) => inv.boundary('during session hydration', never<string>))
      .catch((e: unknown) => e);

    await clock.advance(30);

    expect(await pending).toMatchObject({ code: DEADLINE, message: 'Pipeline deadline exceeded' });
  });

  test('a store error thrown inside a boundary propagates unchanged', async () => {
    class StoreTimeoutError extends Error {}
    const clock = testClock();

    await expect(invoke(signalOn(clock), bounds, (inv) => inv.boundary('during persistence', async () => { throw new StoreTimeoutError('dynamodb'); })))
      .rejects.toBeInstanceOf(StoreTimeoutError);
  });

  test('finalizers run LIFO after the body; a hung one is abandoned at exactly finalizerBudgetMs and rejects with the deadline code', async () => {
    const clock = testClock();
    const order: string[] = [];
    let settled = false;
    const pending = invoke(signalOn(clock), bounds, async (inv) => {
      inv.defer(() => { order.push('first'); });
      inv.defer(async () => { order.push('hung'); await never(); });
      return 'done';
    }).catch((e: unknown) => { settled = true; return e; });

    await clock.advance(999);
    expect(order).toEqual(['hung']);
    expect(settled).toBe(false);
    await clock.advance(1);

    expect(await pending).toMatchObject({ code: DEADLINE, kind: 'interrupted' });
    expect(order).toEqual(['hung', 'first']);
  });

  test('an abandoned finalizer outranks an earlier finalizer throw: the rejection is the deadline code', async () => {
    const clock = testClock();
    const pending = invoke(signalOn(clock), bounds, async (inv) => {
      inv.defer(async () => { await never(); });
      inv.defer(() => { throw new Error('save exploded'); });
      return 'done';
    }).catch((e: unknown) => e);

    await clock.advance(1_000);

    expect(await pending).toMatchObject({ code: DEADLINE, kind: 'interrupted' });
  });

  test('a finalizer failure alone is thrown as the raw error', async () => {
    const clock = testClock();
    const boom = new Error('save exploded');

    await expect(invoke(signalOn(clock), bounds, async (inv) => {
      inv.defer(() => { throw boom; });
      return 'done';
    })).rejects.toBe(boom);
  });

  test('the body\'s throw wins over a finalizer failure, which is attached as its cause', async () => {
    const clock = testClock();
    const primary = new Error('middleware boom');
    const secondary = new Error('save exploded');

    const caught = await invoke(signalOn(clock), bounds, async (inv) => {
      inv.defer(() => { throw secondary; });
      throw primary;
    }).catch((e: unknown) => e);

    expect(caught).toBe(primary);
    expect((caught as Error).cause).toBe(secondary);
  });
});

describe('a finalizer settled early', () => {
  test('runs once, now, and the deferred slot does nothing', async () => {
    const clock = testClock();
    let runs = 0;
    let failure: unknown = 'unset';

    await invoke(signalOn(clock), bounds, async (inv) => {
      const settle = inv.defer(() => { runs += 1; });
      failure = await settle();
      expect(runs).toBe(1);
      return 'done';
    });

    expect(failure).toBeUndefined();
    expect(runs).toBe(1);
  });

  test('a throw is returned to the caller and not rethrown at close', async () => {
    const clock = testClock();
    const boom = new Error('save exploded');
    let failure: unknown;

    await invoke(signalOn(clock), bounds, async (inv) => {
      const settle = inv.defer(() => { throw boom; });
      failure = await settle();
      return 'done';
    });

    expect(failure).toEqual({ error: boom });
  });

  test('a finalizer past its budget comes back as the deadline code, once, and is not run again at close', async () => {
    const clock = testClock();
    let runs = 0;
    let failure: unknown;
    const pending = invoke(signalOn(clock), bounds, async (inv) => {
      const settle = inv.defer(async () => { runs += 1; await never(); });
      failure = await settle();
      return 'done';
    });

    await clock.advance(1_000);
    await pending;

    expect(failure).toMatchObject({ error: { code: DEADLINE, kind: 'interrupted' } });
    expect(runs).toBe(1);
  });
});

describe('withInvocationStream', () => {
  test('yields the body, runs finalizers after it, and throws a lone finalizer failure', async () => {
    const clock = testClock();
    const order: string[] = [];
    const boom = new Error('save exploded');
    const stream = withInvocationStream(signalOn(clock), bounds, async function* (inv) {
      inv.defer(() => { order.push('finalized'); throw boom; });
      yield 'a';
      order.push('yielded');
    });

    await expect(collect(stream)).rejects.toBe(boom);
    expect(order).toEqual(['yielded', 'finalized']);
  });

  test('a body throw with a finalizer failure yields the mapped failure event first, then rethrows the body error with cause', async () => {
    const clock = testClock();
    const primary = new Error('middleware boom');
    const stream = withInvocationStream(signalOn(clock), bounds, async function* (inv) {
      inv.defer(() => { throw new Error('save exploded'); });
      yield 'a';
      throw primary;
    }, (failures) => `finalize failed: ${failures[0]!.message}`);
    const items: string[] = [];

    const caught = await (async () => {
      for await (const item of stream) {
        items.push(item);
      }
    })().catch((e: unknown) => e);

    expect(items).toEqual(['a', 'finalize failed: save exploded']);
    expect(caught).toBe(primary);
    expect((caught as Error).cause).toMatchObject({ message: 'save exploded' });
  });

  test('a consumer\'s early return still runs the finalizers', async () => {
    const clock = testClock();
    let finalized = false;
    const stream = withInvocationStream(signalOn(clock), bounds, async function* (inv) {
      inv.defer(() => { finalized = true; });
      yield 'a';
      yield 'b';
    });

    await stream.next();
    await stream.return(undefined);

    expect(finalized).toBe(true);
  });
});

describe('the invocation deadline bounds a body that ignores its signal (Axiom 4)', () => {
  test('a one-value body rejects at the deadline while it is still parked', async () => {
    const clock = testClock();
    let finalized = false;
    const pending = invoke(signalOn(clock), { ...bounds, deadlineMs: 30 }, (inv) => {
      inv.defer(() => { finalized = true; });
      return never<string>();
    }).catch((e: unknown) => e);

    await clock.advance(30);
    await clock.advance(bounds.finalizerBudgetMs!);

    expect(await pending).toMatchObject({ code: DEADLINE, kind: 'interrupted', message: 'Pipeline deadline exceeded' });
    expect(finalized).toBe(true);
  });

  test('withInvocationStream delivers what the body yielded, then throws at the deadline while it is parked', async () => {
    const clock = testClock();
    const items: string[] = [];
    const stream = withInvocationStream(signalOn(clock), { ...bounds, deadlineMs: 30 }, async function* () {
      yield 'a';
      await never<void>();
      yield 'never';
    });
    const pending = (async () => {
      for await (const item of stream) {
        items.push(item);
      }
    })().catch((e: unknown) => e);

    await clock.advance(30);
    await clock.advance(bounds.finalizerBudgetMs!);

    expect(await pending).toMatchObject({ code: DEADLINE, kind: 'interrupted' });
    expect(items).toEqual(['a']);
  });
});

describe('the invocation never waits past its bounds', () => {
  test('a body parked under a pre-aborted signal is cut off at boundaryMs', async () => {
    const clock = testClock();
    const pending = invoke(abortedOn(clock), bounds, () => never<string>()).catch((e: unknown) => e);

    await clock.advance(bounds.boundaryMs!);

    expect(await pending).toMatchObject({ code: DEADLINE, kind: 'interrupted' });
  });

  test('a consumer\'s early return is not held by a body whose return() never settles', async () => {
    const clock = testClock();
    let finalized = false;
    const stream = withInvocationStream(signalOn(clock), bounds, async function* (inv) {
      inv.defer(() => { finalized = true; });

      try {
        yield 'a';
        yield 'b';
      }
      finally {
        await never<void>();
      }
    });

    await stream.next();
    const closing = stream.return(undefined);
    await clock.advance(bounds.finalizerBudgetMs!);

    await closing;
    expect(finalized).toBe(true);
  });
});

describe('a source abandoned at the deadline', () => {
  test('has its return() requested without holding the timeout, and a failing finally is not an unhandled rejection', async () => {
    const clock = testClock();
    let release: () => void = () => { };
    let cleanedUp = false;
    const stream = withInvocationStream(signalOn(clock), { ...bounds, deadlineMs: 30 }, async function* () {
      try {
        yield 'a';
        await new Promise<void>((resolve) => { release = resolve; });
        yield 'never';
      }
      finally {
        cleanedUp = true;
        await Promise.reject(new Error('cleanup failed'));
      }
    });
    const pending = (async () => {
      for await (const _ of stream) { /* keep reading */ }
    })().catch((e: unknown) => e);

    await clock.advance(30);
    await clock.advance(bounds.finalizerBudgetMs!);

    expect(await pending).toMatchObject({ code: DEADLINE, kind: 'interrupted' });
    expect(cleanedUp).toBe(false);

    release();
    await new Promise<void>((resolve) => { setTimeout(resolve, 0); });

    expect(cleanedUp).toBe(true);
  });
});

describe('a body that keeps producing after the deadline is cut at the wind-down hard stop', () => {
  test('withInvocationStream throws within three finalizer budgets of the deadline however fast the body yields', async () => {
    const clock = testClock();
    const tight: InvocationBounds = { ...bounds, deadlineMs: 100, finalizerBudgetMs: 50 };
    let settled: unknown;
    const stream = withInvocationStream(signalOn(clock), tight, async function* () {
      for (let i = 0; ; ++i) {
        await new Promise<void>((resolve) => { clock.schedule(resolve, 10); });
        yield i;
      }
    });
    const pending = (async () => {
      for await (const _ of stream) { /* keep reading */ }
    })().then(() => { settled = 'returned'; }, (e: unknown) => { settled = e; });

    await clock.advance(100 + 50 * 3);
    await pending;

    expect(settled).toMatchObject({ code: DEADLINE, kind: 'interrupted' });
  });
});

describe('an invocation within a scope', () => {
  test('opens as the scope\'s child for the body and leaves it when the body settles', async () => {
    const clock = testClock();
    const within = rootScope({ clock });
    let inside = -1;

    await invoke(undefined, { ...bounds, within }, async () => {
      inside = within.openChildren();
    });

    expect(inside).toBe(1);
    expect(within.openChildren()).toBe(0);
  });
});

describe('withInvocationStream error teardown and defer cleanup', () => {
  test('handleError still closes the scope and never calls return() twice when custom iterator.return() throws synchronously', async () => {
    const clock = testClock();
    let returnCalls = 0;
    let finalizerRan = false;

    const stream = withInvocationStream(signalOn(clock), bounds, (inv) => {
      inv.defer(() => {
        finalizerRan = true;
      });

      return {
        [Symbol.asyncIterator]() {
          return {
            async next() {
              throw new Error('pull failed');
            },
            return() {
              returnCalls += 1;
              throw new Error('sync return exploded');
            },
          };
        },
      };
    });

    await expect(stream.next()).rejects.toThrow('pull failed');
    await stream.return(undefined);

    expect(finalizerRan).toBe(true);
    expect(returnCalls).toBe(1);
  });

  test('defer releases the finalizer closure immediately after early settle()', async () => {
    const clock = testClock();
    const within = rootScope({ clock });

    async function registerAndSettle(inv: Invocation): Promise<WeakRef<object>> {
      const captured = { payload: new Uint8Array(64) };
      const ref = new WeakRef(captured);
      const settle = inv.defer(() => {
        void captured.payload.byteLength;
      });
      await settle();
      return ref;
    }

    let ref!: WeakRef<object>;

    const stream = withInvocationStream(undefined, { ...bounds, within }, async function* (inv) {
      ref = await registerAndSettle(inv);
      await new Promise<void>((resolve) => { setTimeout(resolve, 0); });
      Bun.gc(true);
      yield ref.deref() === undefined;
    });

    const first = await stream.next();
    expect(first).toEqual({ done: false, value: true });
    await stream.return(undefined);
    await within.close({ ok: true, value: undefined, suppressed: [] });
  });
});
