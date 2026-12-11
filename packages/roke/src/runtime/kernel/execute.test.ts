import { describe, test, expect } from 'bun:test';
import type { ProducerRef, RuntimeEvent } from '../../core/index.js';
import { CoreErrors, eventsFor } from '../../core/index.js';
import { collectWithReturn } from '../stream/stream.fixtures.js';
import { testClock } from './clock.fixtures.js';
import type { Exit } from './exit.js';
import { execute, exitOf } from './execute.js';
import type { Envelope } from './execute.js';
import type { Scope } from './scope.js';
import { FINALIZER_BUDGET_MS, rootScope } from './scope.js';

const producer: ProducerRef = { id: 'action:t', kind: 'action', name: 't' };
const kid: ProducerRef = { id: 'action:kid', kind: 'action', name: 'kid', parentExecutionId: 'exe' };

function progress(executionId: string, message: string): RuntimeEvent {
  return { type: 'execution.progress', executionId, timestamp: 0, producer, message };
}

function envelope(executionId = 'exe'): Envelope<unknown> & { synthesized: Exit<unknown>[] } {
  const synthesized: Exit<unknown>[] = [];
  const emit = eventsFor(executionId, producer);
  return {
    executionId,
    synthesized,
    terminal(exit) {
      synthesized.push(exit);
      return [exit.ok ? emit.completed(exit.value) : emit.failed(exit.error)];
    },
  };
}

describe('execute', () => {
  test('the body\'s own terminal ends the run, folds the exit and is never followed by a second terminal', async () => {
    const env = envelope();
    const { events, returned: exit } = await collectWithReturn(execute(rootScope({ clock: testClock() }), async function* () {
      yield progress('exe', 'working');
      yield { type: 'execution.completed', executionId: 'exe', timestamp: 0, producer, result: 42 };
      yield progress('exe', 'never pulled');
      return 'ignored';
    }, env));

    expect(events.map((e) => e.type)).toEqual(['execution.progress', 'execution.completed']);
    expect(exit).toMatchObject({ ok: true, value: 42 });
    expect(env.synthesized).toEqual([]);
  });

  test('a body that returns without a terminal gets one synthesized from its return value', async () => {
    const env = envelope();
    const { events, returned: exit } = await collectWithReturn(execute(rootScope({ clock: testClock() }), async function* () {
      yield progress('exe', 'working');
      return 'value';
    }, env));

    expect(events.map((e) => e.type)).toEqual(['execution.progress', 'execution.completed']);
    expect(exit).toMatchObject({ ok: true, value: 'value' });
  });

  test('a body that throws gets a failed terminal and never throws through', async () => {
    const env = envelope();
    const { events, returned: exit } = await collectWithReturn(execute(rootScope({ clock: testClock() }), async function* () {
      yield progress('exe', 'working');
      throw new Error('boom');
    }, env));

    expect(events.map((e) => e.type)).toEqual(['execution.progress', 'execution.failed']);
    expect(exit.ok).toBe(false);
    expect((events[1] as { error: { message: string } }).error.message).toBe('boom');
  });

  test('a body that throws before it is a generator gets a failed terminal and the scope still closes', async () => {
    const env = envelope();
    const scope = rootScope({ clock: testClock() });
    let finalized = false;
    scope.defer(() => { finalized = true; });

    const { events, returned: exit } = await collectWithReturn(execute(scope, () => {
      throw CoreErrors.MODEL_REQUEST_FAILED.create('refused before streaming');
    }, env));

    expect(events.map((e) => e.type)).toEqual(['execution.failed']);
    expect(exit).toMatchObject({ ok: false, error: { code: CoreErrors.MODEL_REQUEST_FAILED.code } });
    expect(finalized).toBe(true);
  });

  test('a body on a scope interrupted before the first pull is never called', async () => {
    const env = envelope();
    const scope = rootScope({ clock: testClock() });
    let called = false;
    scope.interrupt(CoreErrors.CANCELLED.code);

    async function* body(): AsyncGenerator<RuntimeEvent, void> {
      yield progress('exe', 'never');
    }

    const { events, returned: exit } = await collectWithReturn(execute(scope, () => {
      called = true;
      return body();
    }, env));

    expect(called).toBe(false);
    expect(events.map((e) => e.type)).toEqual(['execution.failed']);
    expect(exit).toMatchObject({ ok: false, error: { code: CoreErrors.CANCELLED.code, kind: 'interrupted' } });
  });

  test('a terminal for another execution id passes through and does not end the run', async () => {
    const env = envelope();
    const { events } = await collectWithReturn(execute(rootScope({ clock: testClock() }), async function* () {
      yield { type: 'execution.completed', executionId: 'other', timestamp: 0, producer, result: 1 };
      yield progress('exe', 'still running');
    }, env));

    expect(events.map((e) => `${e.type}:${e.executionId}`)).toEqual(['execution.completed:other', 'execution.progress:exe', 'execution.completed:exe']);
  });

  test('the scope deadline cuts a parked body and the synthesized terminal carries the deadline code', async () => {
    const clock = testClock();
    const env = envelope();
    let bodySignal: AbortSignal | undefined;
    const pending = collectWithReturn(execute(rootScope({ clock, timeoutMs: 10, reason: CoreErrors.ACTION_TIMEOUT.code }), async function* (scope: Scope) {
      bodySignal = scope.signal;
      yield progress('exe', 'working');
      await new Promise<void>(() => { });
    }, env));

    await clock.advance(10);
    await clock.advance(FINALIZER_BUDGET_MS * 3);
    const { events, returned: exit } = await pending;

    expect(bodySignal!.reason).toBe(CoreErrors.ACTION_TIMEOUT.code);
    expect(events.map((e) => e.type)).toEqual(['execution.progress', 'execution.failed']);
    expect(exit).toMatchObject({ ok: false, error: { kind: 'interrupted', code: CoreErrors.ACTION_TIMEOUT.code } });
    expect(exit.ok ? undefined : exit.error.suppressed).toMatchObject([{ details: { abandoned: 'source' } }]);
  });

  test('the consumer\'s early return interrupts the scope with CANCELLED and runs the body\'s finally', async () => {
    const clock = testClock();
    let cleaned = false;
    let bodySignal: AbortSignal | undefined;
    const gen = execute(rootScope({ clock }), async function* (scope: Scope) {
      bodySignal = scope.signal;
      try {
        yield progress('exe', 'one');
        yield progress('exe', 'two');
      }
      finally {
        cleaned = true;
      }
    }, envelope());

    await gen.next();
    await gen.return(undefined as never);

    expect(cleaned).toBe(true);
    expect(bodySignal!.reason).toBe(CoreErrors.CANCELLED.code);
  });

  test('a child that ignored its signal past the budget is repaired before the synthesized terminal', async () => {
    const clock = testClock();
    const env = envelope();
    const pending = collectWithReturn(execute(rootScope({ clock, timeoutMs: 10, reason: CoreErrors.ACTION_TIMEOUT.code }), async function* (scope: Scope) {
      scope.child({ owner: { executionId: 'kid', producer: kid } });
      yield progress('exe', 'working');
      await new Promise<void>(() => { });
    }, env));

    await clock.advance(10);
    await clock.advance(FINALIZER_BUDGET_MS * 4);
    const { events } = await pending;

    expect(events.map((e) => `${e.type}:${e.executionId}`)).toEqual(['execution.progress:exe', 'execution.failed:kid', 'execution.failed:exe']);
    expect((events[1] as { error: { kind: string; scope: string; code: string } }).error).toMatchObject({ kind: 'interrupted', scope: 'all', code: CoreErrors.ACTION_TIMEOUT.code });
  });

  test('a repair for a tool call carries the action id its owner names, and one for any other owner carries none', async () => {
    const clock = testClock();
    const pending = collectWithReturn(execute(rootScope({ clock, timeoutMs: 10, reason: CoreErrors.ACTION_TIMEOUT.code }), async function* (scope: Scope) {
      scope.child({ owner: { executionId: 'call', producer: kid, actionId: 'tu-1' } });
      scope.child({ owner: { executionId: 'kid', producer: kid } });
      yield progress('exe', 'working');
      await new Promise<void>(() => { });
    }, envelope()));

    await clock.advance(10);
    await clock.advance(FINALIZER_BUDGET_MS * 4);
    const { events } = await pending;
    const call = events.find((e) => e.executionId === 'call');
    const other = events.find((e) => e.executionId === 'kid');

    expect(call).toMatchObject({ type: 'execution.failed', actionId: 'tu-1' });
    expect(other).toMatchObject({ type: 'execution.failed' });
    expect(other).not.toHaveProperty('actionId');
  });

  test('two envelopes stacked on one execution id repair an orphan exactly once', async () => {
    const clock = testClock();
    const outer = rootScope({ clock, timeoutMs: 10, reason: CoreErrors.ACTION_TIMEOUT.code });
    const pending = collectWithReturn(execute(outer, async function* (guard: Scope) {
      const inner = guard.child({ owner: { executionId: 'exe', producer } });
      return yield* execute(inner, async function* (scope: Scope) {
        scope.child({ owner: { executionId: 'kid', producer: kid } });
        try {
          yield progress('exe', 'working');
          await scope.await(new Promise<void>(() => { }));
        }
        catch {
          yield { type: 'execution.failed', executionId: 'exe', timestamp: 0, producer, error: { code: CoreErrors.ACTION_TIMEOUT.code, message: 'own', retryable: false, kind: 'interrupted', reason: CoreErrors.ACTION_TIMEOUT.code, scope: 'local' } };
        }
      }, envelope());
    }, envelope()));

    await clock.advance(10);
    await clock.advance(FINALIZER_BUDGET_MS * 4);
    const { events } = await pending;

    expect(events.map((e) => `${e.type}:${e.executionId}`)).toEqual(['execution.progress:exe', 'execution.failed:kid', 'execution.failed:exe']);
    expect((events[2] as { error: { message: string } }).error.message).toBe('own');
  });
});

describe('execute observation', () => {
  test('observe sees the body\'s events and not the repairs or the synthesized terminal', async () => {
    const clock = testClock();
    const observed: string[] = [];
    const env = { ...envelope(), observe(event: RuntimeEvent) { observed.push(`${event.type}:${event.executionId}`); return [progress('exe', `saw ${event.type}`)]; } };
    const pending = collectWithReturn(execute(rootScope({ clock, timeoutMs: 10, reason: CoreErrors.ACTION_TIMEOUT.code }), async function* (scope: Scope) {
      scope.child({ owner: { executionId: 'kid', producer: kid } });
      yield progress('exe', 'working');
      await new Promise<void>(() => { });
    }, env));

    await clock.advance(10);
    await clock.advance(FINALIZER_BUDGET_MS * 4);
    const { events } = await pending;

    expect(observed).toEqual(['execution.progress:exe']);
    expect(events.map((e) => `${e.type}:${e.executionId}`)).toEqual(['execution.progress:exe', 'execution.progress:exe', 'execution.failed:kid', 'execution.failed:exe']);
  });

  test('observe sees the body\'s own terminal and its reaction follows it', async () => {
    const observed: string[] = [];
    const env = { ...envelope(), observe(event: RuntimeEvent) { observed.push(event.type); return event.type === 'execution.completed' ? [progress('exe', 'reacted')] : []; } };
    const { events } = await collectWithReturn(execute(rootScope({ clock: testClock() }), async function* () {
      yield { type: 'execution.completed', executionId: 'exe', timestamp: 0, producer, result: 1 };
    }, env));

    expect(observed).toEqual(['execution.completed']);
    expect(events.map((e) => e.type)).toEqual(['execution.completed', 'execution.progress']);
  });

  test('an ancestor repairing while a child\'s own terminal is on the wire does not speak for it again', async () => {
    const clock = testClock();
    const outer = rootScope({ clock });
    let childClosing = false;
    const events: RuntimeEvent[] = [];
    const gen = execute(outer, async function* (guard: Scope) {
      const child = guard.child({ owner: { executionId: 'kid', producer: kid } });
      yield* execute(child, async function* (scope: Scope) {
        scope.defer(async () => { childClosing = true; await new Promise<void>(() => { }); });
        yield { type: 'execution.completed', executionId: 'kid', timestamp: 0, producer: kid, result: 1 };
      }, { executionId: 'kid', terminal: () => [] });
    }, envelope());

    events.push((await gen.next()).value as RuntimeEvent);
    // The child's terminal is out; its scope is still open while a hung finalizer holds the close.
    const next = gen.next();
    await clock.advance(1);
    expect(childClosing).toBe(true);
    const repaired = [...outer.claimOrphans('exe')];
    await clock.advance(FINALIZER_BUDGET_MS);
    const last = await next;
    if (!last.done) { events.push(last.value); }

    expect(repaired).toEqual([]);
    expect(events.filter((e) => e.executionId === 'kid')).toHaveLength(1);
  });
});

describe('exitOf', () => {
  test('folds each terminal kind', () => {
    expect(exitOf({ type: 'execution.completed', executionId: 'e', timestamp: 0, producer, result: 'r' })).toMatchObject({ ok: true, value: 'r' });
    expect(exitOf({ type: 'execution.failed', executionId: 'e', timestamp: 0, producer, error: { code: CoreErrors.UNHANDLED.code, message: 'm', retryable: false, kind: 'failure' } })).toMatchObject({ ok: false, error: { code: CoreErrors.UNHANDLED.code } });
    expect(exitOf({ type: 'control.suspended', executionId: 'e', timestamp: 0, producer, reason: 'r', details: { mode: 'immediate', calls: [{ actionId: 'tu', actionName: 't', actionInput: {} }] } })).toMatchObject({ ok: false, error: { kind: 'interrupted', code: CoreErrors.SUSPENDED.code } });
  });
});

describe('execute: the child identity boundary', () => {
  const parent = 'loop';
  const owner = { executionId: 'exe', producer: { id: 'model:m', kind: 'model', name: 'm', parentExecutionId: parent } } as const;
  const identity = { owner, forbidden: new Set([parent, 'grandparent']) };

  function identified(): Envelope<unknown> {
    return { ...envelope(), identity };
  }

  function claim(executionId: string, kind: string, parentExecutionId?: string): RuntimeEvent {
    return { type: 'execution.progress', executionId, timestamp: 0, producer: { id: 'x', kind, name: 'x', parentExecutionId }, message: 'm' };
  }

  test('an event the body claims as a forbidden id ends the body with a failed terminal for this execution, and is never yielded', async () => {
    const { events, returned: exit } = await collectWithReturn(execute(rootScope({ clock: testClock() }), async function* () {
      yield claim('exe', 'model', parent);
      yield { type: 'execution.completed', executionId: parent, timestamp: 0, producer, result: 'forged' };
      yield claim('exe', 'model', parent);
    }, identified()));

    expect(events.map((e) => [e.type, e.executionId])).toEqual([['execution.progress', 'exe'], ['execution.failed', 'exe']]);
    expect(exit).toMatchObject({ ok: false, error: { details: { reason: 'foreign-execution', executionId: parent } } });
  });

  test('the body\'s own events carry the owner\'s kind and parent, whatever they say', async () => {
    const { events } = await collectWithReturn(execute(rootScope({ clock: testClock() }), async function* () {
      yield claim('exe', 'tool', 'elsewhere');
      yield { type: 'execution.completed', executionId: 'exe', timestamp: 0, producer: { id: 'x', kind: 'action', name: 'x' }, result: 1 };
    }, identified()));

    expect(events.map((e) => [e.producer.kind, e.producer.parentExecutionId])).toEqual([['model', parent], ['model', parent]]);
  });

  test('a forwarded event that names the owner\'s parent is moved under the owner; one that names another parent is left alone', async () => {
    const { events } = await collectWithReturn(execute(rootScope({ clock: testClock() }), async function* () {
      yield claim('nested', 'model', parent);
      yield claim('other', 'model', 'someone');
      yield { type: 'execution.completed', executionId: 'exe', timestamp: 0, producer: owner.producer, result: 1 };
    }, identified()));

    expect(events.map((e) => e.producer.parentExecutionId)).toEqual(['exe', 'someone', parent]);
  });

  test('events that are already right pass through as the same objects', async () => {
    const right = claim('exe', 'model', parent);
    const unrelated = claim('other', 'tool', 'someone');
    const { events } = await collectWithReturn(execute(rootScope({ clock: testClock() }), async function* () {
      yield right;
      yield unrelated;
      yield { type: 'execution.completed', executionId: 'exe', timestamp: 0, producer: owner.producer, result: 1 };
    }, identified()));

    expect(events[0]).toBe(right);
    expect(events[1]).toBe(unrelated);
  });

  test('an envelope with no identity leaves every event as it is', async () => {
    const forged = claim(parent, 'model');
    const { events } = await collectWithReturn(execute(rootScope({ clock: testClock() }), async function* () {
      yield forged;
      yield { type: 'execution.completed', executionId: 'exe', timestamp: 0, producer, result: 1 };
    }, envelope()));

    expect(events[0]).toBe(forged);
  });
});

describe('execute: stopAfter', () => {
  test('yields the matching event inclusively, closes the body and scope on the next pull, and skips observe for it', async () => {
    const clock = testClock();
    const scope = rootScope({ clock });
    let bodyClosed = false;
    let scopeClosed = false;
    const observed: string[] = [];
    scope.defer(() => { scopeClosed = true; });

    const env: Envelope<unknown> = {
      ...envelope(),
      observe(event) {
        observed.push(event.type);
        return [];
      },
      stopAfter(event) {
        return event.type === 'execution.progress' && event.message === 'stop-here';
      },
    };

    const { events } = await collectWithReturn(execute(scope, async function* () {
      try {
        yield progress('exe', 'before');
        yield progress('exe', 'stop-here');
        yield progress('exe', 'never-pulled');
      }
      finally {
        bodyClosed = true;
      }
    }, env));

    expect(events.map((e) => (e.type === 'execution.progress' ? e.message : e.type))).toEqual(['before', 'stop-here']);
    expect(observed).toEqual(['execution.progress']);
    expect(bodyClosed).toBe(true);
    expect(scopeClosed).toBe(true);
  });

  test('stops after a matching event emitted by observe and closes the body', async () => {
    const clock = testClock();
    let bodyClosed = false;

    const env: Envelope<unknown> = {
      ...envelope(),
      observe(event) {
        if (event.type === 'execution.progress' && event.message === 'trigger') {
          return [
            eventsFor('exe', producer).terminated('test-guard', { code: 'CUSTOM', message: 'stop', kind: 'failure' }),
            progress('exe', 'after-terminated'),
          ];
        }

        return [];
      },
      stopAfter(event) {
        return event.type === 'control.terminated';
      },
    };

    const { events } = await collectWithReturn(execute(rootScope({ clock }), async function* () {
      try {
        yield progress('exe', 'trigger');
        yield progress('exe', 'never-pulled');
      }
      finally {
        bodyClosed = true;
      }
    }, env));

    expect(events.map((e) => e.type)).toEqual(['execution.progress', 'control.terminated']);
    expect(bodyClosed).toBe(true);
  });

  test('closes the body and scope before propagating if stopAfter throws', async () => {
    const clock = testClock();
    const scope = rootScope({ clock });
    let bodyClosed = false;
    let scopeClosed = false;
    scope.defer(() => { scopeClosed = true; });

    const env: Envelope<unknown> = {
      ...envelope(),
      stopAfter() {
        throw new Error('stopAfter boom');
      },
    };

    const gen = execute(scope, async function* () {
      try {
        yield progress('exe', 'one');
      }
      finally {
        bodyClosed = true;
      }
    }, env);

    await expect(gen.next()).rejects.toThrow('stopAfter boom');
    expect(bodyClosed).toBe(true);
    expect(scopeClosed).toBe(true);
  });
});
