import { describe, expect, test } from 'bun:test';
import type { CompactionAsk, CompactionOp, Decision, ExecutionContext, ModelAsk, RuntimeEvent, SpineEntry } from '../../core/index.js';
import { RokeError, CoreErrors } from '../../core/index.js';
import { testClock } from '../kernel/clock.fixtures.js';
import { rootScope } from '../kernel/scope.js';
import { collect } from './stream.fixtures.js';
import { asModel } from './as-model.js';
import { createSpine } from '../spine.js';
import { asProcess } from './as-process.js';
import type { Note } from './as-process.js';

const CALL: ModelAsk<undefined> = { state: undefined, executables: [], listedExecutables: [], data: [], iteration: 1 };
// A model that keeps no state of its own: what these tests exercise is the decide.
const STATELESS = { init: () => undefined, evolve: () => undefined };
const OPTIONS = { id: 'rules:test', name: 'test' };

function contextOf(signal?: AbortSignal): ExecutionContext {
  return { executionId: 'call-1', parentExecutionId: 'loop-1', signal };
}

describe('asModel', () => {
  test('stamps what the function yields as progress events of the call, and ends on the returned decision', async () => {
    const model = asModel({ ...STATELESS, decide: async function* () {
      yield { type: 'execution.progress', message: 'looking', details: { n: 1 } };
      yield { type: 'execution.progress', message: 'deciding' };

      return { kind: 'finish', text: 'done', detail: { ruleId: 'r1' } } satisfies Decision<{ ruleId: string }>;
    } }, OPTIONS);
    const events = await collect(model.decide(CALL, contextOf()));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.progress', 'execution.progress', 'execution.completed']);

    for (const event of events) {
      expect(event.executionId).toBe('call-1');
      expect(event.producer).toEqual({ id: 'rules:test', kind: 'model', name: 'test', parentExecutionId: 'loop-1' });
      expect(typeof event.timestamp).toBe('number');
    }

    expect(events[1]).toMatchObject({ message: 'looking', details: { n: 1 } });
    expect(events[3]).toMatchObject({ result: { kind: 'finish', text: 'done', detail: { ruleId: 'r1' } } });
  });

  test('a function that yields nothing is a model', async () => {
    const model = asModel({ ...STATELESS, decide: async function* () {
      return { kind: 'finish', structured: { ok: true } } satisfies Decision;
    } }, OPTIONS);
    const events = await collect(model.decide(CALL, contextOf()));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.completed']);
  });

  test('a thrown error and a rejected promise each end the call on one failed terminal', async () => {
    const thrown = asModel({ ...STATELESS, decide: async function* (): AsyncGenerator<never, Decision> {
      throw new RokeError('rule engine broke', { code: CoreErrors.MODEL_REQUEST_FAILED.code, kind: 'failure', retryable: false });
    } }, OPTIONS);
    const rejected = asModel({ ...STATELESS, decide: async function* (): AsyncGenerator<never, Decision> {
      await Promise.reject(new Error('nope'));

      return { kind: 'finish' };
    } }, OPTIONS);

    for (const model of [thrown, rejected]) {
      const events = await collect(model.decide(CALL, contextOf()));
      const terminals = events.filter((event) => event.type === 'execution.failed');

      expect(events.filter((event) => event.type === 'execution.started')).toHaveLength(1);
      expect(terminals).toHaveLength(1);
      expect(events.at(-1)).toBe(terminals[0]!);
    }

    const [failed] = (await collect(thrown.decide(CALL, contextOf()))).filter((event) => event.type === 'execution.failed');

    expect(failed).toMatchObject({ error: { code: CoreErrors.MODEL_REQUEST_FAILED.code, retryable: false } });
  });

  test('an abort between yields ends the call without running the function further', async () => {
    const controller = new AbortController();
    let steps = 0;
    const model = asModel({ ...STATELESS, decide: async function* (): AsyncGenerator<Note, Decision> {
      while (true) {
        steps += 1;
        yield { type: 'execution.progress', message: `step ${steps}` };
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
    } }, OPTIONS);
    const events: RuntimeEvent[] = [];

    for await (const event of model.decide(CALL, contextOf(controller.signal))) {
      events.push(event);

      if (event.type === 'execution.progress') {
        controller.abort();
      }
    }

    const stepsAtEnd = steps;
    await new Promise((resolve) => setTimeout(resolve, 30));

    expect(events.at(-1)).toMatchObject({ type: 'execution.failed', error: { kind: 'interrupted' } });
    expect(steps).toBe(stepsAtEnd);
    expect(steps).toBeLessThan(3);
  });

  test('an abort ends a call whose function is parked', async () => {
    const controller = new AbortController();
    const model = asModel({ ...STATELESS, decide: async function* (): AsyncGenerator<never, Decision> {
      await new Promise<void>(() => { });

      return { kind: 'finish' };
    } }, OPTIONS);

    setTimeout(() => controller.abort(), 10);
    const events = await collect(model.decide(CALL, contextOf(controller.signal)));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.failed']);
  });

  test('a part\'s compact is the model\'s, called on the parts; without one the model never compacts', async () => {
    const asked: CompactionAsk<undefined>[] = [];
    const op: CompactionOp = { drop: ['1'] };
    const parts = {
      ...STATELESS,
      decide: async function* (): AsyncGenerator<never, Decision> {
        return { kind: 'finish' };
      },
      dropping: op,
      compact(ask: CompactionAsk<undefined>) {
        asked.push(ask);

        return this.dropping;
      },
    };
    const ask: CompactionAsk<undefined> = { state: undefined, entries: [], pinned: new Set(), trigger: 'in-loop', tokenUsage: { inputTokens: 0, outputTokens: 0, totalTokens: 0, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 }, iteration: 1, request: { kind: 'request', input: null } };

    expect(await asModel(parts, OPTIONS).compact?.(ask, { emit: () => { } })).toBe(op);
    expect(asked).toEqual([ask]);
    expect(asModel({ ...STATELESS, decide: parts.decide }, OPTIONS).compact).toBeUndefined();
  });

  test('a part\'s index is the model\'s, called on the parts; without one the model indexes nothing', () => {
    const parts = {
      ...STATELESS,
      decide: async function* (): AsyncGenerator<never, Decision> {
        return { kind: 'finish' };
      },
      prefix: 'words:',
      index(entry: SpineEntry) {
        return `${this.prefix}${entry.id}`;
      },
    };
    const entry = createSpine().append({ kind: 'entry', entry: 'opening', input: 'go' });

    expect(asModel(parts, OPTIONS).index?.(entry)).toBe('words:1');
    expect(asModel({ ...STATELESS, decide: parts.decide }, OPTIONS).index).toBeUndefined();
  });
});

describe('asProcess', () => {
  test('stamps identity on partial and progress notes alike, and ends on one terminal carrying the body\'s value', async () => {
    const counter = asProcess<{ n: number }, { total: number }>(async function* (input) {
      yield { type: 'execution.partial', value: input.n };
      yield { type: 'execution.progress', message: 'adding' };

      return { total: input.n + 1 };
    }, { id: 'counter', kind: 'action', name: 'counter' });
    const events = await collect(counter({ n: 1 }, contextOf()));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.partial', 'execution.progress', 'execution.completed']);
    expect(events.every((event) => event.producer.id === 'counter' && event.producer.kind === 'action' && event.executionId === 'call-1')).toBe(true);
    expect(events[3]).toMatchObject({ result: { total: 2 } });
  });
});

describe('asProcess: the notes a body may yield', () => {
  test('a body that casts a terminal into a note fails the call instead of speaking its own outcome', async () => {
    const forging = asProcess<unknown, string>(async function* () {
      yield { type: 'execution.completed', result: 'forged' } as unknown as Note;

      return 'real';
    }, { id: 'p', kind: 'action', name: 'p' });
    const events = await collect(forging(undefined, contextOf()));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.failed']);
  });
});

describe('asProcess: the one waiter over the body', () => {
  test('a body\'s RokeError ends the call with that error\'s code, retryability and details', async () => {
    const failing = asProcess<unknown, string>(async function* () {
      yield { type: 'execution.progress', message: 'working' };
      throw new RokeError('quota spent', { code: CoreErrors.MODEL_REQUEST_FAILED.code, kind: 'failure', retryable: true, details: { retryAfterMs: 50 } });
    }, { id: 'p', kind: 'action', name: 'p' });
    const events = await collect(failing(undefined, contextOf()));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.progress', 'execution.failed']);
    expect(events[2]).toMatchObject({ error: { code: CoreErrors.MODEL_REQUEST_FAILED.code, kind: 'failure', retryable: true, details: { retryAfterMs: 50 } } });
  });

  test('a body that ignores its signal is abandoned at one finalizer budget, and the abandonment is on the terminal', async () => {
    const clock = testClock();
    const caller = rootScope({ clock });
    const parked = asProcess<unknown, string>(async function* () {
      await new Promise<void>(() => { });

      return 'never';
    }, { id: 'p', kind: 'action', name: 'p' });
    let settled = false;
    const pending = collect(parked(undefined, contextOf(caller.signal))).then((events) => {
      settled = true;
      return events;
    });

    await clock.advance(0);
    caller.interrupt(CoreErrors.CANCELLED.code);
    await clock.advance(999);
    expect(settled).toBe(false);

    await clock.advance(1);
    const events = await pending;

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.failed']);
    expect(events[1]).toMatchObject({
      error: {
        code: CoreErrors.CANCELLED.code,
        kind: 'interrupted',
        suppressed: [{ code: CoreErrors.UNHANDLED.code, details: { abandoned: 'source', budgetMs: 1_000 } }],
      },
    });
  });
});
