import { describe, expect, spyOn, test } from 'bun:test';
import { z } from 'zod';
import { CoreErrors } from '../core/index.js';
import type { Executable, JsonObject, JsonValue, OnConfig, RecordStore, RuntimeEvent, SpineEntry, Steer, SteeringSource } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { chatContent, validateMessageStructure } from '../chat/index.js';
import type { Transcript } from '../chat/index.js';
import { createExecutable } from '../runtime/index.js';
import { openHarness } from '../harness/index.js';
import type { Harness } from '../harness/index.js';
import { memoryStore } from '../session/index.js';
import type { SessionLog } from '../session/index.js';
import type { CommitPolicy, FlushReason, OpenSession, RequestAdmission, SessionWriter } from '../session/index.js';
import { countingStore } from '../session/counting-store.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { bodiesOf, chatProcess, codeOf, drain, scriptedPlay, toolResultsIn } from './test-helpers.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';

// A steer is taken at the top of the loop body, before the next model call, and a batch that has
// not started when one is pending is skipped before its intent.

const OWN = 'own';

function call(toolUseId: string, name = 'probe'): ToolCall[] {
  return [{ name, toolUseId, input: {} }];
}

function steer(requestId: string, message = `steer ${requestId}`): RequestAdmission {
  return { requestId, input: { kind: 'input', input: message }, deliver: 'steer' };
}

/** A tool whose every run is counted, and which may do something while it runs. */
function probe(runs: { count: number }, during?: (run: number) => Promise<unknown>): Executable {
  return createExecutable({
    name: 'probe',
    kind: 'action',
    description: 'Counts its runs.',
    schema: z.object({}),
    async execute() {
      runs.count += 1;
      await during?.(runs.count);

      return 'probed';
    },
  });
}

/** Plays `turns` one per model call; `during[i]` runs inside the i-th call, before it decides. */
function playing(turns: Array<string | ToolCall[]>, seen: Message[][], during: Record<number, () => Promise<unknown>> = {}) {
  const play = scriptedPlay(turns, seen);
  let calls = 0;

  return chatProcess(async function* (params) {
    await during[calls++]?.();

    return yield* play(params);
  });
}

interface Run {
  readonly events: RuntimeEvent[];
  readonly outcome: string;
}

async function turnOn(harness: Harness, sessionId: string, options: { requestId?: string; steering?: SteeringSource } = {}): Promise<Run> {
  const turn = harness.turn({ input: 'go', sessionId, ownerId: 'u1', ...options });
  const events = await collect(turn.events);

  return { events, outcome: (await turn.result).outcome };
}

async function ownSession(harness: Harness): Promise<string> {
  const { session: { sessionId } } = await harness.log.create('agent', 'u1');
  await harness.log.admit(sessionId, { requestId: OWN, input: { kind: 'input', input: 'go' } });

  return sessionId;
}

function toolTerminals(events: readonly RuntimeEvent[]): RuntimeEvent[] {
  return events.filter((event) => event.producer.kind === 'action' && (event.type === 'execution.started' || event.type === 'execution.failed' || event.type === 'execution.completed'));
}

/** The steers a model was sent, by the words `steer()` gives them: a steer after a tool phase joins the results message. */
function steersIn(messages: readonly Message[]): string[] {
  return messages.flatMap((message) => message.content.flatMap((block) => (block.type === 'text' && block.text.startsWith('steer ') ? [block.text.slice('steer '.length)] : [])));
}

function steerEntriesIn(entries: readonly SpineEntry[]): string[] {
  return entries.flatMap((entry) => (entry.kind === 'opening' && entry.steer ? [String(entry.requestId)] : []));
}

function texts(message: Message | undefined): string[] {
  return (message?.content ?? []).flatMap((block) => (block.type === 'text' ? [block.text] : []));
}

async function recordKinds(store: RecordStore, sessionId: string): Promise<string[]> {
  return (await store.read(sessionId))!.rows.map((row) => row.kind);
}

describe('a steer at the boundary', () => {
  test('admitted during a model call, it joins the batch\'s results in the next user message the model sees, and is recorded as a steer opening with its id', async () => {
    const seen: Message[][] = [];
    const runs = { count: 0 };
    let sessionId = '';
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: playing([call('tu-1'), 'done'], seen, { 0: () => harness.log.admit(sessionId, steer('s1')) }),
      executables: [probe(runs)],
    });
    sessionId = await ownSession(harness);

    const { outcome } = await turnOn(harness, sessionId, { requestId: OWN });
    expect(outcome).toBe('success');
    expect(await recordKinds(harness.log.store, sessionId)).not.toContain('compaction');

    const second = seen[1]!;
    expect(second.map((message) => message.role)).toEqual(['user', 'assistant', 'user']);
    expect(second[2]!.content.map((block) => block.type)).toEqual(['tool_result', 'text']);
    expect(toolResultsIn([second[2]!]).map((block) => block.toolUseId)).toEqual(['tu-1']);
    expect(texts(second[2])).toEqual(['steer s1']);
    expect(steerEntriesIn((await harness.log.inspect(sessionId))!.entries)).toEqual(['s1']);
    expect(seen.map((messages) => validateMessageStructure(messages))).toEqual([[], []]);
  });

  test('admitted with an image, it opens a steer entry holding its blocks, and the next model call is sent them', async () => {
    const pictured = chatContent([
      { type: 'text', text: 'look at this instead' },
      { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'iVBORw0KGgo=' } },
    ]);
    const seen: Message[][] = [];
    let sessionId = '';
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: playing([call('tu-1'), 'done'], seen, { 0: () => harness.log.admit(sessionId, { requestId: 's1', input: { kind: 'input', input: pictured }, deliver: 'steer' }) }),
      executables: [probe({ count: 0 })],
    });
    sessionId = await ownSession(harness);

    expect((await turnOn(harness, sessionId, { requestId: OWN })).outcome).toBe('success');

    const steers = (await harness.log.inspect(sessionId))!.entries.filter((entry) => entry.kind === 'opening' && entry.steer);

    expect(steers.map((entry) => entry.input)).toEqual([pictured]);
    expect(seen[1]!.at(-1)!.content.slice(1)).toEqual<unknown>(pictured.blocks);
  });

  test('three steers pending at one boundary become three tagged messages in admission order, each settled by the carrying turn\'s commit', async () => {
    const seen: Message[][] = [];
    const runs = { count: 0 };
    let sessionId = '';
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: playing([call('tu-1'), 'done'], seen),
      executables: [probe(runs, async () => {
        for (const id of ['s1', 's2', 's3']) {
          await harness.log.admit(sessionId, steer(id));
        }
      })],
    });
    sessionId = await ownSession(harness);

    await turnOn(harness, sessionId, { requestId: OWN });
    const inbox = await harness.log.requests(sessionId);

    expect(steersIn(seen[1]!)).toEqual(['s1', 's2', 's3']);
    expect(inbox.pending).toEqual([]);
    expect(['s1', 's2', 's3', OWN].map((id) => [id, inbox.settled.get(id)?.result?.outcome])).toEqual([['s1', 'success'], ['s2', 'success'], ['s3', 'success'], [OWN, 'success']]);
  });

  test('under turn, the second steer\'s admission commits the first steer\'s staged message', async () => {
    const store = memoryStore();
    const seen: Message[][] = [];
    const runs = { count: 0 };
    let sessionId = '';
    let durableAtSecond: string[] = [];
    const harness: Harness = await openHarness({
      store,
      commit: { at: 'turn' },
      model: playing([call('tu-1'), 'done'], seen, {
        1: async () => {
          await harness.log.admit(sessionId, steer('s2'));
          durableAtSecond = steerEntriesIn((await harness.log.inspect(sessionId))!.entries);
        },
      }),
      executables: [probe(runs, () => harness.log.admit(sessionId, steer('s1')))],
    });
    sessionId = await ownSession(harness);

    await turnOn(harness, sessionId, { requestId: OWN });

    expect(durableAtSecond).toEqual(['s1']);
  });

  test('admitted while a batch runs, every call finishes and the steer lands at the next boundary', async () => {
    const seen: Message[][] = [];
    const runs = { count: 0 };
    let sessionId = '';
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: playing([[...call('tu-1'), ...call('tu-2')], 'done'], seen),
      executables: [probe(runs, (run) => (run === 1 ? harness.log.admit(sessionId, steer('s1')) : Promise.resolve()))],
    });
    sessionId = await ownSession(harness);

    const { events } = await turnOn(harness, sessionId, { requestId: OWN });

    expect(runs.count).toBe(2);
    expect(toolTerminals(events).map((event) => event.type).sort()).toEqual(['execution.completed', 'execution.completed', 'execution.started', 'execution.started']);
    expect(steersIn(seen[1]!)).toEqual(['s1']);
    expect(texts(seen[1]!.at(-1)).at(-1)).toBe('steer s1');
  });
});

describe('a batch skipped for a steer', () => {
  const GATE_HOOK = (fired: { count: number }): OnConfig => ({
    beforeActionExecution() {
      fired.count += 1;

      return { decision: 'allow' };
    },
  });

  test('runs nothing: each call is answered as not run, fails CANCELLED naming every steer in its details, and no intent is written', async () => {
    const store = memoryStore();
    const seen: Message[][] = [];
    const runs = { count: 0 };
    const hooks = { count: 0 };
    let sessionId = '';
    const harness: Harness = await openHarness({
      store,
      model: playing([[...call('tu-1'), ...call('tu-2')], 'done'], seen, {
        0: async () => {
          await harness.log.admit(sessionId, steer('s1'));
          await harness.log.admit(sessionId, steer('s2'));
        },
      }),
      executables: [probe(runs)],
      on: GATE_HOOK(hooks),
    });
    sessionId = await ownSession(harness);

    const { events, outcome } = await turnOn(harness, sessionId, { requestId: OWN });
    const terminals = toolTerminals(events);
    const failures = terminals.flatMap((event) => (event.type === 'execution.failed' ? [event.error] : []));

    expect(outcome).toBe('success');
    expect(runs.count).toBe(0);
    expect(hooks.count).toBe(0);
    expect(terminals.map((event) => event.type)).toEqual(['execution.started', 'execution.failed', 'execution.started', 'execution.failed']);
    expect(failures).toEqual([0, 1].map(() => ({
      code: CoreErrors.CANCELLED.code,
      kind: 'interrupted',
      message: 'Action \'probe\' was not run: the turn took a user message instead',
      reason: CoreErrors.CANCELLED.code,
      scope: 'all',
      details: { reason: 'steered', requestIds: ['s1', 's2'] },
    })));
    expect(toolResultsIn(seen[1]!).map((block) => [block.toolUseId, block.status])).toEqual([['tu-1', 'error'], ['tu-2', 'error']]);
    expect((await harness.log.inspect(sessionId))!.entries.filter((entry) => entry.kind === 'answer').map((entry) => (entry.output as JsonObject).details)).toEqual([0, 1].map(() => ({ reason: 'steered', requestIds: ['s1', 's2'] })));
    expect((await harness.log.inspect(sessionId))!.entries.filter((entry) => entry.kind === 'answer').map(codeOf)).toEqual([CoreErrors.CANCELLED.code, CoreErrors.CANCELLED.code]);
    expect(await recordKinds(store, sessionId)).not.toContain('action-intent');
    expect((await harness.log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'idle' });
    expect(await recordKinds(store, sessionId)).not.toContain('compaction');
  });

  test('after a steer is taken, a later batch in the same turn runs and the turn ends on the model\'s done', async () => {
    const seen: Message[][] = [];
    const runs = { count: 0 };
    let sessionId = '';
    const harness: Harness = await openHarness({
      store: memoryStore(),
      loopConfig: { budget: { maxIterations: 6, maxDurationMs: 60_000 } },
      model: playing([call('tu-1'), call('tu-2'), call('tu-3'), 'done'], seen),
      executables: [probe(runs, (run) => (run === 1 ? harness.log.admit(sessionId, steer('s1')) : Promise.resolve()))],
    });
    sessionId = await ownSession(harness);

    const { outcome } = await turnOn(harness, sessionId, { requestId: OWN });

    expect(outcome).toBe('success');
    expect(runs.count).toBe(3);
    expect(toolResultsIn(seen.at(-1)!).map((block) => block.status)).toEqual(['success', 'success', 'success']);
    expect(steersIn(seen.at(-1)!)).toEqual(['s1']);
  });

  test('a skipped batch keeps its ids: a next call that reuses one fails the turn with duplicate-action-id', async () => {
    const runs = { count: 0 };
    let sessionId = '';
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: playing([call('tu-1'), call('tu-1'), 'done'], [], { 0: () => harness.log.admit(sessionId, steer('s1')) }),
      executables: [probe(runs)],
    });
    sessionId = await ownSession(harness);

    const result = await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: OWN }));

    expect(runs.count).toBe(0);
    expect(result.outcome).toBe('failure');
    expect(result.error).toMatchObject({ code: CoreErrors.MODEL_REQUEST_FAILED.code, details: { reason: 'duplicate-action-id', actionId: 'tu-1' } });
  });

  test('a steer request that runs as its own turn runs every batch of it', async () => {
    const runs = { count: 0 };
    const harness: Harness = await openHarness({ store: memoryStore(), model: playing([call('tu-1'), call('tu-2'), 'done'], []), executables: [probe(runs)] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    await harness.log.admit(sessionId, steer(OWN, 'go'));

    expect((await turnOn(harness, sessionId, { requestId: OWN })).outcome).toBe('success');
    expect(runs.count).toBe(2);
    expect((await harness.log.settlementOf(sessionId, OWN))?.result?.outcome).toBe('success');
  });
});

describe('a turn left mid-steer', () => {
  /** Each append's rows, as stored, in commit order. */
  function appendsOf(store: RecordStore): string[][] {
    const appends: string[][] = [];
    const append = store.append.bind(store);

    spyOn(store, 'append').mockImplementation(function (sessionId, request) {
      appends.push(request.rows.map((row) => row.stored));

      return append(sessionId, request);
    });

    return appends;
  }

  async function leaveAt(harness: Harness, sessionId: string, at: (event: RuntimeEvent) => boolean, requestId?: string): Promise<void> {
    const turn = harness.turn({ input: 'go', sessionId, ownerId: 'u1', ...(requestId ? { requestId } : {}) });

    for await (const event of turn.events) {
      if (at(event)) {
        break;
      }
    }

    await turn.committed;
  }

  test('a turn left on a skipped call\'s event commits each steer it took with its message, in one transaction', async () => {
    const store = memoryStore();
    let sessionId = '';
    const harness: Harness = await openHarness({
      store,
      model: playing([call('tu-1'), 'done'], [], { 0: () => harness.log.admit(sessionId, steer('s1')) }),
      executables: [probe({ count: 0 })],
    });
    sessionId = await ownSession(harness);
    const appends = appendsOf(store);

    await leaveAt(harness, sessionId, (event) => event.producer.kind === 'action' && event.type === 'execution.started', OWN);
    const carrying = appends.filter((rows) => rows.some((row) => row.includes('"steer":true')));

    expect(carrying).toHaveLength(1);
    expect(carrying[0]!.some((row) => row.includes('"op":"settled"') && row.includes('"requestId":"s1"'))).toBe(true);
    expect((await harness.log.settlementOf(sessionId, 's1'))?.result?.outcome).toBe((await harness.log.settlementOf(sessionId, OWN))?.result?.outcome);
  });

  test('a turn with no request of its own, left after it took a steer, settles the steer with the ended-early result', async () => {
    let sessionId = '';
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: playing([call('tu-1'), 'done'], []),
      executables: [probe({ count: 0 }, () => harness.log.admit(sessionId, steer('s1')))],
    });
    sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;

    await leaveAt(harness, sessionId, (event) => event.type === 'execution.progress' && event.message === 'steer taken');
    const settled = await harness.log.settlementOf(sessionId, 's1');

    expect(settled?.result?.outcome).toBe('failure');
    expect(settled?.result?.terminationReason).toBe('The turn ended before its terminal event');
    expect(steerEntriesIn((await harness.log.inspect(sessionId))!.entries)).toEqual(['s1']);
  });
});

describe('what the loop never takes', () => {
  test('a steer whose admission is still in flight is not taken by the batch that starts meanwhile, and is at the boundary after it lands', async () => {
    const seen: Message[][] = [];
    const runs = { count: 0 };
    let sessionId = '';
    const gate = Promise.withResolvers<void>();
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: playing([call('tu-1'), call('tu-2'), 'done'], seen, {
        0: async () => {
          const append = harness.log.store.append.bind(harness.log.store);
          const held = spyOn(harness.log.store, 'append').mockImplementation(async function (id, request) {
            held.mockRestore();
            await gate.promise;

            return append(id, request);
          });
          void harness.log.admit(sessionId, steer('s1'));
        },
      }),
      executables: [probe(runs)],
      // The batch has passed the point a steer skips it at, and its intent waits on the admission's append.
      on: { beforeActionExecution: () => {
        gate.resolve();

        return { decision: 'allow' };
      } },
    });
    sessionId = await ownSession(harness);

    await turnOn(harness, sessionId, { requestId: OWN });

    expect(runs.count).toBe(2);
    expect(steersIn(seen[1]!)).toEqual(['s1']);
    expect(texts(seen[1]!.at(-1)).at(-1)).toBe('steer s1');
  });

  test('a steer whose admission failed to commit is never taken, and its caller was refused', async () => {
    const seen: Message[][] = [];
    let sessionId = '';
    let refusal: unknown;
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: playing([call('tu-1'), 'done'], seen, {
        0: async () => {
          const refused = spyOn(harness.log.store, 'append').mockImplementation(async function () {
            throw new Error('disk full');
          });
          refusal = await harness.log.admit(sessionId, steer('s1')).catch((error: unknown) => error);
          refused.mockRestore();
        },
      }),
      executables: [probe({ count: 0 })],
    });
    sessionId = await ownSession(harness);

    await turnOn(harness, sessionId, { requestId: OWN });

    expect(refusal).toBeInstanceOf(Error);
    expect(seen.flatMap((messages) => steersIn(messages))).toEqual([]);
  });

  test('a replay whose exchange already holds the steer\'s message skips no batch and pushes no second message', async () => {
    const seen: Message[][] = [];
    const runs = { count: 0 };
    const harness: Harness = await openHarness({ store: memoryStore(), model: playing([call('tu-2'), 'done'], seen), executables: [probe(runs)] });
    const sessionId = await ownSession(harness);
    await harness.log.admit(sessionId, steer('s1'));
    const open = (await harness.log.open(sessionId))!;
    const writer = open.writer();
    writer.append({ kind: 'entry', entry: 'opening', requestId: OWN, input: 'go' });
    writer.append(bodiesOf({ role: 'assistant', content: [{ type: 'tool_use', name: 'probe', toolUseId: 'tu-1', input: {} }] })[0]!);
    writer.answer({ actionId: 'tu-1', status: 'success', output: 'probed' });
    writer.append({ kind: 'entry', entry: 'opening', requestId: 's1', steer: true, input: 'steer s1' });
    await writer.flush('commit');
    await open.release();

    expect((await turnOn(harness, sessionId, { requestId: OWN })).outcome).toBe('success');
    expect(runs.count).toBe(1);
    expect(steersIn(seen[0]!)).toEqual(['s1']);
    expect(steersIn(seen.at(-1)!)).toEqual(['s1']);
    expect((await harness.log.requests(sessionId)).pending).toEqual([]);
    expect((await harness.log.settlementOf(sessionId, 's1'))?.result?.outcome).toBe('success');
  });

  test('a steer the exchange already holds is taken with no steer taken, and the carrying turn\'s commit names it settled before its own request', async () => {
    const harness: Harness = await openHarness({ store: memoryStore(), model: playing([call('tu-2'), 'done'], []), executables: [probe({ count: 0 })] });
    const sessionId = await ownSession(harness);
    await harness.log.admit(sessionId, steer('s1'));
    const open = (await harness.log.open(sessionId))!;
    const writer = open.writer();
    writer.append({ kind: 'entry', entry: 'opening', requestId: OWN, input: 'go' });
    writer.append({ kind: 'entry', entry: 'opening', requestId: 's1', steer: true, input: 'steer s1' });
    await writer.flush('commit');
    await open.release();

    const { events } = await turnOn(harness, sessionId, { requestId: OWN });
    const named = events.filter((event) => event.type === 'execution.progress' && event.details?.requestId !== undefined).map((event) => event.type === 'execution.progress' ? [event.message, event.details?.requestId] : []);

    expect(named).toEqual([['request settled', 's1'], ['request settled', OWN]]);
  });
});

describe('steering without a host', () => {
  test('a consumer\'s own source is taken at the boundary', async () => {
    const seen: Message[][] = [];
    const queue: Steer[] = [];
    const source: SteeringSource = {
      pending: () => queue.length > 0,
      take: () => queue.splice(0),
    };
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: playing([call('tu-1'), 'done'], seen),
      executables: [probe({ count: 0 }, async () => {
        queue.push({ requestId: 'mine', input: 'go left' });
      })],
    });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');

    await turnOn(harness, sessionId, { steering: source });

    expect(steerEntriesIn((await harness.log.inspect(sessionId))!.entries)).toEqual(['mine']);
    expect(texts(seen[1]!.at(-1))).toEqual(['go left']);
  });

  test('a value a consumer\'s source hands over is recorded as a steer opening holding it as JSON, and evolve is handed that entry', async () => {
    const seen: Message[][] = [];
    const folded: SpineEntry[] = [];
    const queue: Steer[] = [];
    const source: SteeringSource = { pending: () => queue.length > 0, take: () => queue.splice(0) };
    const chat = playing([call('tu-1'), 'done'], seen);
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: { ...chat, evolve: (state: Transcript, entry: SpineEntry) => { folded.push(entry); return chat.evolve(state, entry); } },
      executables: [probe({ count: 0 }, async () => {
        queue.push({ requestId: 'mine', input: { turn: 'left', at: new Date(0) } as unknown as JsonValue });
      })],
    });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');

    await turnOn(harness, sessionId, { steering: source });

    const recorded = { turn: 'left', at: '1970-01-01T00:00:00.000Z' };
    const stored = (await harness.log.inspect(sessionId))!.entries.filter((entry) => entry.steer);

    expect(stored.map((entry) => [entry.requestId, entry.input])).toEqual([['mine', recorded]]);
    expect(folded.filter((entry) => entry.steer).map((entry) => entry.input)).toEqual([recorded]);
    expect(texts(seen[1]!.at(-1))).toEqual([JSON.stringify(recorded)]);
  });

  test('a source that reads pending but has nothing to take skips no batch', async () => {
    const runs = { count: 0 };
    const lying: SteeringSource = { pending: () => true, take: () => [] };
    const harness: Harness = await openHarness({ store: memoryStore(), model: playing([call('tu-1'), 'done'], []), executables: [probe(runs)] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');

    expect((await turnOn(harness, sessionId, { steering: lying })).outcome).toBe('success');
    expect(runs.count).toBe(1);
  });

  test('a turn with no request of its own takes a steer admitted through the log, and its commit settles it', async () => {
    const seen: Message[][] = [];
    let sessionId = '';
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: playing([call('tu-1'), 'done'], seen),
      executables: [probe({ count: 0 }, () => harness.log.admit(sessionId, steer('s1')))],
    });
    sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;

    const { events } = await turnOn(harness, sessionId);

    expect(steersIn(seen[1]!)).toEqual(['s1']);
    expect((await harness.log.settlementOf(sessionId, 's1'))?.result?.outcome).toBe('success');
    expect(events.filter((event) => event.type === 'execution.progress' && event.message === 'request settled')).toEqual([expect.objectContaining({ details: expect.objectContaining({ requestId: 's1', outcome: 'success' }) })]);
  });

  test('a turn with no request of its own that takes a steer and then pauses attaches the pause to no settlement, in the cursor and in the fold', async () => {
    let sessionId = '';
    const gated = createExecutable({
      name: 'gated',
      kind: 'action',
      description: 'Waits for a human.',
      schema: z.object({}),
      suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'confirm?' }), approved: () => true },
      execute: async () => 'sent',
    });
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: playing([call('tu-1'), call('tu-2', 'gated'), 'done'], []),
      executables: [probe({ count: 0 }, () => harness.log.admit(sessionId, steer('s1'))), gated],
    });
    sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;

    expect((await turnOn(harness, sessionId)).outcome).toBe('suspended');

    const warm = (await harness.log.settlementOf(sessionId, 's1'))!;
    harness.log.evictAll();
    const cold = (await harness.log.settlementOf(sessionId, 's1'))!;

    for (const settled of [warm, cold]) {
      expect(settled.result?.outcome).toBe('suspended');
      expect(settled.pause).toBeUndefined();
    }
  });
});

describe('no new write for a steer', () => {
  /** Every reason the turn's writers flush with, and `commit` for each save, in order. */
  function recordReasons(log: SessionLog): FlushReason[] {
    const reasons: FlushReason[] = [];
    const open = log.open.bind(log);

    function recording(inner: SessionWriter): SessionWriter {
      return { ...inner, flush: (reason) => {
        reasons.push(reason);

        return inner.flush(reason);
      } };
    }

    log.open = async (sessionId, ownerId) => {
      const opened = await open(sessionId, ownerId);

      return opened && ({ ...opened, writer: () => recording(opened.writer()), save: (session, options) => {
        reasons.push('commit');

        return opened.save(session, options);
      } } satisfies OpenSession);
    };

    return reasons;
  }

  /** A three-round turn whose second boundary takes a steer when `steered`; the steer's admission rides the first round's body. */
  async function threeRounds(commit: CommitPolicy, steered: boolean): Promise<{ reasons: FlushReason[]; admission: string[] | undefined; appended: string[][]; steers: string[] }> {
    const store = countingStore();
    const seen: Message[][] = [];
    let sessionId = '';
    let admitted = 0;
    const harness: Harness = await openHarness({
      store,
      commit,
      model: playing([call('tu-1'), call('tu-2'), call('tu-3'), 'done'], seen),
      executables: [probe({ count: 0 }, async (run) => {
        if (steered && run === 1) {
          await harness.log.admit(sessionId, steer('s1'));
          admitted = store.appended.length;
        }
      })],
    });
    sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;
    await harness.log.admit(sessionId, { requestId: OWN, input: { kind: 'input', input: 'go' } });
    const before = store.appended.length;
    const reasons = recordReasons(harness.log);

    await turnOn(harness, sessionId, { requestId: OWN });
    const appended = store.appended.slice(before);

    // The admission's own append is the one extra, made by `admit`.
    const admission = admitted - before - 1;

    return {
      reasons,
      admission: steered ? appended[admission] : undefined,
      appended: steered ? appended.filter((_kinds, index) => index !== admission) : appended,
      steers: steersIn(seen.at(-1)!),
    };
  }

  for (const commit of [{ at: 'step' }, { at: 'turn' }] as const) {
    test(`under ${commit.at}, a turn that takes a steer flushes with the same reasons and makes the same appends, bar the admission`, async () => {
      const plain = await threeRounds(commit, false);
      const steered = await threeRounds(commit, true);

      expect(steered.steers).toEqual(['s1']);
      expect(steered.admission).toEqual(['request']);
      expect(steered.reasons).toEqual(plain.reasons);
      expect(steered.appended.map((kinds) => kinds.at(-1))).toEqual(plain.appended.map((kinds) => kinds.at(-1)));
    });
  }
});
