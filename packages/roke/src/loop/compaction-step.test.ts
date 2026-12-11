import { describe, test, expect, jest } from 'bun:test';
import type { CompactionAsk, CompactionOp, CompactionProgress, JsonValue, Model, RecordStore, Summary } from '../core/index.js';
import type { Message, ToolResultBlock } from '../chat/index.js';
import { CoreErrors, eventsFor } from '../core/index.js';
import { DEFAULT_HOOK_TIMEOUT_MS } from './hook-runner.js';
import type { CompactionStepOptions, CompactionStepResult } from './compaction-step.js';
import type { SpineSource } from './loop-types.js';
import { runCompactionStep } from './compaction-step.js';
import { answerOf, bodiesOf, messagesIn, scriptedModel, spineOf } from './test-helpers.fixtures.js';
import { SessionLog, memoryStore, sqliteStore } from '../session/index.js';
import type { SessionWriter } from '../session/index.js';
import { assistantText, userText } from '../runtime/session-fold.fixtures.js';
import { stringWords } from '../session/session-log.fixtures.js';

const zeroUsage = { inputTokens: 0, outputTokens: 0, totalTokens: 0, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };

type Compact = NonNullable<Model['compact']>;

function conversation(): Message[] {
  return [userText('a'), assistantText('b'), userText('c'), assistantText('d'), userText('e')];
}

function summary(body: JsonValue): Summary {
  return { body };
}

function modelOf(compact: Compact): Model {
  return { ...scriptedModel([], []), compact } as Model;
}

function opping(op: CompactionOp | undefined): Model {
  return modelOf(() => op);
}

type StepInput = Partial<Omit<CompactionStepOptions, 'spine' | 'records' | 'model'>> & SpineSource & { model: Model };

function run(options: StepInput) {
  return runCompactionStep({
    state: {},
    trigger: 'in-loop',
    tokenUsage: zeroUsage,
    iteration: 1,
    request: { kind: 'request', input: null },
    ...options,
  });
}

/** A writer over a flushed spine of `messages`: entry `i + 1` is `messages[i]` when none holds results. */
async function logged(messages: readonly Message[], store: RecordStore = memoryStore()): Promise<{ log: SessionLog; sessionId: string; records: SessionWriter }> {
  const log = new SessionLog(store);
  const { session } = await log.create('agent', 'u1');
  const records = (await log.open(session.sessionId, { index: stringWords }))!.writer();

  for (const message of messages) {
    for (const body of bodiesOf(message)) {
      records.append(body);
    }
  }

  await records.flush('commit');

  return { log, sessionId: session.sessionId, records };
}

/** The bodies of the session's `compaction` records, as stored. */
async function compactions(log: SessionLog, sessionId: string): Promise<Record<string, unknown>[]> {
  const rows = (await log.store.read(sessionId))!.rows.filter((row) => row.kind === 'compaction');

  return rows.map((row) => JSON.parse(row.stored) as Record<string, unknown>);
}

function detailsOf(result: CompactionStepResult, status: CompactionProgress['status']): Record<string, unknown> | undefined {
  const event = result.events.find((e) => e.type === 'execution.progress' && e.details?.kind === 'compaction' && e.details.status === status);

  return event?.type === 'execution.progress' ? event.details : undefined;
}

function toolCalls(...ids: string[]): Message {
  return { role: 'assistant', content: ids.map((toolUseId) => ({ type: 'tool_use' as const, name: 'probe', toolUseId, input: { q: 'a long argument' } })) };
}

function answers(...ids: string[]): Message {
  return { role: 'user', content: ids.map((toolUseId): ToolResultBlock => ({ type: 'tool_result', toolUseId, status: 'success', content: [{ type: 'text', text: `result of ${toolUseId}` }] })) };
}

function cyclic(): JsonValue {
  const value: Record<string, unknown> = {};
  value.self = value;

  return value as JsonValue;
}

/** Ids 1 to 6, the last (the final decision) pinned. */
function sixMessages(): Message[] {
  return [userText('u1'), assistantText('a1'), userText('u2'), assistantText('a2'), userText('u3'), assistantText('a3')];
}

describe('runCompactionStep', () => {
  test('a consultation with no explicit bound gets the hook default, and past it the model is skipped', async () => {
    jest.useFakeTimers();

    try {
      const spine = spineOf(conversation());
      const step = run({ spine, model: modelOf(() => new Promise(() => { /* never settles */ })) });

      jest.advanceTimersByTime(DEFAULT_HOOK_TIMEOUT_MS);
      const result = await step;
      const failed = result.events.find((e) => e.type === 'execution.progress' && e.details?.kind === 'compaction' && e.details.status === 'failed');

      expect(result.status).toBe('failed');
      expect(messagesIn(spine.entries)).toEqual(conversation());
      expect(failed?.type === 'execution.progress' ? failed.details?.code : undefined).toBe(CoreErrors.HOOK_TIMEOUT.code);
    }
    finally {
      jest.useRealTimers();
    }
  });

  test('a model that throws fails open with an event carrying the error code', async () => {
    const spine = spineOf(conversation());
    const result = await run({ spine, model: modelOf(() => { throw new Error('judge down'); }) });

    expect(result.status).toBe('failed');
    expect(spine.entries.length).toBe(5);
    const event = result.events.find((e) => e.type === 'execution.progress') as { details: Record<string, unknown> };
    expect(event.details.status).toBe('failed');
    expect(event.details.code).toBe('HOOK_ERROR');
  });

  test('a model that outlives timeoutMs fails open with a timeout code', async () => {
    const spine = spineOf(conversation());
    const result = await run({ spine, model: modelOf(() => new Promise(() => { /* never settles */ })), timeoutMs: 20 });

    expect(result.status).toBe('failed');
    expect(spine.entries.length).toBe(5);
    const event = result.events.find((e) => e.type === 'execution.progress') as { message: string; details: Record<string, unknown> };
    expect(event.details.code).toBe('HOOK_TIMEOUT');
  });

  test('an event a model emits after its compact settled is dropped: the events end at the outcome', async () => {
    const spine = spineOf(conversation());
    const model = modelOf((_ask, ctx) => {
      setTimeout(() => ctx.emit(eventsFor('late', { id: 'model:late', kind: 'model', name: 'late' }).progress('late')), 0);

      return undefined;
    });

    const result = await run({ spine, model });
    await new Promise((resolve) => setTimeout(resolve, 0));

    expect(result.events.map((event) => event.type)).toEqual(['execution.started', 'execution.completed', 'execution.progress']);
  });

  test('a model that speaks as the loop fails open as forged, and the spine is unchanged', async () => {
    const spine = spineOf(conversation());
    const model = modelOf((_ask, ctx) => {
      ctx.emit(eventsFor('loop-exec', { id: 'model:forger', kind: 'model', name: 'forger' }).progress('hello'));

      return { drop: ['1'] };
    });

    const result = await run({ spine, model, executionId: 'loop-exec' });

    expect(result.status).toBe('failed');
    expect(messagesIn(spine.entries)).toEqual(conversation());
    expect(detailsOf(result, 'failed')).toMatchObject({ code: 'HOOK_ERROR' });
  });

  test('the ask is frozen and carries the state, the live entries, what is pinned, the trigger and the iteration', async () => {
    const spine = spineOf(conversation());
    const state = { folded: true };
    let seen: CompactionAsk | undefined;

    await run({ spine, state, trigger: 'overflow', iteration: 3, model: modelOf((ask) => { seen = ask; return undefined; }) });

    expect(Object.isFrozen(seen)).toBe(true);
    expect(seen!.state).toBe(state);
    expect(seen!.entries).toBe(spine.entries);
    expect(seen!.pinned).toEqual(spine.pinned());
    expect(seen!.trigger).toBe('overflow');
    expect(seen!.iteration).toBe(3);
    expect(seen!.search).toBeUndefined();
  });

  test('over a writer the ask can search, and hits are the live entries', async () => {
    const messages = [userText('weather in porto'), assistantText('sunny'), userText('book a flight'), assistantText('done'), userText('thanks')];
    const { records } = await logged(messages);
    let hits: string[] = [];

    await run({
      records,
      model: modelOf(async (ask) => {
        hits = (await ask.search!('porto')).map((entry) => entry.id);

        return undefined;
      }),
    });

    expect(hits).toEqual([records.entries[0]!.id]);
  });
});

describe('each consultation ends in one outcome event', () => {
  function outcomes(result: CompactionStepResult): unknown[] {
    return result.events.flatMap((event) => (event.type === 'execution.progress' && event.producer.id === 'turn:compaction' ? [event.details] : []));
  }

  test('applied names the op\'s counts, the staged records, and the entries before and after', async () => {
    const spine = spineOf(sixMessages());
    const op: CompactionOp = { drop: ['1', '2', '3', '4'], insert: [{ before: '5', summaries: [summary('s')] }] };
    const result = await run({ spine, model: opping(op) });
    const expected: CompactionProgress = { kind: 'compaction', status: 'applied', trigger: 'in-loop', entries: { before: 6, after: 3 }, dropped: 4, inserted: 1, records: 0 };

    expect(result.status).toBe('applied');
    expect(outcomes(result)).toEqual([expected]);
  });

  test('skipped names the reason and its details, and the entries unchanged', async () => {
    const result = await run({ spine: spineOf(sixMessages()), model: opping({ drop: ['99'] }) });
    const expected: CompactionProgress = { kind: 'compaction', status: 'skipped', trigger: 'in-loop', entries: { before: 6, after: 6 }, reason: 'unknown entry', ids: ['99'] };

    expect(result.status).toBe('skipped');
    expect(outcomes(result)).toEqual([expected]);
  });

  test.each([
    ['no op', undefined],
    ['an op naming nothing', {}],
  ] satisfies [string, CompactionOp | undefined][])('declined, once, for %s', async (_name, op) => {
    const spine = spineOf(conversation());
    const result = await run({ spine, model: opping(op) });
    const expected: CompactionProgress = { kind: 'compaction', status: 'declined', trigger: 'in-loop', entries: { before: 5, after: 5 } };

    expect(result.status).toBe('declined');
    expect(outcomes(result)).toEqual([expected]);
    expect(messagesIn(spine.entries)).toEqual(conversation());
  });

  test('failed names the code and the error', async () => {
    const result = await run({ spine: spineOf(conversation()), model: modelOf(() => { throw new Error('judge down'); }) });
    const expected: CompactionProgress = { kind: 'compaction', status: 'failed', trigger: 'in-loop', entries: { before: 5, after: 5 }, code: CoreErrors.HOOK_ERROR.code, error: expect.stringContaining('judge down') };

    expect(result.status).toBe('failed');
    expect(outcomes(result)).toEqual([expected]);
  });

  test('the message mirrors the status', async () => {
    const result = await run({ spine: spineOf(conversation()), model: opping(undefined) });

    expect(result.events.at(-1)).toMatchObject({ type: 'execution.progress', message: 'compaction declined', details: { status: 'declined' } });
  });

  test('a skipped detail field fits the type, and every variant fits an event\'s details', () => {
    const skipped = { kind: 'compaction', status: 'skipped', trigger: 'overflow', entries: { before: 1, after: 1 }, reason: 'pinned', ids: ['1'] } satisfies CompactionProgress;
    function asDetails(progress: CompactionProgress): Readonly<Record<string, unknown>> {
      return progress;
    }

    expect(asDetails(skipped).ids).toEqual(['1']);
  });
});

describe('runCompactionStep speaks under the loop', () => {
  const outcomes: [string, Model][] = [
    ['skipped', opping({ drop: ['99'] })],
    ['applied', opping({ drop: ['1', '2'] })],
    ['failed', modelOf(() => { throw new Error('judge down'); })],
  ];

  test.each(outcomes)('a step that is %s names the loop\'s parent, and its strategy the loop', async (_name, model) => {
    const result = await run({ spine: spineOf(conversation()), model, executionId: 'loop', parentExecutionId: 'p' });
    const step = result.events.filter((event) => event.producer.id === 'turn:compaction');
    const strategy = result.events.filter((event) => event.producer.id !== 'turn:compaction');

    expect(step.map((event) => [event.type, event.executionId, event.producer.parentExecutionId])).toEqual([['execution.progress', 'loop', 'p']]);
    expect(strategy.map((event) => event.producer.parentExecutionId)).toEqual(['loop', 'loop']);
  });

  test('with no loop id the strategy names the unbound id, and with no parent the step names none', async () => {
    const result = await run({ spine: spineOf(conversation()), model: opping({ drop: ['99'] }) });
    const step = result.events.filter((event) => event.producer.id === 'turn:compaction');
    const strategy = result.events.filter((event) => event.producer.id !== 'turn:compaction');

    expect(step.map((event) => Object.hasOwn(event.producer, 'parentExecutionId'))).toEqual([false]);
    expect(strategy.map((event) => event.producer.parentExecutionId)).toEqual(['', '']);
  });
});

describe('runCompactionStep refuses what the spine cannot take, leaving it as it was', () => {
  async function writerAndBare(): Promise<{ records: SessionWriter; bare: ReturnType<typeof spineOf> }> {
    const { records } = await logged(sixMessages());

    return { records, bare: spineOf(sixMessages()) };
  }

  /** The op the model returns is built from the pinned id the ask carries. */
  function refusing(build: (pinned: string) => CompactionOp): Model {
    return modelOf((ask) => build([...ask.pinned][0]!));
  }

  test('a drop naming a pinned entry is skipped as pinned, over a writer and a bare spine', async () => {
    const { records, bare } = await writerAndBare();
    const model = refusing((pinned) => ({ drop: [pinned] }));

    const written = await run({ records, model });
    const unwritten = await run({ spine: bare, model });

    expect(written.status).toBe('skipped');
    expect(detailsOf(written, 'skipped')).toMatchObject({ kind: 'compaction', status: 'skipped', trigger: 'in-loop', entries: { before: 6, after: 6 }, reason: 'pinned', ids: ['6'] });
    expect(messagesIn(records.entries)).toEqual(sixMessages());
    expect(await records.flush('commit')).toBeUndefined();
    expect(detailsOf(unwritten, 'skipped')).toMatchObject({ reason: 'pinned', ids: ['6'] });
    expect(messagesIn(bare.entries)).toEqual(sixMessages());
  });

  test.each([
    ['a dead drop id', { drop: ['99'] }, ['99']],
    ['a repeated drop id', { drop: ['1', '1'] }, ['1']],
    ['a dead before', { insert: [{ before: '99', summaries: [summary('s')] }] }, ['99']],
    ['an end that lands on kept entries', { insert: [{ before: 'end' as const, summaries: [summary('s')] }] }, ['end']],
  ] satisfies [string, CompactionOp, string[]][])('%s is skipped as an unknown entry, over a writer and a bare spine', async (_name, op, ids) => {
    const { records, bare } = await writerAndBare();

    const written = await run({ records, model: opping(op) });
    const unwritten = await run({ spine: bare, model: opping(op) });

    expect(written.status).toBe('skipped');
    expect(detailsOf(written, 'skipped')).toMatchObject({ reason: 'unknown entry', ids });
    expect(messagesIn(records.entries)).toEqual(sixMessages());
    expect(await records.flush('commit')).toBeUndefined();
    expect(detailsOf(unwritten, 'skipped')).toMatchObject({ reason: 'unknown entry', ids });
    expect(messagesIn(bare.entries)).toEqual(sixMessages());
  });

  test('an op that drops an answer but keeps its call is skipped as splitting an exchange', async () => {
    const { records } = await logged([userText('go'), toolCalls('c1'), answers('c1'), assistantText('noted'), userText('next'), assistantText('done')]);
    const entries = [...records.entries];

    const result = await run({ records, model: opping({ drop: ['3'] }) });

    expect(result.status).toBe('skipped');
    expect(detailsOf(result, 'skipped')).toMatchObject({ reason: 'splits an exchange', id: '3' });
    expect(records.entries).toEqual(entries);
    expect(await records.flush('commit')).toBeUndefined();
  });

  test.each([
    ['a bigint', { body: 1n as unknown as JsonValue }, 'bigint'],
    ['a cycle', { body: cyclic() }, 'cycle'],
    ['no body', {} as Summary, 'no body'],
  ])('a summary holding %s is skipped as a refused record with the boundary\'s message, over a writer and a bare spine', async (_name, refused, says) => {
    const { records, bare } = await writerAndBare();
    const op: CompactionOp = { drop: ['1', '2', '3', '4'], insert: [{ before: '5', summaries: [refused] }] };

    const written = await run({ records, model: opping(op) });
    const unwritten = await run({ spine: bare, model: opping(op) });

    expect(detailsOf(written, 'skipped')).toMatchObject({ reason: 'record refused', code: 'VALIDATION_FAILED', error: expect.stringContaining(says) });
    expect(messagesIn(records.entries)).toEqual(sixMessages());
    expect(await records.flush('commit')).toBeUndefined();
    expect(detailsOf(unwritten, 'skipped')).toMatchObject({ reason: 'record refused', code: 'VALIDATION_FAILED', error: expect.stringContaining(says) });
    expect(messagesIn(bare.entries)).toEqual(sixMessages());
  });

  test('a summary no record can hold is skipped naming the code', async () => {
    const { records } = await logged(sixMessages());
    const op: CompactionOp = { drop: ['1', '2', '3', '4'], insert: [{ before: '5', summaries: [summary('x'.repeat(300 * 1024))] }] };

    const result = await run({ records, model: opping(op) });

    expect(result.status).toBe('skipped');
    expect(detailsOf(result, 'skipped')).toMatchObject({ reason: 'record refused', code: 'RECORD_TOO_LARGE', maxBytes: 256 * 1024, atLeastBytes: expect.any(Number) });
    expect(messagesIn(records.entries)).toEqual(sixMessages());
    expect(await records.flush('commit')).toBeUndefined();
  });
});

describe('runCompactionStep persists an op over ids', () => {
  test('a summary\'s body is applied in its record form, live over a writer and a bare spine as on refold', async () => {
    const { log, sessionId, records } = await logged(sixMessages());
    const bare = spineOf(sixMessages());
    const body = { at: new Date(0), gone: undefined, n: 1 } as unknown as JsonValue;
    const recorded = { at: '1970-01-01T00:00:00.000Z', n: 1 };
    const op: CompactionOp = { drop: ['1', '2', '3', '4'], insert: [{ before: '5', summaries: [{ body }] }] };

    expect((await run({ records, model: opping(op) })).status).toBe('applied');
    expect((await run({ spine: bare, model: opping(op) })).status).toBe('applied');
    await records.flush('commit');

    expect(records.entries[0]!.body).toStrictEqual(recorded);
    expect(bare.entries[0]!.body).toStrictEqual(recorded);
    expect((await log.inspect(sessionId))!.entries[0]!.body).toStrictEqual(recorded);
  });

  test('an applied op reports exactly the kernel\'s details and stores the trigger as its reason', async () => {
    const { log, sessionId, records } = await logged(sixMessages());
    const before = records.entries.slice(4).map((entry) => entry.id);

    const result = await run({ records, model: opping({ drop: ['1', '2', '3', '4'] }) });
    await records.flush('commit');

    expect(result.status).toBe('applied');
    expect(detailsOf(result, 'applied')).toEqual({ kind: 'compaction', status: 'applied', trigger: 'in-loop', entries: { before: 6, after: 2 }, dropped: 4, inserted: 0, records: 1 });
    expect((await log.inspect(sessionId))!.entries.map((entry) => entry.id)).toEqual(before);
    expect(await compactions(log, sessionId)).toEqual([expect.objectContaining({ kind: 'compaction', reason: 'compaction (in-loop)', drop: ['1', '2', '3', '4'] })]);
    expect(Object.keys((await compactions(log, sessionId))[0]!)).not.toContain('insert');
  });

  test('inserted summaries are minted <seq>.0 and <seq>.1 before their anchor', async () => {
    const { log, sessionId, records } = await logged(sixMessages());
    const op: CompactionOp = { drop: ['1', '2', '3', '4'], insert: [{ before: '5', summaries: [summary('summary'), summary('noted')] }] };

    const result = await run({ records, model: opping(op) });
    const appended = (await records.flush('commit'))!;

    expect(detailsOf(result, 'applied')).toMatchObject({ dropped: 4, inserted: 2 });
    expect((await compactions(log, sessionId))[0]).toMatchObject({ insert: [{ before: '5', summaries: [summary('summary'), summary('noted')] }] });
    expect((await log.inspect(sessionId))!.entries.map((entry) => entry.id)).toEqual([`${appended.from}.0`, `${appended.from}.1`, '5', '6']);
  });

  test('at turn entry a front drop persists as a compaction only, and the turn\'s opening appended after it stages just an entry', async () => {
    const { records } = await logged(sixMessages());

    const result = await run({ records, trigger: 'turn-entry', model: opping({ drop: ['1', '2', '3', '4'] }) });

    expect(result.status).toBe('applied');
    expect((await records.flush('commit'))!.kinds).toEqual(['compaction']);
    records.append(bodiesOf(userText('again'))[0]!);
    expect(await records.flush('commit')).toMatchObject({ kinds: ['entry'] });
  });

  test('at turn entry an open call keeps its place, and the answer appended after it stages only that entry', async () => {
    const call = toolCalls('tu-1');
    const { records } = await logged([userText('u1'), assistantText('a1'), userText('go'), call]);

    await run({ records, trigger: 'turn-entry', model: opping({ drop: ['1', '2'] }) });
    const compacted = (await records.flush('commit'))!;
    const answer = records.answer(answerOf(answers('tu-1').content[0] as ToolResultBlock));
    const appended = (await records.flush('commit'))!;

    expect(messagesIn(records.entries)).toEqual([userText('go'), call, answers('tu-1')]);
    expect(compacted.kinds).toEqual(['compaction']);
    expect(appended.kinds).toEqual(['entry']);
    expect(records.entries.map((entry) => entry.id)).toEqual(['3', '4', answer.id]);
  });

  test('without a writer the op is spliced in and no record is staged', async () => {
    const spine = spineOf(sixMessages());

    const result = await run({ spine, model: opping({ drop: ['1', '2', '3', '4'] }) });

    expect(messagesIn(spine.entries)).toEqual(sixMessages().slice(4));
    expect(detailsOf(result, 'applied')).toMatchObject({ records: 0 });
  });

  test('after a compaction over sqlite, a dropped entry\'s text no longer hits and a survivor hits under the id it had', async () => {
    const messages = [userText('lisbon trams'), assistantText('porto weather'), userText('faro beaches'), assistantText('braga churches')];
    const { log, sessionId, records } = await logged(messages, sqliteStore({ dir: ':memory:' }));

    await run({ records, model: opping({ drop: ['1', '2'] }) });
    await records.flush('commit');

    expect(await log.search(sessionId, 'lisbon')).toEqual([]);
    expect((await log.search(sessionId, 'faro')).map((hit) => hit.id)).toEqual(['3']);
  });
});
