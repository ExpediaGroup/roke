import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { TurnResult, Answer, AnswerCut, Decision, Executable, ExecutionContext, RuntimeEvent, SessionData, SuspendDirective } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { CoreErrors, MAX_RECORD_BYTES } from '../core/index.js';
import { createExecutable, LoopState } from '../runtime/index.js';
import type { ExecutableContext, FoldResult, Spine } from '../runtime/index.js';
import type { SpineEntry } from '../core/index.js';
import { memoryStore, SessionLog, sqliteStore } from '../session/index.js';
import type { OpenSession, SessionWriter, SqliteStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import { createLoop } from './turn-loop.js';
import type { LoopConfig } from './loop-types.js';
import { ExecutableRegistry } from './executable-registry.js';
import { bodiesOf, codeOf, decisionProcess, drain as drainTurn, scriptedModel, spineOf, testRequest, testSession, userTexts } from './test-helpers.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { chatModel, messageOf, messagesOf } from '../chat/index.js';
import { SYSTEM, scriptedProvider } from '../chat/chat.fixtures.js';

const CALL: ToolCall = { name: 'probe', toolUseId: 'tu-1', input: {} };

/** A tool that reads the session's log while it runs, so a test sees what a crash at that moment would leave. */
function probeTool(log: SessionLog<SqliteStore>, sessionId: string, seen: FoldResult[], options: { idempotent?: boolean; suspend?: SuspendDirective<unknown> } = {}): Executable {
  return createExecutable({
    name: 'probe',
    kind: 'action',
    description: 'Reads the log mid-execution.',
    schema: z.object({}),
    idempotent: options.idempotent,
    suspend: options.suspend,
    execute: async () => {
      seen.push((await log.inspect(sessionId))!);

      return 'ok';
    },
  });
}

/** A tool that settles when told to, so a test controls the order a parallel batch settles in. */
function gatedTool(name: string, idempotent: boolean, gate: Promise<void>): Executable {
  return createExecutable({
    name,
    kind: 'action',
    description: 'Settles on a signal.',
    schema: z.object({}),
    idempotent,
    execute: async () => {
      await gate;

      return name;
    },
  });
}

/** A tool that keeps the context each of its executions ran with, by toolUseId. */
function contextTool(name: string, contexts: Map<string, ExecutionContext>, options: { idempotent?: boolean; suspend?: SuspendDirective<unknown> } = {}): Executable {
  return createExecutable({
    name,
    kind: 'action',
    description: 'Records the context it ran with.',
    schema: z.object({}),
    idempotent: options.idempotent,
    suspend: options.suspend,
    execute: (_input, ctx) => {
      contexts.set(ctx.actionId!, ctx);

      return name;
    },
  });
}

function flushKinds(events: RuntimeEvent[]): string[][] {
  return events.flatMap((event) => (event.type === 'execution.progress' && event.message === 'session records appended' ? [[...(event.details!.kinds as string[])]] : []));
}

async function eventsReacting(stream: AsyncIterable<RuntimeEvent>, onEvent: (event: RuntimeEvent) => void): Promise<RuntimeEvent[]> {
  const events: RuntimeEvent[] = [];

  for await (const event of stream) {
    events.push(event);
    onEvent(event);
  }

  return events;
}

function harnessFor(store: SqliteStore, tools: Executable[], turns: Array<string | ToolCall[]>) {
  return openHarness({
    store,
    model: scriptedModel(turns, []),
    executables: tools,
  });
}

async function committedKinds(log: SessionLog<SqliteStore>): Promise<string[]> {
  const page = await log.store.changes(0, { after: 0 });

  return page.kind === 'changes' ? page.changes.flatMap((change) => (change.kind === 'records' ? change.records.map((record) => record.kind) : [])) : [];
}

async function intentSeqs(log: SessionLog<SqliteStore>): Promise<number[]> {
  const page = await log.store.changes(0, { after: 0 });

  return page.kind === 'changes'
    ? page.changes.flatMap((change) => (change.kind === 'records' ? change.records.filter((record) => record.kind === 'action-intent').map((record) => record.seq) : []))
    : [];
}

/** A settlement's result as the log reads it back: the result without its action log. */
function asSettled(result: TurnResult): TurnResult {
  return { ...result, metadata: { ...result.metadata, actionLog: [] } };
}

/** Appends the entries a chat message stands for, and returns the last. */
function appendMessage(spine: Spine, message: Message, requestId?: string): SpineEntry {
  return bodiesOf(message, requestId).map((body) => spine.append(body)).at(-1)!;
}

/** What an attempt that died mid-tool leaves: the admission, the tagged opening message, the call under an intent. */
async function interruptedAttempt(log: SessionLog<SqliteStore>, sessionId: string, options: { opening: boolean }): Promise<void> {
  await log.admit(sessionId, { requestId: 'req-1', input: { kind: 'input', input: 'pay' } });

  if (options.opening) {
    const opening: Message = { role: 'user', content: [{ type: 'text', text: 'pay' }] };
    const call: Message = { role: 'assistant', content: [{ type: 'tool_use', ...CALL }] };
    const writer = (await log.open(sessionId))!.writer();
    appendMessage(writer, opening, 'req-1');
    writer.actionIntent(appendMessage(writer, call).id, [CALL.toolUseId]);
    (await writer.flush('commit'));
  }

  await log.attempt(sessionId, 'req-1');
  log.evict(sessionId);
}

/** What a bare-harness run that died leaves, with nobody to admit or count attempts: the tagged opening, then `rest`, under an intent for a call in it. */
async function deadBareRun(log: SessionLog<SqliteStore>, sessionId: string, rest: Message[]): Promise<void> {
  const opening: Message = { role: 'user', content: [{ type: 'text', text: 'pay' }] };
  const writer = (await log.open(sessionId))!.writer();
  appendMessage(writer, opening, 'req-1');

  for (const message of rest) {
    const entry = appendMessage(writer, message);

    if (message.content.some((block) => block.type === 'tool_use')) {
      writer.actionIntent(entry.id, [CALL.toolUseId]);
    }
  }

  await writer.flush('commit');
  log.evict(sessionId);
}

describe('requests on the bare harness', () => {
  test('a redelivered request nobody admitted continues the exchange its dead run committed: no second user message, the interrupted call reported, one reply', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await deadBareRun(log, sessionId, [{ role: 'assistant', content: [{ type: 'tool_use', ...CALL }] }]);
    const seen: Message[][] = [];
    const harness = await openHarness({
      store: log.store,
      model: scriptedModel(['paid'], seen),
      executables: [gatedTool('probe', false, Promise.resolve())],
    });

    const result = await drainTurn(harness.turn({ input: 'pay', sessionId, ownerId: 'u1', requestId: 'req-1' }));
    const session = (await harness.log.get(sessionId))!;

    expect(result.outcome).toBe('success');
    expect(seen[0]!.map((message) => message.role)).toEqual(['user', 'assistant', 'user']);
    expect(seen[0]![2]!.content[0]).toMatchObject({ type: 'tool_result', toolUseId: CALL.toolUseId, status: 'error' });
    expect(userTexts(messagesOf(session.spine))).toEqual(['pay']);
    expect((await harness.log.requests(sessionId)).settled.get('req-1')).toMatchObject({ attempt: 1, result: { outcome: 'success', text: 'paid' } });
  });

  test('a redelivered request whose dead run already answered settles with that reply and calls no model', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await deadBareRun(log, sessionId, [{ role: 'assistant', content: [{ type: 'text', text: 'paid' }] }]);
    const seen: Message[][] = [];
    const harness = await openHarness({
      store: log.store,
      model: scriptedModel(['paid again'], seen),
    });

    const result = await drainTurn(harness.turn({ input: 'pay', sessionId, ownerId: 'u1', requestId: 'req-1' }));
    harness.log.evict(sessionId);

    expect(seen).toEqual([]);
    expect(result).toMatchObject({ outcome: 'success', text: 'paid' });
    expect((await harness.log.get(sessionId))!.spine.map((entry) => entry.kind)).toEqual(['opening', 'decision']);
    expect((await harness.log.requests(sessionId)).settled.get('req-1')).toMatchObject({ attempt: 1, result: { outcome: 'success', text: 'paid' } });
  });

  test('a fresh request with a new id after a dead run opens its own exchange: the dead run\'s opening is not its', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await deadBareRun(log, sessionId, [{ role: 'assistant', content: [{ type: 'text', text: 'paid' }] }]);
    const seen: Message[][] = [];
    const harness = await openHarness({
      store: log.store,
      model: scriptedModel(['again'], seen),
    });

    const result = await drainTurn(harness.turn({ input: 'pay again', sessionId, ownerId: 'u1', requestId: 'req-2' }));

    expect(result).toMatchObject({ outcome: 'success', text: 'again' });
    expect(userTexts(seen[0]!)).toEqual(['pay', 'pay again']);
  });

  test('a request whose id the inbox holds settled is refused with DUPLICATE_REQUEST, retained true; after compaction prunes the settlement it is refused with retained false', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const harness = await harnessFor(log.store, [], ['paid', 'paid again', 'third']);

    const first = await drainTurn(harness.turn({ input: 'pay', sessionId, ownerId: 'u1', requestId: 'req-1' }));
    harness.log.evict(sessionId);
    const retry = drainTurn(harness.turn({ input: 'pay', sessionId, ownerId: 'u1', requestId: 'req-1' }));

    expect(first.outcome).toBe('success');
    expect((await retry).error).toMatchObject({ code: 'DUPLICATE_REQUEST', details: { requestId: 'req-1', sessionId, retained: true } });

    // The final decision is pinned, so a second exchange must land before the first can be dropped whole.
    const other = await drainTurn(harness.turn({ input: 'pay again', sessionId, ownerId: 'u1', requestId: 'req-2' }));
    expect(other.text).toBe('paid again');

    const compacting = (await harness.log.open(sessionId))!;
    const writer = compacting.writer();
    const final = writer.final()!;
    const outcome = writer.compaction({ drop: writer.entries.filter((entry) => entry.id !== final.id).map((entry) => entry.id), insert: [{ before: final.id, summaries: [{ body: 'summary' }] }] }, 'compaction (test)');
    expect(outcome.kind).toBe('staged');
    await compacting.save(compacting.session);
    await compacting.release();
    harness.log.evict(sessionId);

    expect((await drainTurn(harness.turn({ input: 'pay', sessionId, ownerId: 'u1', requestId: 'req-1' }))).error).toMatchObject({ code: 'DUPLICATE_REQUEST', details: { retained: false } });

    const third = await drainTurn(harness.turn({ input: 'pay', sessionId, ownerId: 'u1', requestId: 'req-3' }));
    expect(third.text).toBe('third');
  });

  test('a turn with a requestId writes its settlement in the commit: kinds end request, state, and the result equals run()\'s', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const harness = await harnessFor(log.store, [], ['paid']);
    const result = await drainTurn(harness.turn({ input: 'pay', sessionId, ownerId: 'u1', requestId: 'req-1' }));

    expect((await committedKinds(harness.log)).slice(-2)).toEqual(['request', 'state']);
    expect((await harness.log.requests(sessionId)).settled.get('req-1')).toEqual({ requestId: 'req-1', seq: 3, attempt: 1, result: asSettled(result) });
    harness.log.evict(sessionId);
    expect((await harness.log.requests(sessionId)).settled.get('req-1')!.result).toEqual(asSettled(result));
  });

  test('a turn without a requestId writes no request record', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const harness = await harnessFor(log.store, [], ['hello']);
    await drainTurn(harness.turn({ input: 'hi', sessionId, ownerId: 'u1' }));

    expect(await committedKinds(harness.log)).toEqual(['entry', 'entry', 'state']);
  });

  test('a resume with a requestId settles', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const handoff = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Hands off.',
      schema: z.object({}),
      suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'waiting' }) },
      execute: () => 'handed off',
    });
    const harness = await harnessFor(log.store, [handoff], [[CALL], 'resumed']);

    const paused = await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'req-1' }));
    const resumed = await drainTurn(harness.resume(sessionId, 'approved', { requestId: 'req-2' }));
    const inbox = (await harness.log.requests(sessionId));

    expect(paused.outcome).toBe('suspended');
    expect(resumed.outcome).toBe('success');
    expect(inbox.settled.get('req-1')?.result?.outcome).toBe('suspended');
    expect(inbox.settled.get('req-2')?.result).toEqual(asSettled(resumed));
    expect((await drainTurn(harness.resume(sessionId, 'again', { requestId: 'req-2' }))).error).toMatchObject({ code: 'DUPLICATE_REQUEST' });
  });

  test('a pending request at attempt 2 whose opening message is live continues the exchange: no second user message, the model\'s first call sees the interrupted result', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await interruptedAttempt(log, sessionId, { opening: true });
    const seen: Message[][] = [];
    const harness = await openHarness({
      store: log.store,
      model: scriptedModel(['paid'], seen),
      executables: [gatedTool('probe', false, Promise.resolve())],
    });

    const result = await drainTurn(harness.turn({ input: 'pay', sessionId, ownerId: 'u1', requestId: 'req-1' }));
    const session = (await harness.log.get(sessionId))!;

    expect(result.outcome).toBe('success');
    expect(seen[0]!.map((message) => message.role)).toEqual(['user', 'assistant', 'user']);
    expect(seen[0]![2]!.content[0]).toMatchObject({ type: 'tool_result', toolUseId: CALL.toolUseId, status: 'error' });
    expect(userTexts(messagesOf(session.spine))).toEqual(['pay']);
    expect((await harness.log.requests(sessionId)).settled.get('req-1')).toMatchObject({ attempt: 2, result: { outcome: 'success', text: 'paid' } });
  });

  test('a resume re-attempted after its claim committed continues the exchange instead of failing as not paused', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const handoff = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Hands off.',
      schema: z.object({}),
      suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'waiting' }) },
      execute: () => 'handed off',
    });
    const seen: Message[][] = [];
    const harness = await openHarness({
      store: log.store,
      model: scriptedModel([[CALL], 'resumed'], seen),
      executables: [handoff],
    });
    await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
    await harness.log.admit(sessionId, { requestId: 'req-r', input: { kind: 'resume', payload: 'approved' } });
    expect(await harness.log.claimResume(sessionId)).toBe(true);
    await harness.log.attempt(sessionId, 'req-r');
    harness.log.evict(sessionId);

    const result = await drainTurn(harness.resume(sessionId, 'approved', { requestId: 'req-r' }));

    expect(result).toMatchObject({ outcome: 'success', text: 'resumed' });
    expect(seen.at(-1)!.at(-1)!.content[0]).toMatchObject({ type: 'tool_result', toolUseId: CALL.toolUseId, status: 'error' });
    expect((await harness.log.requests(sessionId)).settled.get('req-r')).toMatchObject({ attempt: 2, result: { outcome: 'success' } });
  });

  test('a pending request at attempt 2 with no live opening message opens a fresh turn', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await interruptedAttempt(log, sessionId, { opening: false });
    const seen: Message[][] = [];
    const harness = await openHarness({
      store: log.store,
      model: scriptedModel(['paid'], seen),
    });

    await drainTurn(harness.turn({ input: 'pay', sessionId, ownerId: 'u1', requestId: 'req-1' }));

    expect(seen[0]!.map((message) => message.role)).toEqual(['user']);
    expect(userTexts(seen[0]!)).toEqual(['pay']);
    expect((await harness.log.requests(sessionId)).settled.get('req-1')).toMatchObject({ attempt: 2 });
  });

  test('a pending request at attempt 2 whose exchange an earlier attempt answered settles with that reply and calls no model', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await log.admit(sessionId, { requestId: 'req-1', input: { kind: 'input', input: 'pay' } });
    const opening: Message = { role: 'user', content: [{ type: 'text', text: 'pay' }] };
    const reply: Message = { role: 'assistant', content: [{ type: 'text', text: 'paid' }] };
    const writer = (await log.open(sessionId))!.writer();
    appendMessage(writer, opening, 'req-1');
    appendMessage(writer, reply);
    (await writer.flush('commit'));
    await log.attempt(sessionId, 'req-1');
    log.evict(sessionId);
    const seen: Message[][] = [];
    const harness = await openHarness({
      store: log.store,
      model: scriptedModel(['paid again'], seen),
    });

    const result = await drainTurn(harness.turn({ input: 'pay', sessionId, ownerId: 'u1', requestId: 'req-1' }));
    harness.log.evict(sessionId);

    expect(seen).toEqual([]);
    expect(result).toMatchObject({ outcome: 'success', text: 'paid' });
    expect((await harness.log.get(sessionId))!.spine.map((entry) => entry.kind)).toEqual(['opening', 'decision']);
    expect((await harness.log.requests(sessionId)).settled.get('req-1')).toMatchObject({ attempt: 2, result: { outcome: 'success', text: 'paid' } });
  });
});

describe('mid-turn records', () => {

  test('a response that reuses an action id the session holds fails its turn and never lands, so the next turn still runs', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const seen: FoldResult[] = [];
    const harness = await harnessFor(log.store, [probeTool(log, sessionId, seen, { idempotent: true })], [[CALL], 'first', [CALL], [{ ...CALL, toolUseId: 'tu-2' }], 'third']);

    const first = await drainTurn(harness.turn({ input: 'one', sessionId, ownerId: 'u1' }));
    const repeated = await drainTurn(harness.turn({ input: 'two', sessionId, ownerId: 'u1' }));
    const third = await drainTurn(harness.turn({ input: 'three', sessionId, ownerId: 'u1' }));
    const session = (await harness.log.get(sessionId))!;
    const ids = session.spine.flatMap((entry) => (entry.actions ?? []).map((action) => action.id));

    expect(first.outcome).toBe('success');
    expect(repeated.outcome).toBe('failure');
    expect(repeated.error).toMatchObject({
      code: CoreErrors.MODEL_REQUEST_FAILED.code,
      kind: 'failure',
      retryable: false,
      details: { reason: 'duplicate-action-id', actionId: 'tu-1' },
    });
    expect(third.outcome).toBe('success');
    expect(ids).toEqual(['tu-1', 'tu-2']);
  });

  test('a tool that is not idempotent runs under an action-intent: mid-execution, the log folds to outcome-unknown', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const seen: FoldResult[] = [];
    const harness = await harnessFor(log.store, [probeTool(log, sessionId, seen)], [[CALL], 'done']);

    await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));

    expect(seen[0]!.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision']);
    expect(seen[0]!.actionExecution).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-1'] });

    const after = (await harness.log.inspect(sessionId))!;
    expect(after.actionExecution).toEqual({ kind: 'idle' });
    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'decision']);
  });

  test('an idempotent tool runs without an intent: mid-execution, the log folds to never-started', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const seen: FoldResult[] = [];
    const harness = await harnessFor(log.store, [probeTool(log, sessionId, seen, { idempotent: true })], [[CALL], 'done']);

    await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));

    expect(seen[0]!.actionExecution).toEqual({ kind: 'outstanding', neverStarted: ['tu-1'], outcomeUnknown: [] });
  });

  test('a call that suspends gets no intent, and the resume writes one before the seeded tool runs', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const seen: FoldResult[] = [];
    const gated = probeTool(log, sessionId, seen, {
      suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'confirm?' }), approved: () => true },
    });
    const harness = await harnessFor(log.store, [gated], [[CALL], 'done']);

    const paused = await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));

    expect(paused.outcome).toBe('suspended');
    expect(seen).toHaveLength(0);
    expect((await harness.log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['tu-1'] });

    const resumed = await drainTurn(harness.resume(sessionId, { decision: 'approve' }));

    expect(resumed.outcome).toBe('success');
    expect(seen[0]!.actionExecution).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-1'] });

    const after = (await harness.log.inspect(sessionId))!;
    expect(after.actionExecution).toEqual({ kind: 'idle' });
    expect(after.entries.every((entry) => !entry.id.includes('.'))).toBe(true);
  });

  test('actionIntent returns the staged seq, and a non-idempotent tool\'s execution sees it as ctx.intentSeq; an idempotent tool sees none', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: staged } = await log.create('agent', 'u1');
    const call: Message = { role: 'assistant', content: [{ type: 'tool_use', ...CALL }] };
    const writer = (await log.open(staged.sessionId))!.writer();
    appendMessage(writer, { role: 'user', content: [{ type: 'text', text: 'go' }] });
    const seq = writer.actionIntent(appendMessage(writer, call).id, [CALL.toolUseId]);
    (await writer.flush('commit'));

    expect(await intentSeqs(log)).toEqual([seq]);

    const other = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await other.create('agent', 'u1');
    const contexts = new Map<string, ExecutionContext>();
    const tools = [contextTool('effect', contexts), contextTool('lookup', contexts, { idempotent: true })];
    const batch: ToolCall[] = [{ name: 'effect', toolUseId: 'tu-1', input: {} }, { name: 'lookup', toolUseId: 'tu-2', input: {} }];

    const harness = await harnessFor(other.store, tools, [batch, 'done']);
    await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));

    const [intentSeq] = await intentSeqs(harness.log);
    expect(intentSeq).toBeNumber();
    expect(contexts.get('tu-1')!.intentSeq).toBe(intentSeq!);
    expect(contexts.get('tu-2')!.intentSeq).toBeUndefined();
  });

  test('a seeded execution after an immediate approval runs with the intent seq its resume wrote', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const contexts = new Map<string, ExecutionContext>();
    const gated = contextTool('probe', contexts, {
      suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'confirm?' }), approved: () => true },
    });
    const harness = await harnessFor(log.store, [gated], [[CALL], 'done']);

    await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));

    expect(await intentSeqs(harness.log)).toEqual([]);

    await drainTurn(harness.resume(sessionId, { decision: 'approve' }));

    const intents = await intentSeqs(harness.log);
    expect(intents).toHaveLength(1);
    expect(contexts.get('tu-1')!.intentSeq).toBe(intents[0]!);
  });

  test('a defer handoff body runs with the seq of the intent written before it', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const contexts = new Map<string, ExecutionContext>();
    const handoff = contextTool('probe', contexts, { suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'connecting you' }) } });

    const harness = await harnessFor(log.store, [handoff], [[CALL], 'done']);
    await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));

    const intents = await intentSeqs(harness.log);
    expect(intents).toHaveLength(1);
    expect(contexts.get('tu-1')!.intentSeq).toBe(intents[0]!);
  });

  test('every flush is on the stream as a progress event with its feed position: the batch lands as one transaction, each result as its own', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const harness = await harnessFor(log.store, [probeTool(log, sessionId, [])], [[CALL], 'done']);
    const appended = (await collect(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }).events)).flatMap((event) =>
      event.type === 'execution.progress' && event.message === 'session records appended'
        ? [{ kinds: [...(event.details!.kinds as string[])], slot: event.details!.slot, position: event.details!.position }]
        : [],
    );

    expect(appended).toEqual([
      { kinds: ['entry', 'entry', 'action-intent'], slot: 0, position: 2 },
      { kinds: ['entry'], slot: 0, position: 3 },
    ]);
  });

  test('a defer handoff runs its body under an intent: mid-body, the log folds to outcome-unknown, and the pause that follows folds clean', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const seen: FoldResult[] = [];
    const handoff = probeTool(log, sessionId, seen, { suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'connecting you' }) } });

    const harness = await harnessFor(log.store, [handoff], [[CALL], 'done']);
    const paused = await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));

    expect(paused.outcome).toBe('suspended');
    expect(seen[0]!.actionExecution).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-1'] });
    expect((await harness.log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['tu-1'] });
  });

  test('a result for a tool that is not idempotent flushes as it settles; idempotent results ride the batch flush', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const effect: ToolCall = { name: 'effect', toolUseId: 'tu-a', input: {} };
    const read: ToolCall = { name: 'read', toolUseId: 'tu-b', input: {} };

    // The batch settles in source order, so the call that should settle first goes first.
    async function turn(calls: ToolCall[]): Promise<string[][]> {
      const { session: { sessionId } } = await log.create('agent', 'u1');
      let openFirst = () => undefined as void;
      let openSecond = () => undefined as void;
      const first = new Promise<void>((resolve) => { openFirst = resolve; });
      const second = new Promise<void>((resolve) => { openSecond = resolve; });
      const tools = [gatedTool(calls[0]!.name, calls[0]!.name === 'read', first), gatedTool(calls[1]!.name, calls[1]!.name === 'read', second)];

      const harness = await harnessFor(log.store, tools, [calls, 'done']);
      const events = await eventsReacting(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }).events, (event) => {
        if (event.type === 'execution.started' && event.producer.name === calls[0]!.name) {
          openFirst();
          first.then(() => setTimeout(openSecond, 5));
        }
      });

      return flushKinds(events);
    }

    expect(await turn([effect, read])).toEqual([['entry', 'entry', 'action-intent'], ['entry'], ['entry']]);
    expect(await turn([read, effect])).toEqual([['entry', 'entry', 'action-intent'], ['entry', 'entry']]);
  });

  test('an aborted turn leaves a settled state record, not a session that reads as crashed', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const controller = new AbortController();
    const hang = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Runs until the turn is aborted.',
      schema: z.object({}),
      execute: (_input, ctx) => new Promise<string>((_resolve, reject) => { ctx.signal?.addEventListener('abort', () => reject(ctx.signal!.reason)); }),
    });
    const harness = await harnessFor(log.store, [hang], [[CALL], 'done']);

    const events = await eventsReacting(harness.turn({ input: 'go', sessionId, ownerId: 'u1', signal: controller.signal }).events, (event) => {
      if (event.type === 'execution.started' && event.producer.name === 'probe') {
        controller.abort('user left');
      }
    });

    expect(events.some((event) => event.type === 'execution.failed' && event.producer.kind === 'turn')).toBe(true);

    const after = (await harness.log.inspect(sessionId))!;
    expect(after.state).toBeDefined();
    expect(after.actionExecution).toEqual({ kind: 'idle' });
    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer']);
    expect(messageOf(after.entries[2]!)!.content[0]).toMatchObject({ type: 'tool_result', status: 'error' });
  });

  test('a throw while the batch resolves commits the decision with an error answer for every call, and the next turn runs nothing for it', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    let runs = 0;
    const brittle = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'A schema that throws.',
      schema: z.object({}).refine(() => {
        throw new Error('schema threw');
      }),
      execute: () => {
        runs += 1;

        return 'ok';
      },
    });
    const seen: Message[][] = [];
    const harness = await openHarness({ store: log.store, model: scriptedModel([[CALL, { ...CALL, toolUseId: 'tu-2' }], 'done'], seen), executables: [brittle] });

    const failed = await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
    const after = (await harness.log.inspect(sessionId))!;
    const next = await collect(harness.turn({ input: 'again', sessionId, ownerId: 'u1' }).events);

    expect(failed.outcome).toBe('failure');
    expect(after.actionExecution).toEqual({ kind: 'idle' });
    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'answer']);
    expect(after.entries.slice(2).map((entry) => messageOf(entry)!.content[0])).toEqual(['tu-1', 'tu-2'].map((toolUseId) => ({
      type: 'tool_result',
      toolUseId,
      status: 'error',
      content: [{ type: 'text', text: 'Action "probe" was not run: the turn failed or was closed before this call started.' }],
    })));
    expect(next.filter((event) => event.producer.kind === 'action')).toEqual([]);
    expect(runs).toBe(0);
    // The next turn's opening joins the answers' message, as the model is sent them.
    const [opening, decision, answers] = messagesOf(after.entries);
    expect(seen[1]!).toEqual([opening!, decision!, { role: 'user', content: [...answers!.content, { type: 'text', text: 'again' }] }]);
  });

  test('a turn left after the intent flush commits the decision, its intent and an error answer, with no compaction', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    let runs = 0;
    const slow = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Streams, then settles.',
      schema: z.object({}),
      stream: async function* (_input: unknown, ctx: ExecutableContext) {
        runs += 1;
        yield ctx.partial('working');
        await new Promise((resolve) => setTimeout(resolve, 20));

        return 'done';
      },
    });
    const harness = await harnessFor(log.store, [slow], [[CALL], 'done']);

    const events: RuntimeEvent[] = [];
    for await (const event of harness.turn({ input: 'go', sessionId, ownerId: 'u1' }).events) {
      events.push(event);

      if (event.type === 'execution.partial') {
        break;
      }
    }
    const after = (await harness.log.inspect(sessionId))!;
    const next = await collect(harness.turn({ input: 'again', sessionId, ownerId: 'u1' }).events);
    expect(await committedKinds(log)).toContain('action-intent');
    expect(await committedKinds(log)).not.toContain('compaction');
    expect(after.actionExecution).toEqual({ kind: 'idle' });
    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer']);
    expect(codeOf(after.entries[2]!)).toBe(CoreErrors.ACTION_OUTCOME_UNKNOWN.code);
    expect(messageOf(after.entries[2]!)!.content).toEqual([{
      type: 'tool_result',
      toolUseId: 'tu-1',
      status: 'error',
      content: [{ type: 'text', text: 'Action "probe" was interrupted: the turn failed or was closed before this call returned a result. Its outcome is unknown, and it was not run again.' }],
    }]);
    expect(next.filter((event) => event.producer.kind === 'action')).toEqual([]);
    expect(runs).toBe(1);
  });

  test('a turn left at a rejected call\'s event commits the rejection with the decision, with no compaction', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const harness = await harnessFor(log.store, [probeTool(log, sessionId, [])], [[{ name: 'nope', toolUseId: 'tu-nope', input: {} }, CALL], 'done']);

    const events: RuntimeEvent[] = [];
    for await (const event of harness.turn({ input: 'go', sessionId, ownerId: 'u1' }).events) {
      events.push(event);

      if (event.type === 'execution.started' && event.producer.name === 'nope') {
        break;
      }
    }
    const after = (await harness.log.inspect(sessionId))!;
    expect(await committedKinds(log)).not.toContain('compaction');
    expect(after.actionExecution).toEqual({ kind: 'idle' });
    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'answer']);
    expect(after.entries.slice(2).map((entry) => messageOf(entry)!.content[0])).toEqual([
      { type: 'tool_result', toolUseId: 'tu-nope', status: 'error', content: [{ type: 'text', text: 'Unknown executable: nope' }] },
      { type: 'tool_result', toolUseId: 'tu-1', status: 'error', content: [{ type: 'text', text: 'Action "probe" was not run: the turn failed or was closed before this call started.' }] },
    ]);
    expect(after.entries.slice(2).map(codeOf)).toEqual([CoreErrors.UNHANDLED.code, CoreErrors.CANCELLED.code]);
  });

  test('a turn left at the intent flush answers every call as not run, beside its committed intent', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const seen: FoldResult[] = [];
    const harness = await harnessFor(log.store, [probeTool(log, sessionId, seen)], [[CALL, { ...CALL, toolUseId: 'tu-2' }], 'done']);

    const events: RuntimeEvent[] = [];
    for await (const event of harness.turn({ input: 'go', sessionId, ownerId: 'u1' }).events) {
      events.push(event);

      if (event.type === 'execution.progress' && event.message === 'session records appended' && (event.details!.kinds as string[]).includes('action-intent')) {
        break;
      }
    }
    const after = (await harness.log.inspect(sessionId))!;

    expect(seen).toEqual([]);
    expect(await committedKinds(log)).toContain('action-intent');
    expect(await committedKinds(log)).not.toContain('compaction');
    expect(after.actionExecution).toEqual({ kind: 'idle' });
    expect(after.entries.slice(2).map((entry) => messageOf(entry)!.content[0])).toEqual(['tu-1', 'tu-2'].map((toolUseId) => ({
      type: 'tool_result',
      toolUseId,
      status: 'error',
      content: [{ type: 'text', text: 'Action "probe" was not run: the turn failed or was closed before this call started.' }],
    })));
  });

  test('a decision the writer refuses fails the turn with RECORD_TOO_LARGE, and the log holds just the user message', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const write = createExecutable({ name: 'probe', kind: 'action', description: 'Takes a body.', schema: z.object({ body: z.string() }), execute: () => 'ok' });
    const harness = await harnessFor(log.store, [write], [[{ ...CALL, input: { body: 'x'.repeat(MAX_RECORD_BYTES) } }], 'done']);

    const failed = await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
    const after = (await harness.log.inspect(sessionId))!;

    expect(failed.outcome).toBe('failure');
    expect(failed.error).toMatchObject({ code: CoreErrors.RECORD_TOO_LARGE.code });
    expect(messagesOf(after.entries)).toEqual([{ role: 'user', content: [{ type: 'text', text: 'go' }] }]);
  });

  test('a tool output over the record cap is answered cut: the turn completes, and the log, the model and afterActionExecution hold one answer', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const big = createExecutable({ name: 'probe', kind: 'action', description: 'Returns a big result.', schema: z.object({}), idempotent: true, execute: () => 'x'.repeat(MAX_RECORD_BYTES) });
    const seen: Message[][] = [];
    const hooked: { answer: Answer; last: SpineEntry }[] = [];
    const harness = await openHarness({
      store: log.store,
      model: scriptedModel([[CALL], 'done'], seen),
      executables: [big],
      on: { afterActionExecution: (context, outcome) => { hooked.push({ answer: outcome.answer, last: context.spine.at(-1)! }); } },
    });

    const result = await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
    const after = (await harness.log.inspect(sessionId))!;
    const stored = after.entries[2]!;
    const answerRow = (await log.store.read(sessionId))!.rows.find((row) => (JSON.parse(row.stored) as { entry?: string }).entry === 'answer')!;
    const cut: AnswerCut = { kind: 'clipped', cap: 'record', bytes: stored.cut!.bytes, limit: MAX_RECORD_BYTES };

    expect(result.outcome).toBe('success');
    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'decision']);
    expect([stored.output, stored.cut]).toEqual(['x'.repeat(MAX_RECORD_BYTES / 2), cut]);
    expect(Buffer.byteLength(answerRow.stored)).toBeLessThan(MAX_RECORD_BYTES);
    expect(seen[1]!.at(-1)!.content[0]).toEqual({ type: 'tool_result', toolUseId: CALL.toolUseId, status: 'success', content: [{ type: 'text', text: stored.output as string }, { type: 'text', text: `[truncated -- result exceeded the session record cap of ${MAX_RECORD_BYTES} bytes]` }] });
    expect(hooked.map(({ answer }) => answer)).toEqual([{ actionId: CALL.toolUseId, status: 'success', output: stored.output, cut }]);
    expect(hooked.map(({ last }) => [last.kind, last.output])).toEqual([['answer', stored.output]]);
  });

  test('a tool that is not idempotent with a result over the record cap leaves its call answered, not outstanding', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const big = createExecutable({ name: 'probe', kind: 'action', description: 'Returns a big result.', schema: z.object({}), execute: () => 'x'.repeat(MAX_RECORD_BYTES) });
    const harness = await harnessFor(log.store, [big], [[CALL], 'done']);

    await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
    const after = (await harness.log.inspect(sessionId))!;

    expect(await committedKinds(log)).toContain('action-intent');
    expect(after.actionExecution).toEqual({ kind: 'idle' });
    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'decision']);
  });

  test('the live transcript and the log agree after a turn with a structured-output instruction', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const harness = await openHarness({ store: log.store, model: chatModel({ provider: scriptedProvider([[CALL], '```json\n{"answer":1}\n```'], []), system: SYSTEM }), executables: [probeTool(log, sessionId, [])] });

    const result = await drainTurn(harness.turn({ input: 'go', sessionId, ownerId: 'u1', outputSchema: z.object({ answer: z.number() }) }));
    const stored = (await harness.log.get(sessionId))!;

    expect(result.structured).toEqual({ answer: 1 });
    expect(stored.spine.some((entry) => messageOf(entry)?.content.some((block) => block.type === 'text' && block.text.startsWith('Respond with valid JSON')) === true)).toBe(false);
    expect(stored.spine.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'decision']);
  });
});

/** `entries / 4` exchanges of one lookup and an answer, as the long-session perf test seeds. */
function exchanges(entries: number): Message[] {
  return Array.from({ length: entries / 4 }, (_, turn): Message[] => [
    { role: 'user', content: [{ type: 'text', text: `turn ${turn}` }] },
    { role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId: `seeded-${turn}`, input: {} }] },
    { role: 'user', content: [{ type: 'tool_result', toolUseId: `seeded-${turn}`, status: 'success', content: [{ type: 'text', text: 'ok' }] }] },
    { role: 'assistant', content: [{ type: 'text', text: 'done' }] },
  ]).flat();
}

const LOOP_CONFIG: LoopConfig = { budget: { maxIterations: 20, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 50, errorThreshold: 50 } };
const INDEX = /^\d+$/;
const ACT: Decision = { kind: 'act', actions: [{ name: 'lookup', input: {} }] };
const lookup = createExecutable({ name: 'lookup', kind: 'action', description: 'Answers at once.', schema: z.object({}), execute: async () => 'ok' });

/** Counts every index read of `array` while `on()` holds; the kernel sees the same array through it. */
function counted<T>(array: readonly T[], on: () => boolean, count: () => void): readonly T[] {
  return new Proxy(array, {
    get(target, key, receiver) {
      if (on() && typeof key === 'string' && INDEX.test(key)) {
        count();
      }

      return Reflect.get(target, key, receiver);
    },
  });
}

/** A session of `entries` messages, appended through a writer and committed, then held open for one more turn. */
async function heldSession(entries: number): Promise<{ log: SessionLog; open: OpenSession }> {
  const log = new SessionLog(memoryStore());
  const { session: { sessionId } } = await log.create('agent', 'u1');
  const open = (await log.open(sessionId))!;

  for (const message of exchanges(entries)) {
    appendMessage(open.writer(), message);
  }

  await open.writer().flush('commit');

  return { log, open };
}

interface TurnReads {
  /** From the loop's start to its first model call. */
  readonly start: number;
  /** From the first model call on. */
  readonly after: number;
  readonly terminal: RuntimeEvent['type'] | undefined;
}

/** Index reads of the live spine's arrays over a turn of act, act, finish on a session of `entries`: the writer's, or a bare spine's. */
async function readsOfTurn(entries: number, logged: boolean): Promise<TurnReads> {
  const writer = logged ? (await heldSession(entries)).open.writer() : undefined;
  const live = writer ?? spineOf(exchanges(entries));
  const reads = { start: 0, after: 0 };
  let phase: keyof typeof reads | undefined;
  let terminal: RuntimeEvent['type'] | undefined;

  function count(): void {
    reads[phase!] += 1;
  }

  const arrays = { entries: counted(live.entries, () => phase !== undefined, count) };
  const records: SessionWriter | undefined = writer && { ...writer, ...arrays };
  const spine: Spine = records ?? { ...live, ...arrays };
  appendMessage(spine, { role: 'user', content: [{ type: 'text', text: 'go' }] });
  const model = decisionProcess((call) => {
    phase = 'after';

    return call < 2 ? ACT : { kind: 'finish', text: 'done' };
  });
  phase = 'start';

  for await (const event of createLoop('turn').execute({ model, registry: new ExecutableRegistry([lookup]), config: LOOP_CONFIG, state: new LoopState({}), session: testSession, request: testRequest, ...(records ? { records } : { spine }) }, { executionId: 'test-exec' })) {
    if (event.producer.kind === 'turn') {
      terminal = event.type;
    }
  }

  return { ...reads, terminal };
}

/** Index reads of the messages a save is handed, over a session of `entries`, and how many it was handed. */
async function readsOfSave(entries: number): Promise<{ reads: number; handed: number }> {
  const { open } = await heldSession(entries);
  let reads = 0;
  const held = [...open.session.spine];
  const handed: SessionData = { ...open.session, spine: counted(held, () => true, function () {
    reads += 1;
  }) };

  await open.save(handed);

  return { reads, handed: held.length };
}

describe('a loop appends instead of syncing', () => {
  // Before its first call a loop read its transcript for the model state's fold, the held ids and,
  // under a log, the first sync's compare: 3,003 reads at 1,000 entries, 2,002 bare. The fold is left.
  for (const logged of [true, false]) {
    test(`${logged ? 'with records' : 'bare'}, reads each live message once before the first call, for the model state's fold`, async () => {
      const turn = await readsOfTurn(1_000, logged);

      expect([turn.terminal, turn.start]).toEqual(['execution.completed', 1_001]);
    });
  }

  // Each sync used to compare the transcript from its last verified message: 5 reads at either
  // size. Each tool phase now reads one entry per answer it appended (one here), which the model
  // state folds. The repeat check reads the spine's call ids, never its entries.
  for (const logged of [true, false]) {
    test(`${logged ? 'with records' : 'bare'}, reads one index of the live spine per tool phase after the first call, at 10,000 entries as at 1,000`, async () => {
      const small = await readsOfTurn(1_000, logged);
      const large = await readsOfTurn(10_000, logged);

      expect([small.terminal, large.terminal]).toEqual(['execution.completed', 'execution.completed']);
      expect([small.after, large.after]).toEqual([2, 2]);
    });
  }

  // The save compared every message it was handed with the cursor's: 10,000 reads at 10,000 entries.
  test('a save reads no index of the messages it is handed: the writer already staged them', async () => {
    expect(await readsOfSave(10_000)).toEqual({ reads: 0, handed: 10_000 });
  });
});
