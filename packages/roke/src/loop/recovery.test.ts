import { describe, expect, spyOn, test } from 'bun:test';
import { z } from 'zod';
import type { TurnResult, Answer, ApprovalDecision, Executable, ExecutionContext, RuntimeEvent } from '../core/index.js';
import type { Message, ToolResultBlock } from '../chat/index.js';
import { CoreErrors, toRuntimeError } from '../core/index.js';
import { validateMessageStructure, messageOf, messagesOf } from '../chat/index.js';
import { createExecutable } from '../runtime/index.js';
import { SessionLog, sqliteStore, memoryStore } from '../session/index.js';
import type { CommitPolicy, SqliteStore } from '../session/index.js';
import { Database } from '../session/sqlite.js';
import { openHarness } from '../harness/index.js';
import { BRANCH_SUMMARY_TEXT_CHARS, BRANCH_SUMMARY_ACTIONS, RECOVERY_MESSAGE } from './recovery.js';
import { userText } from '../runtime/session-fold.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { progressEvents } from './pause.fixtures.js';
import { TURN_LEFT_CAUSE } from './pipeline.js';
import { refusedResult } from '../runtime/index.js';
import { bodiesOf, codeOf, drain, saveWith, scriptedModel, toolResultsIn, writeContinuation, writeInterruptedTurn } from './test-helpers.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';

const CALL: ToolCall = { name: 'probe', toolUseId: 'tu-1', input: {} };

function probeTool(ran: string[], options: { idempotent?: boolean; gated?: boolean; handoff?: boolean } = {}): Executable {
  return createExecutable({
    name: 'probe',
    kind: 'action',
    description: 'Records that it ran.',
    schema: z.object({}),
    idempotent: options.idempotent,
    suspend: options.gated
      ? { willSuspend: () => ({ mode: 'immediate' as const, value: 'confirm?' }), approved: () => true }
      : options.handoff ? { willSuspend: () => ({ mode: 'defer' as const, value: 'connecting you' }) } : undefined,
    execute: (_input, ctx) => {
      ran.push(ctx.actionId ?? '?');

      return 'probe ran';
    },
  });
}

async function harnessFor(log: SessionLog<SqliteStore>, tools: Executable[], seen: Message[][]) {
  return openHarness({
    store: log.store,
    model: scriptedModel(['done'], seen),
    executables: tools,
  });
}

function textOf(result: ToolResultBlock): string {
  return result.content.map((block) => (block.type === 'text' ? block.text : '')).join('');
}

describe('recovery after an interrupted turn', () => {
  test('a turn left once recovery has answered its calls still commits its opening after the answers, with its request settled', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL] });
    const harness = await harnessFor(log, [probeTool([])], []);
    const turn = harness.turn({ input: 'again', sessionId, ownerId: 'u1', requestId: 'req-2' });

    for await (const event of turn.events) {
      if (event.type === 'execution.progress' && event.message === RECOVERY_MESSAGE) {
        break;
      }
    }

    await turn.committed;
    const after = (await new SessionLog(log.store).inspect(sessionId))!;

    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'opening']);
    expect(after.entries.at(-1)).toMatchObject({ kind: 'opening', requestId: 'req-2', input: 'again' });
    expect(after.requests.settled.get('req-2')).toMatchObject({ result: { outcome: 'failure' } });
  });

  test('a turn left before it appended its opening commits it, though the exchange it continues opened with the same input', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL] });
    const harness = await harnessFor(log, [probeTool([])], []);
    const turn = harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'req-2' });

    for await (const event of turn.events) {
      void event;
      break;
    }

    await turn.committed;
    const after = (await new SessionLog(log.store).inspect(sessionId))!;

    expect(after.entries.map((entry) => [entry.kind, entry.input, entry.requestId])).toEqual([
      ['opening', 'go', undefined],
      ['decision', undefined, undefined],
      ['answer', undefined, undefined],
      ['opening', 'go', 'req-2'],
    ]);
  });

  test('a turn left before recovery answered its calls answers each still-open call as interrupted, then commits its opening, and a cold fold agrees', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL] });
    const failingGate = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Its gate throws.',
      schema: z.object({}),
      suspend: { willSuspend: () => { throw new Error('gate down'); } },
      execute: () => 'probe ran',
    });
    const harness = await harnessFor(log, [failingGate], []);
    const turn = harness.turn({ input: 'again', sessionId, ownerId: 'u1', requestId: 'req-2' });

    for await (const event of turn.events) {
      void event;
      break;
    }

    await turn.committed;
    const after = (await new SessionLog(log.store).inspect(sessionId))!;

    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'opening']);
    const [answered] = messageOf(after.entries[2]!)!.content as ToolResultBlock[];
    expect(answered).toMatchObject({ toolUseId: 'tu-1', status: 'error' });
    expect(codeOf(after.entries[2]!)).toBe(CoreErrors.ACTION_OUTCOME_UNKNOWN.code);
    expect(textOf(answered!)).toContain(TURN_LEFT_CAUSE);
    expect(after.entries[3]).toMatchObject({ kind: 'opening', requestId: 'req-2', input: 'again' });
    expect(after.actionExecution).toEqual({ kind: 'idle' });
    expect(after.requests.settled.get('req-2')).toMatchObject({ result: { outcome: 'failure' } });
    expect((await log.get(sessionId))!.spine.map((entry) => entry.id)).toEqual(after.entries.map((entry) => entry.id));
  });

  test('a resume left at its first event answers a denied call with its decision and an approved one as interrupted, then commits its opening', async () => {
    const send = createExecutable({ name: 'send', kind: 'action', description: 'Sends.', schema: z.object({}), execute: () => 'sent' });
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[{ name: 'send', toolUseId: 'tu-A', input: {} }, { name: 'send', toolUseId: 'tu-B', input: {} }], 'done']),
      executables: [send],
      on: { beforeActionExecution: () => ({ decision: 'approve', message: 'send?' }) },
      approval: {
        approved: (_payload, call): ApprovalDecision => (call.id === 'tu-A' ? { kind: 'allow' } : { kind: 'deny', message: 'not that one' }),
        toInput: () => 'the reviewer said so',
      },
    });
    const paused = await drain(harness.turn({ input: 'send them' }));
    const resume = harness.resume(paused.sessionId, 'go');

    for await (const event of resume.events) {
      void event;
      break;
    }

    await resume.committed;
    const after = (await new SessionLog(harness.log.store).inspect(paused.sessionId))!;
    const answers = after.entries.filter((entry) => entry.kind === 'answer').map((entry) => messageOf(entry)!.content[0] as ToolResultBlock);
    expect(after.entries.filter((entry) => entry.kind === 'answer').map(codeOf)).toEqual([CoreErrors.ACTION_OUTCOME_UNKNOWN.code, CoreErrors.RESUME_REJECTED.code]);

    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'answer', 'opening']);
    expect(answers.map((answer) => [answer.toolUseId, answer.status])).toEqual([['tu-A', 'error'], ['tu-B', 'error']]);
    expect(textOf(answers[0]!)).toContain(TURN_LEFT_CAUSE);
    expect(textOf(answers[1]!)).toContain('not that one');
    expect(after.entries.at(-1)).toMatchObject({ kind: 'opening', input: 'the reviewer said so' });
    expect(after.actionExecution).toEqual({ kind: 'idle' });
    expect((await harness.log.get(paused.sessionId))!.spine.map((entry) => entry.id)).toEqual(after.entries.map((entry) => entry.id));
  });

  test('a call with an intent and no result is answered as interrupted, not re-run, and the model sees it', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL], intent: ['tu-1'] });
    const ran: string[] = [];
    const seen: Message[][] = [];

    const result = await drain((await harnessFor(log, [probeTool(ran)], seen)).turn({ input: 'again', sessionId, ownerId: 'u1' }));

    expect(result.outcome).toBe('success');
    expect(ran).toEqual([]);
    // The answer and the turn's opening reach the model as one user message, as chat sends an answer's neighbours.
    expect(seen[0]!.map((m) => m.role)).toEqual(['user', 'assistant', 'user']);
    expect(seen[0]![2]!.content.map((block) => block.type)).toEqual(['tool_result', 'text']);

    const [interrupted] = toolResultsIn(seen[0]!);
    expect(interrupted!.toolUseId).toBe('tu-1');
    expect(interrupted!.status).toBe('error');
    expect(textOf(interrupted!)).toBe('Action "probe" was interrupted: the process ended before this call returned a result. Its outcome is unknown, and it was not run again.');

    const after = (await log.inspect(sessionId))!;
    expect(after.actionExecution).toEqual({ kind: 'idle' });
    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'opening', 'decision']);
    expect(after.entries.every((entry) => !entry.id.includes('.'))).toBe(true);
  });

  test('a never-started call runs once through the tool path, and the stream reports what recovery did', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL] });
    const ran: string[] = [];
    const seen: Message[][] = [];
    const recovered: unknown[] = [];
    const kinds: string[][] = [];

    for await (const event of (await harnessFor(log, [probeTool(ran, { idempotent: true })], seen)).turn({ input: 'again', sessionId, ownerId: 'u1' }).events) {
      if (event.type === 'execution.progress' && event.message === RECOVERY_MESSAGE) {
        recovered.push(event.details!.recovered);
      }

      if (event.type === 'execution.progress' && event.message === 'session records appended') {
        kinds.push([...(event.details!.kinds as string[])]);
      }
    }

    expect(ran).toEqual(['tu-1']);
    expect(recovered).toEqual([{ ran: ['tu-1'], interrupted: [], notRun: [], branches: [] }]);
    expect(kinds).toEqual([['entry']]);

    const [probe] = toolResultsIn(seen[0]!);
    expect(probe!.status).toBe('success');
    expect(textOf(probe!)).toBe('probe ran');
    expect((await log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'idle' });
  });

  test('a never-started call on a tool that is not idempotent runs under an intent, like a live batch', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL] });
    const ran: string[] = [];
    const kinds: string[][] = [];

    for await (const event of (await harnessFor(log, [probeTool(ran)], [])).turn({ input: 'again', sessionId, ownerId: 'u1' }).events) {
      if (event.type === 'execution.progress' && event.message === 'session records appended') {
        kinds.push([...(event.details!.kinds as string[])]);
      }
    }

    expect(ran).toEqual(['tu-1']);
    expect(kinds).toEqual([['action-intent'], ['entry']]);
  });

  test('a never-started call recovery runs under an intent sees that intent\'s seq as ctx.intentSeq; an idempotent one sees none', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL, { name: 'lookup', toolUseId: 'tu-2', input: {} }] });
    const contexts = new Map<string, ExecutionContext>();
    const tools = [false, true].map((idempotent) => createExecutable({
      name: idempotent ? 'lookup' : 'probe',
      kind: 'action',
      description: 'Records the context it ran with.',
      schema: z.object({}),
      idempotent,
      execute: (_input, ctx) => {
        contexts.set(ctx.actionId!, ctx);

        return 'ran';
      },
    }));

    await drain((await harnessFor(log, tools, [])).turn({ input: 'again', sessionId, ownerId: 'u1' }));

    const page = await log.store.changes(0, { after: 0 });
    const intents = page.kind === 'changes'
      ? page.changes.flatMap((change) => (change.kind === 'records' ? change.records.filter((record) => record.kind === 'action-intent') : []))
      : [];

    expect(intents).toHaveLength(1);
    expect(contexts.get('tu-1')!.intentSeq).toBe(intents[0]!.seq);
    expect(contexts.get('tu-2')!.intentSeq).toBeUndefined();
  });

  test('a never-started idempotent call is rerun under the logged call\'s action id and the session\'s id, which aroundActionCall and the body both see', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL] });
    const keys: Array<{ seenBy: string; sessionId?: string; actionId?: string }> = [];
    const probe = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Records the key it ran under.',
      schema: z.object({}),
      idempotent: true,
      execute: (_input, ctx) => {
        keys.push({ seenBy: 'body', sessionId: ctx.sessionId, actionId: ctx.actionId });

        return 'ran';
      },
    });
    const harness = await openHarness({
      store: log.store,
      model: scriptedModel(['done'], []),
      executables: [probe],
      on: {
        aroundActionCall(ctx, call, next) {
          keys.push({ seenBy: 'aroundActionCall', sessionId: ctx.sessionId, actionId: call.actionId });

          return next(call);
        },
      },
    });

    await drain(harness.turn({ input: 'again', sessionId, ownerId: 'u1' }));

    expect(keys).toEqual([
      { seenBy: 'aroundActionCall', sessionId, actionId: CALL.toolUseId },
      { seenBy: 'body', sessionId, actionId: CALL.toolUseId },
    ]);
  });

  test('a batch that settled in part merges its recovered results into the results it already has', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const other: ToolCall = { name: 'probe', toolUseId: 'tu-2', input: {} };
    await writeInterruptedTurn(log, sessionId, { calls: [CALL, other], intent: ['tu-1', 'tu-2'], settled: ['tu-1'] });
    const seen: Message[][] = [];
    const events: RuntimeEvent[] = [];

    for await (const event of (await harnessFor(log, [probeTool([])], seen)).turn({ input: 'again', sessionId, ownerId: 'u1' }).events) {
      events.push(event);
    }

    expect(seen[0]!.map((m) => m.role)).toEqual(['user', 'assistant', 'user']);
    expect(toolResultsIn(seen[0]!).map((result) => [result.toolUseId, result.status])).toEqual([['tu-1', 'success'], ['tu-2', 'error']]);

    const after = (await log.inspect(sessionId))!;
    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'answer', 'opening', 'decision']);
    expect(messagesOf(after.entries.slice(0, -1))).toEqual(seen[0]!);
    expect(after.entries.every((entry) => !entry.id.includes('.'))).toBe(true);
    expect((await log.store.read(sessionId))!.rows.map((row) => row.kind)).not.toContain('compaction');
  });

  test('a never-started call on a tool that gates on confirmation is not run: the pause that would have asked was never written', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL] });
    const ran: string[] = [];
    const seen: Message[][] = [];
    const recovered: unknown[] = [];

    for await (const event of (await harnessFor(log, [probeTool(ran, { gated: true })], seen)).turn({ input: 'again', sessionId, ownerId: 'u1' }).events) {
      if (event.type === 'execution.progress' && event.message === RECOVERY_MESSAGE) {
        recovered.push(event.details!.recovered);
      }
    }

    expect(ran).toEqual([]);
    expect(recovered).toEqual([{ ran: [], interrupted: ['tu-1'], notRun: [], branches: [] }]);
    expect(textOf(toolResultsIn(seen[0]!)[0]!)).toContain('requires confirmation');
  });

  test('a willSuspend that throws during recovery rejects the call as the live batch would: a hook-error result, never run', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL] });
    const ran: string[] = [];
    const seen: Message[][] = [];
    const events: RuntimeEvent[] = [];
    const exploding = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Cannot decide.',
      schema: z.object({}),
      suspend: { willSuspend: () => { throw new Error('policy service down'); }, approved: () => true },
      execute: () => {
        ran.push('tu-1');

        return 'probe ran';
      },
    });

    for await (const event of (await harnessFor(log, [exploding], seen)).turn({ input: 'again', sessionId, ownerId: 'u1' }).events) {
      events.push(event);
    }

    expect(ran).toEqual([]);
    expect(progressEvents(events, 'hook error').map((event) => event.details?.hookPoint)).toEqual(['willSuspend']);
    expect(events.filter((event) => event.producer.kind === 'action').map((event) => event.type)).toEqual(['execution.started', 'execution.failed']);
    expect(progressEvents(events, RECOVERY_MESSAGE)[0]?.details?.recovered).toEqual({ ran: [], interrupted: ['tu-1'], notRun: [], branches: [] });
    const [probe] = toolResultsIn(seen[0]!);
    expect(probe!.status).toBe('error');
    expect(textOf(probe!)).toBe('Action blocked by hook error');
  });

  test('a tool that gates only some inputs is asked per call: the ungated call runs, the gated one is answered', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [{ name: 'probe', toolUseId: 'tu-1', input: { dangerous: true } }, { name: 'probe', toolUseId: 'tu-2', input: { dangerous: false } }] });
    const ran: string[] = [];
    const seen: Message[][] = [];
    const recovered: unknown[] = [];
    const gatesSome = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Gates on dangerous input.',
      schema: z.object({ dangerous: z.boolean() }),
      idempotent: true,
      suspend: { willSuspend: (input) => (input.dangerous ? { mode: 'immediate' as const, value: 'confirm?' } : false), approved: () => true },
      execute: (_input, ctx) => {
        ran.push(ctx.actionId ?? '?');

        return 'probe ran';
      },
    });

    for await (const event of (await harnessFor(log, [gatesSome], seen)).turn({ input: 'again', sessionId, ownerId: 'u1' }).events) {
      if (event.type === 'execution.progress' && event.message === RECOVERY_MESSAGE) {
        recovered.push(event.details!.recovered);
      }
    }

    expect(ran).toEqual(['tu-2']);
    expect(recovered).toEqual([{ ran: ['tu-2'], interrupted: ['tu-1'], notRun: [], branches: [] }]);
    expect(toolResultsIn(seen[0]!).map((result) => [result.toolUseId, result.status])).toEqual([['tu-1', 'error'], ['tu-2', 'success']]);
  });

  test('a tool whose schema defaults the approval flag is gated in recovery, not run', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [{ name: 'danger', toolUseId: 'tu-1', input: {} }] });
    const ran: string[] = [];
    const seen: Message[][] = [];
    const danger = createExecutable({
      name: 'danger',
      kind: 'action',
      description: 'Gates unless told otherwise.',
      schema: z.object({ approvalRequired: z.boolean().default(true) }),
      suspend: { willSuspend: (input) => (input.approvalRequired ? { mode: 'immediate' as const, value: 'confirm?' } : false), approved: () => true },
      execute: (_input, ctx) => {
        ran.push(ctx.actionId ?? '?');

        return 'danger ran';
      },
    });

    await drain((await harnessFor(log, [danger], seen)).turn({ input: 'again', sessionId, ownerId: 'u1' }));

    expect(ran).toEqual([]);
    expect(toolResultsIn(seen[0]!).map((result) => [result.toolUseId, result.status])).toEqual([['tu-1', 'error']]);
  });

  test('a defer body that crashed before its pause landed is outcome-unknown: answered as interrupted, never re-run', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL], intent: ['tu-1'] });
    const ran: string[] = [];
    const seen: Message[][] = [];
    const recovered: unknown[] = [];

    for await (const event of (await harnessFor(log, [probeTool(ran, { handoff: true })], seen)).turn({ input: 'again', sessionId, ownerId: 'u1' }).events) {
      if (event.type === 'execution.progress' && event.message === RECOVERY_MESSAGE) {
        recovered.push(event.details!.recovered);
      }
    }

    expect(ran).toEqual([]);
    expect(recovered).toEqual([{ ran: [], interrupted: ['tu-1'], notRun: [], branches: [] }]);
    expect(textOf(toolResultsIn(seen[0]!)[0]!)).toContain('outcome is unknown');
  });

  test('a tool failure during recovery is an ordinary error result, and the turn completes', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL] });
    const failing = createExecutable({ name: 'probe', kind: 'action', description: 'Throws.', schema: z.object({}), idempotent: true, execute: () => { throw new Error('disk on fire'); } });
    const seen: Message[][] = [];

    const result = await drain((await harnessFor(log, [failing], seen)).turn({ input: 'again', sessionId, ownerId: 'u1' }));

    expect(result.outcome).toBe('success');
    const [probe] = toolResultsIn(seen[0]!);
    expect(probe!.status).toBe('error');
    expect(textOf(probe!)).toContain('disk on fire');
  });

  test('a pause outranks recovery: a new message on a paused session is refused without touching the gated call', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const ran: string[] = [];
    const harness = await openHarness({
      store: log.store,
      model: scriptedModel([[CALL], 'done'], []),
      executables: [probeTool(ran, { gated: true })],
    });

    const paused = await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
    expect(paused.outcome).toBe('suspended');

    const events: string[] = [];
    for await (const event of harness.turn({ input: 'again', sessionId, ownerId: 'u1' }).events) {
      events.push(event.type === 'execution.progress' ? event.message : event.type);
    }

    expect(events).toEqual(['control.suspended']);
    expect(ran).toEqual([]);
    expect((await log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['tu-1'] });
  });

  test('a pause must hold every unanswered call: the log refuses one that omits a call, and takes one that names both', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [CALL, { name: 'probe', toolUseId: 'tu-2', input: {} }] });
    const session = (await log.get(sessionId))!;
    session.pauseMetadata = { reason: 'immediate', timestamp: Date.now(), calls: [{ actionId: 'tu-1', actionName: 'probe', actionInput: {}, value: 'confirm?' }], terminationMessage: 'awaits confirmation' };

    await expect(log.save(session)).rejects.toMatchObject({ code: 'SESSION_LOG_CORRUPT', details: { reason: 'pause-call-mismatch' } });

    session.pauseMetadata = { reason: 'immediate', timestamp: Date.now(), calls: [{ actionId: 'tu-1', actionName: 'probe', actionInput: {} }, { actionId: 'tu-2', actionName: 'probe', actionInput: {} }], terminationMessage: 'awaits confirmation' };
    await log.save(session);

    expect((await log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['tu-1', 'tu-2'] });
  });
});

describe('recovery of a request that ended', () => {
  const LOOKUP: ToolCall = { name: 'lookup', toolUseId: 'tu-1', input: {} };
  const UNSAFE: ToolCall = { name: 'probe', toolUseId: 'tu-2', input: {} };
  const NOT_RUN = 'Action "lookup" was not run again: the request that made this call ended before its result was recorded.';

  function lookupTool(ran: string[]): Executable {
    return createExecutable({ name: 'lookup', kind: 'action', description: 'Records that it ran.', schema: z.object({}), idempotent: true, execute: (_input, ctx) => {
      ran.push(ctx.actionId ?? '?');

      return 'lookup ran';
    } });
  }

  /** The batch a cancelled turn left: an idempotent lookup and an unsafe probe under an intent, opened by `req-1`. */
  async function cancelledBatch(owner: 'settled' | 'halted' | 'live'): Promise<{ log: SessionLog<SqliteStore>; sessionId: string }> {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await log.admit(sessionId, { requestId: 'req-1', input: { kind: 'input', input: 'go' } });
    await writeInterruptedTurn(log, sessionId, { calls: [LOOKUP, UNSAFE], intent: ['tu-2'], requestId: 'req-1' });

    if (owner !== 'live') {
      await log.halt(sessionId, { action: 'cancel', reason: 'operator' });
    }

    if (owner === 'settled') {
      await log.settle(sessionId, { requestId: 'req-1', attempt: 1, result: refusedResult(sessionId, toRuntimeError(CoreErrors.CANCELLED.create('Turn cancelled: operator'))) });
    }

    return { log, sessionId };
  }

  test.each(['settled', 'halted'] as const)('a never-started call whose request was %s is answered as not run, the intent-covered one as interrupted, and no body runs', async (owner) => {
    const { log, sessionId } = await cancelledBatch(owner);
    const ran: string[] = [];
    const seen: Message[][] = [];
    const events: RuntimeEvent[] = [];

    for await (const event of (await harnessFor(log, [lookupTool(ran), probeTool(ran)], seen)).turn({ input: 'next', sessionId, ownerId: 'u1', requestId: 'req-2' }).events) {
      events.push(event);
    }

    const results = new Map(toolResultsIn(seen[0]!).map((result) => [result.toolUseId, result]));

    expect(ran).toEqual([]);
    expect(progressEvents(events, RECOVERY_MESSAGE)[0]?.details?.recovered).toEqual({ ran: [], interrupted: ['tu-2'], notRun: ['tu-1'], branches: [] });
    expect([results.get('tu-1')!.status, textOf(results.get('tu-1')!)]).toEqual(['error', NOT_RUN]);
    expect(textOf(results.get('tu-2')!)).toStartWith('Action "probe" was interrupted');
    expect(seen[0]!.map((m) => m.role)).toEqual(['user', 'assistant', 'user']);
    expect(validateMessageStructure(seen[0]!)).toEqual([]);
    expect((await log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'idle' });
  });

  test('a never-started call whose request is still live runs once, as before', async () => {
    const { log, sessionId } = await cancelledBatch('live');
    const ran: string[] = [];

    await drain((await harnessFor(log, [lookupTool(ran), probeTool(ran)], [])).turn({ input: 'next', sessionId, ownerId: 'u1', requestId: 'req-2' }));

    expect(ran).toEqual(['tu-1']);
  });
});

describe('recovery of a resumed exchange', () => {
  const GATED: ToolCall = { name: 'probe', toolUseId: 'tu-1', input: {} };
  const LOOKUP: ToolCall = { name: 'lookup', toolUseId: 'tu-2', input: {} };
  const NOT_RUN = 'Action "lookup" was not run again: the request that made this call ended before its result was recorded.';
  const PAUSE = { reason: 'immediate', timestamp: 1, calls: [{ actionId: 'tu-1', actionName: 'probe', actionInput: {}, value: 'confirm?' }], terminationMessage: 'awaits confirmation' } as const;

  function idempotentLookup(ran: string[]): Executable {
    return createExecutable({ name: 'lookup', kind: 'action', description: 'Records that it ran.', schema: z.object({}), idempotent: true, execute: (_input, ctx) => {
      ran.push(ctx.actionId ?? '?');

      return 'lookup ran';
    } });
  }

  async function nextTurn(log: SessionLog<SqliteStore>, sessionId: string, requestId: string) {
    const ran: string[] = [];
    const seen: Message[][] = [];
    const harness = await harnessFor(log, [probeTool(ran, { gated: true }), idempotentLookup(ran)], seen);
    const events = await collect(harness.turn({ input: 'next', sessionId, ownerId: 'u1', requestId }).events);

    const recovered = progressEvents(events, RECOVERY_MESSAGE)[0]?.details?.recovered;

    return { ran, seen, recovered, results: new Map(toolResultsIn(seen[0] ?? []).map((result) => [result.toolUseId, result])) };
  }

  /** A turn paused on the gated `tu-1`, tagged `req-1` or bare, then claimed by `req-r` and continued into an idempotent `tu-2` that never started. */
  async function claimedExchange(pausedBy: 'req-1' | undefined): Promise<{ log: SessionLog<SqliteStore>; sessionId: string }> {
    const store = sqliteStore({ dir: ':memory:' });
    const seed = new SessionLog(store);
    const harness = await openHarness({ store, model: scriptedModel([[GATED]], []), executables: [probeTool([], { gated: true })] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');

    if (pausedBy) {
      await harness.log.admit(sessionId, { requestId: pausedBy, input: { kind: 'input', input: 'go' } });
    }

    expect((await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: pausedBy }))).outcome).toBe('suspended');
    await harness.log.admit(sessionId, { requestId: 'req-r', input: { kind: 'resume', payload: 'yes' } });
    expect(await harness.log.claimResume(sessionId, { requestId: 'req-r' })).toBe(true);
    await writeContinuation(harness.log, sessionId, { results: ['tu-1'], calls: [LOOKUP] });

    return { log: seed, sessionId };
  }

  test('a live resume keeps its calls: they run, and nothing says the request ended', async () => {
    const { log, sessionId } = await claimedExchange('req-1');
    const turn = await nextTurn(log, sessionId, 'req-2');

    expect(turn.ran).toEqual(['tu-2']);
    expect(turn.recovered).toEqual({ ran: ['tu-2'], interrupted: [], notRun: [], branches: [] });
    expect(validateMessageStructure(turn.seen[0]!)).toEqual([]);
    expect((await log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'idle' });
  });

  test('a cancelled resume redelivered after its claim erases nothing: its calls are not run', async () => {
    const { log, sessionId } = await claimedExchange(undefined);
    await log.halt(sessionId, { action: 'cancel', reason: 'operator' });
    const harness = await harnessFor(log, [probeTool([], { gated: true })], []);
    const resumed = await drain(harness.resume(sessionId, 'yes', { requestId: 'req-r' }));

    expect(resumed.error).toMatchObject({ code: CoreErrors.CANCELLED.code });

    const turn = await nextTurn(log, sessionId, 'req-3');

    expect(turn.ran).toEqual([]);
    expect(turn.recovered).toEqual({ ran: [], interrupted: [], notRun: ['tu-2'], branches: [] });
    expect(textOf(turn.results.get('tu-2')!)).toBe(NOT_RUN);
  });

  test('a halted new request\'s commit erases nothing', async () => {
    const { log, sessionId } = await claimedExchange(undefined);
    await log.admit(sessionId, { requestId: 'req-2', input: { kind: 'input', input: 'next' } });
    await log.halt(sessionId, { action: 'cancel', reason: 'operator' });
    const harness = await harnessFor(log, [probeTool([], { gated: true })], []);
    const halted = await drain(harness.turn({ input: 'next', sessionId, ownerId: 'u1', requestId: 'req-2' }));

    expect(halted.error).toMatchObject({ code: CoreErrors.CANCELLED.code });

    const turn = await nextTurn(log, sessionId, 'req-3');

    expect(turn.ran).toEqual([]);
    expect(turn.recovered).toEqual({ ran: [], interrupted: [], notRun: ['tu-2'], branches: [] });
  });

  test('a turn-end save that settles the resume erases nothing', async () => {
    const { log, sessionId } = await claimedExchange(undefined);
    const failure = refusedResult(sessionId, toRuntimeError(CoreErrors.CANCELLED.create('Turn cancelled: operator')));

    await log.save((await log.get(sessionId))!, { settle: { requestId: 'req-r', attempt: 1, result: failure } });

    const turn = await nextTurn(log, sessionId, 'req-3');

    expect(turn.ran).toEqual([]);
    expect(turn.recovered).toEqual({ ran: [], interrupted: [], notRun: ['tu-2'], branches: [] });
  });

  test.each([undefined, 'req-1'] as const)('a cancelled resume\'s calls do not run, with no state between, whether the pause was tagged (%s) or not', async (pausedBy) => {
    const { log, sessionId } = await claimedExchange(pausedBy);
    await log.halt(sessionId, { action: 'cancel', reason: 'operator' });

    const turn = await nextTurn(log, sessionId, 'req-2');

    expect(turn.ran).toEqual([]);
    expect(turn.recovered).toEqual({ ran: [], interrupted: [], notRun: ['tu-2'], branches: [] });
  });

  test('the latest claim owns the tail: a second pause and resume of the exchange is owed by the second resume', async () => {
    const store = sqliteStore({ dir: ':memory:' });
    const seed = new SessionLog(store);
    const harness = await openHarness({ store, model: scriptedModel([[GATED]], []), executables: [probeTool([], { gated: true })] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    await harness.log.admit(sessionId, { requestId: 'req-1', input: { kind: 'input', input: 'go' } });
    expect((await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'req-1' }))).outcome).toBe('suspended');
    await harness.log.admit(sessionId, { requestId: 'req-r', input: { kind: 'resume', payload: 'yes' } });
    await harness.log.claimResume(sessionId, { requestId: 'req-r' });
    await writeContinuation(harness.log, sessionId, { results: ['tu-1'], calls: [{ name: 'probe', toolUseId: 'tu-3', input: {} }] });

    const paused = (await harness.log.get(sessionId))!;
    paused.pauseMetadata = { ...PAUSE, calls: [{ ...PAUSE.calls[0], actionId: 'tu-3' }] };
    const suspended = { text: 'Waiting', stopReason: 'finished', outcome: 'suspended', metadata: { iterations: 1, elapsedMs: 1 } } as unknown as TurnResult;
    await harness.log.save(paused, { settle: { requestId: 'req-r', attempt: 1, result: suspended } });
    await harness.log.admit(sessionId, { requestId: 'req-r2', input: { kind: 'resume', payload: 'yes' } });
    expect(await harness.log.claimResume(sessionId, { requestId: 'req-r2' })).toBe(true);
    expect((await harness.log.inspect(sessionId))!.resumed!.requestId).toBe('req-r2');
    harness.log.evict(sessionId);

    const turn = await nextTurn(seed, sessionId, 'req-3');

    expect(turn.recovered).toMatchObject({ notRun: [] });
    expect((turn.recovered as { interrupted: string[] }).interrupted).toEqual(['tu-3']);
  });

  test('guard: a later exchange is its opening\'s, not a stale claim\'s', async () => {
    const { log, sessionId } = await claimedExchange(undefined);
    await log.halt(sessionId, { action: 'cancel', reason: 'operator' });
    await log.settle(sessionId, { requestId: 'req-r', attempt: 1, result: refusedResult(sessionId, toRuntimeError(CoreErrors.CANCELLED.create('Turn cancelled: operator'))) });
    await log.admit(sessionId, { requestId: 'req-3', input: { kind: 'input', input: 'next' } });
    await writeContinuation(log, sessionId, { results: ['tu-2'], opening: 'req-3', calls: [{ name: 'lookup', toolUseId: 'tu-9', input: {} }] });

    const turn = await nextTurn(log, sessionId, 'req-4');

    expect(turn.ran).toEqual(['tu-9']);
    expect(turn.recovered).toEqual({ ran: ['tu-9'], interrupted: [], notRun: [], branches: [] });
  });
});

const RESEARCH: ToolCall = { name: 'research', toolUseId: 'tu-1', input: { query: 'q' } };

function settledResult(actionId: string): Answer {
  return { actionId, status: 'success', output: 'ok' };
}

/** A delegate whose own model and tools record any call, so a test can show recovery made none. */
async function delegate(childSeen: Message[][], ran: string[]): Promise<Executable> {
  const tools = ['lookup', 'send_email'].map((name) => createExecutable({
    name,
    kind: 'action',
    description: `Runs ${name}.`,
    schema: z.object({}),
    execute: () => {
      ran.push(name);

      return `${name} ran`;
    },
  }));
  const child = await openHarness({
    store: memoryStore(),
    model: scriptedModel(['child answer'], childSeen),
    executables: tools,
  });

  return child.asExecutable({ name: 'research', description: 'Researches.', schema: z.object({ query: z.string() }) });
}

/** A parent turn that died inside its delegate call; `branch` writes the branch's log as the crash left it, or no branch exists. */
async function interruptedDelegateCall(log: SessionLog<SqliteStore>, branch?: (branchId: string) => Promise<void>): Promise<{ sessionId: string; branchId?: string }> {
  const { session: { sessionId } } = await log.create('agent', 'u1');
  await writeInterruptedTurn(log, sessionId, { calls: [RESEARCH], intent: ['tu-1'] });

  if (!branch) {
    return { sessionId };
  }

  const page = await log.store.changes(log.store.slotOf(sessionId), { after: 0 });
  const intent = page.kind === 'changes'
    ? page.changes.flatMap((change) => (change.kind === 'records' ? change.records.filter((record) => record.kind === 'action-intent') : []))[0]!
    : undefined;
  const { branch: opened } = await log.openBranch({ origin: { sessionId, seq: intent!.seq, actionId: 'tu-1' }, harnessId: 'agent' });
  await branch(opened.sessionId);
  log.evict(opened.sessionId);

  return { sessionId, branchId: opened.sessionId };
}

/** The branch's own turn, cut off with one tool settled and one in flight. */
async function writeBranchMidTool(log: SessionLog<SqliteStore>, branchId: string, text: string, settled: number): Promise<void> {
  const calls = Array.from({ length: settled }, (_, i) => ({ type: 'tool_use' as const, name: 'lookup', toolUseId: `tu-look-${i}`, input: {} }));
  const assistant: Message = { role: 'assistant', content: [{ type: 'text', text }, ...calls, { type: 'tool_use', name: 'send_email', toolUseId: 'tu-mail', input: {} }] };
  const open = (await log.open(branchId))!;
  const writer = open.writer();
  writer.append(bodiesOf(userText('q'))[0]!);
  const decision = writer.append(bodiesOf(assistant)[0]!);
  writer.actionIntent(decision.id, [...calls.map((call) => call.toolUseId), 'tu-mail']);

  for (const call of calls) {
    writer.answer(settledResult(call.toolUseId));
  }

  await writer.flush('commit');
  await open.release();
}

/** The branch's own turn, finished before the parent died. */
async function writeCompletedBranch(log: SessionLog<SqliteStore>, branchId: string, text: string): Promise<void> {
  const branch = (await log.get(branchId))!;
  await saveWith(log, branch, [userText('q'), { role: 'assistant', content: [{ type: 'text', text }] }]);
}

interface Recovery {
  text: string;
  status: string;
  recovered: unknown;
  parentCalls: number;
}

async function recover(log: SessionLog<SqliteStore>, sessionId: string, childSeen: Message[][], ran: string[]): Promise<Recovery> {
  const seen: Message[][] = [];
  let recovered: unknown;

  for await (const event of (await harnessFor(log, [await delegate(childSeen, ran)], seen)).turn({ input: 'again', sessionId, ownerId: 'u1' }).events) {
    if (event.type === 'execution.progress' && event.message === RECOVERY_MESSAGE) {
      recovered = event.details!.recovered;
    }
  }

  const [result] = toolResultsIn(seen[0]!);

  return { text: textOf(result!), status: result!.status, recovered, parentCalls: seen.length };
}

describe('recovery of an interrupted delegate call', () => {
  test('an outcome-unknown delegate call whose branch settled a tool and had another in flight is answered with a summary naming the branch, the settled tool and status and the unknown tool, and nothing of the words its act gave; no model call is made for the child and the child\'s tools do not run', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { sessionId, branchId } = await interruptedDelegateCall(log, async (id) => writeBranchMidTool(log, id, 'Checking the records.', 1));
    const childSeen: Message[][] = [];
    const ran: string[] = [];

    const recovery = await recover(log, sessionId, childSeen, ran);

    expect(recovery.status).toBe('error');
    expect(recovery.text).toBe(`Action "research" was interrupted: the process ended while its delegate was running (branch \`${branchId}\`). Its outcome is unknown, and it was not run again. Before the interruption the delegate: ran and settled lookup (success); started send_email, outcome unknown.`);
    expect(childSeen).toEqual([]);
    expect(ran).toEqual([]);
    expect(recovery.parentCalls).toBe(1);
    expect((await log.inspect(branchId!))!.actionExecution).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-mail'] });
  });

  test('a branch that completed before the parent died is answered interrupted with "completed and said" its reply', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { sessionId } = await interruptedDelegateCall(log, async (id) => {
      const branch = (await log.get(id))!;
      await saveWith(log, branch, [userText('q'), { role: 'assistant', content: [{ type: 'text', text: 'The answer is 42.' }] }]);
    });

    const recovery = await recover(log, sessionId, [], []);

    expect(recovery.status).toBe('error');
    expect(recovery.text).toEndWith('Before the interruption the delegate: completed and said: "The answer is 42.".');
  });

  test('a branch with no records is answered "had not run anything"; a call with no branch gets the plain interrupted result naming "before its delegate started"', async () => {
    const empty = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const opened = await interruptedDelegateCall(empty, async () => undefined);
    const missing = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const unopened = await interruptedDelegateCall(missing);

    const fromEmpty = await recover(empty, opened.sessionId, [], []);
    const fromMissing = await recover(missing, unopened.sessionId, [], []);

    expect(fromEmpty.text).toEndWith(`(branch \`${opened.branchId}\`). Its outcome is unknown, and it was not run again. Before the interruption the delegate: had not run anything.`);
    expect(fromEmpty.recovered).toEqual({ ran: [], interrupted: ['tu-1'], notRun: [], branches: [{ actionId: 'tu-1', sessionId: opened.branchId, state: 'empty' }] });
    expect(fromMissing.text).toBe('Action "research" was interrupted: the process ended before its delegate started. Its outcome is unknown, and it was not run again.');
    expect(fromMissing.recovered).toEqual({ ran: [], interrupted: ['tu-1'], notRun: [], branches: [] });
  });

  test('a paused branch is reported as waiting for input with its prompt', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { sessionId } = await interruptedDelegateCall(log, async (id) => {
      const branch = (await log.get(id))!;
      branch.pauseMetadata = { reason: 'defer', timestamp: Date.now(), actionId: 'tu-ask', actionName: 'ask', actionInput: {}, value: 'Which file?', terminationMessage: 'awaits input' };
      await saveWith(log, branch, [userText('q'), { role: 'assistant', content: [{ type: 'tool_use', name: 'ask', toolUseId: 'tu-ask', input: {} }] }]);
    });

    const recovery = await recover(log, sessionId, [], []);

    expect(recovery.text).toEndWith('Before the interruption the delegate: was waiting for input on ask: "Which file?".');
    expect(recovery.recovered).toMatchObject({ branches: [{ actionId: 'tu-1', state: 'paused' }] });
  });

  test('the summary clips the tool list to BRANCH_SUMMARY_ACTIONS', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { sessionId } = await interruptedDelegateCall(log, async (id) => writeBranchMidTool(log, id, 'Looking.', BRANCH_SUMMARY_ACTIONS + 2));

    const recovery = await recover(log, sessionId, [], []);
    const listed = Array.from({ length: BRANCH_SUMMARY_ACTIONS }, () => 'lookup (success)').join(', ');

    expect(recovery.text).toEndWith(`ran and settled ${listed} and 2 more; started send_email, outcome unknown.`);
  });

  test('the summary clips a completed branch\'s reply to BRANCH_SUMMARY_TEXT_CHARS', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { sessionId } = await interruptedDelegateCall(log, async (id) => writeCompletedBranch(log, id, `${'x'.repeat(BRANCH_SUMMARY_TEXT_CHARS)}cut`));

    const recovery = await recover(log, sessionId, [], []);

    expect(recovery.text).toEndWith(`completed and said: "${'x'.repeat(BRANCH_SUMMARY_TEXT_CHARS)}…".`);
  });

  test('the summary never clips a reply through a surrogate pair', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const kept = 'x'.repeat(BRANCH_SUMMARY_TEXT_CHARS - 1);
    const { sessionId } = await interruptedDelegateCall(log, async (id) => writeCompletedBranch(log, id, `${kept}\u{1F600}cut`));

    const recovery = await recover(log, sessionId, [], []);

    expect(recovery.text).toEndWith(`completed and said: "${kept}…".`);
  });

  test('interrupted turn recovered carries recovered.branches with the action id, branch id and state', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { sessionId, branchId } = await interruptedDelegateCall(log, async (id) => writeBranchMidTool(log, id, 'Checking.', 1));

    const recovery = await recover(log, sessionId, [], []);

    expect(recovery.recovered).toEqual({ ran: [], interrupted: ['tu-1'], notRun: [], branches: [{ actionId: 'tu-1', sessionId: branchId, state: 'interrupted' }] });
  });
});

/**
 * The process dies at the `flush`-th transaction after this call: before it ran, or after it
 * committed, and every transaction after that throws. `committed()` counts them for a clean run.
 */
function deathAt(flush: number, phase: 'before' | 'after'): { restore(): void; committed(): number } {
  const original = Database.prototype.inTransaction;
  let count = 0;
  let dead = false;

  const spy = spyOn(Database.prototype, 'inTransaction').mockImplementation(function (this: Database, fn: () => unknown, options?: { deferred?: boolean }) {
    if (dead) {
      throw new Error('the process is dead');
    }

    count += 1;

    if (count === flush && phase === 'before') {
      dead = true;
      throw new Error(`died before flush ${flush}`);
    }

    const out = original.call(this, fn, options);

    if (count === flush) {
      dead = true;
      throw new Error(`died after flush ${flush}`);
    }

    return out;
  } as never);

  return { restore: () => spy.mockRestore(), committed: () => count };
}

describe('a call the resume decided', () => {
  const SEND: ToolCall = { name: 'send', toolUseId: 'tu-1', input: { to: 'bob' } };
  const POLICIES: Array<[string, CommitPolicy]> = [['step', { at: 'step' }], ['turn', { at: 'turn' }]];

  function sendTool(inputs: unknown[], idempotent: boolean): Executable {
    return createExecutable({
      name: 'send',
      kind: 'action',
      description: 'Sends.',
      schema: z.object({ to: z.string() }),
      idempotent,
      execute: (input) => {
        inputs.push(input);

        return 'sent';
      },
    });
  }

  /** A process: the gate still asks, so only the claim's record can say the call was approved. */
  async function process(store: SqliteStore, commit: CommitPolicy, inputs: unknown[], idempotent: boolean, script: Array<string | ToolCall[]>, seen: Message[][] = [], decision: ApprovalDecision = { kind: 'edit', input: { to: 'alice' } }) {
    return openHarness({
      store,
      commit,
      model: scriptedModel(script, seen),
      executables: [sendTool(inputs, idempotent)],
      on: { beforeActionExecution: () => ({ decision: 'approve', message: 'send?' }) },
      approval: { approved: () => decision },
    });
  }

  async function pausedOn(store: SqliteStore, commit: CommitPolicy, inputs: unknown[], idempotent: boolean, decision?: ApprovalDecision) {
    const harness = await process(store, commit, inputs, idempotent, [[SEND], 'done'], [], decision);
    const turn = await drain(harness.turn({ input: 'go' }));

    expect(turn.outcome).toBe('suspended');

    return { harness, sessionId: turn.sessionId };
  }

  async function recoveredBy(store: SqliteStore, commit: CommitPolicy, inputs: unknown[], idempotent: boolean, sessionId: string) {
    const events = await collect((await process(store, commit, inputs, idempotent, ['done'])).turn({ input: 'again', sessionId }).events);

    return progressEvents(events, RECOVERY_MESSAGE)[0]?.details?.recovered;
  }

  async function cleanResumeCost(commit: CommitPolicy, idempotent: boolean): Promise<number> {
    const { harness, sessionId } = await pausedOn(sqliteStore({ dir: ':memory:' }), commit, [], idempotent);
    const counting = deathAt(Number.POSITIVE_INFINITY, 'after');

    try {
      await drain(harness.resume(sessionId, 'go'));
    }
    finally {
      counting.restore();
    }

    return counting.committed();
  }

  describe.each(POLICIES)('under %s', (_name, commit) => {
    test('death in the claim\'s transaction leaves the pause, and resuming again runs the body once, edited', async () => {
      const store = sqliteStore({ dir: ':memory:' });
      const inputs: unknown[] = [];
      const { harness, sessionId } = await pausedOn(store, commit, inputs, true);
      const death = deathAt(1, 'before');

      await drain(harness.resume(sessionId, 'go')).finally(() => death.restore());

      expect((await new SessionLog(store).inspect(sessionId))!.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['tu-1'] });
      expect((await drain((await process(store, commit, inputs, true, ['done'])).resume(sessionId, 'go'))).outcome).toBe('success');
      expect(inputs).toEqual([{ to: 'alice' }]);
    });

    test.each([true, false])('death after the claim and before the body (idempotent: %p): the next turn runs the body once with the edited input and reports it ran', async (idempotent) => {
      const store = sqliteStore({ dir: ':memory:' });
      const inputs: unknown[] = [];
      const { harness, sessionId } = await pausedOn(store, commit, inputs, idempotent);
      const death = deathAt(1, 'after');

      await drain(harness.resume(sessionId, 'go')).finally(() => death.restore());

      expect(inputs).toEqual([]);

      const recovered = await recoveredBy(store, commit, inputs, idempotent, sessionId);

      expect(inputs).toEqual([{ to: 'alice' }]);
      expect(recovered).toEqual({ ran: ['tu-1'], interrupted: [], notRun: [], branches: [] });
      expect((await new SessionLog(store).inspect(sessionId))!.actionExecution).toEqual({ kind: 'idle' });
    });

    test('death after the intent answers the call interrupted and never runs it', async () => {
      const store = sqliteStore({ dir: ':memory:' });
      const inputs: unknown[] = [];
      const { harness, sessionId } = await pausedOn(store, commit, inputs, false);
      const death = deathAt(2, 'after');

      await drain(harness.resume(sessionId, 'go')).finally(() => death.restore());

      const recovered = await recoveredBy(store, commit, inputs, false, sessionId);

      expect(inputs).toEqual([]);
      expect(recovered).toEqual({ ran: [], interrupted: ['tu-1'], notRun: [], branches: [] });
    });

    test.each([true, false])('whichever transaction the process dies at (idempotent: %p), the body never runs with the model\'s input, and a body with an intent runs at most once', async (idempotent) => {
      const total = await cleanResumeCost(commit, idempotent);

      expect(total).toBeGreaterThanOrEqual(2);

      for (let flush = 1; flush <= total; ++flush) {
        for (const phase of ['before', 'after'] as const) {
          const store = sqliteStore({ dir: ':memory:' });
          const inputs: unknown[] = [];
          const { harness, sessionId } = await pausedOn(store, commit, inputs, idempotent);
          const death = deathAt(flush, phase);

          await drain(harness.resume(sessionId, 'go')).finally(() => death.restore());

          const fold = (await new SessionLog(store).inspect(sessionId))!;

          if (fold.actionExecution.kind === 'awaiting-resume') {
            await drain((await process(store, commit, inputs, idempotent, ['done'])).resume(sessionId, 'go'));
          }
          else {
            await recoveredBy(store, commit, inputs, idempotent, sessionId);
          }

          // An idempotent body has no intent, so a death before its result is recorded may run it again.
          expect([flush, phase, idempotent || inputs.length <= 1, inputs.every((input) => (input as { to: string }).to === 'alice')]).toEqual([flush, phase, true, true]);
        }
      }
    });
  });

  describe.each([['respond', { kind: 'respond', text: 'sent by hand' }, 'success'], ['deny', { kind: 'deny', message: 'wrong recipient' }, 'error']] as const)('a recorded %s', (_kind, decision, status) => {
    test('death after the claim answers the call as decided, runs no body, and does not ask the gate', async () => {
      const store = sqliteStore({ dir: ':memory:' });
      const inputs: unknown[] = [];
      const { harness, sessionId } = await pausedOn(store, { at: 'step' }, inputs, false, decision);
      const death = deathAt(1, 'after');

      await drain(harness.resume(sessionId, 'go')).finally(() => death.restore());

      const gated: unknown[] = [];
      const seen: Message[][] = [];
      const next = await openHarness({
        store,
        model: scriptedModel(['done'], seen),
        executables: [sendTool(inputs, false)],
        on: { beforeActionExecution: () => { gated.push('asked'); return { decision: 'approve' }; } },
      });
      // The first process's approver decided; this one only reads the claim.
      expect((await new SessionLog(store).inspect(sessionId))!.resumed!.decisions).toMatchObject([{ actionId: 'tu-1', kind: decision.kind }]);

      await drain(next.turn({ input: 'again', sessionId }));

      const [answer] = toolResultsIn(seen[0]!);

      expect(inputs).toEqual([]);
      expect(gated).toEqual([]);
      expect(answer!.status).toBe(status);
      expect(textOf(answer!)).toContain(decision.kind === 'respond' ? decision.text : decision.message);
    });
  });

  test('two allowed calls that are not idempotent share one intent: a death after it answers both interrupted and runs neither', async () => {
    const store = sqliteStore({ dir: ':memory:' });
    const inputs: unknown[] = [];
    const calls: ToolCall[] = [SEND, { name: 'send', toolUseId: 'tu-2', input: { to: 'carol' } }];
    const processOver = (script: Array<string | ToolCall[]>) => openHarness({
      store,
      model: scriptedModel(script, []),
      executables: [sendTool(inputs, false)],
      on: { beforeActionExecution: () => ({ decision: 'approve', message: 'send?' }) },
      approval: { approved: () => ({ kind: 'allow' }) },
    });
    const first = await processOver([calls, 'done']);
    const paused = await drain(first.turn({ input: 'go' }));

    expect(paused.outcome).toBe('suspended');

    const death = deathAt(2, 'after');

    await drain(first.resume(paused.sessionId, 'go')).finally(() => death.restore());

    expect((await new SessionLog(store).inspect(paused.sessionId))!.actionExecution).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-1', 'tu-2'] });

    const events = await collect((await processOver(['done'])).turn({ input: 'again', sessionId: paused.sessionId }).events);

    expect(inputs).toEqual([]);
    expect(progressEvents(events, RECOVERY_MESSAGE)[0]?.details?.recovered).toEqual({ ran: [], interrupted: ['tu-1', 'tu-2'], notRun: [], branches: [] });
  });

  test('a claim that decided nothing leaves a gated call to be answered as it always was', async () => {
    const store = sqliteStore({ dir: ':memory:' });
    const inputs: unknown[] = [];
    const { harness, sessionId } = await pausedOn(store, { at: 'step' }, inputs, false);

    expect(await harness.log.claimResume(sessionId, { requestId: 'req-r' })).toBe(true);
    harness.log.evict(sessionId);

    const seen: Message[][] = [];
    const next = await openHarness({
      store,
      model: scriptedModel(['done'], seen),
      executables: [sendTool(inputs, false)],
      on: { beforeActionExecution: () => ({ decision: 'approve' }) },
      approval: { approved: () => ({ kind: 'allow' }) },
    });

    await drain(next.turn({ input: 'again', sessionId }));

    expect(inputs).toEqual([]);
    expect(textOf(toolResultsIn(seen[0]!)[0]!)).toContain('requires confirmation');
  });
});
