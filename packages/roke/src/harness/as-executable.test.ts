/**
 * Tests for `harness.asExecutable()`: a sub-agent runs as a branch of the parent's session in the
 * parent's log, a pause inside it pauses the parent as the agent-as-tool's own call, and the
 * parent's resume re-enters the branch from the log with the resume payload.
 */

import { afterAll, describe, test, expect } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import { SessionLog, branchSessionId, sqliteStore, memoryStore } from '../session/index.js';
import type { MemoryStore, SqliteStore } from '../session/index.js';
import { asModel, createExecutable, stateless, suspension } from '../runtime/index.js';
import { CoreErrors, RokeError, eventsFor, toRuntimeError } from '../core/index.js';
import type { ApprovalConfig, ApprovalDecision, Decision, Executable, ExecutionContext, ExecutionFailedEvent, GuardPolicy, JsonObject, JsonValue, TurnOpening, OnConfig, RecordStore, RecordedAction, RuntimeEvent, Usage } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { openHarness } from './harness.js';
import { driveChild } from './as-executable.js';
import type { Harness, HarnessConfig } from './harness.js';
import type { Extension } from './extension.js';
import { GATE_AUDIT_MESSAGE, isHarnessExecutable } from '../loop/index.js';
import type { HarnessExecutable, Bounds } from '../loop/index.js';
import { chatProcess, decisionProcess, drain as drainTurn, scriptedModel, scriptedPlay, toolResultsIn } from '../loop/test-helpers.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import type { ToolCall } from '../loop/test-helpers.fixtures.js';

const root = mkdtempSync(join(tmpdir(), 'as-tool-'));

afterAll(() => rmSync(root, { recursive: true, force: true }));

const LOOP_CONFIG = { budget: { maxIterations: 10, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } };
const PARENT_BOUNDS: Bounds = { loopConfig: LOOP_CONFIG };

interface Made<S extends RecordStore> {
  harness: Harness<S>;
  seen: Message[][];
  store: SessionLog<S>;
}

function makeHarness(turns: Array<string | ToolCall[]>, tools: Executable[]): Promise<Made<MemoryStore>>;
function makeHarness<S extends RecordStore>(turns: Array<string | ToolCall[]>, tools: Executable[], store: S): Promise<Made<S>>;
async function makeHarness(turns: Array<string | ToolCall[]>, tools: Executable[], store: RecordStore = memoryStore()): Promise<Made<RecordStore>> {
  const seen: Message[][] = [];
  const harness = await openHarness({
    store,
    model: scriptedModel(turns, seen),
    executables: tools,
    loopConfig: LOOP_CONFIG,
  });

  return { harness, seen, store: harness.log };
}

function delegate(harness: Harness, name: string): HarnessExecutable<{ query: string }> {
  return harness.asExecutable({ name, description: `Delegates to ${name}`, schema: z.object({ query: z.string() }) });
}

function callOf(name: string, toolUseId: string): ToolCall {
  return { name, toolUseId, input: { query: 'q' } };
}

function textOfResult(messages: Message[], toolUseId: string): string {
  const result = toolResultsIn(messages).find((block) => block.toolUseId === toolUseId);

  return (result?.content ?? []).map((block) => (block.type === 'text' ? block.text : '')).join('');
}

function deferTool() {
  return createExecutable({
    name: 'needs_human',
    kind: 'action',
    description: 'Hands off to a human.',
    schema: z.object({ reason: z.string() }),
    suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'Need a human' }) },
    execute: () => 'handed off',
  });
}

function immediateTool(ran: string[]) {
  return createExecutable({
    name: 'delete_file',
    kind: 'action',
    description: 'Deletes a file after approval.',
    schema: z.object({ path: z.string() }),
    suspend: {
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm deletion' }),
      approved: (payload) => payload === 'approve',
    },
    execute: function (input) {
      ran.push(input.path);

      return `deleted ${input.path}`;
    },
  });
}

/** Asks twice: the first answer is not final, so the second re-entry asks again. */
function askTwiceTool() {
  return createExecutable({
    name: 'ask',
    kind: 'action',
    description: 'Asks the user, twice.',
    schema: z.object({ topic: z.string() }),
    execute: function (input, ctx) {
      if (!ctx.resume) {
        return suspension({ value: `Which ${input.topic}?`, state: { round: 1 } });
      }

      if ((ctx.resume.state as { round: number }).round === 1) {
        return suspension({ value: 'Are you sure?', state: { round: 2, first: String(ctx.resume.payload) } });
      }

      const state = ctx.resume.state as { first: string };

      return `${state.first}+${String(ctx.resume.payload)}`;
    },
  });
}

function lookupTool() {
  return createExecutable({
    name: 'lookup',
    kind: 'action',
    description: 'Looks something up.',
    schema: z.object({ key: z.string() }),
    execute: (input) => `found ${input.key}`,
  });
}

const SLOTS = 4;

function fileStore(): { store: SqliteStore; dir: string } {
  const dir = mkdtempSync(join(root, 'log-'));

  return { store: sqliteStore({ dir, slots: SLOTS }), dir };
}

/** Reads a session's slot file straight off disk, with the log's handles closed first so the WAL is folded in. */
function readSlotFile<T>(log: SessionLog<SqliteStore>, dir: string, sessionId: string, read: (file: Database) => T): T {
  const slot = log.store.slotOf(sessionId);
  log.store.closeHandles();
  log.evictAll();
  const file = new Database(join(dir, `slot-${String(slot).padStart(4, '0')}.db`), { readonly: true });
  const result = read(file);
  file.close();

  return result;
}

interface BranchState {
  kind: string;
  sessionId: string;
}

function branchOf(pause: unknown): BranchState {
  return (pause as { state: BranchState }).state;
}

async function storedSessionCount(store: SessionLog): Promise<number> {
  return (await store.listByOwner('anonymous', { delegates: true })).sessions.length;
}

async function persistedPause(store: SessionLog, sessionId: string) {
  return structuredClone((await store.get(sessionId))?.pauseMetadata);
}

async function branchIdsOf(store: SessionLog, sessionId: string): Promise<string[]> {
  return (await store.branches(sessionId)).map((branch) => branch.sessionId);
}

function progressOf(events: RuntimeEvent[], message: string): unknown[] {
  return events.flatMap((event) => (event.type === 'execution.progress' && event.message === message ? [event.details] : []));
}

function failureOf(events: RuntimeEvent[], executionId: string): ExecutionFailedEvent | undefined {
  return events.find((event): event is ExecutionFailedEvent => event.type === 'execution.failed' && event.executionId === executionId);
}

describe('asExecutable — the parent pauses as the agent-as-tool call', () => {
  test('defer inside the sub-agent: the parent pauses on its own tool call, and the resume payload reaches the sub-agent', async () => {
    const child = await makeHarness([[{ name: 'needs_human', toolUseId: 'tu-inner', input: { reason: 'stuck' } }], 'child answer'], [deferTool()]);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')]);

    const paused = await drainTurn(parent.harness.turn({ input: 'go' }));
    const pause = await persistedPause(parent.store, paused.sessionId);

    expect(paused.outcome).toBe('suspended');
    expect(pause).toMatchObject({
      reason: 'reenter',
      actionName: 'research',
      actionId: 'tu-research',
      actionInput: { query: 'q' },
      value: 'Need a human',
    });
    expect((await parent.store.get(branchOf(pause).sessionId))?.pauseMetadata).toMatchObject({ reason: 'defer', actionId: 'tu-inner' });

    const resumed = await drainTurn(parent.harness.resume(paused.sessionId, 'the human says hi'));

    expect(resumed.outcome).toBe('success');
    expect(resumed.text).toBe('parent answer');
    expect(textOfResult(parent.seen[1]!, 'tu-research')).toBe('child answer');
    expect(textOfResult(child.seen[1]!, 'tu-inner')).toContain('the human says hi');
  });

  test('immediate inside the sub-agent: approval on the parent resume runs the gated tool', async () => {
    const ran: string[] = [];
    const child = await makeHarness([[{ name: 'delete_file', toolUseId: 'tu-inner', input: { path: '/a' } }], 'child deleted'], [immediateTool(ran)]);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')]);

    const paused = await drainTurn(parent.harness.turn({ input: 'go' }));

    expect(paused.outcome).toBe('suspended');
    expect(paused.text).toBe('Confirm deletion');
    expect(ran).toEqual([]);

    const resumed = await drainTurn(parent.harness.resume(paused.sessionId, 'approve'));

    expect(ran).toEqual(['/a']);
    expect(resumed.text).toBe('parent answer');
    expect(textOfResult(parent.seen[1]!, 'tu-research')).toBe('child deleted');
  });

  test('reenter inside the sub-agent, two rounds: the parent pauses twice on the same call and the last payload completes it', async () => {
    const child = await makeHarness([[{ name: 'ask', toolUseId: 'tu-inner', input: { topic: 'city' } }], 'child done'], [askTwiceTool()]);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')]);

    const first = await drainTurn(parent.harness.turn({ input: 'go' }));
    const second = await drainTurn(parent.harness.resume(first.sessionId, 'Paris'));

    expect(first.text).toBe('Which city?');
    expect(second.outcome).toBe('suspended');
    expect(second.text).toBe('Are you sure?');
    expect(await persistedPause(parent.store, second.sessionId)).toMatchObject({ reason: 'reenter', actionName: 'research', actionId: 'tu-research' });

    const last = await drainTurn(parent.harness.resume(second.sessionId, 'yes'));

    expect(last.outcome).toBe('success');
    expect(textOfResult(child.seen[1]!, 'tu-inner')).toBe('Paris+yes');
    expect(textOfResult(parent.seen[1]!, 'tu-research')).toBe('child done');
  });

  test('two levels of nesting: the payload reaches the innermost pause and each level completes in turn', async () => {
    const grandchild = await makeHarness([[{ name: 'needs_human', toolUseId: 'tu-deep', input: { reason: 'stuck' } }], 'grandchild answer'], [deferTool()]);
    const child = await makeHarness([[callOf('deep', 'tu-deep-call')], 'child answer'], [delegate(grandchild.harness, 'deep')]);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')]);

    const paused = await drainTurn(parent.harness.turn({ input: 'go' }));

    expect(paused.outcome).toBe('suspended');
    expect(paused.text).toBe('Need a human');
    expect(await persistedPause(parent.store, paused.sessionId)).toMatchObject({ reason: 'reenter', actionName: 'research', actionId: 'tu-research' });

    const outer = branchOf(await persistedPause(parent.store, paused.sessionId));
    const outerPause = await persistedPause(parent.store, outer.sessionId);

    expect(outerPause).toMatchObject({ reason: 'reenter', actionName: 'deep', actionId: 'tu-deep-call' });
    expect(await persistedPause(parent.store, branchOf(outerPause).sessionId)).toMatchObject({ reason: 'defer', actionId: 'tu-deep' });

    const resumed = await drainTurn(parent.harness.resume(paused.sessionId, 'innermost answer'));

    expect(resumed.outcome).toBe('success');
    expect(resumed.text).toBe('parent answer');
    expect(textOfResult(grandchild.seen[1]!, 'tu-deep')).toContain('innermost answer');
    expect(textOfResult(child.seen[1]!, 'tu-deep-call')).toBe('grandchild answer');
    expect(textOfResult(parent.seen[1]!, 'tu-research')).toBe('child answer');
  });

  test('a sub-agent that does not pause returns its final text as the tool_result', async () => {
    const child = await makeHarness(['plain child answer'], []);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')]);

    const result = await drainTurn(parent.harness.turn({ input: 'go' }));

    expect(result.text).toBe('parent answer');
    expect(textOfResult(parent.seen[1]!, 'tu-research')).toBe('plain child answer');
  });

  test('the asExecutable call\'s terminal carries the outer call\'s action id, and the sub-agent loop\'s root terminal carries none', async () => {
    const child = await makeHarness(['plain child answer'], []);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')]);

    const events = await collect(parent.harness.turn({ input: 'go' }).events);
    const callStart = events.find((event) => event.type === 'execution.started' && event.producer.kind === 'action' && event.producer.name === 'research')!;
    const callTerminal = events.find((event) => event.type === 'execution.completed' && event.executionId === callStart.executionId && event.producer.kind === 'action');
    const delegateRoot = events.find((event) => event.type === 'execution.completed' && event.producer.kind === 'turn' && event.producer.parentExecutionId !== undefined);

    expect(callTerminal).toMatchObject({ actionId: 'tu-research' });
    expect(delegateRoot).toBeDefined();
    expect(Object.hasOwn(delegateRoot!, 'actionId')).toBe(false);
  });

  // A child that records the request it is seeded with, and refuses an input its schema does not take.
  async function seededChild(seeds: TurnOpening[], schema?: z.ZodType): Promise<Harness> {
    return openHarness({
      store: memoryStore(),
      model: asModel<JsonObject, null>({
        ...(schema ? { input: schema } : {}),
        init(request) {
          seeds.push(request);

          return null;
        },
        evolve: (state) => state,
        decide: async function* (): AsyncGenerator<never, Decision> {
          return { kind: 'finish', text: 'ok' };
        },
      }, { id: 'rules:child', name: 'child' }),
      loopConfig: LOOP_CONFIG,
    });
  }

  test('the sub-agent\'s turn opens with the tool\'s input as a value', async () => {
    const seeds: TurnOpening[] = [];
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(await seededChild(seeds), 'research')]);

    await drainTurn(parent.harness.turn({ input: 'go' }));

    expect(seeds.map((seed) => (seed.kind === 'request' ? seed.input : undefined))).toStrictEqual([{ query: 'q' }]);
  });

  test('the input option replaces what the sub-agent\'s turn opens with', async () => {
    const seeds: TurnOpening[] = [];
    const tool = (await seededChild(seeds)).asExecutable({ name: 'research', description: 'd', schema: z.object({ query: z.string() }), input: (input) => `Research: ${input.query}` });
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [tool]);

    await drainTurn(parent.harness.turn({ input: 'go' }));

    expect(seeds.map((seed) => (seed.kind === 'request' ? seed.input : undefined))).toEqual(['Research: q']);
  });

  test('an input the sub-agent\'s model refuses fails the call with INPUT_SCHEMA_INVALID, and the parent records an error answer', async () => {
    const seeds: TurnOpening[] = [];
    const child = await seededChild(seeds, z.object({ sensor: z.string() }));
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child, 'research')]);

    const result = await drainTurn(parent.harness.turn({ input: 'go' }));
    const answer = (await parent.store.inspect(result.sessionId))!.entries.find((entry) => entry.kind === 'answer');

    expect(seeds).toEqual([]);
    expect(answer).toMatchObject({ status: 'error', output: { code: CoreErrors.INPUT_SCHEMA_INVALID.code } });
    expect(await branchIdsOf(parent.store, result.sessionId)).toEqual([]);
  });
});

describe('asExecutable — the sub-agent is a branch', () => {
  test('a sub-agent under a parent on a file log writes its records to the parent\'s slot file under a branch id, with origin { parent, intentSeq, actionId }', async () => {
    const { store, dir } = fileStore();
    const child = await makeHarness([[{ name: 'lookup', toolUseId: 'tu-inner', input: { key: 'k' } }], 'child answer'], [lookupTool()]);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], store);
    const log = parent.store;

    const result = await drainTurn(parent.harness.turn({ input: 'go' }));
    const [branchId] = await branchIdsOf(log, result.sessionId);
    const onDisk = readSlotFile(log, dir, result.sessionId, (file) => ({
      kinds: file.query('SELECT DISTINCT kind FROM records WHERE session_id = ? ORDER BY kind').all(branchId!).map((row) => (row as { kind: string }).kind),
      intentSeq: (file.query('SELECT seq FROM records WHERE session_id = ? AND kind = \'action-intent\'').get(result.sessionId) as { seq: number }).seq,
      row: file.query('SELECT branch_kind, origin_session_id, origin_seq, origin_action_id FROM sessions WHERE session_id = ?').get(branchId!),
    }));

    expect(result.text).toBe('parent answer');
    expect(log.store.slotOf(branchId!)).toBe(log.store.slotOf(result.sessionId));
    expect(onDisk.kinds).toEqual(['action-intent', 'entry', 'state']);
    expect(onDisk.row).toEqual({ branch_kind: 'delegate', origin_session_id: result.sessionId, origin_seq: onDisk.intentSeq, origin_action_id: 'tu-research' });
    expect(await storedSessionCount(child.store)).toBe(0);
  });

  test('a sub-agent whose model has another identity pins its branch to its own model, and the parent\'s session to the parent\'s', async () => {
    const store = memoryStore();
    // Each distinct pin the session's state records name.
    const pinsOf = async (sessionId: string) => [...new Set(((await store.read(sessionId))?.rows ?? []).flatMap((row) => {
      const record = JSON.parse(row.stored) as { kind: string; pin?: unknown };

      return record.kind === 'state' ? [JSON.stringify(record.pin)] : [];
    }))];
    const child = await openHarness({ store: memoryStore(), model: { ...scriptedModel(['child answer'], []), identity: { id: 'child', version: 2 } }, loopConfig: LOOP_CONFIG });
    const parent = await openHarness({ store, model: { ...scriptedModel([[callOf('research', 'tu-research')], 'parent answer'], []), identity: { id: 'parent', version: 1 } }, executables: [delegate(child, 'research')], loopConfig: LOOP_CONFIG });

    const result = await drainTurn(parent.turn({ input: 'go' }));
    const [branchId] = await branchIdsOf(parent.log, result.sessionId);

    expect(result.text).toBe('parent answer');
    expect(await pinsOf(branchId!)).toEqual([JSON.stringify({ id: 'child', version: 2 })]);
    expect(await pinsOf(result.sessionId)).toEqual([JSON.stringify({ id: 'parent', version: 1 })]);
  });

  test('the branch id equals branchSessionId of the parent\'s intent seq and action id, and branch opened names it; the same call opens the same branch again', async () => {
    const log = new SessionLog(memoryStore());
    const { session: owner } = await log.create('default', 'u1');
    const child = await makeHarness(['first answer', 'second answer'], []);
    const tool = delegate(child.harness, 'research').delegate.bind(log, PARENT_BOUNDS);
    const ctx: ExecutionContext = { executionId: 'tool-exec', sessionId: owner.sessionId, ownerId: 'u1', harnessId: 'default', actionId: 'tu-research', intentSeq: 2 };
    const origin = { sessionId: owner.sessionId, seq: 2, actionId: 'tu-research' };
    const expected = branchSessionId(origin, log.store.slots);

    const first = progressOf(await collect(tool.execute({ query: 'q' }, ctx)), 'branch opened');
    const second = progressOf(await collect(tool.execute({ query: 'q' }, { ...ctx, executionId: 'tool-exec-2' })), 'branch opened');

    expect(first).toEqual([{ sessionId: expected, origin, created: true }]);
    expect(second).toEqual([{ sessionId: expected, origin, created: false }]);
    expect(await branchIdsOf(log, owner.sessionId)).toEqual([expected]);
  });

  test('the parent\'s eachEvent sees branch opened once, and the child\'s records are not in the parent\'s spine', async () => {
    const opened: unknown[] = [];
    const child = await makeHarness([[{ name: 'lookup', toolUseId: 'tu-inner', input: { key: 'k' } }], 'child answer'], [lookupTool()]);
    const parent = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[callOf('research', 'tu-research')], 'parent answer'], []),
      loopConfig: LOOP_CONFIG,
      executables: [delegate(child.harness, 'research')],
      on: {
        eachEvent(event: RuntimeEvent) {
          if (event.type === 'execution.progress' && event.message === 'branch opened') {
            opened.push(event.details);
          }
        },
      },
    });

    const result = await drainTurn(parent.turn({ input: 'go' }));
    const [branchId] = await branchIdsOf(parent.log, result.sessionId);
    const session = await parent.log.get(result.sessionId);

    expect(opened).toEqual([{ sessionId: branchId, origin: { sessionId: result.sessionId, seq: expect.any(Number), actionId: 'tu-research' }, created: true }]);
    expect(session?.spine).toHaveLength(4);
    expect(JSON.stringify(session?.spine)).not.toContain('tu-inner');
    expect(JSON.stringify(session?.spine)).not.toContain(branchId);
  });

  test('a paused sub-agent\'s pause state carries { kind: \'delegate-branch\', sessionId } and no messages', async () => {
    const child = await makeHarness([[{ name: 'needs_human', toolUseId: 'tu-inner', input: { reason: 'stuck' } }], 'child answer'], [deferTool()]);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')]);

    const paused = await drainTurn(parent.harness.turn({ input: 'go' }));
    const pause = await persistedPause(parent.store, paused.sessionId);

    expect(branchOf(pause)).toEqual({ kind: 'delegate-branch', sessionId: (await branchIdsOf(parent.store, paused.sessionId))[0]! });
    expect(JSON.stringify(pause)).not.toContain('tu-inner');
  });

  test('resume after closing and reopening the log\'s handles over the same directory re-enters the branch', async () => {
    const { store, dir } = fileStore();
    const child = await makeHarness([[{ name: 'needs_human', toolUseId: 'tu-inner', input: { reason: 'stuck' } }], 'child answer'], [deferTool()]);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], store);

    const paused = await drainTurn(parent.harness.turn({ input: 'go' }));
    await parent.harness.close();
    const restarted = await openHarness({
      store: sqliteStore({ dir, slots: SLOTS }),
      model: scriptedModel(['restarted parent answer'], []),
      executables: [delegate(child.harness, 'research')],
      loopConfig: LOOP_CONFIG,
    });

    const resumed = await drainTurn(restarted.resume(paused.sessionId, 'after restart'));
    const [branchId] = await branchIdsOf(restarted.log, paused.sessionId);

    expect(resumed.outcome).toBe('success');
    expect(resumed.text).toBe('restarted parent answer');
    expect(textOfResult(child.seen[1]!, 'tu-inner')).toContain('after restart');
    expect((await restarted.log.get(branchId!))?.spine.at(-1)?.text).toBe('child answer');
    await restarted.close();
  });

  test('two levels of nesting write two branches, the grandchild\'s origin naming the child, all in the parent\'s slot', async () => {
    const { store } = fileStore();
    const grandchild = await makeHarness([[{ name: 'lookup', toolUseId: 'tu-deep', input: { key: 'k' } }], 'grandchild answer'], [lookupTool()]);
    const child = await makeHarness([[callOf('deep', 'tu-deep-call')], 'child answer'], [delegate(grandchild.harness, 'deep')]);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], store);
    const log = parent.store;

    const result = await drainTurn(parent.harness.turn({ input: 'go' }));
    const [childBranch] = await log.branches(result.sessionId);
    const [grandchildBranch] = await log.branches(childBranch!.sessionId);

    expect(result.text).toBe('parent answer');
    expect(childBranch).toMatchObject({ branch: 'delegate', origin: { sessionId: result.sessionId, actionId: 'tu-research' } });
    expect(grandchildBranch).toMatchObject({ branch: 'delegate', origin: { sessionId: childBranch!.sessionId, actionId: 'tu-deep-call' } });
    expect([log.store.slotOf(childBranch!.sessionId), log.store.slotOf(grandchildBranch!.sessionId)]).toEqual([log.store.slotOf(result.sessionId), log.store.slotOf(result.sessionId)]);
    await parent.harness.close();
  });

  test('a child harness built with its own log writes its branch to the parent\'s log once bound, and its own sub-agent tools are bound too', async () => {
    const grandchild = await makeHarness(['grandchild answer'], []);
    const child = await makeHarness([[callOf('deep', 'tu-deep-call')], 'child answer'], [delegate(grandchild.harness, 'deep')]);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')]);

    const result = await drainTurn(parent.harness.turn({ input: 'go' }));
    const [childBranch] = await branchIdsOf(parent.store, result.sessionId);

    expect(textOfResult(child.seen[1]!, 'tu-deep-call')).toBe('grandchild answer');
    expect(await branchIdsOf(parent.store, childBranch!)).toHaveLength(1);
    expect(await storedSessionCount(child.store)).toBe(0);
    expect(await storedSessionCount(grandchild.store)).toBe(0);
  });

  test('a branch leaves no resident cursor once its run settles: completed, paused, resumed, or failed', async () => {
    const completing = await makeHarness(['child answer'], []);
    const pausing = await makeHarness([[{ name: 'needs_human', toolUseId: 'tu-inner', input: { reason: 'stuck' } }], 'child answer'], [deferTool()]);
    const limited = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[{ name: 'lookup', toolUseId: 'tu-lookup', input: { key: 'k' } }], 'unused'], []),
      executables: [lookupTool()],
      loopConfig: { ...LOOP_CONFIG, budget: { maxIterations: 1, maxDurationMs: 60_000 } },
    });
    const parent = await makeHarness([
      [callOf('done', 'tu-done')],
      'after done',
      [callOf('pause', 'tu-pause')],
      'after resume',
      [callOf('fail', 'tu-fail')],
      'after failure',
    ], [delegate(completing.harness, 'done'), delegate(pausing.harness, 'pause'), delegate(limited, 'fail')]);
    const log = parent.store;

    function residentBesides(sessionId: string): number {
      log.evict(sessionId);

      return log.residentCursors;
    }

    const completed = await drainTurn(parent.harness.turn({ input: 'one' }));
    expect(residentBesides(completed.sessionId)).toBe(0);

    const paused = await drainTurn(parent.harness.turn({ input: 'two', sessionId: completed.sessionId }));
    expect(paused.outcome).toBe('suspended');
    expect(residentBesides(paused.sessionId)).toBe(0);

    expect((await drainTurn(parent.harness.resume(paused.sessionId, 'go on'))).text).toBe('after resume');
    expect(residentBesides(paused.sessionId)).toBe(0);

    expect((await drainTurn(parent.harness.turn({ input: 'three', sessionId: paused.sessionId }))).text).toBe('after failure');
    expect(textOfResult(parent.seen.at(-1)!, 'tu-fail')).toContain('Iteration limit exceeded');
    expect(residentBesides(paused.sessionId)).toBe(0);
    expect(await branchIdsOf(log, paused.sessionId)).toHaveLength(3);
  });

  test('an unbound tool, or one run with no parent session, runs on a throwaway log and says branch ephemeral', async () => {
    const child = await makeHarness(['unbound answer', 'sessionless answer'], []);
    const unbound = delegate(child.harness, 'research');
    const log = new SessionLog(memoryStore());
    const ctx: ExecutionContext = { executionId: 'tool-exec', actionId: 'tu-1' };

    const fromUnbound = await collect(unbound.execute({ query: 'q' }, ctx));
    const fromSessionless = await collect(unbound.delegate.bind(log, PARENT_BOUNDS).execute({ query: 'q' }, { ...ctx, executionId: 'tool-exec-2' }));

    expect(isHarnessExecutable(unbound)).toBe(true);
    expect(progressOf(fromUnbound, 'branch ephemeral')).toEqual([{ reason: 'unbound' }]);
    expect(progressOf(fromSessionless, 'branch ephemeral')).toEqual([{ reason: 'no parent session' }]);
    expect(progressOf([...fromUnbound, ...fromSessionless], 'branch opened')).toEqual([]);
    expect(await storedSessionCount(log)).toBe(0);
    expect(await storedSessionCount(child.store)).toBe(0);
  });
});

describe('asExecutable — the stream', () => {
  test('the sub-agent\'s events ride the parent stream, its pause is not the parent\'s, and every execution.started has exactly one terminal', async () => {
    const child = await makeHarness([[{ name: 'needs_human', toolUseId: 'tu-inner', input: { reason: 'stuck' } }], 'child answer'], [deferTool()]);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')]);

    const events = await collect(parent.harness.turn({ input: 'go' }).events);

    const terminals = new Map<string, number>();

    for (const event of events) {
      if (['execution.completed', 'execution.failed', 'control.suspended', 'control.terminated'].includes(event.type)) {
        terminals.set(event.executionId, (terminals.get(event.executionId) ?? 0) + 1);
      }
    }

    const started = events.filter((event) => event.type === 'execution.started');
    const suspended = events.filter((event) => event.type === 'control.suspended');
    const rootId = events[0]!.executionId;
    const toolStarted = started.find((event) => event.producer.name === 'research')!;

    expect(started.every((event) => terminals.get(event.executionId) === 1)).toBe(true);
    expect(started.filter((event) => event.producer.kind === 'turn')).toHaveLength(2);
    expect(started.some((event) => event.producer.name === 'needs_human')).toBe(true);
    expect(suspended.map((event) => event.executionId)).toContain(rootId);
    expect(suspended.map((event) => event.executionId)).toContain(toolStarted.executionId);
    expect(suspended).toHaveLength(3);
    expect(events.at(-1)).toMatchObject({ type: 'control.suspended', executionId: rootId });
  });
});

describe('asExecutable — the options', () => {
  test('bounds whose on has a key OnConfig lacks are refused where the sub-agent is bound to them, with VALIDATION_FAILED', async () => {
    const { harness } = await makeHarness(['child answer'], []);
    const stale = { beforeToolExecution: () => ({ decision: 'deny' as const }) } as OnConfig;
    const bounds: Bounds = { loopConfig: harness.loopConfig, on: stale };

    expect(() => delegate(harness, 'research').delegate.bind(new SessionLog(memoryStore()), bounds)).toThrow(expect.objectContaining({ code: CoreErrors.VALIDATION_FAILED.code, details: { position: 'bounds.on', key: 'beforeToolExecution' } }));
  });

  test('a schema is required, and a sub-agent without one is refused where it is registered', async () => {
    const { harness } = await makeHarness(['child answer'], []);
    // @ts-expect-error: without a schema the model could not be shown the tool's input.
    const schemaless = harness.asExecutable({ name: 'research', description: 'Delegates' });

    await expect(openHarness({ store: memoryStore(), model: scriptedModel(['parent answer']), executables: [schemaless] })).rejects.toMatchObject({ code: CoreErrors.VALIDATION_FAILED.code, details: { executableName: 'research' } });
  });

  test('labels survive binding to the parent: the gate sees them among the executables and on the call\'s spec, and its audit names them', async () => {
    const { harness: child } = await makeHarness(['child answer'], []);
    const research = child.asExecutable({ name: 'research', description: 'Delegates', schema: z.object({ query: z.string() }), labels: { classification: 'secret' } });
    const listed: Array<Readonly<Record<string, string>> | undefined> = [];
    const classifying: OnConfig = {
      name: 'classifying',
      beforeActionExecution(context, { action, spec }) {
        listed.push(context.executables.find((executable) => executable.name === action.name)?.labels);

        return { decision: 'allow', audit: { actionId: action.id, classification: spec?.labels?.classification } };
      },
    };
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [research], { on: classifying });

    const { events, result } = await eventsAndResult(parent.harness, 'go');
    const audits = events.filter((event) => event.type === 'execution.progress' && event.message === GATE_AUDIT_MESSAGE).map((event) => event.type === 'execution.progress' ? event.details : undefined);

    expect(listed).toEqual([{ classification: 'secret' }]);
    expect(audits).toEqual([{ actionId: 'tu-research', classification: 'secret' }]);
    expect(result.text).toBe('parent answer');
  });

  test('a parent\'s sessionReducer receives the sub-agent\'s executed action with its labels', async () => {
    const { harness: child } = await makeHarness(['child answer'], []);
    const research = child.asExecutable({ name: 'research', description: 'Delegates', schema: z.object({ query: z.string() }), labels: { classification: 'secret' } });
    const executed: Array<{ actionName: string; labels: Readonly<Record<string, string>> | undefined }> = [];
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [research], {
      sessionReducer(state, action) {
        executed.push({ actionName: action.actionName, labels: action.labels });

        return state;
      },
    });

    const { result } = await eventsAndResult(parent.harness, 'go');

    expect(executed).toEqual([{ actionName: 'research', labels: { classification: 'secret' } }]);
    expect(result.text).toBe('parent answer');
  });

  test('a grandchild\'s labels survive the parent rebinding the child: the child\'s gate sees them among its executables', async () => {
    const { harness: grandchild } = await makeHarness(['grandchild answer'], []);
    const deep = grandchild.asExecutable({ name: 'deep', description: 'Delegates deeper', schema: z.object({ query: z.string() }), labels: { classification: 'secret' } });
    const listed: Array<Readonly<Record<string, string>> | undefined> = [];
    const classifying: OnConfig = {
      name: 'classifying',
      beforeActionExecution(context, { action }) {
        listed.push(context.executables.find((executable) => executable.name === action.name)?.labels);

        return { decision: 'allow' };
      },
    };
    const child = await makeHarnessWith([[callOf('deep', 'tu-deep')], 'child answer'], [deep], { on: classifying });
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], {});

    const { result } = await eventsAndResult(parent.harness, 'go');

    expect(listed).toEqual([{ classification: 'secret' }]);
    expect(textOfResult(child.seen[1]!, 'tu-deep')).toBe('grandchild answer');
    expect(result.text).toBe('parent answer');
  });

  test('an unlabelled sub-agent\'s spec carries no labels key', async () => {
    const { harness: child } = await makeHarness(['child answer'], []);
    const specs: Array<{ listed: object | undefined; called: object | undefined }> = [];
    const recording: OnConfig = {
      name: 'recording',
      beforeActionExecution(context, { action, spec }) {
        specs.push({ listed: context.executables.find((executable) => executable.name === action.name), called: spec });

        return { decision: 'allow' };
      },
    };
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child, 'research')], { on: recording });

    await eventsAndResult(parent.harness, 'go');

    expect(specs).toHaveLength(1);
    expect(specs[0]!.listed).toBeDefined();
    expect(specs[0]!.called).toBeDefined();
    expect(Object.keys(specs[0]!.listed!)).not.toContain('labels');
    expect(Object.keys(specs[0]!.called!)).not.toContain('labels');
  });
});

describe('asExecutable — the stream names one root', () => {
  test('every agent event with no parent is the parent turn\'s, though the child compacts at entry and commits', async () => {
    const child = await openHarness({
      store: memoryStore(),
      model: { ...scriptedModel(['child answer']), compact: () => ({ drop: ['no-such-entry'] }) },
      loopConfig: LOOP_CONFIG,
    });
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child, 'research')]);

    const { events, result } = await eventsAndResult(parent.harness, 'go');
    const rootId = delegateRootsOf(events)[0]!;
    const rootless = events.filter((event) => event.producer.kind === 'turn' && event.producer.parentExecutionId === undefined);
    const childEntry = events.filter((event) => event.producer.id === 'turn:compaction' && event.executionId !== rootId && event.type === 'execution.progress' && event.details?.trigger === 'turn-entry');

    expect(childEntry.map((event) => event.type === 'execution.progress' && event.details?.reason)).toEqual(['unknown entry']);
    expect(new Set(rootless.map((event) => event.executionId))).toEqual(new Set([rootId]));
    expect(result.text).toBe('parent answer');
  });

  test('a sub-agent past its own deadline under a modelTimeoutMs names its parent, and no execution ends twice', async () => {
    const waits = createExecutable({
      name: 'waits',
      kind: 'action',
      description: 'resolves when its signal aborts',
      schema: z.object({}),
      execute: (_input, ctx) => new Promise((resolve) => ctx.signal?.addEventListener('abort', () => resolve('stopped'), { once: true })),
    });
    const child = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[{ name: 'waits', toolUseId: 'tu-inner', input: {} }], 'unused'], []),
      executables: [waits],
      loopConfig: { ...LOOP_CONFIG, budget: { maxIterations: 10, maxDurationMs: 40 }, modelTimeoutMs: 1_000 },
    });
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent recovered'], [delegate(child, 'research')]);

    const { events, result } = await eventsAndResult(parent.harness, 'go');
    const rootId = delegateRootsOf(events)[0]!;
    const rootless = events.filter((event) => event.producer.kind === 'turn' && event.producer.parentExecutionId === undefined);
    const terminalIds = events.filter((event) => event.type === 'execution.completed' || event.type === 'execution.failed').map((event) => event.executionId);
    const abortedBeforeStart = events.filter((event) => event.type === 'execution.failed' && event.error.message.includes('aborted before start'));

    expect(new Set(rootless.map((event) => event.executionId))).toEqual(new Set([rootId]));
    expect(terminalIds).toHaveLength(new Set(terminalIds).size);
    expect(abortedBeforeStart).toHaveLength(1);
    expect(abortedBeforeStart[0]!.producer.kind).toBe('model');
    expect(abortedBeforeStart[0]!.producer.parentExecutionId).toBeDefined();
    expect(result.text).toBe('parent recovered');
  });
});

describe('asExecutable — a terminated sub-agent', () => {
  test('a guard termination inside the sub-agent fails the tool call with the guard\'s error code', async () => {
    const limited = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[{ name: 'noop', toolUseId: 'tu-inner', input: { reason: 'x' } }], 'unused'], []),
      executables: [createExecutable({ name: 'noop', kind: 'action', description: 'd', schema: z.object({ reason: z.string() }), execute: () => 'ok' })],
      loopConfig: { ...LOOP_CONFIG, budget: { maxIterations: 1, maxDurationMs: 60_000 } },
    });
    const events = await collect(delegate(limited, 'research').execute({ query: 'q' }, { executionId: 'tool-exec', actionId: 'tu-1' }));

    expect(events.some((event) => event.type === 'control.terminated')).toBe(false);
    expect(failureOf(events, 'tool-exec')?.error.code).toBe('ITERATION_LIMIT');
    expect(events.some((event) => event.type === 'execution.failed' && event.producer.kind === 'turn')).toBe(true);
  });

  test('a sub-agent hitting its own budget fails only that tool call: the parent continues and its session is not persisted as terminated', async () => {
    const noop = createExecutable({ name: 'noop', kind: 'action', description: 'd', schema: z.object({ reason: z.string() }), execute: () => 'ok' });
    const limitedHarness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[{ name: 'noop', toolUseId: 'tu-inner', input: { reason: 'x' } }], 'unused'], []),
      executables: [noop],
      loopConfig: { ...LOOP_CONFIG, budget: { maxIterations: 1, maxDurationMs: 60_000 } },
    });
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent recovered'], [delegate(limitedHarness, 'research')]);

    const result = await drainTurn(parent.harness.turn({ input: 'go' }));
    const stored = await parent.store.get(result.sessionId);

    expect(result.outcome).toBe('success');
    expect(result.text).toBe('parent recovered');
    expect(textOfResult(parent.seen[1]!, 'tu-research')).toContain('Iteration limit exceeded');
    expect(stored?.pauseMetadata).toBeUndefined();
  });

  test('a parent guard with scope all still terminates the tree while a sub-agent runs', async () => {
    const child = await makeHarness(['child answer'], []);
    const parent = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[callOf('research', 'tu-research')], 'unused'], []),
      executables: [delegate(child.harness, 'research')],
      loopConfig: { ...LOOP_CONFIG, budget: { maxIterations: 1, maxDurationMs: 60_000 } },
    });

    const result = await drainTurn(parent.turn({ input: 'go' }));

    expect(result.outcome).not.toBe('success');
  });
});

describe('asExecutable — resume state', () => {
  test('re-entry whose state names a branch of another session, another call, or another user is refused VALIDATION_FAILED, leaving no cursor behind', async () => {
    const log = new SessionLog(memoryStore());
    const { session: owner } = await log.create('default', 'u1');
    const { session: other } = await log.create('default', 'u1');
    const { branch } = await log.openBranch({ origin: { sessionId: owner.sessionId, seq: 2, actionId: 'tu-1' }, harnessId: 'default' });
    const child = await makeHarness([], []);
    const tool = delegate(child.harness, 'research').delegate.bind(log, PARENT_BOUNDS);
    const state = { kind: 'delegate-branch', sessionId: branch.sessionId };
    const contexts: ExecutionContext[] = [
      { executionId: 'another-session', sessionId: other.sessionId, ownerId: 'u1', actionId: 'tu-1', intentSeq: 3, resume: { payload: 'x', state } },
      { executionId: 'another-call', sessionId: owner.sessionId, ownerId: 'u1', actionId: 'tu-2', intentSeq: 3, resume: { payload: 'x', state } },
      { executionId: 'not-a-branch', sessionId: owner.sessionId, ownerId: 'u1', actionId: 'tu-1', intentSeq: 3, resume: { payload: 'x', state: { kind: 'delegate-branch', sessionId: other.sessionId } } },
      { executionId: 'another-user', sessionId: owner.sessionId, ownerId: 'u2', actionId: 'tu-1', intentSeq: 3, resume: { payload: 'x', state } },
    ];
    log.evictAll();

    for (const ctx of contexts) {
      const failed = failureOf(await collect(tool.execute({ query: 'q' }, ctx)), ctx.executionId);

      expect(failed?.error).toMatchObject({ code: 'VALIDATION_FAILED', details: { cause: 'not this call\'s branch' } });
      expect(log.residentCursors).toBe(0);
    }
  });

  test('re-entry whose state is not { kind: \'delegate-branch\', sessionId } is refused VALIDATION_FAILED naming the cause', async () => {
    const log = new SessionLog(memoryStore());
    const { session: owner } = await log.create('default', 'u1');
    const child = await makeHarness([], []);
    const tool = delegate(child.harness, 'research').delegate.bind(log, PARENT_BOUNDS);
    const states: Array<JsonValue | undefined> = [undefined, { kind: 'agent-session', sessionId: 's' }, { kind: 'delegate-branch', session: { sessionId: 's', messages: [] } }, { kind: 'delegate-branch', sessionId: '' }];

    for (const state of states) {
      const ctx = { executionId: 'tool-exec', sessionId: owner.sessionId, ownerId: 'u1', actionId: 'tu-1', intentSeq: 3, resume: { payload: 'x', state } };
      const failed = failureOf(await collect(tool.execute({ query: 'q' }, ctx)), 'tool-exec');

      expect(failed?.error).toMatchObject({ code: 'VALIDATION_FAILED', details: { cause: 'pause state shape' } });
    }
  });
});

describe('asExecutable — branch isolation', () => {
  test('metadata reaches a tool inside the sub-agent unchanged, and is not written to either session', async () => {
    const seenByTool: unknown[] = [];
    const probe = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Records the metadata it runs under.',
      schema: z.object({}),
      execute: function (_input, ctx) {
        seenByTool.push(ctx.metadata);

        return 'probed';
      },
    });
    const principal = { ownerId: 'ada', token: 'tok-ada-secret' };
    const child = await makeHarness([[{ name: 'probe', toolUseId: 'tu-inner', input: {} }], 'child answer'], [probe]);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')]);

    const result = await drainTurn(parent.harness.turn({ input: 'go', metadata: principal }));
    const [branchId] = await branchIdsOf(parent.store, result.sessionId);

    expect(result.outcome).toBe('success');
    expect(seenByTool).toEqual([principal]);
    expect(JSON.stringify(await parent.store.get(result.sessionId))).not.toContain('tok-ada-secret');
    expect(JSON.stringify(await parent.store.get(branchId!))).not.toContain('tok-ada-secret');
    expect(await storedSessionCount(child.store)).toBe(0);
  });
  test('a tool inside the sub-agent runs as the parent session\'s owner, and the branch is stored under it', async () => {
    const owners: (string | undefined)[] = [];
    const probe = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Records the user it runs as.',
      schema: z.object({}),
      execute: function (_input, ctx) {
        owners.push(ctx.ownerId);

        return 'probed';
      },
    });
    const child = await makeHarness([[{ name: 'probe', toolUseId: 'tu-inner', input: {} }], 'child answer'], [probe]);
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')]);

    const result = await drainTurn(parent.harness.turn({ input: 'go', ownerId: 'ada' }));
    const [branchId] = await branchIdsOf(parent.store, result.sessionId);

    expect(result.outcome).toBe('success');
    expect(owners).toEqual(['ada']);
    expect(await parent.store.ownerOf(branchId!)).toBe('ada');
  });
});

describe('asExecutable — a sub-agent keeps its own observers', () => {
  test('the sub-agent\'s own eachEvent and middleware see its events, and the parent\'s eachEvent sees each of them once', async () => {
    const childStarts: string[] = [];
    const parentStarts: string[] = [];
    const childMiddleware: string[] = [];
    const child = await openHarness({
      store: memoryStore(),
      model: scriptedModel(['child answer'], []),
      loopConfig: LOOP_CONFIG,
      on: {
        eachEvent(event: RuntimeEvent) {
          if (event.type === 'execution.started' && event.producer.kind === 'model') {
            childStarts.push(event.executionId);
          }
        },
      },
      middleware: [function (next) {
        childMiddleware.push('wrapped');

        return next;
      }],
    });
    const parent = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[callOf('research', 'tu-research')], 'parent answer'], []),
      loopConfig: LOOP_CONFIG,
      executables: [delegate(child, 'research')],
      on: {
        eachEvent(event: RuntimeEvent) {
          if (event.type === 'execution.started' && event.producer.kind === 'model') {
            parentStarts.push(event.executionId);
          }
        },
      },
    });

    await drainTurn(parent.turn({ input: 'go' }));

    expect(childStarts).toHaveLength(1);
    expect(childMiddleware).toEqual(['wrapped']);
    expect(parentStarts).toHaveLength(3);
    expect(new Set(parentStarts).size).toBe(3);
    const [childStart] = childStarts;
    expect(childStart).toBeDefined();
    expect(parentStarts).toContain(childStart!);
  });

  test('the parent\'s eachEvent is told the parent\'s scope on the sub-agent\'s forwarded events; the sub-agent\'s own, the branch\'s', async () => {
    const childModelStarts: string[] = [];
    const childScopes = new Set<string>();
    const parentScopes = new Map<string, string>();
    const child = await openHarness({
      store: memoryStore(),
      model: scriptedModel(['child answer'], []),
      loopConfig: LOOP_CONFIG,
      on: {
        eachEvent(event, scope) {
          childScopes.add(scope.sessionId);

          if (event.type === 'execution.started' && event.producer.kind === 'model') {
            childModelStarts.push(event.executionId);
          }
        },
      },
    });
    const parent = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[callOf('research', 'tu-research')], 'parent answer'], []),
      loopConfig: LOOP_CONFIG,
      executables: [delegate(child, 'research')],
      on: {
        eachEvent(event, scope) {
          parentScopes.set(event.executionId, scope.sessionId);
        },
      },
    });

    const result = await drainTurn(parent.turn({ input: 'go', ownerId: 'ada' }));
    const [branchId] = await branchIdsOf(parent.log, result.sessionId);

    expect(childModelStarts).toHaveLength(1);
    expect(parentScopes.get(childModelStarts[0]!)).toBe(result.sessionId);
    expect(new Set(parentScopes.values())).toEqual(new Set([result.sessionId]));
    expect(childScopes).toEqual(new Set([branchId!]));
  });
});

async function makeHarnessWith(turns: Array<string | ToolCall[]>, tools: Executable[], config: Omit<Partial<HarnessConfig>, 'store' | 'model' | 'executables'>): Promise<Made<MemoryStore>> {
  const seen: Message[][] = [];
  const harness = await openHarness({ store: memoryStore(), model: scriptedModel(turns, seen), executables: tools, loopConfig: LOOP_CONFIG, ...config });

  return { harness, seen, store: harness.log };
}

function withMaxIterations(maxIterations: number) {
  return { loopConfig: { ...LOOP_CONFIG, budget: { maxIterations, maxDurationMs: 60_000 } } };
}

function lookupCall(toolUseId: string): ToolCall[] {
  return [{ name: 'lookup', toolUseId, input: { key: 'k' } }];
}

/** The agent roots in the order they start: the parent's first, then each sub-agent's. */
function delegateRootsOf(events: RuntimeEvent[]): string[] {
  return events.filter((event) => event.type === 'execution.started' && event.producer.kind === 'turn').map((event) => event.executionId);
}

async function eventsAndResult(agent: Harness, message: string) {
  const turn = agent.turn({ input: message });
  const events = await collect<RuntimeEvent>(turn.events);

  return { events, result: await turn.result };
}

describe('asExecutable — a sub-agent runs under its parent\'s bounds', () => {
  test('a parent\'s maxIterations bounds a child that sets a higher one: the child\'s call fails ITERATION_LIMIT and the parent continues', async () => {
    const child = await makeHarnessWith([lookupCall('tu-1'), lookupCall('tu-2'), lookupCall('tu-3'), 'child answer'], [lookupTool()], withMaxIterations(10));
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], withMaxIterations(3));

    const { events, result } = await eventsAndResult(parent.harness, 'go');
    const [, childRoot] = delegateRootsOf(events);

    expect(textOfResult(parent.seen[1]!, 'tu-research')).toContain('Iteration limit exceeded');
    expect(failureOf(events, childRoot!)?.error.code).toBe('ITERATION_LIMIT');
    expect(events.some((event) => event.type === 'control.terminated')).toBe(false);
    expect(result.outcome).toBe('success');
    expect(result.text).toBe('parent answer');
  });

  test('a parent\'s beforeActionExecution gates the child\'s calls, and its afterActionExecution sees only the parent\'s own', async () => {
    const gated: string[] = [];
    const after: string[] = [];
    const ran: string[] = [];
    const deleteFile = createExecutable({
      name: 'delete_file',
      kind: 'action',
      description: 'Deletes a file.',
      schema: z.object({ path: z.string() }),
      execute: function (input) {
        ran.push(input.path);

        return `deleted ${input.path}`;
      },
    });
    const child = await makeHarnessWith([[{ name: 'delete_file', toolUseId: 'tu-delete', input: { path: '/a' } }], 'child answer'], [deleteFile], {});
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], {
      on: {
        name: 'policy',
        beforeActionExecution(_context, info) {
          gated.push(info.action.name);

          return { decision: info.action.name === 'delete_file' ? 'deny' : 'allow' };
        },
        afterActionExecution(_context, outcome) {
          after.push(outcome.action.name);
        },
      },
    });

    const { events } = await eventsAndResult(parent.harness, 'go');
    const denied = events.find((event): event is ExecutionFailedEvent => event.type === 'execution.failed' && event.producer.name === 'delete_file');

    expect(gated).toEqual(['research', 'delete_file']);
    expect(denied?.error.code).toBe('POLICY_DENIED');
    expect(ran).toEqual([]);
    expect(toolResultsIn(child.seen[1]!).find((block) => block.toolUseId === 'tu-delete')?.status).toBe('error');
    expect(after).toEqual(['research']);
  });

  test('an extension\'s beforeActionExecution on the parent gates the child\'s calls under the extension\'s name, and its afterActionExecution sees only the parent\'s own', async () => {
    const after: string[] = [];
    const ran: string[] = [];
    const deleteFile = createExecutable({
      name: 'delete_file',
      kind: 'action',
      description: 'Deletes a file.',
      schema: z.object({ path: z.string() }),
      execute: function (input) {
        ran.push(input.path);

        return `deleted ${input.path}`;
      },
    });
    const policy: Extension = {
      name: 'policy',
      open: async () => ({
        executables: [],
        on: {
          beforeActionExecution(_context, info) {
            if (info.action.name === 'delete_file') {
              throw new Error('no deletes');
            }

            return { decision: 'allow' as const };
          },
          afterActionExecution(_context, outcome) {
            after.push(outcome.action.name);
          },
        },
        errors: [],
      }),
      close: async () => { },
    };
    const child = await makeHarnessWith([[{ name: 'delete_file', toolUseId: 'tu-delete', input: { path: '/a' } }], 'child answer'], [deleteFile], {});
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], { extensions: [policy] });

    const { events } = await eventsAndResult(parent.harness, 'go');
    const denied = events.find((event): event is ExecutionFailedEvent => event.type === 'execution.failed' && event.producer.name === 'delete_file');
    const hookError = events.find((event) => event.type === 'execution.progress' && event.message === 'hook error');

    expect(denied?.error.code).toBe('HOOK_ERROR');
    expect(hookError?.type === 'execution.progress' ? hookError.details : undefined).toMatchObject({ hookPoint: 'beforeActionExecution', name: 'policy' });
    expect(ran).toEqual([]);
    expect(after).toEqual(['research']);
  });

  test('a parent\'s beforeExecutableSelection that hides a tool by name hides it from the child: the child\'s model is not offered it, and a call to it is denied', async () => {
    const ran: string[] = [];
    const offered: string[][] = [];
    const seen: Message[][] = [];
    const deleteFile = createExecutable({
      name: 'delete_file',
      kind: 'action',
      description: 'Deletes a file.',
      schema: z.object({ path: z.string() }),
      execute: function (input) {
        ran.push(input.path);

        return `deleted ${input.path}`;
      },
    });
    const play = scriptedPlay([[{ name: 'delete_file', toolUseId: 'tu-delete', input: { path: '/a' } }], 'child answer'], seen);
    const child = await openHarness({
      store: memoryStore(),
      model: chatProcess(function (params) {
        offered.push(params.tools.map((tool) => tool.name));

        return play(params);
      }),
      executables: [lookupTool(), deleteFile],
      loopConfig: LOOP_CONFIG,
    });
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child, 'research')], {
      on: { beforeExecutableSelection: (context) => ({ executables: context.executables.filter((tool) => tool.name !== 'delete_file') }) },
    });

    const { events, result } = await eventsAndResult(parent.harness, 'go');
    const denied = events.find((event): event is ExecutionFailedEvent => event.type === 'execution.failed' && event.producer.name === 'delete_file');

    expect(offered).toEqual([['lookup'], ['lookup']]);
    expect(denied?.error.code).toBe('POLICY_DENIED');
    expect(ran).toEqual([]);
    expect(result.outcome).toBe('success');
  });

  test('a sub-agent\'s model call lists its own tools and none of its parent\'s', async () => {
    const listed: string[][] = [];
    const play = scriptedPlay(['child answer']);
    const child = await openHarness({
      store: memoryStore(),
      model: chatProcess(function (params) {
        listed.push(params.ask.listedExecutables.map((tool) => tool.name));

        return play(params);
      }),
      executables: [lookupTool()],
      loopConfig: LOOP_CONFIG,
    });
    const parentOnly = createExecutable({ name: 'parent_only', kind: 'action', description: 'Only the parent has it.', schema: z.object({}), execute: () => 'parent' });
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child, 'research'), parentOnly], {});

    const { result } = await eventsAndResult(parent.harness, 'go');

    expect(listed).toEqual([['lookup']]);
    expect(result.outcome).toBe('success');
  });

  test('a parent\'s approval answers a pause the child\'s gate raises: the parent suspends, and its approver gets the child\'s call on resume', async () => {
    const ran: string[] = [];
    const approvedCalls: RecordedAction[] = [];
    const send = createExecutable({
      name: 'send',
      kind: 'action',
      description: 'Sends.',
      schema: z.object({}),
      execute: function (_input, ctx) {
        ran.push(ctx.actionId ?? '?');

        return 'sent';
      },
    });
    const approval: ApprovalConfig = {
      approved(payload, call) {
        approvedCalls.push(call);

        return payload === 'yes' ? { kind: 'allow' } : { kind: 'deny' };
      },
    };
    const child = await makeHarnessWith([[{ name: 'send', toolUseId: 'tu-send', input: {} }], 'child sent'], [send], {
      on: { beforeActionExecution: () => ({ decision: 'approve', message: 'send it?' }) },
    });
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], { approval });

    const paused = await drainTurn(parent.harness.turn({ input: 'go' }));

    expect(paused.outcome).toBe('suspended');
    expect(ran).toEqual([]);

    const resumed = await drainTurn(parent.harness.resume(paused.sessionId, 'yes'));

    expect(approvedCalls.map((call) => [call.name, call.id])).toEqual([['send', 'tu-send']]);
    expect(ran).toEqual(['tu-send']);
    expect(resumed.outcome).toBe('success');
    expect(textOfResult(parent.seen[1]!, 'tu-research')).toBe('child sent');
  });

  test('a sub-agent whose batch pauses on two gated calls pauses the parent once, and one resume payload read per call runs both', async () => {
    const sent: string[] = [];
    const send = createExecutable({
      name: 'send',
      kind: 'action',
      description: 'Sends.',
      schema: z.object({ to: z.string() }),
      execute: function (input) {
        sent.push(input.to);

        return `sent to ${input.to}`;
      },
    });
    const approval: ApprovalConfig = {
      approved: (payload, call) => ((payload as Record<string, string>)[call.id] === 'yes' ? { kind: 'allow' } : { kind: 'deny' }),
    };
    const child = await makeHarnessWith([[{ name: 'send', toolUseId: 'tu-a', input: { to: 'bob' } }, { name: 'send', toolUseId: 'tu-b', input: { to: 'carol' } }], 'child sent both'], [send], {
      on: { beforeActionExecution: () => ({ decision: 'approve', message: 'send?' }) },
      approval,
    });
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], {});

    const paused = await drainTurn(parent.harness.turn({ input: 'go' }));
    const pause = (await parent.harness.log.inspect(paused.sessionId))!.state!.pause;

    expect(pause).toMatchObject({ reason: 'reenter', actionId: 'tu-research', state: { kind: 'delegate-branch' } });
    expect(sent).toEqual([]);

    const resumed = await drainTurn(parent.harness.resume(paused.sessionId, { 'tu-a': 'yes', 'tu-b': 'yes' }));

    expect(resumed.outcome).toBe('success');
    expect(sent).toEqual(['bob', 'carol']);
    expect(textOfResult(parent.seen[1]!, 'tu-research')).toBe('child sent both');
  });

  test('a child paused on one call hands its parent the structured value unchanged, in the event and in the stored pause', async () => {
    const prompt = { question: 'Which account?', options: ['a', 'b'] };
    const ask = createExecutable({ name: 'ask', kind: 'action', description: 'Asks.', schema: z.object({}), execute: () => suspension({ value: prompt, state: {} }) });
    const child = await makeHarnessWith([[{ name: 'ask', toolUseId: 'tu-ask', input: {} }], 'done'], [ask], {});
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], {});
    const turn = parent.harness.turn({ input: 'go' });
    const events = await collect(turn.events);

    const pause = (await parent.harness.log.inspect((await turn.result).sessionId))!.state!.pause;

    expect(pause).toMatchObject({ reason: 'reenter', value: prompt });
    expect(events.filter((event) => event.type === 'control.suspended')).toContainEqual(expect.objectContaining({ details: expect.objectContaining({ mode: 'reenter', actionId: 'tu-research', value: prompt }) }));
  });

  describe('a parent\'s approval edits what the child\'s own approval then judges', () => {
    async function resumedWithEdit(amount: number) {
      const paid: unknown[] = [];
      const sendPayment = createExecutable({
        name: 'send_payment',
        kind: 'action',
        description: 'Pays.',
        schema: z.object({ to: z.string(), amount: z.number() }),
        execute: function (input) {
          paid.push(input);

          return 'paid';
        },
      });
      const childApproval: ApprovalConfig = { approved: (_payload, call) => ((call.input.amount as number) > 100 ? { kind: 'deny', message: 'over the limit' } : { kind: 'allow' }) };
      const parentApproval: ApprovalConfig = { approved: (): ApprovalDecision => ({ kind: 'edit', input: { to: 'bob', amount } }) };
      const child = await makeHarnessWith([[{ name: 'send_payment', toolUseId: 'tu-pay', input: { to: 'bob', amount: 50 } }], 'child done'], [sendPayment], {
        on: { beforeActionExecution: () => ({ decision: 'approve', message: 'pay?' }) },
        approval: childApproval,
      });
      const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], { approval: parentApproval });
      const paused = await drainTurn(parent.harness.turn({ input: 'go' }));
      const { state } = (await parent.harness.log.inspect(paused.sessionId))!.state!.pause as unknown as { state: { sessionId: string } };

      expect(paused.outcome).toBe('suspended');

      await drainTurn(parent.harness.resume(paused.sessionId, 'go'));

      return { paid, claim: (await parent.harness.log.inspect(state.sessionId))!.resumed! };
    }

    test('an edit the child\'s approval refuses on its re-ask never runs the body, and the claim records the denial', async () => {
      const { paid, claim } = await resumedWithEdit(500);

      expect(paid).toEqual([]);
      expect(claim.decisions).toEqual([{ actionId: 'tu-pay', kind: 'deny', message: 'over the limit' }]);
    });

    test('an edit both approve runs once with the edited input, and the claim records the edit', async () => {
      const { paid, claim } = await resumedWithEdit(20);

      expect(paid).toEqual([{ to: 'bob', amount: 20 }]);
      expect(claim.decisions).toEqual([{ actionId: 'tu-pay', kind: 'edit', input: { to: 'bob', amount: 20 } }]);
    });
  });

  test('a parent\'s guard with no scope observes the child\'s events at the child\'s level: its termination fails the child\'s call and the parent continues', async () => {
    const secondToolStart: GuardPolicy = {
      name: 'secondToolStart',
      observe(event, state) {
        const started = (state as number | undefined) ?? 0;
        const count = event.type === 'execution.started' && event.producer.kind === 'action' ? started + 1 : started;

        if (count < 2) {
          return { state: count };
        }

        return { state: count, terminate: { code: CoreErrors.POLICY_DENIED.code, message: 'A second tool started', kind: 'failure' } };
      },
    };
    const child = await makeHarnessWith([lookupCall('tu-1'), lookupCall('tu-2'), 'child answer'], [lookupTool()], {});
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], { guards: [secondToolStart] });

    const { events, result } = await eventsAndResult(parent.harness, 'go');
    const [, childRoot] = delegateRootsOf(events);

    expect(failureOf(events, childRoot!)?.error.code).toBe('POLICY_DENIED');
    expect(textOfResult(parent.seen[1]!, 'tu-research')).not.toBe('child answer');
    expect(result.outcome).toBe('success');
    expect(result.text).toBe('parent answer');
  });

  test('a parent\'s guard keeps its state per level: inside the child it starts fresh and counts the child\'s audits alone, and the parent\'s level counts the run', async () => {
    const counted: string[] = [];
    const audits: GuardPolicy = {
      name: 'audits',
      scope: 'all',
      observe(event, state) {
        if (event.type !== 'execution.progress' || event.message !== GATE_AUDIT_MESSAGE) {
          return { state };
        }

        const count = ((state as number | undefined) ?? 0) + 1;
        counted.push(`${String(event.details?.actionId)}:${count}`);

        return { state: count };
      },
    };
    const auditing: OnConfig = { name: 'auditing', beforeActionExecution: (_context, { action }) => ({ decision: 'allow', audit: { actionId: action.id } }) };
    const child = await makeHarnessWith([lookupCall('tu-child'), 'child answer'], [lookupTool()], {});
    const parent = await makeHarnessWith([lookupCall('tu-root'), [callOf('research', 'tu-research')], 'parent answer'], [lookupTool(), delegate(child.harness, 'research')], { on: auditing, guards: [audits] });

    const { result } = await eventsAndResult(parent.harness, 'go');

    expect(counted).toEqual(['tu-root:1', 'tu-research:2', 'tu-child:1', 'tu-child:3']);
    expect(result.outcome).toBe('success');
  });

  test('a child\'s audits reach the parent\'s guard before the parent\'s next batch is gated: the parent\'s crossing call never runs', async () => {
    const ran: string[] = [];
    const lookup = createExecutable({ name: 'lookup', kind: 'action', description: 'Looks up.', schema: z.object({ key: z.string() }), execute: (_input, ctx) => { ran.push(ctx.actionId ?? '?'); return 'found'; } });
    const overOne: GuardPolicy = {
      name: 'overOne',
      scope: 'all',
      observe(event, state) {
        if (event.type !== 'execution.progress' || event.message !== GATE_AUDIT_MESSAGE || event.details?.tool !== 'lookup') {
          return { state };
        }

        const count = ((state as number | undefined) ?? 0) + 1;

        return count > 1 ? { state: count, terminate: { code: CoreErrors.POLICY_DENIED.code, message: 'over one lookup', kind: 'failure' } } : { state: count };
      },
    };
    const auditing: OnConfig = { name: 'auditing', beforeActionExecution: (_context, { action }) => ({ decision: 'allow', audit: { tool: action.name } }) };
    const child = await makeHarnessWith([lookupCall('tu-child'), 'child answer'], [lookup], {});
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], lookupCall('tu-root'), 'parent answer'], [lookup, delegate(child.harness, 'research')], { on: auditing, guards: [overOne] });

    const { result } = await eventsAndResult(parent.harness, 'go');

    expect(ran).toEqual(['tu-child']);
    expect(result.error?.code).toBe('POLICY_DENIED');
  });

  test('bounds reach a grandchild through the child: the parent\'s maxIterations fails the grandchild\'s call, and the child and the parent both succeed', async () => {
    const grandchild = await makeHarnessWith([lookupCall('tu-1'), lookupCall('tu-2'), lookupCall('tu-3'), 'grandchild answer'], [lookupTool()], withMaxIterations(10));
    const child = await makeHarnessWith([[callOf('deep', 'tu-deep-call')], 'child answer'], [delegate(grandchild.harness, 'deep')], withMaxIterations(10));
    const parent = await makeHarnessWith([[callOf('research', 'tu-research')], 'parent answer'], [delegate(child.harness, 'research')], withMaxIterations(2));

    const { events, result } = await eventsAndResult(parent.harness, 'go');
    const [, , grandchildRoot] = delegateRootsOf(events);

    expect(failureOf(events, grandchildRoot!)?.error.code).toBe('ITERATION_LIMIT');
    expect(textOfResult(child.seen[1]!, 'tu-deep-call')).toContain('Iteration limit exceeded');
    expect(textOfResult(parent.seen[1]!, 'tu-research')).toBe('child answer');
    expect(result.outcome).toBe('success');
    expect(result.text).toBe('parent answer');
  });

  test('a parent\'s tokenBudget becomes the child\'s own: with no guard but the child\'s, a child with none terminates TOKEN_BUDGET_HARD at exactly the parent\'s hardLimit', async () => {
    const usage: Usage = { inputTokens: 40, outputTokens: 10, totalTokens: 50, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };
    const child = await openHarness({
      store: memoryStore(),
      model: decisionProcess(() => ({ kind: 'finish', text: 'child answer' }), { metadata: { usage } }),
      loopConfig: LOOP_CONFIG,
    });
    const log = new SessionLog(memoryStore());
    const { session: owner } = await log.create('default', 'u1');

    async function runUnder(hardLimit: number, actionId: string): Promise<RuntimeEvent[]> {
      const tool = delegate(child, 'research').delegate.bind(log, { loopConfig: { ...LOOP_CONFIG, tokenBudget: { hardLimit } } });

      return collect(tool.execute({ query: 'q' }, { executionId: actionId, sessionId: owner.sessionId, ownerId: 'u1', actionId, intentSeq: 2 }));
    }

    const atLimit = await runUnder(50, 'tu-at');
    const [atLimitRoot] = delegateRootsOf(atLimit);
    const underLimit = await runUnder(51, 'tu-under');

    expect(failureOf(atLimit, atLimitRoot!)?.error.code).toBe('TOKEN_BUDGET_HARD');
    expect(failureOf(atLimit, 'tu-at')?.error.code).toBe('TOKEN_BUDGET_HARD');
    expect(underLimit.some((event) => event.type === 'execution.failed')).toBe(false);
  });

  test('a parent\'s tokenBudget counts the usage an asModel child reports', async () => {
    const usage: Usage = { inputTokens: 40, outputTokens: 10, totalTokens: 50, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };
    const child = await openHarness({
      store: memoryStore(),
      model: asModel({ ...stateless, decide: async function* () {
        yield { type: 'usage', usage };

        return { kind: 'finish', text: 'child answer' };
      } }, { id: 'rules:child', name: 'child' }),
      loopConfig: LOOP_CONFIG,
    });
    const log = new SessionLog(memoryStore());
    const { session: owner } = await log.create('default', 'u1');
    const tool = delegate(child, 'research').delegate.bind(log, { loopConfig: { ...LOOP_CONFIG, tokenBudget: { hardLimit: 50 } } });
    const events = await collect(tool.execute({ query: 'q' }, { executionId: 'tu-asmodel', sessionId: owner.sessionId, ownerId: 'u1', actionId: 'tu-asmodel', intentSeq: 2 }));

    expect(failureOf(events, 'tu-asmodel')?.error.code).toBe('TOKEN_BUDGET_HARD');
  });

  test('driveChild preserves the first terminal event when a root terminal arrives after control.terminated', async () => {
    const rootEmit = eventsFor('child-root', { id: 'turn:child', kind: 'turn', name: 'child' });
    const termError = toRuntimeError(CoreErrors.TOKEN_BUDGET_HARD.create('budget hit'));

    async function* childStream(): AsyncGenerator<RuntimeEvent & { sessionId: string }> {
      yield { ...rootEmit.started(), sessionId: 's-child' };
      yield { ...rootEmit.terminated('tokenBudget', termError), sessionId: 's-child' };
      yield { ...rootEmit.completed({ text: 'late completion' }), sessionId: 's-child' };
    }

    const gen = driveChild(childStream());
    let next = await gen.next();

    while (!next.done) {
      next = await gen.next();
    }

    expect(next.value).toEqual({ kind: 'failed', error: termError });
  });

  test('a locally interrupted sub-agent preserves scope: local, reason, and suppressed errors without duplicating them', async () => {
    const suppressedItem = toRuntimeError(new Error('cleanup failed'));
    const child = await openHarness({
      store: memoryStore(),
      model: asModel({
        init() {
          throw new RokeError('child timed out', {
            code: CoreErrors.DEADLINE_EXCEEDED.code,
            kind: 'interrupted',
            reason: CoreErrors.DEADLINE_EXCEEDED.code,
            scope: 'local',
            suppressed: [suppressedItem],
          });
        },
        evolve: (state) => state,
        decide: async function* () {
          return { kind: 'finish', text: 'never' };
        },
      }, { id: 'rules:local-timeout', name: 'local-timeout' }),
      loopConfig: LOOP_CONFIG,
    });
    const log = new SessionLog(memoryStore());
    const { session: owner } = await log.create('default', 'u1');
    const tool = delegate(child, 'research').delegate.bind(log, { loopConfig: LOOP_CONFIG });

    const events = await collect(tool.execute({ query: 'q' }, { executionId: 'tu-local', sessionId: owner.sessionId, ownerId: 'u1', actionId: 'tu-local', intentSeq: 2 }));
    const failed = failureOf(events, 'tu-local');

    expect(failed?.error.kind).toBe('interrupted');

    if (failed?.error.kind === 'interrupted') {
      expect(failed.error.code).toBe(CoreErrors.DEADLINE_EXCEEDED.code);
      expect(failed.error.reason).toBe(CoreErrors.DEADLINE_EXCEEDED.code);
      expect(failed.error.scope).toBe('local');
      expect(failed.error.suppressed).toEqual([suppressedItem]);
    }
  });

  test('a bound sub-agent run without a parent session still enforces its bound parent bounds', async () => {
    const ping = createExecutable({
      name: 'ping',
      kind: 'action',
      description: 'Ping.',
      schema: z.object({}),
      execute: function () { return 'pong'; },
    });
    const child = await makeHarnessWith([
      [{ name: 'ping', toolUseId: 'tu-1', input: {} }],
      [{ name: 'ping', toolUseId: 'tu-2', input: {} }],
      'done',
    ], [ping], { loopConfig: { budget: { maxIterations: 5, maxDurationMs: 30_000 } } });
    const log = new SessionLog(memoryStore());
    const bound = delegate(child.harness, 'research').delegate.bind(log, {
      loopConfig: { ...LOOP_CONFIG, budget: { maxIterations: 1, maxDurationMs: 30_000 } },
    });

    const events = await collect(bound.execute({ query: 'q' }, { executionId: 'tu-ephemeral-bound' }));

    expect(events.some((event) => event.type === 'execution.progress' && event.message === 'branch ephemeral' && event.details?.reason === 'no parent session')).toBe(true);
    expect(failureOf(events, 'tu-ephemeral-bound')?.error.code).toBe('ITERATION_LIMIT');
  });
});
