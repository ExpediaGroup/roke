import { memoryStore } from './memory-store.js';
// The crash matrix: a process dying immediately before or immediately after each commit leaves a
// log that folds to exactly the state before that commit or exactly the state after it, and a
// change feed that agrees with the records the file holds. The SIGKILL case in
// crash-recovery.test.ts proves the model once end to end; this one covers every moment in
// process, by making the transaction itself the point of death. It runs under each commit policy
// with one invariant: no recorded work runs again, every intent without a result is reported
// unknown, and a flush the policy stages writes nothing, so a crash after it folds exactly as a
// crash before the next commit. Under `turn` with checkpoints, a crash after round k leaves at most
// k mod n rounds unknown.
import { afterAll, describe, expect, spyOn, test } from 'bun:test';
import { Database as ReadOnly } from 'bun:sqlite';
import { Database } from './sqlite.js';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import type { TurnResult, Executable, RuntimeEvent, SessionData, SessionRecord, Summary, Model } from '../core/index.js';
import type { Message, ModelStreamEvent, StreamResult } from '../chat/index.js';
import { isTerminalEvent, parseSessionRecord } from '../core/index.js';
import { createExecutable, suspension } from '../runtime/index.js';
import { chatModel, validateMessageStructure } from '../chat/index.js';
import { keepRecent } from '../chat/compaction.fixtures.js';
import { compactingModel, SYSTEM, scriptedProvider } from '../chat/chat.fixtures.js';
import type { ExecutableContext, FoldResult, ActionExecutionState } from '../runtime/index.js';
import { openHarness } from '../harness/index.js';
import type { HarnessConfig } from '../harness/index.js';
import { assistantText, userText } from '../runtime/session-fold.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { bodiesOf, chatProcess, drain, messagesIn, saveWith, scriptedModel, scriptedPlay, until, untilStreaming, writeInterruptedTurn } from '../loop/test-helpers.fixtures.js';
import type { ToolCall } from '../loop/test-helpers.fixtures.js';
import { ExecutableRegistry } from '../loop/index.js';
import type { PipelineConfig } from '../loop/index.js';
import { streamWithSession } from '../loop/pipeline.fixtures.js';
import { createHost } from '../host/index.js';
import type { Admission, Recovered, Stopped } from '../host/index.js';
import { RECOVERY_MESSAGE } from '../loop/recovery.js';
import { SessionLog } from './session-log.js';
import type { AppendedRecords, CommitPolicy, FlushReason } from './session-log.js';
import { sqliteStore } from './sqlite-store.js';
import type { SqliteStore } from './sqlite-store.js';

const root = mkdtempSync(join(tmpdir(), 'crash-matrix-'));

afterAll(() => rmSync(root, { recursive: true, force: true }));

/** What a fold says, reduced to what a crash can change. */
interface Shape {
  roles: string[];
  actionExecution: ActionExecutionState;
  state: boolean;
}

function shapeOf(fold: FoldResult | undefined): Shape {
  return fold
    ? { roles: messagesIn(fold.entries).map((m) => m.role), actionExecution: fold.actionExecution, state: fold.state !== undefined }
    : { roles: [], actionExecution: { kind: 'idle' }, state: false };
}

const EMPTY: Shape = { roles: [], actionExecution: { kind: 'idle' }, state: false };
const BATCH: Shape = { roles: ['user', 'assistant'], actionExecution: { kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-1'] }, state: false };
const BATCH_IDEMPOTENT: Shape = { roles: ['user', 'assistant'], actionExecution: { kind: 'outstanding', neverStarted: ['tu-1'], outcomeUnknown: [] }, state: false };
const RESULT: Shape = { roles: ['user', 'assistant', 'user'], actionExecution: { kind: 'idle' }, state: false };
const STATE: Shape = { roles: ['user', 'assistant', 'user', 'assistant'], actionExecution: { kind: 'idle' }, state: true };

type Phase = 'before' | 'after';

const POLICIES: CommitPolicy[] = [{ at: 'step' }, { at: 'turn' }, { at: 'turn', checkpointEveryRounds: 1 }, { at: 'turn', checkpointEveryRounds: 2 }];

function nameOf(policy: CommitPolicy): string {
  return policy.at === 'turn' && policy.checkpointEveryRounds !== undefined ? `turn, a checkpoint every ${policy.checkpointEveryRounds} rounds` : policy.at;
}

const NAMED_POLICIES: [string, CommitPolicy][] = POLICIES.map((commit) => [nameOf(commit), commit]);

/**
 * One flush of a row's work that carries records, in order: the reason it names, and what the file
 * folds to once its records are in. A write outside the loop (an admission, a resume claim, a
 * branch's creation, a save) commits whatever the policy, and is a `commit` here. A batch-settled
 * flush names its round, counted within its own turn: a delegate's turn counts its own.
 */
type Point<S> =
  | { readonly reason: Exclude<FlushReason, 'batch-settled'>; readonly shape: S }
  | { readonly reason: 'batch-settled'; readonly round: number; readonly shape: S };

/** Whether a flush commits under `policy`: the contract the matrix checks, stated here rather than read from the log. */
function commitsUnder<S>(policy: CommitPolicy, point: Point<S>): boolean {
  if (policy.at === 'step' || point.reason === 'intent' || point.reason === 'commit') {
    return true;
  }

  return point.reason === 'batch-settled' && policy.checkpointEveryRounds !== undefined && point.round % policy.checkpointEveryRounds === 0;
}

interface Transaction<S> {
  readonly flush: number;
  readonly before: S;
  readonly after: S;
}

/**
 * A row's transactions under `policy`: the k-th commit, with what a crash before it and after it
 * folds to. A point the policy stages writes nothing, so its shape is never one a crash folds to:
 * the next commit's `before` is the last committed point's shape.
 */
function transactions<S>(start: S, points: readonly Point<S>[], policy: CommitPolicy): Transaction<S>[] {
  const committed: Transaction<S>[] = [];
  let before = start;

  for (const point of points) {
    if (commitsUnder(policy, point)) {
      committed.push({ flush: committed.length + 1, before, after: point.shape });
      before = point.shape;
    }
  }

  return committed;
}

/** The phases of one transaction, each with the shape a crash in it folds to. */
function phases<S>(transaction: Transaction<S>): [Phase, S][] {
  return [['before', transaction.before], ['after', transaction.after]];
}

/**
 * The process dies at the `flush`-th transaction of the turn: before it ran, or after it committed.
 * Every transaction after that throws too, since a dead process writes nothing more.
 */
function crashAt(flush: number, phase: Phase): { restore(): void } {
  const original = Database.prototype.inTransaction;
  const originalGetOnce = Database.prototype.getOnce;
  const freshDbs = new WeakSet<Database>();
  let count = 0;
  let dead = false;

  // A freshly opened existing slot runs one `inTransaction` in `Slot`'s constructor to claim its
  // epoch; skip that handle-init transaction so `flush` counts turn/store writes alone.
  const openSpy = spyOn(Database.prototype, 'getOnce').mockImplementation(function (this: Database, sql: string, ...params: never[]) {
    if (sql === 'PRAGMA user_version') {
      freshDbs.add(this);
    }

    return originalGetOnce.call(this, sql, ...params);
  } as never);

  const spy = spyOn(Database.prototype, 'inTransaction').mockImplementation(function (this: Database, fn: () => unknown, options?: { deferred?: boolean }) {
    if (options?.deferred || freshDbs.delete(this)) {
      return original.call(this, fn, options);
    }

    if (dead) {
      throw new Error('the process is dead');
    }

    count += 1;

    if (count === flush && phase === 'before') {
      dead = true;
      throw new Error(`crashed before flush ${flush}`);
    }

    const out = original.call(this, fn, options);

    if (count === flush) {
      dead = true;
      throw new Error(`crashed after flush ${flush}`);
    }

    return out;
  } as never);

  return {
    restore: () => {
      spy.mockRestore();
      openSpy.mockRestore();
    },
  };
}

function probe(idempotent: boolean, execute: (input: unknown, ctx: ExecutableContext) => Promise<string> = async () => 'probed'): Executable {
  return createExecutable({ name: 'probe', kind: 'action', description: 'A tool.', schema: z.object({}), idempotent, execute });
}

/** Every record the slot file holds for `sessionId`, in seq order, as the feed would parse it. */
function fileRecords(dir: string, sessionId: string): SessionRecord[] {
  const db = new ReadOnly(join(dir, 'slot-0000.db'), { readonly: true });
  const rows = db.prepare<{ stored: string }, [string]>('SELECT stored FROM records WHERE session_id = ? ORDER BY seq').all(sessionId);
  db.close();

  return rows.map((row) => parseSessionRecord(JSON.parse(row.stored)));
}

/** The records the feed's `records` changes carry, concatenated in position order. */
async function feedRecords(log: SessionLog<SqliteStore>, sessionId: string): Promise<SessionRecord[]> {
  const page = await log.store.changes(0, { after: 0 });

  return page.kind === 'changes' ? page.changes.flatMap((change) => (change.kind === 'records' && change.sessionId === sessionId ? change.records : [])) : [];
}

/** The file's fold, once a cursor hydrated from it has given the fold's call verdict from its tail alone. */
async function foldAgreed(reopened: SessionLog<SqliteStore>, sessionId: string): Promise<FoldResult | undefined> {
  const fold = await reopened.inspect(sessionId);
  const held = fold ? await reopened.open(sessionId) : undefined;

  if (fold && held) {
    expect(held.actionExecution()).toEqual(fold.actionExecution);
    await held.release();
  }

  return fold;
}

/** One turn: the user's message, one tool call, its result, a final answer. Returns what the file folds to afterwards, and whether its feed agrees with its records. */
async function turnThatCrashes(options: { commit: CommitPolicy; idempotent: boolean; flush: number; phase: Phase }): Promise<{ shape: Shape; died: boolean; feedAgrees: boolean }> {
  const dir = mkdtempSync(join(root, 'log-'));
  const harness = await openHarness({
    store: sqliteStore({ dir, slots: 1 }),
    commit: options.commit,
    model: scriptedModel([[{ name: 'probe', toolUseId: 'tu-1', input: {} }], 'done'], []),
    executables: [probe(options.idempotent)],
  });
  const { session: { sessionId } } = await harness.log.create('agent', 'u1');

  const crash = crashAt(options.flush, options.phase);
  let died = false;

  try {
    died = (await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }))).outcome === 'failure';
  }
  finally {
    crash.restore();
  }

  const reopened = new SessionLog(sqliteStore({ dir, slots: 1 }));
  const feedAgrees = Bun.deepEquals(await feedRecords(reopened, sessionId), fileRecords(dir, sessionId));

  return { shape: shapeOf(await foldAgreed(reopened, sessionId)), died, feedAgrees };
}

/**
 * The matrix's rows. A row with a `site` is a flush in that loop source, and each such flush
 * carries a `// crash-matrix: <row>` marker naming it; the rest are writes outside the loop.
 */
const ROWS: { name: string; site?: string }[] = [
  { name: 'intent flush', site: 'action-phase.ts' },
  { name: 'result flush', site: 'action-execution.ts' },
  { name: 'state flush' },
  { name: 'compaction op' },
  { name: 'parallel results', site: 'action-execution.ts' },
  { name: 'defer', site: 'action-phase.ts' },
  { name: 'defer body failed', site: 'action-phase.ts' },
  { name: 'superseded re-entry', site: 'action-phase.ts' },
  { name: 'claim' },
  { name: 'resumed intent', site: 'turn-loop.ts' },
  { name: 'resumed result', site: 'action-execution.ts' },
  { name: 'recovered: synthesized', site: 'recovery.ts' },
  { name: 'recovered: unrun', site: 'recovery.ts' },
  { name: 'fork' },
];

/** The intent flush (the assistant message alone in an idempotent batch), the result flush, and the state flush (the final message and the state). */
const TURN_MOMENTS: { moment: string; idempotent: boolean; points: Point<Shape>[] }[] = [
  { moment: 'one idempotent call', idempotent: true, points: [{ reason: 'batch-start', shape: BATCH_IDEMPOTENT }, { reason: 'batch-settled', round: 1, shape: RESULT }, { reason: 'commit', shape: STATE }] },
  { moment: 'one call that is not idempotent', idempotent: false, points: [{ reason: 'intent', shape: BATCH }, { reason: 'batch-settled', round: 1, shape: RESULT }, { reason: 'commit', shape: STATE }] },
];

for (const commit of POLICIES) {
  describe(`commit at ${nameOf(commit)}`, () => {
    for (const { moment, idempotent, points } of TURN_MOMENTS) {
      for (const transaction of transactions(EMPTY, points, commit)) {
        describe(`${moment}, transaction ${transaction.flush}`, () => {
          test.each(phases(transaction))('a crash %s the transaction folds to that exact state, and the feed carries exactly the records the file holds', async (phase, expected) => {
            const { shape, died, feedAgrees } = await turnThatCrashes({ commit, idempotent, flush: transaction.flush, phase });

            expect(died).toBe(true);
            expect(shape).toEqual(expected);
            expect(feedAgrees).toBe(true);
          });
        });
      }
    }
  });
}

/** What the file folds to after the turn's opening and `rounds` finished rounds of one unsafe call each, `open` naming the call still running. */
function roundsShape(rounds: number, open: string | undefined, state = false): Shape {
  const roles = ['user', ...Array.from({ length: rounds }, () => ['assistant', 'user']).flat(), ...(open || state ? ['assistant'] : [])];

  return { roles, actionExecution: open ? { kind: 'outstanding', neverStarted: [], outcomeUnknown: [open] } : { kind: 'idle' }, state };
}

/** Three rounds of one unsafe call each, then the answer: each round's intent, then its result. */
const ROUNDS_POINTS: Point<Shape>[] = [1, 2, 3].flatMap((round): Point<Shape>[] => [
  { reason: 'intent', shape: roundsShape(round - 1, `tu-${round}`) },
  { reason: 'batch-settled', round, shape: roundsShape(round, undefined) },
]).concat([{ reason: 'commit', shape: roundsShape(3, undefined, true) }]);

async function threeRounds(dir: string, sessionId: string, commit: CommitPolicy): Promise<boolean> {
  const harness = await harnessOver(dir, commit, { model: scriptedModel([[call('probe', 'tu-1')], [call('probe', 'tu-2')], [call('probe', 'tu-3')], 'done'], []), executables: [probe(false)] });

  return endsInFailure(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
}

/** Where a process that dies the moment round `round` settles stops: after that flush's commit when it committed, else before the next commit. */
function crashAfterRound(policy: CommitPolicy, round: number): { flush: number; phase: Phase } {
  const settled = ROUNDS_POINTS.findIndex((point) => point.reason === 'batch-settled' && point.round === round);
  const committedBefore = ROUNDS_POINTS.slice(0, settled).filter((point) => commitsUnder(policy, point)).length;

  return { flush: committedBefore + 1, phase: commitsUnder(policy, ROUNDS_POINTS[settled]!) ? 'after' : 'before' };
}

for (const commit of POLICIES) {
  describe(`three rounds, commit at ${nameOf(commit)}`, () => {
    for (const transaction of transactions(EMPTY, ROUNDS_POINTS, commit)) {
      test.each(phases(transaction))(`a crash %s transaction ${transaction.flush} folds to that exact state`, async (phase, expected) => {
        const { shape, died, feedAgrees } = await crashMoment({ flush: transaction.flush, phase, seed: freshSession, act: (dir, sessionId) => threeRounds(dir, sessionId, commit), shape: shapeOf });

        expect(died).toBe(true);
        expect(shape).toEqual(expected);
        expect(feedAgrees).toBe(true);
      });
    }
  });
}

for (const every of [1, 2]) {
  const commit: CommitPolicy = { at: 'turn', checkpointEveryRounds: every };

  describe(`a checkpoint every ${every} rounds`, () => {
    test.each([1, 2, 3])('a crash after round %i leaves at most round mod n rounds reported unknown', async (round) => {
      const { flush, phase } = crashAfterRound(commit, round);
      const { shape, died } = await crashMoment({ flush, phase, seed: freshSession, act: (dir, sessionId) => threeRounds(dir, sessionId, commit), shape: shapeOf });
      const unknown = shape.actionExecution.kind === 'outstanding' ? shape.actionExecution.outcomeUnknown.length : 0;

      expect(died).toBe(true);
      expect(unknown).toBe(round % every);
    });
  });
}

function hangsUntilAborted(name: string): Executable {
  return createExecutable({
    name,
    kind: 'action',
    description: 'Runs until its call is cancelled.',
    schema: z.object({}),
    execute: (_input, ctx) => new Promise<string>((_resolve, reject) => { ctx.signal?.addEventListener('abort', () => reject(ctx.signal!.reason)); }),
  });
}

/** Ignores its signal and never settles: the body the invocation can only detach. */
function neverSettles(name: string): Executable {
  return createExecutable({ name, kind: 'action', description: 'Never returns.', schema: z.object({}), execute: () => new Promise<string>(() => { }) });
}

/** Keeps streaming after its call is cancelled, until its consumer stops pulling. */
function streamsPastAbort(): Model {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    yield { type: 'content_block_start', contentType: 'text' };

    for (;;) {
      yield { type: 'text_delta', text: 'more' };
      await new Promise((resolve) => setTimeout(resolve, 2));
    }
  });
}

// Distinct, so an elapsed time names the windows it spent: the wind-down is at most three finalizer
// windows for a body that keeps producing, one for the commit finalizer, and the detached boundary.
const HOSTILE_FINALIZER_MS = 200;
const HOSTILE_BOUNDARY_MS = 700;
const WIND_DOWN_BOUND_MS = 3 * HOSTILE_FINALIZER_MS + HOSTILE_FINALIZER_MS + HOSTILE_BOUNDARY_MS;

describe('a stopped turn over work that will not stop', () => {
  test.each<[string, Model, Executable[], (event: RuntimeEvent) => boolean]>([
    ['a model that keeps streaming after the abort', streamsPastAbort(), [], (event) => event.type === 'execution.partial'],
    ['a tool that ignores its signal and never settles', scriptedModel([[call('stuck', 'tu-1')], 'done'], []), [neverSettles('stuck')], (event) => event.type === 'execution.started' && event.producer.name === 'stuck'],
  ])('%s: the stream ends with one failed terminal inside the first finalizer window, well within the wind-down bound', async (_name, model, tools, abortAt) => {
    const config: PipelineConfig = {
      model,
      sessionLog: new SessionLog(sqliteStore({ dir: mkdtempSync(join(root, 'hostile-')), slots: 1 })),
      registry: new ExecutableRegistry(tools),
      loopConfig: { budget: { maxIterations: 4, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } },
    };
    const controller = new AbortController();
    const terminals: string[] = [];
    let rootId: string | undefined;
    let abortedAt: number | undefined;

    for await (const event of streamWithSession(config, { input: 'go', ownerId: 'u1', signal: controller.signal }, { finalizerBudgetMs: HOSTILE_FINALIZER_MS, boundaryMs: HOSTILE_BOUNDARY_MS })) {
      rootId ??= event.producer.kind === 'turn' ? event.executionId : undefined;

      if (abortedAt === undefined && abortAt(event)) {
        abortedAt = performance.now();
        controller.abort('operator');
      }

      if (isTerminalEvent(event) && event.executionId === rootId) {
        terminals.push(event.type === 'execution.failed' ? `${event.type}:${event.error.code}` : event.type);
      }
    }

    const elapsed = performance.now() - abortedAt!;

    expect(terminals).toEqual(['execution.failed:CANCELLED']);
    // The multiplier observed is zero: the loop detaches the hostile body at once and the commit is fast.
    expect(Math.floor(elapsed / HOSTILE_FINALIZER_MS)).toBe(0);
    expect(elapsed).toBeLessThan(WIND_DOWN_BOUND_MS);
  });
});

describe.each(NAMED_POLICIES)('abort, commit at %s', (_name, commit) => {
  test('an aborted turn is not a crash: the finalizer runs and leaves a settled state record, with one result for each call of the batch', async () => {
    const dir = mkdtempSync(join(root, 'log-'));
    const controller = new AbortController();
    const harness = await openHarness({
      store: sqliteStore({ dir, slots: 1 }),
      commit,
      model: scriptedModel([[{ name: 'probe', toolUseId: 'tu-1', input: {} }, { name: 'other', toolUseId: 'tu-2', input: {} }], 'done'], []),
      executables: [hangsUntilAborted('probe'), hangsUntilAborted('other')],
    });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');

    for await (const event of harness.turn({ input: 'go', sessionId, ownerId: 'u1', signal: controller.signal }).events) {
      if (event.type === 'execution.started' && (event.producer.name === 'probe' || event.producer.name === 'other')) {
        controller.abort('user left');
      }
    }

    const fold = await new SessionLog(sqliteStore({ dir, slots: 1 })).inspect(sessionId);
    const answered = messagesIn(fold!.entries).flatMap((message) => message.content.flatMap((block) => (block.type === 'tool_result' ? [block.toolUseId] : [])));

    expect(shapeOf(fold)).toEqual({ roles: ['user', 'assistant', 'user', 'user'], actionExecution: { kind: 'idle' }, state: true });
    expect(answered.sort()).toEqual(['tu-1', 'tu-2']);
  });
});

/** Opens a harness over the slot directory, as a fresh process would. */
function harnessOver(dir: string, commit: CommitPolicy, config: Omit<HarnessConfig, 'store'>) {
  return openHarness({ store: sqliteStore({ dir, slots: 1 }), commit, ...config });
}

async function endsInFailure(turn: { events: AsyncIterable<RuntimeEvent>; result: Promise<{ outcome: string }> }): Promise<boolean> {
  for await (const event of turn.events) {
    void event;
  }

  return (await turn.result).outcome === 'failure';
}

/**
 * One row's fixture: `seed` writes what the moment starts from in a fresh slot directory (before
 * the crash is armed) and names the session; `act` is the work that dies at the `flush`-th
 * transaction and says whether it saw its own death. Returns what a fresh log folds the file to.
 */
async function crashMoment<T>(options: { flush: number; phase: Phase; seed: (dir: string) => Promise<string>; act: (dir: string, sessionId: string) => Promise<boolean>; shape: (fold: FoldResult | undefined) => T }): Promise<{ shape: T; died: boolean; feedAgrees: boolean }> {
  const dir = mkdtempSync(join(root, 'row-'));
  const sessionId = await options.seed(dir);
  const crash = crashAt(options.flush, options.phase);
  let died: boolean;

  try {
    died = await options.act(dir, sessionId);
  }
  finally {
    crash.restore();
  }

  const reopened = new SessionLog(sqliteStore({ dir, slots: 1 }));
  const feedAgrees = Bun.deepEquals(await feedRecords(reopened, sessionId), fileRecords(dir, sessionId));

  return { shape: options.shape(await foldAgreed(reopened, sessionId)), died, feedAgrees };
}

async function freshSession(dir: string): Promise<string> {
  return (await new SessionLog(sqliteStore({ dir, slots: 1 })).create('agent', 'u1')).session.sessionId;
}

function call(name: string, toolUseId: string): { name: string; toolUseId: string; input: Record<string, never> } {
  return { name, toolUseId, input: {} };
}

/** A fold reduced to its entry ids and the call verdict, for the row whose point is that ids survive. */
function idsOf(fold: FoldResult | undefined): { ids: string[]; actionExecution: ActionExecutionState } {
  return { ids: fold?.entries.map((entry) => entry.id) ?? [], actionExecution: fold?.actionExecution ?? { kind: 'idle' } };
}

/** Two finished tool turns, `tu-1` and `tu-2`: entries 1, 2, 4, 5 and 7, 8, 10, 11. */
async function twoToolTurns(dir: string, commit: CommitPolicy): Promise<string> {
  const sessionId = await freshSession(dir);
  const harness = await harnessOver(dir, commit, { model: chatModel({ provider: scriptedProvider([[call('probe', 'tu-1')], 'done', [call('probe', 'tu-2')], 'done'], []), system: SYSTEM }), executables: [probe(false)] });

  await endsInFailure(harness.turn({ input: 'one', sessionId, ownerId: 'u1' }));
  await endsInFailure(harness.turn({ input: 'two', sessionId, ownerId: 'u1' }));

  return sessionId;
}

const SEEDED_IDS = ['1', '2', '4', '5', '7', '8', '10', '11'];

describe.each(NAMED_POLICIES)('compaction op, commit at %s: the first flush of a compacting turn carries the compaction, the turn\'s entries and the intent', (_name, commit) => {
  // `keepExchanges: 2` rather than 1: at turn entry one exchange is the turn's own unsynced message, which would leave no kept entry to check.
  test.each<[Phase, ReturnType<typeof idsOf>]>([
    ['before', { ids: SEEDED_IDS, actionExecution: { kind: 'idle' } }],
    ['after', { ids: ['7', '8', '10', '11', '14', '15'], actionExecution: { kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-3'] } }],
  ])('a crash %s it folds to that exact spine, the kept entries under the ids they had', async (phase, expected) => {
    const { shape, died, feedAgrees } = await crashMoment({
      flush: 1,
      phase,
      seed: (dir) => twoToolTurns(dir, commit),
      act: async (dir, sessionId) => endsInFailure((await harnessOver(dir, commit, { model: compactingModel([[call('probe', 'tu-3')], 'done'], [], { strategy: keepRecent({ maxMessages: 4, keepExchanges: 2 }) }), executables: [probe(false)] })).turn({ input: 'three', sessionId, ownerId: 'u1' })),
      shape: idsOf,
    });

    expect(died).toBe(true);
    expect(shape).toEqual(expected);
    expect(feedAgrees).toBe(true);
  });
});

test.each([
  ['an ordinary result', probe(false)],
  ['a failed handoff', deferring(async () => { throw new Error('offline'); })],
] as const)('%s restores its committed reducer state before another model call, without dispatching twice', async (_name, executable) => {
  const dir = mkdtempSync(join(root, 'reducer-'));
  const sessionId = await freshSession(dir);
  const commit = { at: 'step' } as const;
  const config = {
    executables: [executable],
    initialSessionState: { count: 0 },
    sessionReducer: (state: Record<string, unknown>) => ({ count: Number(state.count) + 1 }),
  };
  const harness = await harnessOver(dir, commit, { ...config, model: scriptedModel([[call('probe', 'tu-1')], 'done'], []) });
  const crash = crashAt(2, 'after');

  try {
    expect(await endsInFailure(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }))).toBe(true);
  }
  finally {
    crash.restore();
  }

  const seen: unknown[] = [];
  const fresh = await harnessOver(dir, commit, {
    ...config,
    model: scriptedModel(['done'], []),
    on: { beforeModelCall(ctx) { seen.push(ctx.sessionState); } },
  });
  const fold = await fresh.log.inspect(sessionId);
  expect(fold?.state?.sessionState).toEqual({ count: 1 });
  expect(fold?.entries.at(-1)).not.toHaveProperty('sessionState');
  expect(await endsInFailure(fresh.turn({ input: 'continue', sessionId, ownerId: 'u1' }))).toBe(false);
  expect(seen).toEqual([{ count: 1 }]);
  await fresh.close();
});

/** A gated, non-idempotent tool that runs until its call is cancelled, beside a probe that returns at once. */
const PARALLEL_BATCH = [call('probe', 'tu-1'), call('other', 'tu-2')];
const BOTH_UNKNOWN: Shape = { roles: ['user', 'assistant'], actionExecution: { kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-1', 'tu-2'] }, state: false };
const ONE_ANSWERED: Shape = { roles: ['user', 'assistant', 'user'], actionExecution: { kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-2'] }, state: false };

test('a fast second side effect commits while the first source is still running', async () => {
  const { shape, died, feedAgrees } = await crashMoment({
    flush: 2,
    phase: 'after',
    seed: freshSession,
    act: async (dir, sessionId) => {
      const harness = await harnessOver(dir, { at: 'step' }, {
        model: scriptedModel([[...PARALLEL_BATCH].reverse(), 'done'], []),
        executables: [probe(false), hangsUntilAborted('other')],
        loopConfig: { actionTimeoutMs: 1_000 },
      });

      return endsInFailure(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
    },
    shape: shapeOf,
  });

  expect(died).toBe(true);
  expect(shape).toEqual(ONE_ANSWERED);
  expect(feedAgrees).toBe(true);
});

/** The intent, then the first result while its sibling still runs; the sibling never settles, so nothing commits after them. */
const PARALLEL_POINTS: Point<Shape>[] = [{ reason: 'intent', shape: BOTH_UNKNOWN }, { reason: 'result', shape: ONE_ANSWERED }];

for (const commit of POLICIES) {
  describe(`parallel results, commit at ${nameOf(commit)}: a side effect's result is flushed while its sibling still runs`, () => {
    for (const transaction of transactions(EMPTY, PARALLEL_POINTS, commit)) {
      test.each(phases(transaction))(`a crash %s transaction ${transaction.flush} folds to that exact state`, async (phase, expected) => {
        const { shape, died, feedAgrees } = await crashMoment({
          flush: transaction.flush,
          phase,
          seed: freshSession,
          act: async (dir, sessionId) => endsInFailure((await harnessOver(dir, commit, { model: scriptedModel([PARALLEL_BATCH, 'done'], []), executables: [probe(false), hangsUntilAborted('other')] })).turn({ input: 'go', sessionId, ownerId: 'u1' })),
          shape: shapeOf,
        });

        expect(died).toBe(true);
        expect(shape).toEqual(expected);
        expect(feedAgrees).toBe(true);
      });
    }
  });
}

function deferring(execute: () => Promise<string>): Executable {
  return createExecutable({ name: 'probe', kind: 'action', description: 'Hands off.', schema: z.object({}), suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'handing off' }) }, execute });
}

test('a failed handoff keeps its actual error when the reducer checkpoint is refused', async () => {
  const dir = mkdtempSync(join(root, 'refused-defer-'));
  const sessionId = await freshSession(dir);
  const harness = await harnessOver(dir, { at: 'step' }, {
    model: scriptedModel([[call('probe', 'tu-1')]], []),
    executables: [deferring(async () => { throw new Error('offline'); })],
    initialSessionState: { count: 0 },
    sessionReducer: () => ({ count: 1n }),
  });

  expect(await endsInFailure(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }))).toBe(true);
  await harness.close();

  const reopened = new SessionLog(sqliteStore({ dir, slots: 1 }));
  const fold = await foldAgreed(reopened, sessionId);
  expect(fold?.entries.at(-1)).toMatchObject({ kind: 'answer', status: 'error', output: { message: expect.stringContaining('offline') } });
  expect(fold?.state?.sessionState).toEqual({ count: 0 });
  expect(fold?.actionExecution).toEqual({ kind: 'idle' });
  reopened.store.closeHandles();
});

const AWAITING: Shape = { roles: ['user', 'assistant'], actionExecution: { kind: 'awaiting-resume', actionIds: ['tu-1'] }, state: true };
const DEFER_FAILED: Shape = { roles: ['user', 'assistant', 'user'], actionExecution: { kind: 'idle' }, state: false };

/** The intent before the body runs, then the state carrying the pause; or, when the body fails, its error result and the turn's end. */
const DEFER_MOMENTS: { moment: string; execute: () => Promise<string>; points: Point<Shape>[] }[] = [
  { moment: 'defer', execute: async () => 'handed off', points: [{ reason: 'intent', shape: BATCH }, { reason: 'commit', shape: AWAITING }] },
  { moment: 'defer body failed', execute: async () => { throw new Error('no agent free'); }, points: [{ reason: 'intent', shape: BATCH }, { reason: 'result', shape: DEFER_FAILED }, { reason: 'commit', shape: STATE }] },
];

for (const commit of POLICIES) {
  for (const { moment, execute, points } of DEFER_MOMENTS) {
    for (const transaction of transactions(EMPTY, points, commit)) {
      describe(`${moment}, commit at ${nameOf(commit)}, transaction ${transaction.flush}`, () => {
        test.each(phases(transaction))('a crash %s the transaction folds to that exact state', async (phase, expected) => {
          const { shape, died, feedAgrees } = await crashMoment({
            flush: transaction.flush,
            phase,
            seed: freshSession,
            act: async (dir, sessionId) => endsInFailure((await harnessOver(dir, commit, { model: scriptedModel([[call('probe', 'tu-1')], 'done'], []), executables: [deferring(execute)] })).turn({ input: 'go', sessionId, ownerId: 'u1' })),
            shape: shapeOf,
          });

          expect(died).toBe(true);
          expect(shape).toEqual(expected);
          expect(feedAgrees).toBe(true);
        });
      });
    }
  }
}

/** A tool that asks for input from inside its body: it suspends `reenter`, and answers on re-entry. */
function asking(idempotent = false): Executable {
  return createExecutable({ name: 'ask', kind: 'action', description: 'Asks.', schema: z.object({}), idempotent, execute: (_input, ctx) => (ctx.resume ? 'answered' : suspension({ value: 'which?' })) });
}

/** The intent, the superseded call's result, then the pause on the first call. */
const SUPERSEDED_POINTS: Point<Shape>[] = [
  { reason: 'intent', shape: { roles: ['user', 'assistant'], actionExecution: { kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-1', 'tu-2'] }, state: false } },
  { reason: 'result', shape: { roles: ['user', 'assistant', 'user'], actionExecution: { kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-1'] }, state: false } },
  { reason: 'commit', shape: { roles: ['user', 'assistant', 'user'], actionExecution: { kind: 'awaiting-resume', actionIds: ['tu-1'] }, state: true } },
];

for (const commit of POLICIES) {
  describe(`superseded re-entry, commit at ${nameOf(commit)}: the second of two calls that ask for input in one batch is answered`, () => {
    for (const transaction of transactions(EMPTY, SUPERSEDED_POINTS, commit)) {
      test.each(phases(transaction))(`a crash %s transaction ${transaction.flush} folds to that exact state`, async (phase, expected) => {
        const { shape, died, feedAgrees } = await crashMoment({
          flush: transaction.flush,
          phase,
          seed: freshSession,
          act: async (dir, sessionId) => endsInFailure((await harnessOver(dir, commit, { model: scriptedModel([[call('ask', 'tu-1'), call('ask', 'tu-2')], 'done'], []), executables: [asking()] })).turn({ input: 'go', sessionId, ownerId: 'u1' })),
          shape: shapeOf,
        });

        expect(died).toBe(true);
        expect(shape).toEqual(expected);
        expect(feedAgrees).toBe(true);
      });
    }
  });
}

/** A tool no gate asks about, and so one that runs in the turn that pauses beside the gated calls. */
function reading(): Executable {
  return createExecutable({ name: 'lookup', kind: 'action', description: 'Reads.', schema: z.object({}), idempotent: true, execute: async () => 'found' });
}

const BOTH_NEVER_STARTED: Shape = { roles: ['user', 'assistant'], actionExecution: { kind: 'outstanding', neverStarted: ['tu-1', 'tu-3', 'tu-2'], outcomeUnknown: [] }, state: false };
const UNGATED_ANSWERED: Shape = { roles: ['user', 'assistant', 'user'], actionExecution: { kind: 'outstanding', neverStarted: ['tu-1', 'tu-2'], outcomeUnknown: [] }, state: false };
const PAUSED_ON_BOTH: Shape = { roles: ['user', 'assistant', 'user'], actionExecution: { kind: 'awaiting-resume', actionIds: ['tu-1', 'tu-2'] }, state: true };

/** The batch's start, the ungated call's result, then the state carrying the pause on both gated calls. */
const GATED_BATCH_POINTS: Point<Shape>[] = [
  { reason: 'batch-start', shape: BOTH_NEVER_STARTED },
  { reason: 'batch-settled', round: 1, shape: UNGATED_ANSWERED },
  { reason: 'commit', shape: PAUSED_ON_BOTH },
];

for (const commit of POLICIES) {
  describe(`a batch of two gated calls and an ungated one, commit at ${nameOf(commit)}`, () => {
    for (const transaction of transactions(EMPTY, GATED_BATCH_POINTS, commit)) {
      test.each(phases(transaction))(`a crash %s transaction ${transaction.flush} folds to that exact state`, async (phase, expected) => {
        const { shape, died, feedAgrees } = await crashMoment({
          flush: transaction.flush,
          phase,
          seed: freshSession,
          act: async (dir, sessionId) => endsInFailure((await harnessOver(dir, commit, { model: scriptedModel([[call('probe', 'tu-1'), call('lookup', 'tu-3'), call('probe', 'tu-2')], 'done'], []), executables: [approvable(), reading()] })).turn({ input: 'go', sessionId, ownerId: 'u1' })),
          shape: shapeOf,
        });

        expect(died).toBe(true);
        expect(shape).toEqual(expected);
        expect(feedAgrees).toBe(true);
      });
    }

    test('a death before the pause lands leaves both gated calls to be gated again on the next turn, not run', async () => {
      const ran: string[] = [];
      const gated = createExecutable({ name: 'probe', kind: 'action', description: 'Needs approval.', schema: z.object({}), idempotent: false, suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'approve?' }), approved: () => true }, execute: async (_input, ctx) => { ran.push(ctx.actionId ?? '?'); return 'probed'; } });
      const final = transactions(EMPTY, GATED_BATCH_POINTS, commit).at(-1)!;
      const dir = mkdtempSync(join(root, 'row-'));
      const sessionId = await freshSession(dir);
      const crash = crashAt(final.flush, 'before');

      try {
        await endsInFailure((await harnessOver(dir, commit, { model: scriptedModel([[call('probe', 'tu-1'), call('lookup', 'tu-3'), call('probe', 'tu-2')], 'done'], []), executables: [gated, reading()] })).turn({ input: 'go', sessionId, ownerId: 'u1' }));
      }
      finally {
        crash.restore();
      }

      const events = await collect((await harnessOver(dir, commit, { model: scriptedModel(['done'], []), executables: [gated, reading()] })).turn({ input: 'again', sessionId, ownerId: 'u1' }).events);

      const recovered = events.find((event) => event.type === 'execution.progress' && event.message === RECOVERY_MESSAGE);

      expect(ran).toEqual([]);

      // A policy that stages the batch's flushes has nothing on disk to recover, and the turn starts over.
      if (final.before === EMPTY) {
        expect(recovered).toBeUndefined();

        return;
      }

      expect(recovered).toMatchObject({ details: { recovered: { ran: [], interrupted: ['tu-1', 'tu-2'] } } });
    });
  });
}

/** A non-idempotent tool that waits for approval before it runs. */
function approvable(): Executable {
  return createExecutable({ name: 'probe', kind: 'action', description: 'Needs approval.', schema: z.object({}), idempotent: false, suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'approve?' }), approved: () => true }, execute: async () => 'probed' });
}

/** A session paused on `tu-1`, awaiting approval: an immediate pause writes no intent. */
async function pausedForApproval(dir: string, commit: CommitPolicy): Promise<string> {
  const sessionId = await freshSession(dir);
  const harness = await harnessOver(dir, commit, { model: scriptedModel([[call('probe', 'tu-1')]], []), executables: [approvable()] });

  await endsInFailure(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));

  return sessionId;
}

const PAUSED: Shape = { roles: ['user', 'assistant'], actionExecution: { kind: 'awaiting-resume', actionIds: ['tu-1'] }, state: true };
const CLAIMED: Shape = { roles: ['user', 'assistant'], actionExecution: { kind: 'outstanding', neverStarted: ['tu-1'], outcomeUnknown: [] }, state: true };
const RESUMED_INTENT: Shape = { roles: ['user', 'assistant'], actionExecution: { kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-1'] }, state: true };
const RESUMED_RESULT: Shape = { roles: ['user', 'assistant', 'user'], actionExecution: { kind: 'idle' }, state: true };

/** The resume claim clearing the pause, the approved call's intent, its result, and the turn's end. */
const RESUME_MOMENTS: { moment: string; on?: HarnessConfig['on']; points: Point<Shape>[] }[] = [
  { moment: 'resume of an approved call', points: [{ reason: 'commit', shape: CLAIMED }, { reason: 'intent', shape: RESUMED_INTENT }, { reason: 'batch-settled', round: 1, shape: RESUMED_RESULT }, { reason: 'commit', shape: STATE }] },
  // Denied by a hook on resume, the call never runs, so its result is the seeded batch's own flush rather than the run's.
  { moment: 'resume of a call a hook denies', on: { beforeActionExecution: () => ({ decision: 'deny', message: 'not now' }) }, points: [{ reason: 'commit', shape: CLAIMED }, { reason: 'intent', shape: RESUMED_INTENT }, { reason: 'result', shape: RESUMED_RESULT }, { reason: 'commit', shape: STATE }] },
];

for (const commit of POLICIES) {
  for (const { moment, on, points } of RESUME_MOMENTS) {
    for (const transaction of transactions(PAUSED, points, commit)) {
      describe(`${moment}, commit at ${nameOf(commit)}, transaction ${transaction.flush}`, () => {
        test.each(phases(transaction))('a crash %s the transaction folds to that exact state', async (phase, expected) => {
          const { shape, died, feedAgrees } = await crashMoment({
            flush: transaction.flush,
            phase,
            seed: (dir) => pausedForApproval(dir, commit),
            act: async (dir, sessionId) => endsInFailure((await harnessOver(dir, commit, { model: scriptedModel(['done'], []), executables: [approvable()], on })).resume(sessionId, { decision: 'approve' })),
            shape: shapeOf,
          });

          expect(died).toBe(true);
          expect(shape).toEqual(expected);
          expect(feedAgrees).toBe(true);
        });
      });
    }
  }
}

const INTERRUPTED: Shape = { roles: ['user', 'assistant'], actionExecution: { kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-1'] }, state: false };
const NEVER_STARTED: Shape = { roles: ['user', 'assistant'], actionExecution: { kind: 'outstanding', neverStarted: ['tu-1'], outcomeUnknown: [] }, state: false };
const RECOVERED: Shape = { roles: ['user', 'assistant', 'user'], actionExecution: { kind: 'idle' }, state: false };
const CONTINUED: Shape = { roles: ['user', 'assistant', 'user', 'user', 'assistant'], actionExecution: { kind: 'idle' }, state: true };

/** The recovered call's result, then the turn that continues from it ends. */
const RECOVERY_MOMENTS: { moment: string; tool: Executable; intent: string[] | undefined; start: Shape; points: Point<Shape>[] }[] = [
  { moment: 'recovered: synthesized, the interrupted result of a call that may have run', tool: probe(false), intent: ['tu-1'], start: INTERRUPTED, points: [{ reason: 'batch-start', shape: RECOVERED }, { reason: 'commit', shape: CONTINUED }] },
  { moment: 'recovered: unrun, the re-entered result of a call recovery ran and that asked for input', tool: asking(true), intent: undefined, start: NEVER_STARTED, points: [{ reason: 'result', shape: RECOVERED }, { reason: 'commit', shape: CONTINUED }] },
];

for (const commit of POLICIES) {
  for (const { moment, tool, intent, start, points } of RECOVERY_MOMENTS) {
    for (const transaction of transactions(start, points, commit)) {
      describe(`${moment}, commit at ${nameOf(commit)}, transaction ${transaction.flush}`, () => {
        test.each(phases(transaction))('a crash %s the flush folds to that exact state', async (phase, expected) => {
          const { shape, died, feedAgrees } = await crashMoment({
            flush: transaction.flush,
            phase,
            seed: async (dir) => {
              const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
              const { session: { sessionId } } = await log.create('agent', 'u1');
              await writeInterruptedTurn(log, sessionId, { calls: [call(tool.name, 'tu-1')], intent });

              return sessionId;
            },
            act: async (dir, sessionId) => endsInFailure((await harnessOver(dir, commit, { model: scriptedModel(['done'], []), executables: [tool] })).turn({ input: 'again', sessionId, ownerId: 'u1' })),
            shape: shapeOf,
          });

          expect(died).toBe(true);
          expect(shape).toEqual(expected);
          expect(feedAgrees).toBe(true);
        });
      });
    }
  }
}

describe.each(NAMED_POLICIES)('fork, commit at %s: a fork\'s one transaction', (_name, commit) => {
  test.each<[Phase, 'none' | 'forked']>([['before', 'none'], ['after', 'forked']])('a crash %s it leaves no fork, or a fork at the seq it names that folds to the source through it', async (phase, expected) => {
    const dir = mkdtempSync(join(root, 'fork-'));
    const log = new SessionLog(sqliteStore({ dir, slots: 1 }), { commit });
    const source = await twoSaves(log);
    const crash = crashAt(1, phase);
    let died = false;

    try {
      await log.fork(source.sessionId, 3);
    }
    catch {
      died = true;
    }
    finally {
      crash.restore();
    }

    log.store.closeHandles();
    log.evictAll();
    const reopened = new SessionLog(sqliteStore({ dir, slots: 1 }));
    const forks = await reopened.branches(source.sessionId);
    const fork = forks[0] ? { meta: await reopened.store.meta(forks[0].sessionId), fold: await reopened.inspect(forks[0].sessionId) } : undefined;

    expect(died).toBe(true);
    expect(forks.length === 0 ? 'none' : 'forked').toBe(expected);

    if (fork) {
      expect(fork.meta?.head).toBe(3);
      expect(messagesIn(fork.fold!.entries)).toEqual([userText('hi'), assistantText('hello')]);
    }
  });
});

describe('the matrix names every flush in the loop', () => {
  const LOOP_SOURCES = ['action-execution.ts', 'action-phase.ts', 'recovery.ts', 'turn-loop.ts'];
  const MARKER = /\/\/ crash-matrix: (.+)$/;

  test('each flush carries a marker naming a row, and each row at a loop site is named by a flush there', () => {
    const names = new Set(ROWS.map((row) => row.name));
    const sites = LOOP_SOURCES.flatMap((file) => readFileSync(join(import.meta.dir, '../loop', file), 'utf8')
      .split('\n')
      .filter((line) => line.includes('.flush('))
      .map((line) => ({ file, row: MARKER.exec(line)?.[1] })));

    expect(sites.length).toBeGreaterThan(0);
    expect(sites.filter((site) => site.row === undefined || !names.has(site.row))).toEqual([]);
    expect(ROWS.filter((row) => row.site !== undefined && !sites.some((site) => site.file === row.site && site.row === row.name))).toEqual([]);
  });
});

/** What a host-driven turn's crash can change: the fold's shape and the session's inbox. */
interface InboxShape extends Shape {
  pending: { requestId: string; attempts: number }[];
  settled: string[];
}

function inboxShapeOf(fold: FoldResult | undefined): InboxShape {
  const pending = fold?.requests.pending ?? [];
  const settled = fold?.requests.settled.keys() ?? [];

  return { ...shapeOf(fold), pending: pending.map(({ requestId, attempts }) => ({ requestId, attempts })), settled: [...settled] };
}

const REQUEST_ID = 'req-1';
const OWED = [{ requestId: REQUEST_ID, attempts: 1 }];

const NOTHING: InboxShape = { ...EMPTY, pending: [], settled: [] };
const ADMITTED: InboxShape = { ...EMPTY, pending: OWED, settled: [] };
const ADMITTED_BATCH: InboxShape = { ...BATCH, pending: OWED, settled: [] };
const ADMITTED_RESULT: InboxShape = { ...RESULT, pending: OWED, settled: [] };
const SETTLED: InboxShape = { ...STATE, pending: [], settled: [REQUEST_ID] };

/** What a fresh host over the file does with a client's retry of the request. */
interface Restart {
  recovered: Recovered;
  retry: Admission['kind'];
  modelCalls: number;
  attempt: number;
}

/** Never admitted, so the client's retry is a new request. */
const RUNS_AS_NEW: Restart = { recovered: { sessions: 0, pending: 0, failed: [] }, retry: 'admitted', modelCalls: 1, attempt: 1 };
/** Owed: the boot scan drains it once as attempt 2, and the retry shares that run. */
const DRAINED_ONCE: Restart = { recovered: { sessions: 1, pending: 1, failed: [] }, retry: 'repeated', modelCalls: 1, attempt: 2 };
/** Settled: nothing to drain, and the retry is answered from the log. */
const ANSWERED: Restart = { recovered: { sessions: 0, pending: 0, failed: [] }, retry: 'repeated', modelCalls: 0, attempt: 1 };

function hostConfig(model: Model): Omit<HarnessConfig, 'store'> {
  return { model, executables: [probe(false)] };
}

/**
 * One request sent to a host, the process dying at the `flush`-th transaction after the session
 * exists: the admission is the first, then the turn's intent, result and commit. Returns whether
 * the client was acknowledged, what the file folds to, and whether its feed agrees with its records.
 */
async function hostTurnThatCrashes(commit: CommitPolicy, flush: number, phase: Phase): Promise<{ dir: string; sessionId: string; acknowledged: boolean; shape: InboxShape; feedAgrees: boolean }> {
  const dir = mkdtempSync(join(root, 'host-'));
  const harness = await openHarness({ store: sqliteStore({ dir, slots: 1 }), commit, ...hostConfig(scriptedModel([[{ name: 'probe', toolUseId: 'tu-1', input: {} }], 'done'], [])) });
  const dying = harness.log;
  const host = createHost({ harness, policy: { idleMs: Infinity } });
  const sessionId = await host.create({ ownerId: 'u1' });
  const crash = crashAt(flush, phase);
  let acknowledged = false;

  try {
    const turn = host.send(sessionId, { input: 'go', requestId: REQUEST_ID });
    acknowledged = (await turn.admitted).kind === 'admitted';
    await turn.result;
    // The process is dead: nothing its host still holds reaches the file.
    dying.store.closeHandles();
    dying.evictAll();
  }
  finally {
    crash.restore();
  }

  const reopened = new SessionLog(sqliteStore({ dir, slots: 1 }));
  const feedAgrees = Bun.deepEquals(await feedRecords(reopened, sessionId), fileRecords(dir, sessionId));
  const shape = inboxShapeOf((await reopened.inspect(sessionId)));
  reopened.store.closeHandles();
  reopened.evictAll();

  return { dir, sessionId, acknowledged, shape, feedAgrees };
}

/** A fresh host over the file: the boot scan, then the client's retry, then what the log says. */
async function restart(dir: string, sessionId: string, commit: CommitPolicy): Promise<Restart & { openingMessages: number; pending: number; resultIsSettlement: boolean }> {
  const seen: Message[][] = [];
  const harness = await openHarness({ store: sqliteStore({ dir, slots: 1 }), commit, ...hostConfig(scriptedModel(['answered'], seen)) });
  const { log } = harness;
  const host = createHost({ harness });
  const recovered = await host.recover();
  const retry = host.send(sessionId, { input: 'go', requestId: REQUEST_ID });
  const admission = await retry.admitted;
  const result = await retry.result;
  const inbox = (await log.requests(sessionId));
  const settled = inbox.settled.get(REQUEST_ID);
  const opening = messagesIn((await log.inspect(sessionId))!.entries).filter((message) => message.role === 'user' && message.content.some((block) => block.type === 'text'));
  await host.close();

  return {
    recovered,
    retry: admission.kind,
    modelCalls: seen.length,
    attempt: settled?.attempt ?? 0,
    openingMessages: opening.length,
    pending: inbox.pending.length,
    resultIsSettlement: Bun.deepEquals(settled?.result, { ...result, metadata: { ...result.metadata, actionLog: [] } }),
  };
}

interface HostSide {
  shape: InboxShape;
  restart: Restart;
}

/** I1 the admission, I2 the first attempt's intent, I3 its result, I4 the commit: the settlement and the state in one transaction. */
const HOST_POINTS: Point<HostSide>[] = [
  { reason: 'commit', shape: { shape: ADMITTED, restart: DRAINED_ONCE } },
  { reason: 'intent', shape: { shape: ADMITTED_BATCH, restart: DRAINED_ONCE } },
  { reason: 'batch-settled', round: 1, shape: { shape: ADMITTED_RESULT, restart: DRAINED_ONCE } },
  { reason: 'commit', shape: { shape: SETTLED, restart: ANSWERED } },
];

for (const commit of POLICIES) {
  for (const transaction of transactions({ shape: NOTHING, restart: RUNS_AS_NEW }, HOST_POINTS, commit)) {
    describe(`inbox, commit at ${nameOf(commit)}, transaction ${transaction.flush}`, () => {
      test.each(phases(transaction))('a crash %s the transaction folds to that exact inbox, the feed agrees with the file, and a fresh host runs the request exactly once', async (phase, expected) => {
        const { dir, sessionId, acknowledged, shape, feedAgrees } = await hostTurnThatCrashes(commit, transaction.flush, phase);

        expect(shape).toEqual(expected.shape);
        // The admission is the first transaction whatever the policy: the client is acknowledged once it has committed and returned.
        expect(acknowledged).toBe(transaction.flush > 1);
        expect(feedAgrees).toBe(true);
        expect(await restart(dir, sessionId, commit)).toEqual({ ...expected.restart, openingMessages: 1, pending: 0, resultIsSettlement: true });
      });
    });
  }
}

/** What a stop's crash can change: what is pending, whether a halt flags it, and what is settled. */
interface StopShape {
  pending: { requestId: string; attempts: number; halted: boolean }[];
  settled: string[];
}

function stopShapeOf(fold: FoldResult | undefined): StopShape {
  return {
    pending: (fold?.requests.pending ?? []).map(({ requestId, attempts, halt }) => ({ requestId, attempts, halted: halt !== undefined })),
    settled: [...(fold?.requests.settled.keys() ?? [])],
  };
}

const RUNNING = 'req-run';
const QUEUED = 'req-q';

/** Streams until its call is cancelled, so the stopped turn writes nothing before its commit. */
function streamsUntilAborted(): Model {
  return chatProcess(async function* ({ ctx }): AsyncGenerator<ModelStreamEvent, StreamResult> {
    yield { type: 'content_block_start', contentType: 'text' };

    for (;;) {
      if (ctx.signal?.aborted) {
        throw ctx.signal.reason;
      }

      yield { type: 'text_delta', text: 'more' };
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
  });
}

/**
 * A host turn with one request running and one queued; the process dies at the `flush`-th
 * transaction from the stop on: the stop's `halt` is the first, the stopped turn's commit the second.
 */
async function stopThatCrashes(commit: CommitPolicy, flush: number, phase: Phase): Promise<{ dir: string; sessionId: string; stopped: Stopped['kind']; shape: StopShape; feedAgrees: boolean }> {
  const dir = mkdtempSync(join(root, 'stop-'));
  const harness = await openHarness({ store: sqliteStore({ dir, slots: 1 }), commit, model: streamsUntilAborted() });
  const dying = harness.log;
  const host = createHost({ harness, policy: { idleMs: Infinity } });
  const sessionId = await host.create({ ownerId: 'u1' });
  const running = host.send(sessionId, { input: 'long', requestId: RUNNING });
  await untilStreaming(running.events);
  await host.send(sessionId, { input: 'next', requestId: QUEUED }).admitted;
  const crash = crashAt(flush, phase);
  let stopped: Stopped['kind'] | undefined;

  try {
    stopped = (await host.stop(sessionId, { reason: 'operator' })).kind;
    await running.result;
    dying.store.closeHandles();
    dying.evictAll();
  }
  finally {
    crash.restore();
  }

  return { dir, sessionId, stopped, ...await reopenedShape(dir, sessionId) };
}

async function reopenedShape(dir: string, sessionId: string): Promise<{ shape: StopShape; feedAgrees: boolean }> {
  const reopened = new SessionLog(sqliteStore({ dir, slots: 1 }));
  const feedAgrees = Bun.deepEquals(await feedRecords(reopened, sessionId), fileRecords(dir, sessionId));
  const shape = stopShapeOf(await reopened.inspect(sessionId));
  reopened.store.closeHandles();
  reopened.evictAll();

  return { shape, feedAgrees };
}

/** A fresh host over the file: the boot scan, then each client's retry, then what the log says. */
async function restartAfterStop(dir: string, sessionId: string, commit: CommitPolicy, requestIds: readonly string[]): Promise<StopRestart> {
  const seen: Message[][] = [];
  const harness = await openHarness({ store: sqliteStore({ dir, slots: 1 }), commit, model: scriptedModel(requestIds.map(() => 'answered'), seen) });
  const host = createHost({ harness });
  const recovered = await host.recover();
  await Promise.all(requestIds.map((requestId) => host.send(sessionId, { input: 'retry', requestId }).result));
  const inbox = await harness.log.requests(sessionId);
  const attempts = (await feedRecords(harness.log, sessionId)).filter((record) => record.kind === 'request' && record.op === 'attempt').length;
  await host.close();

  return {
    recovered,
    pending: inbox.pending.length,
    modelCalls: seen.length,
    attemptRecords: attempts,
    settled: requestIds.map((requestId): StopRestart['settled'][number] => [requestId, inbox.settled.get(requestId)?.attempt, inbox.settled.get(requestId)?.result?.error?.code]),
  };
}

const BOTH_OWED: StopShape = { pending: [{ requestId: RUNNING, attempts: 1, halted: false }, { requestId: QUEUED, attempts: 1, halted: false }], settled: [] };
const BOTH_HALTED: StopShape = { pending: [{ requestId: RUNNING, attempts: 1, halted: true }, { requestId: QUEUED, attempts: 1, halted: true }], settled: [] };

interface StopRestart {
  recovered: Recovered;
  pending: number;
  modelCalls: number;
  attemptRecords: number;
  settled: [string, number | undefined, string | undefined][];
}

const SETTLED_CANCELLED: StopRestart = { recovered: { sessions: 1, pending: 2, failed: [] }, pending: 0, modelCalls: 0, attemptRecords: 0, settled: [[RUNNING, 1, 'CANCELLED'], [QUEUED, 1, 'CANCELLED']] };
const DRAINED_BOTH: StopRestart = { recovered: { sessions: 1, pending: 2, failed: [] }, pending: 0, modelCalls: 2, attemptRecords: 2, settled: [[RUNNING, 2, undefined], [QUEUED, 2, undefined]] };

const STOP_MOMENTS: { moment: string; flush: number; phase: Phase; stopped: Stopped['kind']; shape: StopShape; restart: StopRestart }[] = [
  { moment: 'before the cancel commits', flush: 1, phase: 'before', stopped: 'not-durable', shape: BOTH_OWED, restart: DRAINED_BOTH },
  { moment: 'after the cancel commits, before the stop is acknowledged', flush: 1, phase: 'after', stopped: 'not-durable', shape: BOTH_HALTED, restart: SETTLED_CANCELLED },
  { moment: 'after the cancel commits, before the stopped turn\'s commit', flush: 2, phase: 'before', stopped: 'cancelled', shape: BOTH_HALTED, restart: SETTLED_CANCELLED },
];

describe.each(NAMED_POLICIES)('stop, commit at %s', (_name, commit) => {
  test.each(STOP_MOMENTS.map((moment) => [moment.moment, moment] as const))('a crash %s folds to that exact inbox, and a fresh host runs nothing the cancel covers', async (_moment, { flush, phase, stopped, shape, restart }) => {
    const crashed = await stopThatCrashes(commit, flush, phase);

    expect({ stopped: crashed.stopped, shape: crashed.shape, feedAgrees: crashed.feedAgrees }).toEqual({ stopped, shape, feedAgrees: true });
    expect(await restartAfterStop(crashed.dir, crashed.sessionId, commit, [RUNNING, QUEUED])).toEqual(restart);
  });

  test('a stop on a session that is not resident writes one halt, and after a crash the next host\'s recover() settles both without an attempt record', async () => {
    const dir = mkdtempSync(join(root, 'stop-cold-'));
    const seeding = new SessionLog(sqliteStore({ dir, slots: 1 }));
    const { session: { sessionId } } = await seeding.create('agent', 'u1');

    for (const requestId of [RUNNING, QUEUED]) {
      await seeding.admit(sessionId, { requestId, input: { kind: 'input', input: requestId } });
    }

    seeding.store.closeHandles();
    seeding.evictAll();
    const harness = await openHarness({ store: sqliteStore({ dir, slots: 1 }), commit, model: streamsUntilAborted() });
    const host = createHost({ harness, policy: { idleMs: Infinity } });
    // Dies at the first settlement the stopping host writes, so the next host is the one that settles.
    const crash = crashAt(2, 'before');
    let stopped: Stopped['kind'] | undefined;

    try {
      stopped = (await host.stop(sessionId, { reason: 'operator' })).kind;
      await until(async () => host.stats().queued === 0 && host.stats().inFlight === 0);
      harness.log.store.closeHandles();
      harness.log.evictAll();
    }
    finally {
      crash.restore();
    }

    const { shape } = await reopenedShape(dir, sessionId);

    expect(stopped).toBe('cancelled');
    expect(shape).toEqual(BOTH_HALTED);
    expect((fileRecords(dir, sessionId)).filter((record) => record.kind === 'request').map((record) => record.op)).toEqual(['admitted', 'admitted', 'halt']);
    expect(await restartAfterStop(dir, sessionId, commit, [RUNNING, QUEUED])).toEqual(SETTLED_CANCELLED);
  });

  test('a crash after the cancel commits, over a batch the stopped turn committed, leaves none of its calls to run: the next request answers them and runs no body', async () => {
    const dir = mkdtempSync(join(root, 'stop-batch-'));
    const bodies: string[] = [];
    let hang = true;
    const tools = [true, false].map((idempotent) => createExecutable({
      name: idempotent ? 'lookup' : 'probe',
      kind: 'action',
      description: 'Runs until its call is cancelled, while the first process lives.',
      schema: z.object({}),
      idempotent,
      execute: (_input, ctx) => {
        bodies.push(ctx.actionId!);

        return hang ? new Promise<string>((_resolve, reject) => { ctx.signal?.addEventListener('abort', () => reject(ctx.signal!.reason)); }) : Promise.resolve('ran');
      },
    }));
    const harness = await openHarness({ store: sqliteStore({ dir, slots: 1 }), commit, model: scriptedModel([[call('lookup', 'tu-1'), call('probe', 'tu-2')], 'done'], []), executables: tools });
    const host = createHost({ harness, policy: { idleMs: Infinity } });
    const sessionId = await host.create({ ownerId: 'u1' });
    const running = host.send(sessionId, { input: 'go', requestId: RUNNING });
    await until(() => bodies.length === 2);
    // Dies at the first write after the halt, so the stopped turn's own answers never land.
    const crash = crashAt(2, 'before');
    let stopped: Stopped['kind'] | undefined;

    try {
      stopped = (await host.stop(sessionId, { reason: 'operator' })).kind;
      await running.result;
      harness.log.store.closeHandles();
      harness.log.evictAll();
    }
    finally {
      crash.restore();
    }

    hang = false;

    const seen: Message[][] = [];
    const restarted = await openHarness({ store: sqliteStore({ dir, slots: 1 }), commit, model: scriptedModel(['answered'], seen), executables: tools });
    const fresh = createHost({ harness: restarted });
    await fresh.recover();
    const next = await fresh.send(sessionId, { input: 'something else', requestId: 'req-next' }).result;
    const inbox = await restarted.log.requests(sessionId);
    const answered = seen[0]!.flatMap((message) => message.content.flatMap((block) => (block.type === 'tool_result' ? [block.toolUseId] : [])));
    await fresh.close();

    expect(stopped).toBe('cancelled');
    expect(inbox.settled.get(RUNNING)?.result?.error?.code).toBe('CANCELLED');
    expect(next.outcome).toBe('success');
    expect(bodies.sort()).toEqual(['tu-1', 'tu-2']);
    expect(seen).toHaveLength(1);
    expect(answered.sort()).toEqual(['tu-1', 'tu-2']);
    expect(validateMessageStructure(seen[0]!)).toEqual([]);
  });
});

const STEER_ID = 'req-steer';
const STEER_TEXT = 'actually, do the other thing';

/** A point a test holds a run at: the run says it arrived, and goes on only once the test releases it. */
function holdPoint(): { arrive(): Promise<void>; arrived: Promise<void>; release(): void } {
  const arrival = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();

  return {
    arrived: arrival.promise,
    arrive: async () => {
      arrival.resolve();
      await release.promise;
    },
    release: () => release.resolve(),
  };
}

/** Plays `turns` as a scripted model does, holding its first call after a partial until the point is released. */
function heldFirstCall(turns: Array<string | ToolCall[]>, hold: ReturnType<typeof holdPoint>): Model {
  const play = scriptedPlay(turns, []);
  let calls = 0;

  return chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
    const scripted = play(params);

    if (calls++ === 0) {
      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'let me' };
      yield { type: 'content_block_stop' };
      await hold.arrive();
    }

    return yield* scripted;
  });
}

/** A tool that counts its runs; the first one is held when `hold` is given. */
function countingProbe(runs: { count: number }, hold?: ReturnType<typeof holdPoint>): Executable {
  return probe(false, async () => {
    runs.count += 1;

    if (hold && runs.count === 1) {
      await hold.arrive();
    }

    return 'probed';
  });
}

function textsOf(messages: readonly Message[]): string[] {
  return messages.flatMap((message) => (message.role === 'user' ? message.content.flatMap((block) => (block.type === 'text' ? [block.text] : [])) : []));
}

async function idle(host: ReturnType<typeof createHost>): Promise<void> {
  await until(() => host.stats().queued === 0 && host.stats().inFlight === 0);
}

/**
 * One turn carrying a steer, the process dying at the `flush`-th transaction after the steer's
 * admission. The carrier is a host request, or a bare turn whose steer was admitted through the log.
 * `hold` is where the run waits for the steer to be admitted. Returns what the file folds to.
 */
async function steeredTurnThatCrashes(options: { commit: CommitPolicy; carrier: 'request' | 'bare'; model: Model; tools: Executable[]; hold: ReturnType<typeof holdPoint>; flush: number; phase: Phase }): Promise<{ dir: string; sessionId: string; shape: InboxShape; tagged: string[] }> {
  const dir = mkdtempSync(join(root, 'steer-'));
  const harness = await openHarness({ store: sqliteStore({ dir, slots: 1 }), commit: options.commit, model: options.model, executables: options.tools });
  const dying = harness.log;
  const host = createHost({ harness, policy: { idleMs: Infinity } });
  const sessionId = options.carrier === 'request' ? await host.create({ ownerId: 'u1' }) : (await harness.log.create('agent', 'u1')).session.sessionId;
  const carrying = options.carrier === 'request' ? host.send(sessionId, { input: 'go', requestId: REQUEST_ID }).result : endsInFailure(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));

  await options.hold.arrived;

  if (options.carrier === 'request') {
    await host.send(sessionId, { input: STEER_TEXT, requestId: STEER_ID, deliver: 'steer' }).admitted;
  }
  else {
    await harness.log.admit(sessionId, { requestId: STEER_ID, input: { kind: 'input', input: STEER_TEXT }, deliver: 'steer' });
  }

  const crash = crashAt(options.flush, options.phase);

  try {
    options.hold.release();
    await carrying;
    await idle(host);
    dying.store.closeHandles();
    dying.evictAll();
  }
  finally {
    crash.restore();
  }

  const reopened = new SessionLog(sqliteStore({ dir, slots: 1 }));
  const fold = await reopened.inspect(sessionId);
  const tagged = fold!.entries.flatMap((entry) => (entry.steer && entry.requestId === STEER_ID ? [STEER_ID] : []));
  const shape = inboxShapeOf(fold);
  reopened.store.closeHandles();
  reopened.evictAll();

  return { dir, sessionId, shape, tagged };
}

/** A fresh host over the file: the boot scan drains what the dead process left owed, and nothing else is sent. */
async function recoverSteered(dir: string, sessionId: string, commit: CommitPolicy, runs: { count: number }): Promise<{ recovered: Recovered; asked: string[][]; transcript: string[]; pending: string[]; settled: Map<string, TurnResult | undefined> }> {
  const seen: Message[][] = [];
  const harness = await openHarness({ store: sqliteStore({ dir, slots: 1 }), commit, model: scriptedModel(['replayed'], seen), executables: [countingProbe(runs)] });
  const host = createHost({ harness });
  const recovered = await host.recover();

  await until(async () => (await harness.log.requests(sessionId)).pending.length === 0);

  const inbox = await harness.log.requests(sessionId);
  const transcript = textsOf(messagesIn((await harness.log.inspect(sessionId))!.entries));
  await host.close();

  return { recovered, asked: seen.map(textsOf), transcript, pending: inbox.pending.map((entry) => entry.requestId), settled: new Map([...inbox.settled].map(([requestId, settled]) => [requestId, settled.result])) };
}

const BOTH_OWED_STEERING = [{ requestId: REQUEST_ID, attempts: 1 }, { requestId: STEER_ID, attempts: 1 }];

describe.each([{ at: 'step' }, { at: 'turn' }] satisfies CommitPolicy[])('steering a turn, commit at $at', (commit) => {
  test('a steer pending when a batch starts skips it, and a crash before the next commit leaves a log with no trace of the batch: the replay asks the model again, runs no call, and takes the steer', async () => {
    const runs = { count: 0 };
    const hold = holdPoint();
    const crashed = await steeredTurnThatCrashes({
      commit,
      carrier: 'request',
      model: heldFirstCall([[call('probe', 'tu-1')], 'done'], hold),
      tools: [countingProbe(runs)],
      hold,
      flush: 1,
      phase: 'before',
    });

    expect(crashed.shape).toEqual({ ...EMPTY, roles: ['user'], pending: BOTH_OWED_STEERING, settled: [] });
    expect(runs.count).toBe(0);

    const replay = await recoverSteered(crashed.dir, crashed.sessionId, commit, runs);

    expect(replay.asked).toEqual([['go', STEER_TEXT]]);
    expect(replay.transcript).toEqual(['go', STEER_TEXT]);
    expect(replay.pending).toEqual([]);
    expect(runs.count).toBe(0);
  });

  describe.each([['request', 'the replay of the carrying turn takes it'], ['bare', 'it runs alone, its carrier being gone']] as const)('a steer taken at a boundary and not yet committed, carried by a %s turn', (carrier, outcome) => {
    // Step commits the first batch's results, so the steer's message waits for the turn's commit; turn commits nothing before the turn's commit.
    const crashBefore = commit.at === 'step' ? 2 : 1;

    test(`a crash before the commit that would carry its message leaves it pending with no message in the spine, and ${outcome}: its text is in the transcript once`, async () => {
      const runs = { count: 0 };
      const hold = holdPoint();
      const crashed = await steeredTurnThatCrashes({
        commit,
        carrier,
        model: scriptedModel([[call('probe', 'tu-1')], 'done'], []),
        tools: [countingProbe(runs, hold)],
        hold,
        flush: crashBefore,
        phase: 'before',
      });
      const owed = carrier === 'request' ? BOTH_OWED_STEERING : [{ requestId: STEER_ID, attempts: 1 }];
      const folded = commit.at === 'step' ? { ...RESULT } : { ...BATCH };

      expect(crashed.shape).toEqual({ ...folded, pending: owed, settled: [] });
      expect(crashed.tagged).toEqual([]);
      expect(runs.count).toBe(1);

      const replay = await recoverSteered(crashed.dir, crashed.sessionId, commit, runs);

      expect(replay.transcript).toEqual(['go', STEER_TEXT]);
      expect(replay.pending).toEqual([]);
      expect([...replay.settled.keys()].sort()).toEqual(carrier === 'request' ? [REQUEST_ID, STEER_ID] : [STEER_ID]);
      expect(runs.count).toBe(1);
    });
  });

  test('a crash after the commit that carried a steer\'s message: the replay settles it with the carrying turn\'s result, its text is in the transcript once, and the model is never asked it again', async () => {
    const runs = { count: 0 };
    const hold = holdPoint();
    // The steer lands after the first batch and rides the second batch's intent flush.
    const crashed = await steeredTurnThatCrashes({
      commit,
      carrier: 'request',
      model: scriptedModel([[call('probe', 'tu-1')], [call('probe', 'tu-2')], 'done'], []),
      tools: [countingProbe(runs, hold)],
      hold,
      flush: commit.at === 'step' ? 2 : 1,
      phase: 'after',
    });

    expect(crashed.shape).toEqual({ roles: ['user', 'assistant', 'user', 'user', 'assistant'], actionExecution: { kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-2'] }, state: false, pending: BOTH_OWED_STEERING, settled: [] });
    expect(crashed.tagged).toEqual([STEER_ID]);
    expect(runs.count).toBe(1);

    const replay = await recoverSteered(crashed.dir, crashed.sessionId, commit, runs);

    expect(replay.asked).toEqual([['go', STEER_TEXT]]);
    expect(replay.transcript).toEqual(['go', STEER_TEXT]);
    expect(replay.pending).toEqual([]);
    expect(replay.settled.get(STEER_ID)?.text).toBe('replayed');
    expect(replay.settled.get(REQUEST_ID)?.text).toBe('replayed');
    expect(runs.count).toBe(1);
  });
});

/** The feed's rows as the file holds them, the session named relative to the one under test. */
interface FeedRow {
  pos: number;
  session: 'source' | 'other';
  kind: string;
  from: number | null;
  to: number | null;
}

interface FeedShape {
  rows: FeedRow[];
  seqs: number[];
}

function feedShape(dir: string, sessionId: string): FeedShape {
  const db = new ReadOnly(join(dir, 'slot-0000.db'), { readonly: true });
  const rows = db.prepare<{ pos: number; session_id: string; kind: string; from_seq: number | null; to_seq: number | null }, []>('SELECT pos, session_id, kind, from_seq, to_seq FROM changes ORDER BY pos, rowid').all();
  const seqs = db.prepare<{ seq: number }, [string]>('SELECT seq FROM records WHERE session_id = ? ORDER BY seq').all(sessionId);
  db.close();

  return {
    rows: rows.map((row) => ({ pos: row.pos, session: row.session_id === sessionId ? 'source' : 'other', kind: row.kind, from: row.from_seq, to: row.to_seq })),
    seqs: seqs.map((row) => row.seq),
  };
}

/** The create at position 1, seqs 1-3 at position 2, a tool exchange at 4-8 at position 3. */
async function twoSaves(log: SessionLog<SqliteStore>): Promise<SessionData> {
  const { session } = await log.create('agent', 'u1');
  await saveWith(log, session, [userText('hi'), assistantText('hello')]);
  await saveWith(log, session, [userText('look it up'), { role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId: 't1', input: {} }] }, { role: 'user', content: [{ type: 'tool_result', toolUseId: 't1', status: 'success', content: [{ type: 'text', text: 'r' }] }] }, assistantText('done')]);

  return session;
}

/**
 * A closing decision, which a compaction must keep, then one compaction dropping every entry
 * before it and inserting a summary ahead of it, then the save: the floor passes every earlier record.
 */
async function compactAll(log: SessionLog<SqliteStore>, session: SessionData, summaries: readonly Summary[]): Promise<AppendedRecords> {
  const open = (await log.open(session.sessionId))!;

  try {
    const writer = open.writer();
    const closing = writer.append(bodiesOf(assistantText('done'))[0]!);
    writer.compaction({ drop: writer.entries.filter((entry) => entry.id !== closing.id).map((entry) => entry.id), insert: [{ before: closing.id, summaries }] }, 'test compaction');

    return await open.save(session);
  }
  finally {
    await open.release();
  }
}

function records(pos: number, session: 'source' | 'other', from: number, to: number): FeedRow {
  return { pos, session, kind: 'records', from, to };
}

const SAVED: FeedShape = { rows: [records(2, 'source', 1, 3), records(3, 'source', 4, 8)], seqs: [1, 2, 3, 4, 5, 6, 7, 8] };

const FEED_MOMENTS: { moment: string; write: (log: SessionLog<SqliteStore>, session: SessionData) => Promise<unknown>; before: FeedShape; after: FeedShape }[] = [
  {
    moment: 'a save that prunes (compaction advanced the floor)',
    write: (log, session) => compactAll(log, session, [{ body: 'summary of everything' }]),
    before: SAVED,
    after: { rows: [{ pos: 3, session: 'source', kind: 'gap', from: 9, to: null }, records(4, 'source', 9, 11)], seqs: [9, 10, 11] },
  },
  {
    moment: 'delete',
    write: (log, session) => log.delete(session.sessionId),
    before: SAVED,
    after: { rows: [{ pos: 4, session: 'source', kind: 'deleted', from: null, to: null }], seqs: [] },
  },
  {
    moment: 'fork',
    write: async (log, session) => (await log.fork(session.sessionId, 3)),
    before: SAVED,
    after: { rows: [...SAVED.rows, { pos: 4, session: 'other', kind: 'branched', from: null, to: null }, records(4, 'other', 1, 3)], seqs: SAVED.seqs },
  },
];

for (const commit of POLICIES) {
  for (const { moment, write, before, after } of FEED_MOMENTS) {
    describe(`feed, commit at ${nameOf(commit)}: ${moment}`, () => {
      test.each<[Phase, FeedShape]>([['before', before], ['after', after]])('a crash %s the transaction leaves exactly that feed', async (phase, expected) => {
        const dir = mkdtempSync(join(root, 'log-'));
        const log = new SessionLog(sqliteStore({ dir, slots: 1 }), { commit });
        const session = await twoSaves(log);
        const crash = crashAt(1, phase);
        let died = false;

        try {
          await write(log, session);
        }
        catch {
          died = true;
        }
        finally {
          crash.restore();
        }

        log.store.closeHandles();

        log.evictAll();

        expect(died).toBe(true);
        expect(feedShape(dir, session.sessionId)).toEqual(expected);
      });
    });
  }
}

/** What a crash inside a delegate call can change: the parent's fold, and its branch's fold or no branch. */
interface BranchCallShape {
  parent: Shape;
  branch: Shape | 'none';
}

/** The child's own call, outcome-unknown after its intent flush. */
const CHILD_BATCH: Shape = { ...BATCH, actionExecution: { kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-inner'] } };

/** What a fresh harness's first turn on the parent answers for the call. */
interface BranchRecovery {
  /** The states `recovered.branches` reports, or `undefined` when the turn had nothing to recover. */
  states: string[] | undefined;
  /** How the call's `tool_result` the model sees ends. */
  says: string;
  namesBranch: boolean;
}

type ScriptedTurn = Parameters<typeof scriptedModel>[0][number];

/** A delegate whose inner tool is not idempotent and records each run. */
async function researchTool(childCalls: Message[][], innerRuns: string[], turns: ScriptedTurn[]): Promise<Executable> {
  const child = await openHarness({
    store: memoryStore(),
    model: scriptedModel(turns, childCalls),
    executables: [probe(false, async () => {
      innerRuns.push('probe');

      return 'probed';
    })],
  });

  return child.asExecutable({ name: 'research', description: 'Researches.', schema: z.object({ query: z.string() }) });
}

function parentHarness(store: SqliteStore, commit: CommitPolicy, model: Model, research: Executable) {
  return openHarness({ store, commit, model, executables: [research] });
}

function textOfCall(messages: readonly Message[], toolUseId: string): string {
  const result = messages.flatMap((message) => message.content).find((block) => block.type === 'tool_result' && block.toolUseId === toolUseId);

  return result?.type === 'tool_result' ? result.content.map((block) => (block.type === 'text' ? block.text : '')).join('') : '';
}

/** A fresh harness over the file runs one turn on the parent, counting what its delegate's model and tool were asked to do. */
async function recoverParent(log: SessionLog<SqliteStore>, commit: CommitPolicy, parentId: string, branchId: string | undefined): Promise<BranchRecovery & { childCalls: number; innerRuns: number }> {
  const seen: Message[][] = [];
  const childCalls: Message[][] = [];
  const innerRuns: string[] = [];
  const harness = await parentHarness(log.store, commit, scriptedModel(['recovered'], seen), await researchTool(childCalls, innerRuns, ['never asked']));
  let states: string[] | undefined;

  for await (const event of harness.turn({ input: 'again', sessionId: parentId, ownerId: 'u1' }).events) {
    if (event.type === 'execution.progress' && event.message === RECOVERY_MESSAGE) {
      states = (event.details!.recovered as { branches: { state: string }[] }).branches.map((branch) => branch.state);
    }
  }

  const says = textOfCall(seen[0]!, 'tu-1');

  return { states, says, namesBranch: branchId !== undefined && says.includes(branchId), childCalls: childCalls.length, innerRuns: innerRuns.length };
}

/** One parent turn whose only call is the delegate, dying at the `flush`-th transaction; then what the file holds and what recovery answers. */
async function delegateTurnThatCrashes(commit: CommitPolicy, flush: number, phase: Phase) {
  const dir = mkdtempSync(join(root, 'branch-'));
  const research = await researchTool([], [], [[{ name: 'probe', toolUseId: 'tu-inner', input: {} }], 'child done']);
  const harness = await parentHarness(sqliteStore({ dir, slots: 1 }), commit, scriptedModel([[{ name: 'research', toolUseId: 'tu-1', input: { query: 'q' } }], 'done'], []), research);
  const { log } = harness;
  const { session: { sessionId } } = await log.create('agent', 'u1');
  const crash = crashAt(flush, phase);
  let died = false;

  try {
    died = (await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }))).outcome === 'failure';
  }
  finally {
    crash.restore();
  }

  log.store.closeHandles();

  log.evictAll();
  const reopened = new SessionLog(sqliteStore({ dir, slots: 1 }));
  const branchId = (await reopened.branches(sessionId))[0]?.sessionId;
  const shape: BranchCallShape = { parent: shapeOf((await reopened.inspect(sessionId))), branch: branchId ? shapeOf((await reopened.inspect(branchId))) : 'none' };
  const ids = branchId ? [sessionId, branchId] : [sessionId];
  const agreements = await Promise.all(ids.map(async (id) => Bun.deepEquals(await feedRecords(reopened, id), fileRecords(dir, id))));
  const recovery = await recoverParent(reopened, commit, sessionId, branchId);

  return { died, shape, feedAgrees: agreements.every(Boolean), recovery };
}

/** What the file folds to once a moment of the delegate call is in, and what recovery then answers for the call. */
interface BranchMoment {
  shape: BranchCallShape;
  recovery: BranchRecovery;
}

/**
 * S1 the parent's intent, S2 openBranch's transaction, S3 the branch's intent, S4 its result, S5
 * its state commit, S6 the parent's result, S7 the parent's commit. The branch is written through
 * the parent's log, so the parent's policy governs both.
 */
const BRANCH_POINTS: Point<BranchMoment>[] = [
  { reason: 'intent', shape: { shape: { parent: BATCH, branch: 'none' }, recovery: { states: [], says: 'Action "research" was interrupted: the process ended before its delegate started. Its outcome is unknown, and it was not run again.', namesBranch: false } } },
  { reason: 'commit', shape: { shape: { parent: BATCH, branch: EMPTY }, recovery: { states: ['empty'], says: 'Before the interruption the delegate: had not run anything.', namesBranch: true } } },
  { reason: 'intent', shape: { shape: { parent: BATCH, branch: CHILD_BATCH }, recovery: { states: ['interrupted'], says: 'Before the interruption the delegate: started probe, outcome unknown.', namesBranch: true } } },
  { reason: 'batch-settled', round: 1, shape: { shape: { parent: BATCH, branch: RESULT }, recovery: { states: ['interrupted'], says: 'Before the interruption the delegate: ran and settled probe (success).', namesBranch: true } } },
  { reason: 'commit', shape: { shape: { parent: BATCH, branch: STATE }, recovery: { states: ['completed'], says: 'Before the interruption the delegate: ran and settled probe (success); completed and said: "child done".', namesBranch: true } } },
  { reason: 'batch-settled', round: 1, shape: { shape: { parent: RESULT, branch: STATE }, recovery: { states: undefined, says: 'child done', namesBranch: false } } },
  { reason: 'commit', shape: { shape: { parent: STATE, branch: STATE }, recovery: { states: undefined, says: 'child done', namesBranch: false } } },
];

const BEFORE_THE_CALL: BranchMoment = { shape: { parent: EMPTY, branch: 'none' }, recovery: { states: undefined, says: '', namesBranch: false } };

for (const commit of POLICIES) {
  for (const transaction of transactions(BEFORE_THE_CALL, BRANCH_POINTS, commit)) {
    describe(`delegate, commit at ${nameOf(commit)}, transaction ${transaction.flush}`, () => {
      test.each(phases(transaction))('a crash %s the transaction folds both sessions to that exact state, and the feed agrees with the file for both', async (phase, expected) => {
        const { died, shape, feedAgrees } = await delegateTurnThatCrashes(commit, transaction.flush, phase);

        expect(died).toBe(true);
        expect(shape).toEqual(expected.shape);
        expect(feedAgrees).toBe(true);
      });

      test('after the transaction, a fresh harness answers the call from the branch and neither calls the delegate nor runs its tool', async () => {
        const { recovery: recovered } = await delegateTurnThatCrashes(commit, transaction.flush, 'after');
        const { recovery } = transaction.after;

        expect({ states: recovered.states, namesBranch: recovered.namesBranch }).toEqual({ states: recovery.states, namesBranch: recovery.namesBranch });
        expect(recovered.says).toEndWith(recovery.says);
        expect({ childCalls: recovered.childCalls, innerRuns: recovered.innerRuns }).toEqual({ childCalls: 0, innerRuns: 0 });
      });
    });
  }
}

type Lineage = 'parent' | 'branch' | 'grandchild' | 'fork';

/** The sessions the file holds and the change kinds each has, by position, named by their place in the lineage. */
interface CascadeShape {
  sessions: Lineage[];
  changes: { session: Lineage; kind: string; pos: number }[];
}

function cascadeShape(dir: string, names: Map<string, Lineage>): CascadeShape {
  const db = new ReadOnly(join(dir, 'slot-0000.db'), { readonly: true });
  const sessions = db.prepare<{ session_id: string }, []>('SELECT session_id FROM sessions').all();
  const changes = db.prepare<{ session_id: string; kind: string; pos: number }, []>('SELECT session_id, kind, pos FROM changes ORDER BY pos, rowid').all();
  db.close();

  return {
    sessions: sessions.map((row) => names.get(row.session_id)!).sort(),
    changes: changes.map((row) => ({ session: names.get(row.session_id)!, kind: row.kind, pos: row.pos })),
  };
}

const LINEAGE_CHANGES: CascadeShape['changes'] = [
  { session: 'parent', kind: 'records', pos: 2 },
  { session: 'parent', kind: 'records', pos: 3 },
  { session: 'branch', kind: 'branched', pos: 4 },
  { session: 'grandchild', kind: 'branched', pos: 5 },
  { session: 'fork', kind: 'branched', pos: 6 },
  { session: 'fork', kind: 'records', pos: 6 },
];

const CASCADE_DELETED: CascadeShape['changes'] = [
  { session: 'parent', kind: 'deleted', pos: 7 },
  { session: 'branch', kind: 'deleted', pos: 7 },
  { session: 'grandchild', kind: 'deleted', pos: 7 },
];

const AFTER_CASCADE_CHANGES: CascadeShape['changes'] = [
  ...LINEAGE_CHANGES.filter((change) => change.session === 'fork'),
  ...CASCADE_DELETED,
].sort((a, b) => a.pos - b.pos);

describe.each(NAMED_POLICIES)('feed, commit at %s: S8, delete\'s cascading transaction', (_name, commit) => {
  test.each<[Phase, CascadeShape]>([
    ['before', { sessions: ['branch', 'fork', 'grandchild', 'parent'], changes: LINEAGE_CHANGES }],
    ['after', { sessions: ['fork'], changes: AFTER_CASCADE_CHANGES }],
  ])('a crash %s the transaction leaves the parent and its delegate branches all present or all gone, and the fork untouched', async (phase, expected) => {
    const dir = mkdtempSync(join(root, 'cascade-'));
    const log = new SessionLog(sqliteStore({ dir, slots: 1 }), { commit });
    const parent = await twoSaves(log);
    const { branch } = await log.openBranch({ origin: { sessionId: parent.sessionId, seq: 4, actionId: 't1' }, harnessId: 'child' });
    const { branch: grandchild } = await log.openBranch({ origin: { sessionId: branch.sessionId, seq: 1, actionId: 't2' }, harnessId: 'child' });
    const fork = (await log.fork(parent.sessionId, 3));
    const names = new Map<string, Lineage>([[parent.sessionId, 'parent'], [branch.sessionId, 'branch'], [grandchild.sessionId, 'grandchild'], [fork, 'fork']]);
    const crash = crashAt(1, phase);
    let died = false;

    try {
      await log.delete(parent.sessionId);
    }
    catch {
      died = true;
    }
    finally {
      crash.restore();
    }

    log.store.closeHandles();

    log.evictAll();

    expect(died).toBe(true);
    expect(cascadeShape(dir, names)).toEqual(expected);
  });
});
