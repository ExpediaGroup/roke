import { describe, expect, spyOn, test } from 'bun:test';
import { z } from 'zod';
import type { CommitPosition, Executable, Model, RecordStore, RuntimeEvent, SessionData } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { CoreErrors, isTerminalEvent, toRuntimeError } from '../core/index.js';
import { createExecutable, refusedResult } from '../runtime/index.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { bodiesOf, chatProcess, drain, messagesIn, saveWith, scriptedModel, scriptedPlay } from '../loop/test-helpers.fixtures.js';
import type { ToolCall } from '../loop/test-helpers.fixtures.js';
import { openHarness } from '../harness/index.js';
import type { Harness } from '../harness/index.js';
import { countingStore } from './counting-store.fixtures.js';
import type { CountingStore } from './counting-store.fixtures.js';
import { leasingStore } from './leasing-store.fixtures.js';
import { memoryStore } from './memory-store.js';
import { putThenCasStore } from './put-then-cas-store.fixtures.js';
import { SessionLog } from './session-log.js';
import type { CommitPolicy, Halted, OpenSession } from './session-log.js';

function userMessage(text: string): Message {
  return { role: 'user', content: [{ type: 'text', text }] };
}

const TWO_ROUNDS: ToolCall[][] = [[{ name: 'probe', toolUseId: 'tu-1', input: {} }], [{ name: 'probe', toolUseId: 'tu-2', input: {} }]];

function probe(idempotent: boolean, execute: () => Promise<string> = async () => 'probed'): Executable {
  return createExecutable({ name: 'probe', kind: 'action', description: 'A tool.', schema: z.object({}), idempotent, execute });
}

async function sessionIn(store: CountingStore): Promise<string> {
  return (await new SessionLog(store).create('agent', 'u1')).session.sessionId;
}

/** The appends one two-round turn makes after its session exists, each as the kinds of its rows. */
async function twoRoundTurn(commit: CommitPolicy, idempotent: boolean): Promise<string[][]> {
  const store = countingStore();
  const sessionId = await sessionIn(store);
  const harness = await openHarness({ store, commit, model: scriptedModel([...TWO_ROUNDS, 'done'], []), executables: [probe(idempotent)] });

  expect((await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }))).outcome).toBe('success');

  return store.appended;
}

describe('appends per turn', () => {
  test('under turn, an all-idempotent two-round turn is one append: the commit', async () => {
    const appended = await twoRoundTurn({ at: 'turn' }, true);

    expect(appended).toHaveLength(1);
    expect(appended[0]!.at(-1)).toBe('state');
  });

  test('under turn, a two-round turn of unsafe calls is three appends: each round\'s intent, then the commit', async () => {
    const appended = await twoRoundTurn({ at: 'turn' }, false);

    expect(appended.map((kinds) => kinds.at(-1))).toEqual(['action-intent', 'action-intent', 'state']);
  });

  test('under step, both turns append at each round\'s start, at each round\'s end, and at the commit', async () => {
    expect((await twoRoundTurn({ at: 'step' }, true)).map((kinds) => kinds.at(-1))).toEqual(['entry', 'entry', 'entry', 'entry', 'state']);
    expect((await twoRoundTurn({ at: 'step' }, false)).map((kinds) => kinds.at(-1))).toEqual(['action-intent', 'entry', 'action-intent', 'entry', 'state']);
  });
});

describe('the commit policy under turn', () => {
  test('the action-intent is committed before the tool body is invoked', async () => {
    const store = countingStore({ latencyMs: 5 });
    const sessionId = await sessionIn(store);
    const body = probe(false, async () => {
      store.trace.push('body');

      return 'probed';
    });
    const harness = await openHarness({ store, commit: { at: 'turn' }, model: scriptedModel([[TWO_ROUNDS[0]![0]!], 'done'], []), executables: [body] });

    await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
    const intent = store.trace.findIndex((entry) => entry.startsWith('append ') && entry.endsWith('action-intent'));

    expect(intent).toBeGreaterThan(-1);
    expect(store.trace.indexOf('body')).toBeGreaterThan(intent);
  });

  test('an abort commits what the turn had staged: the batch\'s results ride the abort\'s commit', async () => {
    const store = countingStore();
    const sessionId = await sessionIn(store);
    const controller = new AbortController();
    const hangs = createExecutable({
      name: 'hangs',
      kind: 'action',
      description: 'Runs until cancelled.',
      schema: z.object({}),
      idempotent: true,
      execute: (_input, ctx) => new Promise<string>((_resolve, reject) => { ctx.signal?.addEventListener('abort', () => reject(ctx.signal!.reason)); }),
    });
    const harness = await openHarness({ store, commit: { at: 'turn' }, model: scriptedModel([[{ name: 'probe', toolUseId: 'tu-1', input: {} }, { name: 'hangs', toolUseId: 'tu-2', input: {} }], 'done'], []), executables: [probe(true), hangs] });

    for await (const event of harness.turn({ input: 'go', sessionId, ownerId: 'u1', signal: controller.signal }).events) {
      if (event.type === 'execution.completed' && event.producer.name === 'probe') {
        controller.abort('user left');
      }
    }

    const fold = await new SessionLog(store).inspect(sessionId);
    const answered = messagesIn(fold!.entries).flatMap((message) => message.content.flatMap((block) => (block.type === 'tool_result' ? [block.toolUseId] : [])));

    expect(store.appended.map((kinds) => kinds.at(-1))).toEqual(['state']);
    expect(answered.sort()).toEqual(['tu-1', 'tu-2']);
    expect(fold!.actionExecution.kind).not.toBe('outstanding');
  });

  test('a pause commits: the paused call and its pause are in the store', async () => {
    const store = countingStore();
    const sessionId = await sessionIn(store);
    const approvable = createExecutable({ name: 'probe', kind: 'action', description: 'Needs approval.', schema: z.object({}), suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'approve?' }), approved: () => true }, execute: async () => 'probed' });
    const harness = await openHarness({ store, commit: { at: 'turn' }, model: scriptedModel([[{ name: 'probe', toolUseId: 'tu-1', input: {} }]], []), executables: [approvable] });

    expect((await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }))).outcome).toBe('suspended');

    expect(store.appended).toHaveLength(1);
    expect((await new SessionLog(store).inspect(sessionId))?.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['tu-1'] });
  });
});

describe('the commit policy at construction', () => {
  test('an at outside step and turn is refused', () => {
    expect(() => new SessionLog(memoryStore(), { commit: { at: 'never' } as unknown as CommitPolicy })).toThrow(RangeError);
  });

  test.each([0, -1, 1.5, Number.NaN])('a checkpointEveryRounds of %p is refused', (every) => {
    expect(() => new SessionLog(memoryStore(), { commit: { at: 'turn', checkpointEveryRounds: every } })).toThrow(RangeError);
  });

  test('a checkpointEveryRounds under step is refused', () => {
    expect(() => new SessionLog(memoryStore(), { commit: { at: 'step', checkpointEveryRounds: 2 } as unknown as CommitPolicy })).toThrow(RangeError);
  });
});

describe('checkpoints under turn', () => {
  test('every n-th settled batch of a turn commits, and the rounds between ride the next intent', async () => {
    const store = countingStore();
    const sessionId = await sessionIn(store);
    const rounds = [...TWO_ROUNDS, [{ name: 'probe', toolUseId: 'tu-3', input: {} }]];
    const harness = await openHarness({ store, commit: { at: 'turn', checkpointEveryRounds: 2 }, model: scriptedModel([...rounds, 'done'], []), executables: [probe(false)] });

    await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));

    expect(store.appended.map((kinds) => kinds.at(-1))).toEqual(['action-intent', 'action-intent', 'entry', 'action-intent', 'state']);
  });
});

/** `model`, noting each call in the store's trace, so a claim is ordered against the turn's first model call. */
function noting(store: CountingStore, model: Model): Model {
  return {
    ...model,
    decide(args, ctx) {
      store.trace.push('model');

      return model.decide(args, ctx);
    },
  };
}

function textIn(messages: readonly Message[]): string[] {
  return messages.flatMap((message) => message.content.flatMap((block) => (block.type === 'text' ? [block.text] : [])));
}

describe('the claim at a turn\'s open', () => {
  test('a turn claims once, before its first model call, however many times it commits', async () => {
    const store = countingStore();
    const sessionId = await sessionIn(store);
    const harness = await openHarness({ store, model: noting(store, scriptedModel([...TWO_ROUNDS, 'done'], [])), executables: [probe(false)] });

    await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));

    expect(store.calls('claim')).toBe(1);
    expect(store.calls('append')).toBe(5);
    expect(store.trace.findIndex((entry) => entry.startsWith('claim '))).toBeLessThan(store.trace.indexOf('model'));
  });

  test('a resident cursor another writer moved past is dropped and read again before the first model call', async () => {
    const store = countingStore();
    const sessionId = await sessionIn(store);
    const seen: Message[][] = [];
    const harness = await openHarness({ store, model: noting(store, scriptedModel(['first', 'second'], seen)) });
    await drain(harness.turn({ input: 'one', sessionId, ownerId: 'u1' }));
    const other = new SessionLog(store);
    const elsewhere = (await other.get(sessionId))!;
    await saveWith(other, elsewhere, [{ role: 'user', content: [{ type: 'text', text: 'written elsewhere' }] }, { role: 'assistant', content: [{ type: 'text', text: 'noted' }] }]);
    const readsBefore = store.calls('read');

    const result = await drain(harness.turn({ input: 'two', sessionId, ownerId: 'u1' }));

    expect(result.outcome).toBe('success');
    expect(textIn(seen[1]!)).toEqual(['one', 'first', 'written elsewhere', 'noted', 'two']);
    expect(store.calls('read')).toBe(readsBefore + 1);
    expect(store.trace.lastIndexOf('read')).toBeLessThan(store.trace.lastIndexOf('model'));
  });

  test('a claim refused SESSION_BUSY ends the turn with a failed retryable result, appends nothing, and releases nothing', async () => {
    const store = countingStore({ release: true });
    const sessionId = await sessionIn(store);
    const busy = spyOn(store, 'claim').mockRejectedValue(CoreErrors.SESSION_BUSY.create('another writer holds the session', { sessionId }));
    const harness = await openHarness({ store, model: noting(store, scriptedModel(['answered'], [])) });

    const result = await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));

    expect(result.outcome).toBe('failure');
    expect(result.error).toMatchObject({ code: CoreErrors.SESSION_BUSY.code, retryable: true });
    expect(store.calls('append')).toBe(0);
    expect(store.calls('release')).toBe(0);
    expect(store.trace).not.toContain('model');

    busy.mockRestore();

    expect((await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }))).outcome).toBe('success');
  });

  test('release runs once per turn, after the turn\'s final commit, with the epoch the turn claimed', async () => {
    const store = countingStore({ release: true });
    const sessionId = await sessionIn(store);
    const harness = await openHarness({ store, model: scriptedModel([[TWO_ROUNDS[0]![0]!], 'done', 'again'], []), executables: [probe(false)] });

    await drain(harness.turn({ input: 'one', sessionId, ownerId: 'u1' }));
    await drain(harness.turn({ input: 'two', sessionId, ownerId: 'u1' }));
    const ownership = store.trace.filter((entry) => /^(claim|release) /.test(entry) || entry.endsWith('state'));

    expect(ownership).toEqual(['claim 1', 'append entry,state', 'release 1', 'claim 2', 'append entry,entry,state', 'release 2']);
  });

  test('an open whose claim succeeded but whose session was gone by the reread returns nothing and releases the claim itself', async () => {
    const store = countingStore({ release: true });
    const log = new SessionLog(store);
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const claim = store.claim.bind(store);
    // A claim that comes back with a head the cursor is behind, for a session deleted meanwhile.
    spyOn(store, 'claim').mockImplementation(async (id: string) => {
      const claimed = await claim(id);
      await store.delete(id);

      return { epoch: claimed.epoch, head: claimed.head + 1 };
    });

    expect(await log.open(sessionId)).toBeUndefined();
    expect(store.trace.filter((entry) => entry.startsWith('release '))).toEqual(['release 1']);
    expect(log.residentCursors).toBe(0);
  });

  test('a cursor dropped by a commit that failed ahead of the open\'s claim is not current: the open reads the session again', async () => {
    const store = memoryStore();
    const first = new SessionLog(store);
    const second = new SessionLog(store);
    const { session: { sessionId } } = await first.create('agent', 'u1');
    const held = (await first.open(sessionId))!;
    held.writer().append(bodiesOf(userMessage('staged under an epoch about to be superseded'))[0]!);
    (await second.open(sessionId))!.release();

    // The fenced flush is queued first and drops the cursor; the fenced turn lets its open go, and the
    // next open's claim is queued behind the flush on the same cursor.
    const fenced = held.writer().flush('commit');
    const released = held.release();
    const reopened = first.open(sessionId);

    await expect(fenced).rejects.toMatchObject({ code: CoreErrors.SESSION_FENCED.code });
    const open = (await reopened)!;
    open.writer().append(bodiesOf(userMessage('written on a cursor read afresh'))[0]!);

    await expect(open.writer().flush('commit')).resolves.toMatchObject({ from: 1, to: 1 });
    expect((await store.read(sessionId))?.head).toBe(1);
    await released;
    await open.release();
  });

  test('a release the store refuses leaves the turn\'s outcome alone: it is reported on the stream, never thrown out of it', async () => {
    const store = countingStore({ release: async () => { throw new Error('the lease was already gone'); } });
    const sessionId = await sessionIn(store);
    const harness = await openHarness({ store, model: scriptedModel(['done'], []) });
    const turn = harness.turn({ input: 'go', sessionId, ownerId: 'u1' });
    const reported: string[] = [];

    for await (const event of turn.events) {
      if (event.type === 'execution.progress') {
        reported.push(event.message);
      }
    }

    expect((await turn.result).outcome).toBe('success');
    expect(reported).toContain('turn threw after its terminal event');
    expect(store.calls('append')).toBe(1);
  });
});

/** Plays `rounds`, then `done`; the second call waits for `gate`, telling `reached` first, so a cancel can land while it runs. */
function gatedSecondCall(rounds: ToolCall[][], reached: () => void, gate: Promise<void>): Model {
  const play = scriptedPlay([...rounds, 'done'], []);
  let calls = 0;

  return chatProcess(async function* (params) {
    if (calls++ === 1) {
      reached();
      await gate;
    }

    return yield* play(params);
  });
}

/** An idempotent `lookup` and an unsafe `probe`, each noting the call it ran in `ran`. */
function noted(ran: string[]): Executable[] {
  return [true, false].map((idempotent) => createExecutable({
    name: idempotent ? 'lookup' : 'probe',
    kind: 'action',
    description: 'Notes that it ran.',
    schema: z.object({}),
    idempotent,
    execute: async (_input, ctx) => {
      ran.push(ctx.actionId!);

      return 'ran';
    },
  }));
}

/** The root execution's terminals, as `type` or `type:code`. */
function rootTerminals(events: readonly RuntimeEvent[]): string[] {
  const rootId = events.find((event) => event.producer.kind === 'turn')?.executionId;

  return events
    .filter((event) => event.executionId === rootId && isTerminalEvent(event))
    .map((event) => (event.type === 'execution.failed' ? `${event.type}:${event.error.code}` : event.type));
}

/** What the cancelling log's halt came to, a throw included. */
type HaltAttempt = Halted | { readonly kind: 'refused'; readonly error: unknown };

interface CancelledElsewhere {
  readonly ran: string[];
  readonly events: RuntimeEvent[];
  readonly committed: CommitPosition | undefined;
  readonly halted: HaltAttempt;
  readonly sessionId: string;
  readonly owner: Harness;
  readonly canceller: Harness;
}

/**
 * Log A's turn runs `rounds` for `req-1`; log B, over the same store, cancels while A's second model
 * call is held, then the call goes on. `beforeCancel` runs just before B's halt.
 */
async function cancelledElsewhere(store: RecordStore, commit: CommitPolicy, rounds: ToolCall[][], beforeCancel: () => void = () => { }): Promise<CancelledElsewhere> {
  const ran: string[] = [];
  const reached = Promise.withResolvers<void>();
  const gate = Promise.withResolvers<void>();
  const owner = await openHarness({ store, commit, model: gatedSecondCall(rounds, reached.resolve, gate.promise), executables: noted(ran) });
  const canceller = await openHarness({ store, commit, model: scriptedModel(['done'], []), executables: noted(ran) });
  const { session: { sessionId } } = await owner.log.create('agent', 'u1');
  await owner.log.admit(sessionId, { requestId: 'req-1', input: { kind: 'input', input: 'go' } });
  const turn = owner.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'req-1' });
  const events = collect(turn.events);

  await reached.promise;
  beforeCancel();
  const halted: HaltAttempt = await canceller.log.halt(sessionId, { action: 'cancel', reason: 'elsewhere' }).catch((error: unknown) => ({ kind: 'refused' as const, error }));
  gate.resolve();

  return { ran, events: await events, committed: await turn.committed, halted, sessionId, owner, canceller };
}

const SHARED_STORES: [string, () => RecordStore][] = [['memoryStore', () => memoryStore()], ['putThenCasStore', () => putThenCasStore()]];
const BOTH_POLICIES: CommitPolicy[] = [{ at: 'step' }, { at: 'turn' }];
const SAFE_THEN_UNSAFE: ToolCall[][] = [[{ name: 'lookup', toolUseId: 'tu-1', input: {} }], [{ name: 'probe', toolUseId: 'tu-2', input: {} }]];

describe.each(SHARED_STORES)('a cancel from another log over %s', (_name, makeStore) => {
  test.each(BOTH_POLICIES)('fences the running turn\'s next intent at commit $at: the unsafe body never runs, the turn ends SESSION_FENCED uncommitted, and the store ends at the cancel', async (commit) => {
    const store = makeStore();
    const { ran, events, committed, halted, sessionId } = await cancelledElsewhere(store, commit, SAFE_THEN_UNSAFE);

    expect(halted.kind).toBe('written');
    expect(ran).toEqual(['tu-1']);
    expect(rootTerminals(events)).toEqual([`execution.failed:${CoreErrors.SESSION_FENCED.code}`]);
    expect(committed).toBeUndefined();
    expect((await store.read(sessionId))!.rows.at(-1)!.seq).toBe(halted.kind === 'written' ? halted.seq : Number.NaN);
  });

  test.each(BOTH_POLICIES)('after the fence, both logs\' next opens run a turn that commits, at commit $at', async (commit) => {
    const { sessionId, owner, canceller } = await cancelledElsewhere(makeStore(), commit, SAFE_THEN_UNSAFE);

    const next = canceller.turn({ input: 'next', sessionId, ownerId: 'u1' });
    expect((await drain(next)).outcome).toBe('success');
    expect(await next.committed).toBeDefined();

    const again = owner.turn({ input: 'again', sessionId, ownerId: 'u1' });
    expect((await drain(again)).outcome).toBe('success');
    expect(await again.committed).toBeDefined();
  });

  test('under step a cancel during a model call stops every body after it, idempotent ones included; under turn idempotent bodies run and nothing they stage commits', async () => {
    const twoLookups: ToolCall[][] = [[{ name: 'lookup', toolUseId: 'tu-1', input: {} }], [{ name: 'lookup', toolUseId: 'tu-2', input: {} }]];
    const step = makeStore();
    const turn = makeStore();
    const underStep = await cancelledElsewhere(step, { at: 'step' }, twoLookups);
    const underTurn = await cancelledElsewhere(turn, { at: 'turn' }, twoLookups);

    expect(underStep.ran).toEqual(['tu-1']);
    expect(underTurn.ran).toEqual(['tu-1', 'tu-2']);
    expect(rootTerminals(underTurn.events)).toEqual([`execution.failed:${CoreErrors.SESSION_FENCED.code}`]);
    expect((await turn.read(underTurn.sessionId))!.rows.map((row) => row.kind)).toEqual(['request', 'request']);
  });
});

describe('a cancel whose append is lost between its row puts and its head CAS', () => {
  test.each(BOTH_POLICIES)('at commit $at, the claim alone fences the owner, the orphan rows are never read, and the next cancel lands', async (commit) => {
    let failNext = false;
    const store = putThenCasStore({ failBeforeCas: () => {
      const fail = failNext;
      failNext = false;

      return fail;
    } });
    const { ran, events, halted, sessionId, canceller } = await cancelledElsewhere(store, commit, SAFE_THEN_UNSAFE, () => { failNext = true; });
    const read = (await store.read(sessionId))!;

    expect(halted.kind).toBe('refused');
    expect(ran).toEqual(['tu-1']);
    expect(rootTerminals(events)).toEqual([`execution.failed:${CoreErrors.SESSION_FENCED.code}`]);
    expect(read.rows.some((row) => row.stored.includes('"op":"halt"'))).toBe(false);
    expect(store.rowItems(sessionId)).toBeGreaterThan(read.rows.length);

    expect(await canceller.log.halt(sessionId, { action: 'cancel', reason: 'again' })).toMatchObject({ kind: 'written' });
    expect((await new SessionLog(store).requests(sessionId)).pending.map((request) => request.halt?.reason)).toEqual(['again']);
  });
});

describe('a cancel from a log whose cursor another writer moved past', () => {
  test.each(SHARED_STORES)('lands on its first attempt over %s, flagging what the other writer admitted', async (_name, makeStore) => {
    const store = makeStore();
    const stale = new SessionLog(store);
    const { session: { sessionId } } = await stale.create('agent', 'u1');
    await stale.admit(sessionId, { requestId: 'req-0', input: { kind: 'input', input: 'first' } });
    const other = new SessionLog(store);
    await other.admit(sessionId, { requestId: 'req-1', input: { kind: 'input', input: 'second' } });

    expect(await stale.halt(sessionId, { action: 'cancel', reason: 'operator' })).toMatchObject({ kind: 'written' });
    expect((await new SessionLog(store).requests(sessionId)).pending.map((request) => [request.requestId, request.halt?.reason])).toEqual([['req-0', 'operator'], ['req-1', 'operator']]);
  });

  test('a halt over nothing pending, once read fresh, writes nothing', async () => {
    const store = countingStore();
    const stale = new SessionLog(store);
    const { session: { sessionId } } = await stale.create('agent', 'u1');
    await stale.admit(sessionId, { requestId: 'req-0', input: { kind: 'input', input: 'first' } });
    const other = new SessionLog(store);
    await other.settle(sessionId, { requestId: 'req-0', attempt: 1, result: refusedResult(sessionId, toRuntimeError(CoreErrors.CANCELLED.create('settled elsewhere'))) });
    const appends = store.calls('append');

    expect(await stale.halt(sessionId, { action: 'cancel' })).toEqual({ kind: 'idle' });
    expect(store.calls('append')).toBe(appends);
  });
});

describe('a request a halt covers, opened by the bare harness', () => {
  test('ends CANCELLED with the halt\'s reason at its open, calls no model, settles once, and opens nothing in the spine', async () => {
    const store = countingStore();
    const seen: Message[][] = [];
    const harness = await openHarness({ store, model: scriptedModel(['answered'], seen) });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    await harness.log.admit(sessionId, { requestId: 'req-1', input: { kind: 'input', input: 'go' } });
    const halted = await harness.log.halt(sessionId, { action: 'cancel', reason: 'operator' });
    const turn = harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'req-1' });
    const events = await collect(turn.events);

    const result = await turn.result;
    const fold = (await new SessionLog(store).inspect(sessionId))!;

    expect(result.error).toMatchObject({ code: CoreErrors.CANCELLED.code, message: 'Turn cancelled: operator' });
    expect(rootTerminals(events)).toEqual([`execution.failed:${CoreErrors.CANCELLED.code}`]);
    expect(events.find((event) => event.type === 'execution.progress' && event.message === 'request cancelled before it ran')).toMatchObject({ details: { requestId: 'req-1', seq: halted.kind === 'written' ? halted.seq : Number.NaN, reason: 'operator' } });
    expect(seen).toHaveLength(0);
    expect(await turn.committed).toBeDefined();
    expect(store.appended.at(-1)).toEqual(['request', 'state']);
    expect([fold.requests.pending, fold.requests.settled.has('req-1')]).toEqual([[], true]);
    expect(fold.entries).toEqual([]);
  });
});

describe('a resume a halt covers, opened by the bare harness', () => {
  test('ends CANCELLED at its open: the approved body never runs, no model is called, the session stays paused, and the resume settles once', async () => {
    const store = countingStore();
    const ran: string[] = [];
    const seen: Message[][] = [];
    const gated = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Needs approval.',
      schema: z.object({}),
      suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'approve?' }), approved: () => true },
      execute: async (_input, ctx) => {
        ran.push(ctx.actionId!);

        return 'probed';
      },
    });
    const harness = await openHarness({ store, model: scriptedModel([[{ name: 'probe', toolUseId: 'tu-1', input: {} }], 'done'], seen), executables: [gated] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    expect((await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }))).outcome).toBe('suspended');
    await harness.log.admit(sessionId, { requestId: 'req-r', input: { kind: 'resume', payload: 'yes' } });
    await harness.log.halt(sessionId, { action: 'cancel', reason: 'operator' });
    const calls = seen.length;

    const resumed = harness.resume(sessionId, 'yes', { requestId: 'req-r' });
    const events = await collect(resumed.events);

    const fold = (await new SessionLog(store).inspect(sessionId))!;

    expect((await resumed.result).error).toMatchObject({ code: CoreErrors.CANCELLED.code, message: 'Turn cancelled: operator' });
    expect(rootTerminals(events)).toEqual([`execution.failed:${CoreErrors.CANCELLED.code}`]);
    expect(ran).toEqual([]);
    expect(seen).toHaveLength(calls);
    expect(fold.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['tu-1'] });
    expect(store.appended.at(-1)).toEqual(['request', 'state']);
    expect([fold.requests.pending, fold.requests.settled.has('req-r')]).toEqual([[], true]);
  });
});

describe('a halted new request on a paused session, opened by the bare harness', () => {
  test('a halted new request on a paused session ends CANCELLED at its open: no model, no body, the pause stays, the request settles once', async () => {
    const store = countingStore();
    const ran: string[] = [];
    const seen: Message[][] = [];
    const gated = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Needs approval.',
      schema: z.object({}),
      suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'approve?' }), approved: () => true },
      execute: async (_input, ctx) => {
        ran.push(ctx.actionId!);

        return 'probed';
      },
    });
    const harness = await openHarness({ store, model: scriptedModel([[{ name: 'probe', toolUseId: 'tu-1', input: {} }], 'done'], seen), executables: [gated] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    expect((await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }))).outcome).toBe('suspended');
    const message = 'second';
    await harness.log.admit(sessionId, { requestId: 'req-n', input: { kind: 'input', input: message } });
    await harness.log.halt(sessionId, { action: 'cancel', reason: 'operator' });
    const calls = seen.length;

    const turn = harness.turn({ input: message, sessionId, ownerId: 'u1', requestId: 'req-n' });
    const events = await collect(turn.events);

    const fold = (await new SessionLog(store).inspect(sessionId))!;

    expect((await turn.result).error).toMatchObject({ code: CoreErrors.CANCELLED.code, message: 'Turn cancelled: operator' });
    expect(rootTerminals(events)).toEqual([`execution.failed:${CoreErrors.CANCELLED.code}`]);
    expect(events.find((event) => event.type === 'execution.progress' && event.message === 'request cancelled before it ran')).toMatchObject({ details: { requestId: 'req-n' } });
    expect(ran).toEqual([]);
    expect(seen).toHaveLength(calls);
    expect(await turn.committed).toBeDefined();
    expect(store.appended.at(-1)).toEqual(['request', 'state']);
    expect(fold.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['tu-1'] });
    expect([fold.requests.pending, fold.requests.settled.has('req-n')]).toEqual([[], true]);
  });
});

/** A log's open for `sessionId`, fenced by another log's claim and refused by its own flush. */
async function fencedOpen(store: RecordStore): Promise<OpenSession> {
  const first = new SessionLog(store);
  const { session: { sessionId } } = await first.create('agent', 'u1');
  const held = (await first.open(sessionId))!;
  held.writer().append(bodiesOf(userMessage('hi'))[0]!);
  await (await new SessionLog(store).open(sessionId))!.release();
  await expect(held.writer().flush('commit')).rejects.toMatchObject({ code: CoreErrors.SESSION_FENCED.code });

  return held;
}

/** A save's control state the cap would refuse: a message is refused at `append`, so the save's own record carries the excess. */
function oversized(held: OpenSession): SessionData {
  const pauseMetadata = { reason: 'immediate' as const, timestamp: 1, calls: [{ actionId: 't1', actionName: 'probe', actionInput: { text: 'x'.repeat(300 * 1024) } }], terminationMessage: 'approve?' };

  return { ...held.session, pauseMetadata };
}

describe.each(SHARED_STORES)('a fenced open over %s', (_name, makeStore) => {
  test('its save throws the fence before it stages anything, so a record the cap would refuse cannot hide it', async () => {
    const held = await fencedOpen(makeStore());

    await expect(held.save(oversized(held))).rejects.toMatchObject({ code: CoreErrors.SESSION_FENCED.code });
  });
});

describe('a fenced open over a counting store', () => {
  test('its save calls no store', async () => {
    const store = countingStore();
    const held = await fencedOpen(store);
    const before = store.trace.length;

    await expect(held.save(oversized(held))).rejects.toMatchObject({ code: CoreErrors.SESSION_FENCED.code });
    expect(store.trace).toHaveLength(before);
  });
});

describe('a halt after this log\'s own flush was refused', () => {
  test('claims, reports it, and leaves the cursor carrying the halt\'s epoch: this log\'s settlement claims nothing, the other\'s is fenced', async () => {
    const store = countingStore();
    const a = new SessionLog(store);
    const b = new SessionLog(store);
    const { session: { sessionId } } = await a.create('agent', 'u1');
    await a.admit(sessionId, { requestId: 'req-1', input: { kind: 'input', input: 'go' } });
    const held = (await a.open(sessionId))!;
    held.writer().append(bodiesOf(userMessage('staged'))[0]!);
    await b.halt(sessionId, { action: 'cancel', reason: 'b' });

    await expect(held.writer().flush('commit')).rejects.toMatchObject({ code: CoreErrors.SESSION_FENCED.code });
    const claims = store.calls('claim');
    const halted = await a.halt(sessionId, { action: 'cancel', reason: 'a' });

    expect(halted).toMatchObject({ kind: 'written', claimed: true });
    expect(store.calls('claim')).toBe(claims + 1);

    const result = refusedResult(sessionId, toRuntimeError(CoreErrors.CANCELLED.create('Turn cancelled: a')));
    await a.settle(sessionId, { requestId: 'req-1', attempt: 1, result });

    expect(store.calls('claim')).toBe(claims + 1);
    await expect(b.settle(sessionId, { requestId: 'req-1', attempt: 1, result })).rejects.toMatchObject({ code: CoreErrors.SESSION_FENCED.code });
    await expect(held.save(held.session)).rejects.toMatchObject({ code: CoreErrors.SESSION_FENCED.code });
    await held.release();
  });
});

describe('what a cancel costs a session that does not need the fence', () => {
  test('a halt of a session a turn on this log holds makes no claim', async () => {
    const store = countingStore();
    const log = new SessionLog(store);
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await log.admit(sessionId, { requestId: 'req-1', input: { kind: 'input', input: 'go' } });
    const open = (await log.open(sessionId))!;
    const claims = store.calls('claim');

    expect(await log.halt(sessionId, { action: 'cancel' })).toMatchObject({ kind: 'written', claimed: false });
    expect(store.calls('claim')).toBe(claims);
    await open.release();
  });

  test('a turn for no request with nothing outstanding copies no inbox, nor does a turn for a request: it reads the cursor the open holds', async () => {
    const store = countingStore();
    const sessionId = await sessionIn(store);
    const harness = await openHarness({ store, model: scriptedModel(['one', 'two'], []) });
    const requests = spyOn(harness.log, 'requests');

    await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
    const bare = requests.mock.calls.length;
    await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'req-1' }));

    expect(bare).toBe(0);
    expect(requests.mock.calls.length).toBe(0);
  });
});

describe('what owning a resumed exchange costs a session that never pauses', () => {
  test('a two-round turn writes no resume and the appends it always made', async () => {
    const store = countingStore();
    const sessionId = await sessionIn(store);
    const harness = await openHarness({ store, model: scriptedModel([...TWO_ROUNDS, 'done'], []), executables: [probe(true)] });

    expect((await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }))).outcome).toBe('success');

    const read = (await store.read(sessionId))!;

    expect(read.rows.filter((row) => row.kind === 'state')).not.toHaveLength(0);
    expect(read.rows.some((row) => row.stored.includes('"resume"'))).toBe(false);
    expect(store.appended.map((kinds) => kinds.at(-1))).toEqual(['entry', 'entry', 'entry', 'entry', 'state']);
  });

  test('a claim with a requestId costs the store what one without does: one append', async () => {
    async function claimCost(requestId: string | undefined): Promise<{ meta: number; append: number }> {
      const store = countingStore();
      const log = new SessionLog(store);
      const { session } = await log.create('agent', 'u1');
      session.pauseMetadata = { reason: 'immediate', timestamp: 1, calls: [{ actionId: 't1', actionName: 'probe', actionInput: {} }], terminationMessage: 'approve?' };
      await saveWith(log, session, [userMessage('look it up'), { role: 'assistant', content: [{ type: 'tool_use', name: 'probe', toolUseId: 't1', input: {} }] }]);
      const metas = store.calls('meta');
      const appends = store.calls('append');

      expect(await log.claimResume(session.sessionId, { requestId })).toBe(true);

      return { meta: store.calls('meta') - metas, append: store.calls('append') - appends };
    }

    const without = await claimCost(undefined);

    expect(without.append).toBe(1);
    expect(await claimCost('req-r')).toEqual(without);
  });
});

describe('a claim made with no open, released', () => {
  test('a bare-harness resume over a lease claims the pause and its turn opens with no wait', async () => {
    const store = leasingStore(memoryStore());
    const approvable = createExecutable({ name: 'probe', kind: 'action', description: 'Needs approval.', schema: z.object({}), suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'approve?' }), approved: () => true }, execute: async () => 'probed' });
    const pausing = await openHarness({ store, model: scriptedModel([[{ name: 'probe', toolUseId: 'tu-1', input: {} }]], []), executables: [approvable] });
    const { session: { sessionId } } = await pausing.log.create('agent', 'u1');
    expect((await drain(pausing.turn({ input: 'go', sessionId, ownerId: 'u1' }))).outcome).toBe('suspended');
    // Another process: its log holds no epoch, so the resume claim is the log's own, made with no open.
    const resuming = await openHarness({ store, model: scriptedModel(['done'], []), executables: [approvable] });

    expect((await drain(resuming.resume(sessionId, 'yes'))).outcome).toBe('success');
    expect(store.holding(sessionId)).toBeUndefined();
  });

  test('a resume claimed with no open over a lease is released once it commits: the open that follows claims with no wait', async () => {
    const store = leasingStore(memoryStore());
    const writer = new SessionLog(store);
    const { session } = await writer.create('agent', 'u1');
    session.pauseMetadata = { reason: 'immediate', timestamp: 1, calls: [{ actionId: 't1', actionName: 'probe', actionInput: {} }], terminationMessage: 'approve?' };
    await saveWith(writer, session, [userMessage('look it up'), { role: 'assistant', content: [{ type: 'tool_use', name: 'probe', toolUseId: 't1', input: {} }] }]);
    const log = new SessionLog(store);

    expect(await log.claimResume(session.sessionId)).toBe(true);
    expect(store.holding(session.sessionId)).toBeUndefined();
    await (await log.open(session.sessionId))!.release();
  });

  test('a no-open write whose release the store refuses still resolves committed', async () => {
    let refusals = 0;
    const store = countingStore({
      release: async () => {
        refusals += 1;
        throw new Error('the lease was already gone');
      },
    });
    const sessionId = await sessionIn(store);

    expect(await new SessionLog(store).admit(sessionId, { requestId: 'req-1', input: { kind: 'input', input: 'hi' } })).toMatchObject({ kind: 'admitted', committed: { position: 1 } });
    expect(refusals).toBe(1);
    expect((await new SessionLog(store).requests(sessionId)).pending.map((request) => request.requestId)).toEqual(['req-1']);
  });
});
