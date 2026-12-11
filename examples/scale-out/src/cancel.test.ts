import { describe, expect, it } from 'bun:test';
import { z } from 'zod';
import { CoreErrors, createExecutable, SessionLog } from '@expediagroup/roke';
import type { Executable, StoredRow } from '@expediagroup/roke';
import { cancelAcross } from './cancel.js';
import { memoryQueue } from './memory-queue.js';
import { postgresStore } from './postgres-store.js';
import { queueWorker } from './queue-worker.js';
import { freshDb, oneRound } from './scale-out.fixtures.js';

const TTL_MS = 30_000;
const POLL_MS = 1_000;
const WALL_TTL_MS = 200;
const WALL_POLL_MS = 5;

// Holds pod A's turn inside its tool body until the test lets it go.
function heldLookup(): { tool: Executable; reached: Promise<void>; letGo: () => void } {
  let reach!: () => void;
  let letGo!: () => void;
  const reached = new Promise<void>((resolve) => {
    reach = resolve;
  });
  const held = new Promise<void>((resolve) => {
    letGo = resolve;
  });
  const tool = createExecutable({
    name: 'lookup',
    kind: 'action',
    description: 'Looks a topic up.',
    schema: z.object({}),
    idempotent: false,
    execute: async () => {
      reach();
      await held;

      return 'found';
    },
  });

  return { tool, reached, letGo };
}

function countedLookup(ran: string[]): Executable {
  return createExecutable({
    name: 'lookup',
    kind: 'action',
    description: 'Looks a topic up.',
    schema: z.object({}),
    idempotent: false,
    execute: (_input, ctx) => {
      ran.push(ctx.actionId ?? '?');

      return 'found';
    },
  });
}

function settlementsIn(rows: readonly StoredRow[], requestId: string): number {
  return rows.filter((row) => {
    const record = JSON.parse(row.stored) as { kind?: string; op?: string; requestId?: string };

    return record.kind === 'request' && record.op === 'settled' && record.requestId === requestId;
  }).length;
}

interface Run {
  readonly now: () => number;
  readonly sleep?: (ms: number) => Promise<void>;
  readonly ttlMs: number;
  readonly pollMs: number;
}

async function cancelRunningTurn({ now, sleep, ttlMs, pollMs }: Run) {
  const db = await freshDb();
  const storeA = postgresStore({ db, lease: { ttlMs, holder: 'pod-a' }, now });
  const storeB = postgresStore({ db, lease: { ttlMs, holder: 'pod-b' }, now });
  const { session: { sessionId } } = await new SessionLog(storeA).create('agent', 'u1');
  const queue = memoryQueue({ visibilityMs: ttlMs, retryMs: pollMs, now });
  const { tool, reached, letGo } = heldLookup();
  const podA = queueWorker({ store: storeA, model: oneRound('a'), tools: [tool], queue });

  queue.send({ requestId: 'req-0', sessionId, ownerId: 'u1', message: 'go' });
  const running = podA.next();
  await reached;
  const cancelled = await cancelAcross(new SessionLog(storeB), sessionId, { action: 'cancel', reason: 'user', requestId: 'req-0' }, { pollMs, giveUpMs: 2 * ttlMs, now, sleep });
  const atHalt = await storeB.read(sessionId);
  letGo();
  const handled = await running;

  return { cancelled, handled, atHalt, after: await storeB.read(sessionId), queued: queue.size };
}

describe('cancel across processes', () => {
  it('pod B halts pod A\'s running turn once A\'s lease lapses, and A\'s next commit is SESSION_FENCED with nothing of it committed after', async () => {
    let clock = 1_000_000;
    const { cancelled, handled, atHalt, after, queued } = await cancelRunningTurn({
      now: () => clock,
      sleep: async (ms) => {
        clock += ms;
      },
      ttlMs: TTL_MS,
      pollMs: POLL_MS,
    });

    // A claimed at the clock B started on, so B waits the whole TTL. The bare harness admits nothing, so the halt settles the request it names; its claim is the cut.
    expect(cancelled).toEqual({ halted: { kind: 'written', claimed: true, seq: expect.any(Number), committed: expect.any(Object), settled: 'req-0' }, waitedMs: TTL_MS });
    expect(handled).toMatchObject({ kind: 'acked', requestId: 'req-0', result: { outcome: 'failure', error: { code: CoreErrors.SESSION_FENCED.code } } });
    expect(after).toEqual(atHalt!);
    expect(queued).toBe(0);
  });

  it('waits out the rest of a real lease on the wall clock', async () => {
    const { cancelled, handled } = await cancelRunningTurn({ now: Date.now, ttlMs: WALL_TTL_MS, pollMs: WALL_POLL_MS });

    expect(cancelled.halted).toMatchObject({ kind: 'written', settled: 'req-0' });
    expect(cancelled.waitedMs).toBeGreaterThan(WALL_TTL_MS / 2);
    expect(cancelled.waitedMs).toBeLessThan(WALL_TTL_MS * 2);
    expect(handled).toMatchObject({ kind: 'acked', result: { outcome: 'failure', error: { code: CoreErrors.SESSION_FENCED.code } } });
  });

  it('the cancel holds across a redelivery: pod A dies before it acks, and pod B, taking the message back, is refused DUPLICATE_REQUEST and runs nothing', async () => {
    let clock = 1_000_000;
    const now = (): number => clock;
    const db = await freshDb();
    const storeA = postgresStore({ db, lease: { ttlMs: TTL_MS, holder: 'pod-a' }, now });
    const storeB = postgresStore({ db, lease: { ttlMs: TTL_MS, holder: 'pod-b' }, now });
    const { session: { sessionId } } = await new SessionLog(storeA).create('agent', 'u1');
    const queue = memoryQueue({ visibilityMs: TTL_MS, retryMs: POLL_MS, now });
    const { tool, reached, letGo } = heldLookup();
    const ranOnB: string[] = [];
    const podA = queueWorker({ store: storeA, model: oneRound('a'), tools: [tool], queue });
    const podB = queueWorker({ store: storeB, model: oneRound('b'), tools: [countedLookup(ranOnB)], queue });

    queue.send({ requestId: 'req-0', sessionId, ownerId: 'u1', message: 'go' });
    const dying = podA.next();
    await reached;
    const sleep = async (ms: number): Promise<void> => {
      clock += ms;
    };
    const { halted } = await cancelAcross(new SessionLog(storeB), sessionId, { action: 'cancel', reason: 'user', requestId: 'req-0' }, { pollMs: POLL_MS, giveUpMs: 2 * TTL_MS, now, sleep });
    // A is still held in its tool, never acking: the message's visibility lapses and B takes it back.
    clock += TTL_MS;
    const atHalt = await storeB.read(sessionId);
    const redelivered = await podB.next();
    const settled = await new SessionLog(storeB).settlementOf(sessionId, 'req-0');

    expect(halted).toMatchObject({ kind: 'written', settled: 'req-0' });
    expect(redelivered).toMatchObject({ kind: 'acked', requestId: 'req-0', result: { outcome: 'failure', error: { code: CoreErrors.DUPLICATE_REQUEST.code } } });
    expect(ranOnB).toEqual([]);
    expect(await storeB.read(sessionId)).toEqual(atHalt!);
    expect(settled).toMatchObject({ attempt: 1, result: { outcome: 'failure', terminationReason: 'Turn cancelled: user', error: { code: CoreErrors.CANCELLED.code } } });
    expect(settlementsIn(atHalt!.rows, 'req-0')).toBe(1);
    expect(queue.size).toBe(0);

    // The dead pod comes back: its turn is fenced, and its ack finds the message gone.
    letGo();

    expect(await dying).toMatchObject({ kind: 'stale', requestId: 'req-0', result: { outcome: 'failure', error: { code: CoreErrors.SESSION_FENCED.code } } });
    expect(await storeB.read(sessionId)).toEqual(atHalt!);
  });
});
