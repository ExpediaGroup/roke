import { describe, expect, it } from 'bun:test';
import { z } from 'zod';
import { CoreErrors, createExecutable, SessionLog } from '@expediagroup/roke';
import type { Executable, SpineEntry } from '@expediagroup/roke';
import { memoryQueue } from './memory-queue.js';
import { postgresStore } from './postgres-store.js';
import { queueWorker } from './queue-worker.js';
import type { Handled, QueueWorker } from './queue-worker.js';
import { freshDb, oneRound } from './scale-out.fixtures.js';

const TTL_MS = 30_000;
const RETRY_MS = 1_000;
const SESSIONS = 3;
const REQUESTS = 6;

// Not idempotent, so the intent commits before the body: a run that dies inside it leaves its opening behind.
function lookup(ran: string[], during: () => Promise<void> = async () => { }): Executable {
  return createExecutable({
    name: 'lookup',
    kind: 'action',
    description: 'Looks a topic up.',
    schema: z.object({}),
    idempotent: false,
    execute: async (_input, ctx) => {
      ran.push(ctx.actionId ?? '?');
      await during();

      return 'found';
    },
  });
}

async function untilIdle(worker: QueueWorker): Promise<Handled[]> {
  const handled: Handled[] = [];

  for (let next = await worker.next(); next.kind !== 'idle'; next = await worker.next()) {
    handled.push(next);
  }

  return handled;
}

// The request each final answer answers is the one whose opening began its exchange.
function answersByRequest(entries: readonly SpineEntry[]): Map<string, number> {
  const answers = new Map<string, number>();
  let owner: string | undefined;

  for (const entry of entries) {
    if (entry.kind === 'opening' && !entry.steer) {
      owner = entry.requestId;
    }

    if (entry.kind === 'decision' && entry.op === 'finish' && owner !== undefined) {
      answers.set(owner, (answers.get(owner) ?? 0) + 1);
    }
  }

  return answers;
}

describe('two pods, one leased store, their own queue', () => {
  it('a request whose pod died mid-turn is redelivered after the lease lapses and answered once, with no admission record', async () => {
    const db = await freshDb();
    let clock = 1_000_000;
    const now = (): number => clock;
    const queue = memoryQueue({ visibilityMs: TTL_MS, retryMs: RETRY_MS, now });
    const producer = new SessionLog(postgresStore({ db }));
    const sessionIds: string[] = [];

    for (let i = 0; i < SESSIONS; ++i) {
      sessionIds.push((await producer.create('agent', 'u1')).session.sessionId);
    }

    for (let i = 0; i < REQUESTS; ++i) {
      queue.send({ requestId: `req-${i}`, sessionId: sessionIds[i % SESSIONS]!, ownerId: 'u1', message: `question ${i}` });
    }

    let reached!: () => void;
    const inTool = new Promise<void>((resolve) => {
      reached = resolve;
    });
    let revive!: () => void;
    const dead = new Promise<void>((resolve) => {
      revive = resolve;
    });
    const ranOnA: string[] = [];
    const ranOnB: string[] = [];
    const podA = queueWorker({
      store: postgresStore({ db, lease: { ttlMs: TTL_MS, holder: 'pod-a' }, now }),
      model: oneRound('a'),
      tools: [lookup(ranOnA, async () => {
        reached();
        await dead;
      })],
      queue,
    });
    const podB = queueWorker({ store: postgresStore({ db, lease: { ttlMs: TTL_MS, holder: 'pod-b' }, now }), model: oneRound('b'), tools: [lookup(ranOnB)], queue });

    const dying = podA.next();
    await inTool;
    const whileHeld = await untilIdle(podB);
    clock += TTL_MS;
    const afterLapse = await untilIdle(podB);

    expect(whileHeld.map((handled) => `${handled.kind} ${handled.kind === 'idle' ? '' : handled.requestId}`)).toEqual(['acked req-1', 'acked req-2', 'retried req-3', 'acked req-4', 'acked req-5']);
    expect(afterLapse.map((handled) => `${handled.kind} ${handled.kind === 'idle' ? '' : handled.requestId}`)).toEqual(['acked req-0', 'acked req-3']);
    expect(queue.size).toBe(0);
    // Pod A's call is answered as unknown, never run again.
    expect(ranOnA).toEqual(['a-1']);
    expect(ranOnB).toEqual(['b-1', 'b-2', 'b-3', 'b-4', 'b-5']);

    const answers = new Map<string, number>();
    const settled: string[] = [];

    for (const sessionId of sessionIds) {
      const folded = (await producer.inspect(sessionId))!;

      // Nothing was admitted: each turn's own commit settled its request, which refuses a later copy as a duplicate.
      expect(folded.requests.pending).toEqual([]);
      settled.push(...folded.requests.settled.keys());

      for (const [requestId, count] of answersByRequest(folded.entries)) {
        answers.set(requestId, count);
      }
    }

    expect(Object.fromEntries(answers)).toEqual({ 'req-0': 1, 'req-1': 1, 'req-2': 1, 'req-3': 1, 'req-4': 1, 'req-5': 1 });
    expect(settled.sort()).toEqual(['req-0', 'req-1', 'req-2', 'req-3', 'req-4', 'req-5']);

    // The dead pod comes back: its turn is fenced, writes nothing, and its ack finds the message gone.
    const before = await producer.inspect(sessionIds[0]!);
    revive();

    expect(await dying).toMatchObject({ kind: 'stale', requestId: 'req-0', result: { outcome: 'failure', error: { code: CoreErrors.SESSION_FENCED.code } } });
    expect(await producer.inspect(sessionIds[0]!)).toEqual(before);
  });
});
