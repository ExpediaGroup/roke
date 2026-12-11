import { describe, expect, it } from 'bun:test';
import { enqueue, postgresQueue, queueSchema } from './postgres-queue.js';
import { freshDb } from './scale-out.fixtures.js';

const VISIBILITY_MS = 5_000;

describe('the jobs-table queue', () => {
  it('hides a received message from every other receive, delivers it again once its visibility lapses, and a stale receipt acks nothing', async () => {
    const db = await freshDb();
    await queueSchema(db);
    let clock = 1_000_000;
    const queue = postgresQueue({ db, visibilityMs: VISIBILITY_MS, retryMs: 250, now: () => clock });
    const turn = { requestId: 'req-0', sessionId: 's', ownerId: 'u', message: 'go' };
    await enqueue(db, turn, clock);

    const first = await queue.receive();
    const hidden = await queue.receive();
    clock += VISIBILITY_MS;
    const again = await queue.receive();

    expect(first?.turn).toEqual(turn);
    expect(hidden).toBeUndefined();
    expect(again?.turn).toEqual(turn);
    expect(await queue.ack(first!.receipt)).toBe(false);
    expect(await queue.ack(again!.receipt)).toBe(true);
    expect(await queue.receive()).toBeUndefined();
  });
});
