import { describe, expect, test } from 'bun:test';
import type { SteeringSource } from '../core/index.js';
import { SessionLog, memoryStore } from '../session/index.js';
import { median, pairedRatios } from '../runtime/perf.fixtures.js';

const ROUNDS = 31;
const MAILBOX_DEPTH = 64;

// `pending()` alone, a million calls a sample; master gave 0.98-1.04 over 20 runs (one burner run drifted to
// 0.58-1.26 at 15 rounds, hence the 31). A scan of the 64 entries put into `pending()` gave 25.6-25.9 over
// 5 runs, so the bound separates it by a factor of five on each side.
const PENDING_BOUND = 5;
const PENDING_CALLS = 1_000_000;

async function inboxOf(admissions: number, deliver: 'queue' | 'steer'): Promise<SteeringSource> {
  const log = new SessionLog(memoryStore());
  const { session: { sessionId } } = await log.create('agent', 'u1');

  await log.admit(sessionId, { requestId: 'own', input: { kind: 'input', input: 'go' }, deliver });

  for (let i = 1; i < admissions; ++i) {
    await log.admit(sessionId, { requestId: `queued-${i}`, input: { kind: 'input', input: 'later' } });
  }

  const open = (await log.open(sessionId))!;

  return open.steering('own', () => new Set());
}

function deepMailbox(): Promise<SteeringSource> {
  return inboxOf(MAILBOX_DEPTH, 'queue');
}

function emptyMailbox(): Promise<SteeringSource> {
  return inboxOf(1, 'queue');
}

function timePending(source: SteeringSource): number {
  const started = performance.now();
  let pending = 0;

  for (let i = 0; i < PENDING_CALLS; ++i) {
    pending += source.pending() ? 1 : 0;
  }

  expect(pending).toBe(0);

  return performance.now() - started;
}

describe('a steering source\'s pending()', () => {
  test(`pending() over ${MAILBOX_DEPTH} queued ordinary requests costs what it does over an empty mailbox`, async () => {
    const deep = await deepMailbox();
    const empty = await emptyMailbox();

    timePending(deep);
    timePending(empty);

    const ratio = median(await pairedRatios(ROUNDS, () => timePending(deep), () => timePending(empty)));

    expect(ratio).toBeLessThanOrEqual(PENDING_BOUND);
  }, 60_000);
});
