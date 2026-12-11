import { describe, expect, test } from 'bun:test';
import { SessionLog } from './session-log.js';
import { memoryStore } from './memory-store.js';
import { median, pairedRatios } from '../runtime/perf.fixtures.js';

const FLUSHES_PER_SAMPLE = 1000;
const ROUNDS = 61;
const MAILBOX_DEPTH = 64;

// A writer's `flush` over a session holding MAILBOX_DEPTH pending ordinary admissions over one holding none,
// each flush carrying one new message, on `memoryStore`. Each round times both back to back, alternating
// which goes first, and the guard is the median of the 61 paired ratios. The counting adds an integer to
// the flush and no pass over the inbox, so the ratio is noise around 1. Derived on Apple silicon,
// Bun 1.4.2: baseline gave 0.95-1.03 over 20 runs, quiet and under 16 CPU burners on 12
// cores. A `JSON.stringify` of the inbox per flush, about 0.3 us per entry, gave 1.34-1.42 over 14 runs. A
// flush costs tens of microseconds, so a pass of a few nanoseconds an entry is not separable from noise;
// this bounds a per-entry cost of about 0.1 us or more, and the bound sits between the two.
const BOUND = 1.2;

async function writerOver(pending: number) {
  const log = new SessionLog(memoryStore());
  const { session: { sessionId } } = await log.create('agent', 'u1');

  for (let i = 0; i < pending; ++i) {
    await log.admit(sessionId, { requestId: `queued-${i}`, input: { kind: 'input', input: 'later' } });
  }

  return (await log.open(sessionId))!.writer();
}

async function timeFlushes(pending: number): Promise<number> {
  const writer = await writerOver(pending);
  const started = performance.now();

  for (let i = 0; i < FLUSHES_PER_SAMPLE; ++i) {
    writer.append({ kind: 'entry', entry: 'opening', input: `message ${i}` });
    await writer.flush('commit');
  }

  return performance.now() - started;
}

describe('flush over a deep mailbox', () => {
  test(`stays within ${BOUND}x of a flush over an empty one`, async () => {
    await timeFlushes(MAILBOX_DEPTH);
    await timeFlushes(0);

    const ratio = median(await pairedRatios(ROUNDS, () => timeFlushes(MAILBOX_DEPTH), () => timeFlushes(0)));

    expect(ratio).toBeLessThanOrEqual(BOUND);
  }, 60_000);
});
