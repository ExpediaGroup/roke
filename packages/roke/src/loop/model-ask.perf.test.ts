import { describe, expect, test } from 'bun:test';
import type { Message } from '../chat/index.js';
import { SessionLog, memoryStore } from '../session/index.js';
import { modelAsk } from './model-call.js';
import type { AskSource } from './model-call.js';
import { bodiesOf } from './test-helpers.fixtures.js';
import { median } from '../runtime/perf.fixtures.js';

const SHORT = 100;
const LONG = 10_000;
const CALLS = 2_000;
const ROUNDS = 9;

// modelAsk's median per call over a 10,000-entry spine against a 100-entry one. An ask holds no
// copy of the spine and reads it only when a model calls `spine`, so the ratio is flat: on
// Apple silicon (Bun 1.4.2, load 3) 10 runs gave 0.94–1.04, median 1.00. The
// view it replaced copied, synced and mapped the spine on every call, a ratio of 80–91 with its
// arrays unfrozen and 211–217 before. The bound leaves room for noise on a microsecond operation
// under parallel load; any per-entry work at 10,000 entries is many times it. Both spines run in
// the same process under the same load, so the ratio carries the per-entry slope and not the
// machine's speed.
const FLAT_RATIO = 1.5;

async function sourceOver(count: number): Promise<AskSource<undefined>> {
  const log = new SessionLog(memoryStore());
  const { session: { sessionId } } = await log.create('agent', 'u1');
  const open = (await log.open(sessionId))!;
  const records = open.writer();
  const messages: Message[] = Array.from({ length: count }, (_, i): Message => ({ role: i % 2 === 0 ? 'user' : 'assistant', content: [{ type: 'text', text: `message ${i}` }] }));

  for (const message of messages) {
    records.append(bodiesOf(message)[0]!);
  }

  return { state: undefined, records, executables: [], listedExecutables: [], data: [], iteration: 1 };
}

function perCall(source: AskSource<undefined>): number {
  let built = 0;
  const started = performance.now();

  for (let i = 0; i < CALLS; ++i) {
    built += modelAsk(source).spine ? 1 : 0;
  }

  const elapsed = performance.now() - started;

  expect(built).toBe(CALLS);

  return elapsed / CALLS;
}

describe('modelAsk per-call cost', () => {
  test(`does not grow with the spine: a ${LONG}-entry ask costs within ${FLAT_RATIO}× a ${SHORT}-entry one`, async () => {
    const short = await sourceOver(SHORT);
    const long = await sourceOver(LONG);
    const shortTimes: number[] = [];
    const longTimes: number[] = [];

    perCall(short);
    perCall(long);

    for (let round = 0; round < ROUNDS; ++round) {
      shortTimes.push(perCall(short));
      longTimes.push(perCall(long));
    }

    expect(median(longTimes) / median(shortTimes)).toBeLessThanOrEqual(FLAT_RATIO);
  });
});
