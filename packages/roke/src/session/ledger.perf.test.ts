import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { TurnResult } from '../core/index.js';
import type { Message, ModelStreamEvent, StreamResult } from '../chat/index.js';
import { createExecutable } from '../runtime/index.js';
import { chatModel } from '../chat/index.js';
import type { ChatCompactionOptions } from '../chat/index.js';
import { keepRecent } from '../chat/compaction.fixtures.js';
import { SYSTEM, playProvider } from '../chat/chat.fixtures.js';
import { openHarness } from '../harness/index.js';
import type { Harness } from '../harness/index.js';
import { chatProcess, drain, saveWith } from '../loop/test-helpers.fixtures.js';
import { SessionLog } from './session-log.js';
import { memoryStore } from './memory-store.js';
import { sqliteStore } from './sqlite-store.js';
import type { SqliteStore } from './sqlite-store.js';
import { median, pairedRatios } from '../runtime/perf.fixtures.js';

const SETTLED = 16_384;
const TURNS_PER_SAMPLE = 20;
const ROUNDS = 31;

// Turns with a `requestId` over a session holding SETTLED settled requests over one holding none, on
// `sqliteStore` in memory and a bare harness that never compacts, so the floor never moves and every
// settlement stays in range. A sample is a few milliseconds, so each round times both sessions back
// to back, alternating which goes first, and takes their ratio within the round: a load change
// between rounds cancels instead of landing in one side's median. The guard is the median of the 31
// paired ratios. Derived on Apple silicon (Bun 1.4.2): 12 quiet runs (load
// 1.3) gave 0.97-1.11, and 20 under load (CPU burners, then the parallel test lane; load 10-20) gave
// 0.83-1.13, so the ratio is noise around 1. Before the cursor ledger, 5 runs gave 2.21-2.50 (the
// open's copy of the inbox and the turn end's spread of the settled map). Each half fails the bound
// alone: an inbox copy on every open gave 1.82-1.98, and the `stageState` spread with the floor
// unmoved 1.64-1.82. The bound sits a third over the measured worst and under the best of either
// half. At 4,096 settled requests, the regression was 1.23-1.28, too close to the noise, hence the
// count. Not `memoryStore`: its floor move filters every row it holds on each `state` append, an
// O(rows) cost of its own that put it at 1.16-1.22 at 4,096.
const BOUND = 1.5;

const TURNS = 3_000;
const SAMPLE_FROM = 1_500;
const SAMPLE_EVERY = 100;
const CALLS_PER_TURN = 8;

// The least-squares heap slope in bytes per turn, sampled after the JIT's warm-up: through about turn
// 1,500 the heap grows near 500 B per turn with a flat object count. Measured over `memoryStore`
// (Apple silicon, Bun 1.4.2): 33-96 B per turn over three runs (`sqliteStore` in memory gave
// 100-122); without the cursor ledger 2,931-2,969; with only the intent drop reverted 2,733-2,736.
// The bound is three times the measured worst.
const SLOPE_BOUND = 300;

const ANSWER: TurnResult = { sessionId: '', text: 'done', stopReason: 'finished', outcome: 'success', metadata: { iterations: 1, elapsedMs: 1, actionLog: [] } };

function text(role: 'user' | 'assistant', value: string): Message {
  return { role, content: [{ type: 'text', text: value }] };
}

function oneCall() {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    yield { type: 'message_stop', stopReason: 'end_turn' };

    return { message: text('assistant', 'done'), stopReason: 'end_turn' };
  });
}

// Even calls ask for CALLS_PER_TURN tools at once, odd calls finish: one tool round per turn.
function toolRoundThenDone(compaction: ChatCompactionOptions) {
  let calls = 0;

  return chatModel({ provider: playProvider(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    const call = calls++;

    if (call % 2 === 1) {
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: text('assistant', 'done'), stopReason: 'end_turn' };
    }

    // Distinct inputs, so a batch is not a repeated call to stuck detection.
    const uses = Array.from({ length: CALLS_PER_TURN }, (_, index) => ({ type: 'tool_use' as const, name: 'effect', toolUseId: `${'tool-use-'.padEnd(64, 'x')}-${call}-${index}`, input: { index } }));

    for (const use of uses) {
      yield { type: 'content_block_start', contentType: 'tool_use', name: use.name, toolUseId: use.toolUseId };
      yield { type: 'tool_use_input_delta', input: JSON.stringify(use.input) };
      yield { type: 'content_block_stop' };
    }

    yield { type: 'message_stop', stopReason: 'tool_use' };

    return { message: { role: 'assistant', content: uses }, stopReason: 'tool_use' };
  }), system: SYSTEM, compaction });
}

const effect = createExecutable({ name: 'effect', kind: 'action', description: 'Not idempotent.', schema: z.object({ index: z.number() }), idempotent: false, execute: async () => 'ok' });

/** A live user and assistant message first, so the floor sits at the first message and never moves. */
async function sessionHolding(log: SessionLog, settled: number): Promise<string> {
  const { session } = await log.create('agent', 'u1');
  await saveWith(log, session, [text('user', 'hi'), text('assistant', 'hello')]);

  for (let i = 0; i < settled; ++i) {
    await log.settle(session.sessionId, { requestId: `seeded-${i}`, attempt: 1, result: { ...ANSWER, sessionId: session.sessionId } });
  }

  return session.sessionId;
}

let requests = 0;

async function timeTurns(harness: Harness<SqliteStore>, sessionId: string): Promise<number> {
  const started = performance.now();

  for (let i = 0; i < TURNS_PER_SAMPLE; ++i) {
    expect((await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: `turn-${requests++}` }))).outcome).toBe('success');
  }

  return performance.now() - started;
}

/** Bytes per turn, the least-squares fit through `(turn, heapUsed)`. */
function slope(samples: readonly (readonly [number, number])[]): number {
  const meanTurn = samples.reduce((sum, [turn]) => sum + turn, 0) / samples.length;
  const meanHeap = samples.reduce((sum, [, heap]) => sum + heap, 0) / samples.length;
  const covariance = samples.reduce((sum, [turn, heap]) => sum + (turn - meanTurn) * (heap - meanHeap), 0);
  const variance = samples.reduce((sum, [turn]) => sum + (turn - meanTurn) ** 2, 0);

  return covariance / variance;
}

describe('the request ledger on a resident session', () => {
  test(`a turn over ${SETTLED} settled requests stays within ${BOUND}x of one over none`, async () => {
    const harness = await openHarness({ store: sqliteStore({ dir: ':memory:' }), model: oneCall() });
    const deepId = await sessionHolding(harness.log, SETTLED);
    const emptyId = await sessionHolding(harness.log, 0);

    await timeTurns(harness, deepId);
    await timeTurns(harness, emptyId);

    const ratios = await pairedRatios(ROUNDS, () => timeTurns(harness, deepId), () => timeTurns(harness, emptyId));

    expect(median(ratios)).toBeLessThanOrEqual(BOUND);
    await harness.close();
  }, 60_000);

  test(`the heap of a compacting session stays flat over ${TURNS} turns and its inbox is a refold's`, async () => {
    const store = memoryStore();
    const harness = await openHarness({ store, model: toolRoundThenDone({ strategy: keepRecent({ maxMessages: 6, keepExchanges: 1 }) }), executables: [effect] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    const samples: Array<[number, number]> = [];

    for (let turn = 1; turn <= TURNS; ++turn) {
      expect((await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: `turn-${turn}` }))).outcome).toBe('success');

      if (turn >= SAMPLE_FROM && turn % SAMPLE_EVERY === 0) {
        Bun.gc(true);
        samples.push([turn, process.memoryUsage().heapUsed]);
      }
    }

    expect(slope(samples)).toBeLessThan(SLOPE_BOUND);
    expect((await harness.log.requests(sessionId)).settled.size).toBe((await new SessionLog(store).requests(sessionId)).settled.size);
    await harness.close();
  }, 60_000);
});
