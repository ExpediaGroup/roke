import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { Message } from '../chat/index.js';
import { createExecutable } from '../runtime/index.js';
import { openHarness } from '../harness/index.js';
import type { Harness } from '../harness/index.js';
import { decisionProcess, drain, saveWith } from '../loop/test-helpers.fixtures.js';
import { SessionLog } from './session-log.js';
import { sqliteStore } from './sqlite-store.js';
import type { SqliteStore } from './sqlite-store.js';
import { median } from '../runtime/perf.fixtures.js';

const OLD = 10_000;
const YOUNG = 100;
const ENTRIES_PER_TURN = 4;
const TURNS_PER_SAMPLE = 4;
const ROUNDS = 21;

// A turn on a session of OLD entries over one on a session of YOUNG, on `sqliteStore` in memory with
// a model that costs nothing and one tool call a turn, so what grows is the kernel's own work. Each
// round gets a fresh young session, so that side stays near YOUNG instead of aging with the rounds
// and carries almost none of the per-entry cost: at 1,000 entries it carried enough to hide a
// regression the size of the old `actionExecutionOf` (master 3.4-3.8, with it 4.8-5.1). A forced GC
// before each sample keeps one sample's garbage out of the next, each round's ratio is taken within
// the round with the order alternating, and the guard is their median.
//
// The bound is a ratchet, not the goal. Derived on Apple silicon (12 cores, Bun 1.4.2): 10 quiet
// runs (load 4.6-4.9) gave 1.24-1.40, and 10 loaded (load 5.4-12.1) 1.03-1.38. The bound is 1.3
// times the worst of the twenty, catching a gross regression, while the counting guards in
// `session-log.test.ts` and `loop/mid-turn-records.test.ts` pin individual whole-session passes as
// the reads a turn start and a save make of the live spine. What the ratio still pays for at 10,000
// entries is the model-state fold at turn start. The target was about 1.5.
const BOUND = 1.81;

const lookup = createExecutable({ name: 'lookup', kind: 'action', description: 'Answers at once.', schema: z.object({}), execute: async () => 'ok' });

// Even calls ask for one lookup, odd calls answer: one tool call per turn. It never reads the ask, so
// a call costs the same at any age.
function oneCallThenAnswer() {
  return decisionProcess((call) => (call % 2 === 0 ? { kind: 'act', actions: [{ name: 'lookup', input: {} }] } : { kind: 'finish', text: 'done' }));
}

/** What `entries / ENTRIES_PER_TURN` turns of `oneCallThenAnswer` leave. */
function exchanges(entries: number): Message[] {
  return Array.from({ length: entries / ENTRIES_PER_TURN }, (_, turn): Message[] => [
    { role: 'user', content: [{ type: 'text', text: `turn ${turn}` }] },
    { role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId: `seeded-${turn}`, input: {} }] },
    { role: 'user', content: [{ type: 'tool_result', toolUseId: `seeded-${turn}`, status: 'success', content: [{ type: 'text', text: 'ok' }] }] },
    { role: 'assistant', content: [{ type: 'text', text: 'done' }] },
  ]).flat();
}

async function sessionOf(log: SessionLog, entries: number): Promise<string> {
  const { session } = await log.create('agent', 'u1');
  await saveWith(log, session, [...exchanges(entries)]);
  expect((await new SessionLog(log.store).inspect(session.sessionId))?.entries).toHaveLength(entries);

  return session.sessionId;
}

async function turnOn(harness: Harness<SqliteStore>, sessionId: string): Promise<void> {
  expect((await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }))).outcome).toBe('success');
}

async function perTurn(harness: Harness<SqliteStore>, sessionId: string): Promise<number> {
  Bun.gc(true);
  const started = performance.now();

  for (let i = 0; i < TURNS_PER_SAMPLE; ++i) {
    await turnOn(harness, sessionId);
  }

  return (performance.now() - started) / TURNS_PER_SAMPLE;
}

describe('a turn as its session ages', () => {
  test(`at ${OLD} entries costs within ${BOUND}x of one at ${YOUNG}`, async () => {
    const harness = await openHarness({ store: sqliteStore({ dir: ':memory:' }), model: oneCallThenAnswer(), executables: [lookup] });
    const oldId = await sessionOf(harness.log, OLD);
    const youngIds: string[] = [];
    const ratios: number[] = [];

    for (let round = 0; round < ROUNDS; ++round) {
      youngIds.push(await sessionOf(harness.log, YOUNG));
    }

    await perTurn(harness, oldId);

    for (const youngId of youngIds) {
      await turnOn(harness, youngId);
    }

    for (let round = 0; round < ROUNDS; ++round) {
      if (round % 2 === 0) {
        const old = await perTurn(harness, oldId);
        ratios.push(old / await perTurn(harness, youngIds[round]!));
      }
      else {
        const young = await perTurn(harness, youngIds[round]!);
        ratios.push(await perTurn(harness, oldId) / young);
      }
    }

    expect(median(ratios)).toBeLessThan(BOUND);
    expect((await harness.log.inspect(oldId))?.entries).toHaveLength(OLD + (ROUNDS + 1) * TURNS_PER_SAMPLE * ENTRIES_PER_TURN);
    await harness.close();
  }, 60_000);
});
