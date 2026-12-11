import { describe, expect, test } from 'bun:test';
import type { SessionRecord, SessionRecordBody } from '../core/index.js';
import { foldSessionRecords } from './session-fold.js';
import type { FoldResult } from './session-fold.js';
import { assistantText, assistantToolUse, log, msg, result, userText } from './session-fold.fixtures.js';
import { median, pairedRatios } from './perf.fixtures.js';
import { createSpine } from './spine.js';
import type { DecisionBody } from './session-fold.js';

const RECORDS_PER_TURN = 6;
const SMALL = 2_000;
const LARGE = 8_000;
const ROUNDS = 15;

// Folding LARGE turns over folding SMALL, four times as many: a linear fold costs 4x, one that scans
// the spine from the front for each intent's anchor 16x. A forced GC before each fold keeps the last
// one's garbage out of the sample (without it the medians drifted to 4.7-5.4), and each round takes
// its ratio within the round, alternating which size goes first, so a load change between rounds
// cancels. The guard is the median of the rounds. Derived on Apple silicon,
// Bun 1.4.2: 8 quiet runs gave 3.91-4.24 and 20 under load (load 10-20) 3.88-4.32; with
// `indexOfEntry` scanning from the front, 5 runs gave 13.2-13.4. The bound is the geometric midpoint
// of 4 and 16, nearly twice the worst linear run and well under the quadratic one.
const BOUND = 8;

// One turn of two tool calls: the intent anchors on the decision appended just before it.
function turns(count: number): SessionRecord[] {
  const bodies: SessionRecordBody[] = [];

  for (let turn = 0; turn < count; ++turn) {
    const decisionSeq = turn * RECORDS_PER_TURN + 2;
    const first = `t${turn}a`;
    const second = `t${turn}b`;

    bodies.push(
      msg(userText(`ask ${turn}`)),
      msg(assistantToolUse([first, 'lookup'], [second, 'lookup'])),
      { kind: 'action-intent', anchor: String(decisionSeq), actionIds: [first, second] },
      result(first, 'ok'),
      result(second, 'ok'),
      msg(assistantText(`answer ${turn}`)),
    );
  }

  return log(...bodies);
}

function fold(records: readonly SessionRecord[]): FoldResult {
  return foldSessionRecords({ records, head: records.length, retainedFromSeq: 1, sessionId: 's1' });
}

function timeFold(records: readonly SessionRecord[]): number {
  Bun.gc(true);
  const started = performance.now();
  fold(records);
  return performance.now() - started;
}

describe('fold cost', () => {
  test(`folding ${LARGE} turns costs within ${BOUND}x of folding ${SMALL}`, async () => {
    const small = turns(SMALL);
    const large = turns(LARGE);

    expect(fold(large).entries).toHaveLength(LARGE * 5);
    timeFold(small);
    timeFold(large);

    const ratios = await pairedRatios(ROUNDS, () => timeFold(large), () => timeFold(small));

    expect(median(ratios)).toBeLessThan(BOUND);
  });
});

const DECISIONS = 32_000;
const HEAP_ROUNDS = 5;

// Retained bytes per folded decision, its record's body built before the first read: the entry and
// the place its reading is kept. Bytes do not move with load. Derived on Apple silicon
// (Bun 1.4.2), five rounds each, at this size: sixteen fields (eighteen inline slots
// with the reading's two) 190.3 B per entry (worst round 194.7); any
// seventeenth field crosses JSC's allocation class to 222.3 (best 222.3). The bound is the
// midpoint, so the guard fails on a field added to every entry of every model.
const HEAP_BOUND = 206;

function heapUsed(): number {
  Bun.gc(true);
  Bun.gc(true);

  return process.memoryUsage().heapUsed;
}

// Each round's spine and bodies are held to the end of the test: one freed inside a later round's
// window would be counted against that round.
function bytesPerDecision(held: unknown[]): number {
  const bodies: DecisionBody[] = Array.from({ length: DECISIONS }, (_, i) => ({ kind: 'entry', entry: 'decision', op: 'finish', text: `done ${i}` }));
  const before = heapUsed();
  const spine = createSpine();

  for (const body of bodies) {
    spine.append(body);
  }

  const after = heapUsed();

  held.push(bodies, spine);
  expect(spine.entries).toHaveLength(DECISIONS);

  return (after - before) / spine.entries.length;
}

describe('the fold\'s retained heap', () => {
  test(`${DECISIONS} folded decisions keep under ${HEAP_BOUND} B per entry`, () => {
    const samples: number[] = [];
    const held: unknown[] = [];

    for (let round = 0; round < HEAP_ROUNDS; ++round) {
      samples.push(bytesPerDecision(held));
    }

    expect(samples).toHaveLength(HEAP_ROUNDS);
    expect(median(samples)).toBeLessThan(HEAP_BOUND);
  }, 60_000);
});
