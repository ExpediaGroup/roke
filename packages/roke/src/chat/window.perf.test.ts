import { describe, expect, test } from 'bun:test';
import type { ModelAsk } from '../core/index.js';
import type { Transcript } from './transcript.js';
import { testAsk } from '../loop/test-helpers.fixtures.js';
import { median, pairedRatios } from '../runtime/perf.fixtures.js';
import { estimateMessageTokens } from './token-estimator.js';
import { projectWindow } from './window.js';
import type { WindowShaping } from './window.js';
import { UNSHAPED, dialogue } from './window.fixtures.js';

const ENTRIES = 10_000;
const CALLS_PER_SAMPLE = 20;
const ROUNDS = 31;

// projectWindow with a capacity over the same call without one, at 10k entries, select-nothing. Both
// walk the spine the same way (the ids, the joins, the pairs, the gaps); the capacity adds the pins
// and the sent call, neither O(entries). The call's fixed parts are counted by the chat model and
// handed in. Each round times both back to back, alternating which goes first, and takes their ratio
// within the round; the guard is the median of the 31. Derived on Apple silicon, Bun 1.4.2,
// while the window still counted the fixed parts itself (memo hits and a
// transient message): 10 runs quiet gave 0.99-1.03, and 10 under 16 CPU burners on 12 cores gave 0.83-1.16.
// A capacity path that also estimated the whole spine once per call gave 1.18-1.23 quiet and
// 1.09-1.32 loaded: one extra pass is within load noise of a path that already walks the spine four
// times, so the count test in window.test.ts ("what the estimator is handed per call") is the guard
// against O(entries) estimating; this bound, a tenth over the worst loaded run, catches anything heavier.
const BOUND = 1.25;

async function timeCalls(ask: ModelAsk<Transcript>, shaping: WindowShaping): Promise<number> {
  const started = performance.now();

  for (let i = 0; i < CALLS_PER_SAMPLE; ++i) {
    await projectWindow(() => [], ask, { executionId: 'x' }, shaping);
  }

  return performance.now() - started;
}

describe('projectWindow at 10k entries with a capacity', () => {
  test(`stays within ${BOUND}x of the same window without one`, async () => {
    const entries = dialogue(ENTRIES / 2);
    const ask: ModelAsk<Transcript> = { ...testAsk([]), spine: () => entries };
    const sized: WindowShaping = { ...UNSHAPED, sizing: { capacity: 1_000_000, fixed: 0, estimate: estimateMessageTokens } };
    const unsized = UNSHAPED;

    expect(entries).toHaveLength(ENTRIES);

    await timeCalls(ask, sized);
    await timeCalls(ask, unsized);

    const ratio = median(await pairedRatios(ROUNDS, () => timeCalls(ask, sized), () => timeCalls(ask, unsized)));

    expect(ratio).toBeLessThanOrEqual(BOUND);
  }, 60_000);
});
