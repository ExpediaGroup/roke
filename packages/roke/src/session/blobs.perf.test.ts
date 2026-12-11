import { afterAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { median, pairedRatios } from '../runtime/perf.fixtures.js';
import { DirectoryBlobs } from './blobs.js';

const dir = mkdtempSync(join(tmpdir(), 'blobs-perf-'));

afterAll(() => rmSync(dir, { recursive: true, force: true }));

// A put or get of a 64 MB object must not hold the event loop for what a synchronous write or read of the
// same bytes does. Each round times the longest loop gap during the call and the synchronous work back to
// back, alternating which goes first, so a load change between rounds cancels; the guard is the median of
// the rounds' ratios. The bound is half the synchronous time. Measured quiet, async put 0.11-0.31 and get
// 0.11-0.34; a synchronous put or get 0.92-1.25. The loaded worst was not measured: no test or check here
// drives load, so the headroom is over the quiet worst only (about 1.5x), and a pass at load 9 is the one
// loaded sample.
const ROUNDS = 5;
const BOUND = 0.5;

describe('DirectoryBlobs off the event loop', () => {
  const large = new Uint8Array(64 * 1024 * 1024).map((_, i) => i % 251);

  test('put of a 64 MB object keeps the loop turning', async () => {
    const blobs = new DirectoryBlobs(mkdtempSync(join(dir, 'd-')));
    const ratios = await pairedRatios(
      ROUNDS,
      async () => Math.max(...await loopGapsWhile(() => blobs.put('slots/0/large.db', large))),
      () => timed(() => writeFileSync(join(dir, 'baseline-put'), large)),
    );

    expect(median(ratios)).toBeLessThan(BOUND);
  });

  test('get of a 64 MB object keeps the loop turning', async () => {
    const blobs = new DirectoryBlobs(mkdtempSync(join(dir, 'd-')));
    await blobs.put('slots/0/large.db', large);
    writeFileSync(join(dir, 'baseline-get'), large);
    const ratios = await pairedRatios(
      ROUNDS,
      async () => Math.max(...await loopGapsWhile(() => blobs.get('slots/0/large.db'))),
      () => timed(() => readFileSync(join(dir, 'baseline-get'))),
    );

    expect(median(ratios)).toBeLessThan(BOUND);
  });
});

function timed(work: () => void): number {
  const started = performance.now();
  work();

  return performance.now() - started;
}

/** Drift of a 1 ms timer while `work` runs, closing sample included: how long anything held the loop. */
async function loopGapsWhile(work: () => Promise<unknown>): Promise<number[]> {
  const gaps: number[] = [];
  let last = performance.now();
  const timer = setInterval(() => {
    const now = performance.now();
    gaps.push(now - last);
    last = now;
  }, 1);

  await work();
  clearInterval(timer);
  gaps.push(performance.now() - last);

  return gaps;
}
