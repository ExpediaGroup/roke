import { describe, expect, test } from 'bun:test';
import { p, pool } from './measure.js';

describe('measure', () => {
  test('p is the nearest-rank percentile, and 0 for no samples', () => {
    const xs = [5, 1, 4, 2, 3];

    expect(p(xs, 0)).toBe(1);
    expect(p(xs, 50)).toBe(3);
    expect(p(xs, 100)).toBe(5);
    expect(p([], 99)).toBe(0);
  });

  test('pool runs every item with no more than the limit in flight', async () => {
    let inFlight = 0;
    let peak = 0;
    const done: number[] = [];

    await pool([1, 2, 3, 4, 5], 2, async (item) => {
      inFlight += 1;
      peak = Math.max(peak, inFlight);
      await Bun.sleep(1);
      done.push(item);
      inFlight -= 1;
    });

    expect(done.sort()).toEqual([1, 2, 3, 4, 5]);
    expect(peak).toBe(2);
  });
});
