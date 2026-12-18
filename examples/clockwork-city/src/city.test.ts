import { expect, test } from 'bun:test';
import { openCity } from './city.js';

test('a retained fork stops deliveries without rewriting the original railway', async () => {
  const city = await openCity();

  try {
    const original = await city.replay();
    const early = await city.fork(1);

    expect(original).toHaveLength(26);
    expect(early).toHaveLength(original.length);
    expect(early.slice(0, 2)).toEqual(original.slice(0, 2));
    expect(early[2]?.lift).toBe(0.5);
    expect(early.some(tick => tick.delivered)).toBe(false);
    expect(early.at(-1)).toMatchObject({ train: 520, reserve: 0, lift: 1 });
    expect(original.at(-1)!.reserve).toBeGreaterThan(0);

    const occupied = await city.fork(6);

    expect(occupied.slice(0, 11)).toEqual(original.slice(0, 11));
    expect(occupied[11]).toMatchObject({ delivered: true, lift: 0.5 });
    expect(occupied.filter(tick => tick.delivered)).toHaveLength(1);
    expect(await city.fork(1)).toEqual(early);
    expect(await city.replay()).toEqual(original);
  }
  finally {
    await city.close();
  }
});
