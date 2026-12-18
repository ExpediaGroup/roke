import { expect, test } from 'bun:test';
import { forkCaption } from '../web/caption.js';
import { openCity } from './city.ts';

test('the caption follows the fork even when the fuel train clears the bridge', async () => {
  const city = await openCity();
  try {
    expect(forkCaption(1, await city.fork(1))).toBe('Forked at 1s. The east bank goes dark at 19s.');
    expect(forkCaption(6, await city.fork(6))).toBe('Forked at 6s. The east bank stays lit through 25s.');
  }
  finally {
    await city.close();
  }
});
