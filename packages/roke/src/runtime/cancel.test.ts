import { describe, test, expect } from 'bun:test';
import { exponentialSchedule, timeout } from './cancel.js';

function spyOn(signal: AbortSignal): { added: number; removed: number } {
  const counts = { added: 0, removed: 0 };
  const originalAdd = signal.addEventListener.bind(signal);
  const originalRemove = signal.removeEventListener.bind(signal);

  signal.addEventListener = ((...args: Parameters<typeof originalAdd>) => {
    counts.added++;
    return originalAdd(...args);
  }) as typeof originalAdd;
  signal.removeEventListener = ((...args: Parameters<typeof originalRemove>) => {
    counts.removed++;
    return originalRemove(...args);
  }) as typeof originalRemove;

  return counts;
}

describe('exponentialSchedule', () => {
  test('doubles per attempt with no jitter, capped at maxDelayMs', () => {
    const schedule = exponentialSchedule({ maxRetries: 4, baseDelayMs: 100, maxDelayMs: 300, jitter: false });
    expect(schedule(0)).toBe(100);
    expect(schedule(1)).toBe(200);
    expect(schedule(2)).toBe(300);
    expect(schedule(3)).toBe(300);
  });

  test('stops at maxRetries', () => {
    const schedule = exponentialSchedule({ maxRetries: 2 });
    expect(schedule(0)).toBeDefined();
    expect(schedule(1)).toBeDefined();
    expect(schedule(2)).toBeUndefined();
  });

  test('jitter (default) stays within [0.5x, 1x] of the unjittered value', () => {
    const schedule = exponentialSchedule({ maxRetries: 3, baseDelayMs: 1000, maxDelayMs: 30_000 });

    for (let i = 0; i < 50; ++i) {
      const delay = schedule(0)!;
      expect(delay).toBeGreaterThanOrEqual(500);
      expect(delay).toBeLessThanOrEqual(1000);
    }
  });
});

describe('timeout', () => {
  test('without ms, runs under the parent signal alone', async () => {
    const parent = new AbortController();
    const pending = timeout(() => new Promise<string>(() => {}), undefined, { signal: parent.signal, reason: 'ACTION_TIMEOUT' });

    parent.abort('DEADLINE_EXCEEDED');

    await expect(pending).rejects.toMatchObject({ code: 'DEADLINE_EXCEEDED', kind: 'interrupted' });
  });

  test('resolves when fn completes within ms', async () => {
    const result = await timeout(() => Promise.resolve('done'), 1000, { reason: 'ACTION_TIMEOUT' });
    expect(result).toBe('done');
  });

  test('rejects with its own reason as the code when the timer fires first', async () => {
    let receivedSignal: AbortSignal | undefined;
    const slow = (signal: AbortSignal) => {
      receivedSignal = signal;
      return new Promise<string>(() => {});
    };

    await expect(timeout(slow, 20, { reason: 'ACTION_TIMEOUT' })).rejects.toMatchObject({ code: 'ACTION_TIMEOUT', kind: 'interrupted' });
    expect(receivedSignal?.aborted).toBe(true);
  });

  test('rejects with the classified parent abort when the parent aborts before the timer', async () => {
    const parent = new AbortController();
    setTimeout(() => parent.abort('parent-cancelled'), 10);

    await expect(timeout(() => new Promise<string>(() => {}), 5000, {
      signal: parent.signal,
      reason: 'ACTION_TIMEOUT',
    })).rejects.toMatchObject({ code: 'CANCELLED', kind: 'interrupted' });
  });

  test('propagates fn rejection untouched', async () => {
    await expect(timeout(() => Promise.reject(new Error('boom')), 1000, { reason: 'ACTION_TIMEOUT' })).rejects.toThrow('boom');
  });

  test('disposes its link on every call, so a shared parent signal never accumulates listeners', async () => {
    const parent = new AbortController();
    const counts = spyOn(parent.signal);

    for (let i = 0; i < 5; ++i) {
      await timeout(() => Promise.resolve('ok'), 1000, { signal: parent.signal, reason: 'ACTION_TIMEOUT' });
    }

    expect(counts.added).toBe(5);
    expect(counts.removed).toBe(5);
  });
});
