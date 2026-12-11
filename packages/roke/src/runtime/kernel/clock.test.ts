import { describe, test, expect } from 'bun:test';
import { systemClock } from './clock.js';
import { testClock } from './clock.fixtures.js';

describe('testClock', () => {
  test('fires due timers in scheduled order and moves now() to the target', async () => {
    const clock = testClock(100);
    const fired: string[] = [];

    clock.schedule(() => fired.push('b'), 20);
    clock.schedule(() => fired.push('a'), 10);
    clock.schedule(() => fired.push('c'), 20);

    await clock.advance(15);
    expect(fired).toEqual(['a']);
    expect(clock.now()).toBe(115);
    expect(clock.pending()).toBe(2);

    await clock.advance(5);
    expect(fired).toEqual(['a', 'b', 'c']);
    expect(clock.pending()).toBe(0);
  });

  test('a cancelled timer never fires', async () => {
    const clock = testClock();
    let fired = false;
    const cancel = clock.schedule(() => { fired = true; }, 10);

    cancel();
    await clock.advance(100);

    expect(fired).toBe(false);
    expect(clock.pending()).toBe(0);
  });

  test('promise chains attached to one timer settle before the next timer fires', async () => {
    const clock = testClock();
    const order: string[] = [];

    clock.schedule(() => {
      Promise.resolve().then(() => Promise.resolve()).then(() => order.push('chain-after-first'));
    }, 10);
    clock.schedule(() => order.push('second'), 20);

    await clock.advance(20);

    expect(order).toEqual(['chain-after-first', 'second']);
  });

  test('a timer scheduled while advancing fires within the same advance when due', async () => {
    const clock = testClock();
    const fired: number[] = [];

    clock.schedule(() => {
      fired.push(clock.now());
      clock.schedule(() => fired.push(clock.now()), 5);
    }, 10);

    await clock.advance(20);

    expect(fired).toEqual([10, 15]);
    expect(clock.now()).toBe(20);
  });
});

describe('systemClock', () => {
  test('schedules on real timers and cancel prevents firing', async () => {
    let fired = 0;
    systemClock.schedule(() => { ++fired; }, 1);
    const cancel = systemClock.schedule(() => { ++fired; }, 1);
    cancel();

    await new Promise((resolve) => setTimeout(resolve, 15));

    expect(fired).toBe(1);
    expect(systemClock.now()).toBeGreaterThan(0);
  });
});
