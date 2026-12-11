import type { Clock } from './clock.js';

export interface TestClock extends Clock {
  /** Advances virtual time, firing due timers in order; microtasks drain before the first timer and after each. */
  advance(ms: number): Promise<void>;
  pending(): number;
}

interface ScheduledTimer {
  readonly at: number;
  readonly seq: number;
  readonly fn: () => void;
}

function drainMicrotasks(): Promise<void> {
  return new Promise(function (resolve) {
    setTimeout(resolve, 0);
  });
}

export function testClock(start = 0): TestClock {
  let now = start;
  let seq = 0;
  const timers = new Set<ScheduledTimer>();

  function nextDue(before: number): ScheduledTimer | undefined {
    let due: ScheduledTimer | undefined;

    for (const timer of timers) {
      if (timer.at > before) {
        continue;
      }

      if (!due || timer.at < due.at || (timer.at === due.at && timer.seq < due.seq)) {
        due = timer;
      }
    }

    return due;
  }

  return {
    now(): number {
      return now;
    },
    schedule(fn: () => void, ms: number): () => void {
      const timer: ScheduledTimer = { at: now + Math.max(0, ms), seq: seq++, fn };
      timers.add(timer);

      return function (): void {
        timers.delete(timer);
      };
    },
    async advance(ms: number): Promise<void> {
      const target = now + ms;
      await drainMicrotasks();

      for (let due = nextDue(target); due; due = nextDue(target)) {
        timers.delete(due);
        now = due.at;
        due.fn();
        await drainMicrotasks();
      }

      now = target;
    },
    pending(): number {
      return timers.size;
    },
  };
}
