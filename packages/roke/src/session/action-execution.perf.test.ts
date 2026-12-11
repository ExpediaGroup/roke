import { describe, expect, test } from 'bun:test';
import type { Message } from '../chat/index.js';
import type { OpenSession } from './session-log.js';
import { SessionLog } from './session-log.js';
import { memoryStore } from './memory-store.js';
import { saveWith } from '../loop/test-helpers.fixtures.js';
import { median } from '../runtime/perf.fixtures.js';

const SHALLOW = 1_000;
const DEEP = 10_000;
const CALLS_PER_SAMPLE = 2_000;
const ROUNDS = 15;

// `actionExecution()` on a resident session of DEEP entries over one of SHALLOW, both a valid spine
// ending in a finished turn after an answered call, on `memoryStore`. Derived on
// Apple silicon (Bun 1.4.2, load 5-7): 5 runs gave 0.85-1.01, about 0.16 µs a call at either size,
// so the ratio is noise around 1. A whole-spine copy and result-id set measured 10.7-11.5 (about
// 490 µs a call at 10k). The bound is three times the measured worst.
const BOUND = 3;

function text(role: 'user' | 'assistant', value: string): Message {
  return { role, content: [{ type: 'text', text: value }] };
}

async function heldOver(log: SessionLog, entries: number): Promise<OpenSession> {
  const { session } = await log.create('agent', 'u1');

  const messages: Message[] = [];

  // An odd run from `user` ends on `user`, so the call's assistant entry follows one.
  for (let i = 0; i < entries - 3; ++i) {
    messages.push(text(i % 2 === 0 ? 'user' : 'assistant', `message ${i}`));
  }

  messages.push(
    { role: 'assistant', content: [{ type: 'tool_use', name: 'probe', toolUseId: 'tu-last', input: {} }] },
    { role: 'user', content: [{ type: 'tool_result', toolUseId: 'tu-last', status: 'success', content: [{ type: 'text', text: 'ran' }] }] },
    text('assistant', 'done'),
  );
  await saveWith(log, session, messages);
  expect((await new SessionLog(log.store).inspect(session.sessionId))?.entries).toHaveLength(entries);

  return (await log.open(session.sessionId))!;
}

function timeCalls(held: OpenSession): number {
  const started = performance.now();

  for (let i = 0; i < CALLS_PER_SAMPLE; ++i) {
    held.actionExecution();
  }

  return performance.now() - started;
}

describe('the call verdict on a resident session', () => {
  test(`at ${DEEP} entries stays within ${BOUND}x of one at ${SHALLOW}`, async () => {
    const log = new SessionLog(memoryStore());
    const deepHeld = await heldOver(log, DEEP);
    const shallowHeld = await heldOver(log, SHALLOW);
    const deep: number[] = [];
    const shallow: number[] = [];

    expect([deepHeld.actionExecution(), shallowHeld.actionExecution()]).toEqual([{ kind: 'idle' }, { kind: 'idle' }]);
    timeCalls(deepHeld);
    timeCalls(shallowHeld);

    for (let round = 0; round < ROUNDS; ++round) {
      if (round % 2 === 0) {
        deep.push(timeCalls(deepHeld));
        shallow.push(timeCalls(shallowHeld));
      }
      else {
        shallow.push(timeCalls(shallowHeld));
        deep.push(timeCalls(deepHeld));
      }
    }

    const ratio = median(deep) / median(shallow);

    expect(ratio).toBeLessThanOrEqual(BOUND);
    await deepHeld.release();
    await shallowHeld.release();
  }, 60_000);
});
