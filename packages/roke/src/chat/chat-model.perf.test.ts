import { describe, expect, test } from 'bun:test';
import type { Decision, ExecutionContext, ModelAsk, RuntimeEvent } from '../core/index.js';
import type { Message } from './message.js';
import { eventsFor } from '../core/index.js';
import { bodiesOf, testAsk } from '../loop/test-helpers.fixtures.js';
import type { Transcript } from './transcript.js';
import { SessionLog, memoryStore } from '../session/index.js';
import { chatModel } from './chat-model.js';
import type { ChatCall, ChatProvider } from './chat-model.js';
import { SYSTEM } from './chat.fixtures.js';
import { median, pairedRatios } from '../runtime/perf.fixtures.js';

const TOKENS = 200;
const CALLS_PER_SAMPLE = 100;
const ROUNDS = 31;

// A windowed chatModel's per-call time over its bare provider's own stream, per call of TOKENS events.
// The provider does nothing per event, so the ratio is what the window path adds per streamed event. Each
// round times both back to back, alternating which goes first, and takes their ratio within the round, so
// a load change between rounds cancels; the guard is the median of the 31. Derived on Apple silicon,
// Bun 1.4.2: 30 runs, quiet and under 16 CPU burners on 12 cores, gave 1.36-1.67. One
// extra async-generator layer over the windowed stream, the cost this path was hand-written to avoid,
// gave 2.00-2.17 over 13 runs. The bound sits a tenth over the worst of master and under the best of that.
const BOUND = 1.85;

const CALL: ChatCall = { system: '', messages: [], tools: [], listedTools: [] };

function contextOf(): ExecutionContext {
  return { executionId: crypto.randomUUID() };
}

/** A provider that streams TOKENS prebuilt partials between its start and its finish. */
const provider: ChatProvider = async function* (_call, ctx) {
  const emit = eventsFor(ctx.executionId, { id: 'model:bare', kind: 'model', name: 'bare' });

  yield emit.started();

  for (let i = 0; i < TOKENS; ++i) {
    yield emit.partial(' word');
  }

  yield emit.completed({ kind: 'finish', text: 'words' } satisfies Decision);
};

async function askOverRecords(): Promise<ModelAsk<Transcript>> {
  const log = new SessionLog(memoryStore());
  const { session: { sessionId } } = await log.create('agent', 'u1');
  const records = (await log.open(sessionId))!.writer();
  const messages: Message[] = [{ role: 'user', content: [{ type: 'text', text: 'hi' }] }];

  records.append(bodiesOf(messages[0]!)[0]!);

  return testAsk(messages, { records });
}

async function countEvents(source: AsyncIterable<RuntimeEvent>): Promise<number> {
  let count = 0;

  for await (const event of source) {
    count += event.type ? 1 : 0;
  }

  return count;
}

async function timeCalls(stream: () => AsyncIterable<RuntimeEvent>): Promise<number> {
  const started = performance.now();

  for (let i = 0; i < CALLS_PER_SAMPLE; ++i) {
    await countEvents(stream());
  }

  return performance.now() - started;
}

describe('chatModel per-event cost with a window', () => {
  const windows = [
    ['', chatModel({ provider, system: SYSTEM, window: () => [] })],
    [' and a capacity', chatModel({ provider, system: SYSTEM, window: () => [], capacity: 1_000_000 })],
  ] as const;

  test.each(windows)(`stays within ${BOUND}x of the bare provider%s`, async (_name, windowed) => {
    const ask = await askOverRecords();
    function shaped(): AsyncIterable<RuntimeEvent> {
      return windowed.decide(ask, contextOf());
    }

    function bare(): AsyncIterable<RuntimeEvent> {
      return provider(CALL, contextOf());
    }

    expect(await countEvents(shaped())).toBe(TOKENS + 3);

    await timeCalls(shaped);
    await timeCalls(bare);

    const ratio = median(await pairedRatios(ROUNDS, () => timeCalls(shaped), () => timeCalls(bare)));

    expect(ratio).toBeLessThanOrEqual(BOUND);
  }, 60_000);
});
