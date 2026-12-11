import { describe, expect, test } from 'bun:test';
import type { Model, RuntimeEvent } from '../core/index.js';
import type { ModelStreamEvent, StreamResult } from '../chat/index.js';
import { eventsFor } from '../core/index.js';
import type { ExecutableContext } from '../runtime/index.js';
import { callModel } from './model-call.js';
import { chatProcess, testAsk } from './test-helpers.fixtures.js';
import { median, pairedRatios } from '../runtime/perf.fixtures.js';

const TOKENS = 200;
const CALLS_PER_SAMPLE = 100;
const ROUNDS = 101;
const LAYERS = 8;

// callModel's per-call time over the same stream through LAYERS bare generator layers. The bare layers
// carry the machine's load, so the ratio does not: each round times both back to back, alternating which
// goes first, and the guard is the median of the 101 paired ratios. After flattening the per-delta
// streaming pipeline (adaptModelStream, driveNotes, lifecycle, execute, run, callModel), 10 quiet runs
// gave 1.397-1.626 (median 1.467) and 10 loaded runs under 12 CPU burners gave 1.432-1.854 (median
// 1.661) on Apple silicon (Bun 1.4.2), down from 3.49-4.05 on master. The bound (2.5) gives ~1.35x
// headroom over the loaded worst (1.854) while staying well below the unflattened stack's 3.49 best.
const BOUND = 2.5;

async function* chat(): AsyncGenerator<ModelStreamEvent, StreamResult> {
  yield { type: 'message_start', role: 'assistant' };
  yield { type: 'content_block_start', contentType: 'text' };

  for (let i = 0; i < TOKENS; ++i) {
    yield { type: 'text_delta', text: ' word' };
  }

  yield { type: 'content_block_stop' };
  yield { type: 'message_stop', stopReason: 'end_turn' };

  return { message: { role: 'assistant', content: [{ type: 'text', text: 'words' }] }, stopReason: 'end_turn' };
}

async function* layer<T>(source: AsyncIterable<T>): AsyncGenerator<T> {
  for await (const item of source) {
    yield item;
  }
}

function contextOf(): ExecutableContext {
  return {
    executionId: 'perf',
    producer: { id: 'turn:perf', kind: 'turn', name: 'perf' },
    child() {
      return { executionId: crypto.randomUUID(), parentExecutionId: this.executionId };
    },
    progress(message: string): RuntimeEvent {
      return eventsFor(this.executionId, this.producer).progress(message);
    },
    partial(value: unknown): RuntimeEvent {
      return eventsFor(this.executionId, this.producer).partial(value);
    },
  };
}

async function countDefined(source: AsyncIterable<unknown>): Promise<number> {
  let count = 0;

  for await (const item of source) {
    count += item === undefined ? 0 : 1;
  }

  return count;
}

async function timeCalls(model: Model): Promise<number> {
  const started = performance.now();

  for (let i = 0; i < CALLS_PER_SAMPLE; ++i) {
    await countDefined(callModel({ model, ask: testAsk([{ role: 'user', content: [{ type: 'text', text: 'hi' }] }]), entryCount: 1, ctx: contextOf() }));
  }

  return performance.now() - started;
}

async function timeLayers(): Promise<number> {
  const started = performance.now();

  for (let i = 0; i < CALLS_PER_SAMPLE; ++i) {
    let source: AsyncIterable<unknown> = chat();

    for (let depth = 0; depth < LAYERS; ++depth) {
      source = layer(source);
    }

    await countDefined(source);
  }

  return performance.now() - started;
}

describe('callModel per-event cost', () => {
  test(`stays within ${BOUND}x of ${LAYERS} bare generator layers`, async () => {
    const model = chatProcess(chat);
    await timeCalls(model);
    await timeLayers();

    const ratio = median(await pairedRatios(ROUNDS, () => timeCalls(model), timeLayers));

    expect(ratio).toBeLessThanOrEqual(BOUND);
  }, 60_000);
});
