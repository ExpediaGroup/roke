import { describe, test, expect } from 'bun:test';
import type {
  Decision,
  ExecutionContext,
  ExecutionStartedEvent,
  ExecutionCompletedEvent,
  ExecutionFailedEvent,
  ExecutionProgressEvent,
  ExecutionPartialEvent,
  ExecutionMetadata,
  RuntimeEvent,
} from '../core/index.js';
import type { StreamResult, Message } from './message.js';
import type { ModelStreamEvent } from './stream-event.js';
import { RokeError, CoreErrors } from '../core/index.js';
import { adaptModelStream } from './model-adapter.js';
import type { ChatDetail } from './model-adapter.js';
import type { ChatLayout } from './layout.js';
import { CONTENT_DETAIL_KEY } from '../runtime/index.js';
import { testClock } from '../runtime/kernel/clock.fixtures.js';
import { FINALIZER_BUDGET_MS, rootScope } from '../runtime/kernel/scope.js';
import type { Outcome } from '../runtime/stream/lifecycle.js';
import { collect, collectWithReturn } from '../runtime/stream/stream.fixtures.js';

const defaultMessage: Message = {
  role: 'assistant',
  content: [{ type: 'text', text: 'Hello' }],
};

const defaultStreamResult: StreamResult = {
  message: defaultMessage,
  stopReason: 'end_turn',
  usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 },
};

const ctx: ExecutionContext = {
  executionId: 'exec-1',
};

async function* mockModelGen(
  events: ModelStreamEvent[],
  returned: StreamResult = defaultStreamResult,
): AsyncGenerator<ModelStreamEvent, StreamResult> {
  for (const event of events) {
    yield event;
  }

  return returned;
}

// A consumer that closes the stream early has no outcome to hand back, but `return()` is typed to take one.
const abandonedOutcome: Outcome<Decision<ChatDetail, ChatLayout>> = {
  ok: true,
  value: { kind: 'finish' },
};

describe('adaptModelStream', () => {
  test('yields execution.started with producer.kind = model', async () => {
    const gen = adaptModelStream(mockModelGen([]), ctx);
    const events = await collect(gen);

    expect(events[0]!.type).toBe('execution.started');

    const started = events[0] as ExecutionStartedEvent;

    expect(started.producer.kind).toBe('model');
    expect(started.producer.name).toBe('model');
    expect(started.producer.id).toBe('model:model');
  });

  test('maps text_delta to execution.partial', async () => {
    const gen = adaptModelStream(mockModelGen([
      { type: 'text_delta', text: 'Hello' },
      { type: 'text_delta', text: ' world' },
    ]), ctx);

    const events = await collect(gen);
    const partials = events.filter((e) => e.type === 'execution.partial') as ExecutionPartialEvent[];

    expect(partials).toHaveLength(2);
    expect(partials[0]!.value).toBe('Hello');
    expect(partials[1]!.value).toBe(' world');
  });

  test('maps content_block_start tool_use to execution.progress with details and the kernel\'s content mark', async () => {
    const gen = adaptModelStream(mockModelGen([
      { type: 'content_block_start', contentType: 'tool_use', name: 'my_tool', toolUseId: 'tu_1' },
    ]), ctx);

    const events = await collect(gen);
    const progress = events.filter((e) => e.type === 'execution.progress') as ExecutionProgressEvent[];

    expect(progress).toHaveLength(1);
    expect(progress[0]!.message).toBe('tool_use: my_tool');
    expect(progress[0]!.details).toEqual({
      [CONTENT_DETAIL_KEY]: true,
      contentType: 'tool_use',
      name: 'my_tool',
      toolUseId: 'tu_1',
    });
  });

  test('ignores content_block_start text', async () => {
    const gen = adaptModelStream(mockModelGen([
      { type: 'content_block_start', contentType: 'text' },
    ]), ctx);

    const events = await collect(gen);
    const types = events.map((e) => e.type);

    expect(types).toEqual(['execution.started', 'execution.completed']);
  });

  test('ignores tool_use_input_delta, content_block_stop, message_start, message_stop, metadata', async () => {
    const gen = adaptModelStream(mockModelGen([
      { type: 'tool_use_input_delta', input: '{"q":' },
      { type: 'content_block_stop' },
      { type: 'message_start', role: 'assistant' },
      { type: 'message_stop', stopReason: 'end_turn' },
      { type: 'metadata', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } },
    ]), ctx);

    const events = await collect(gen);
    const types = events.map((e) => e.type);

    expect(types).toEqual(['execution.started', 'execution.completed']);
  });

  test('yields execution.completed with model result payload', async () => {
    const gen = adaptModelStream(mockModelGen([]), ctx);
    const events = await collect(gen);

    const completed = events.find((e) => e.type === 'execution.completed') as ExecutionCompletedEvent;

    expect(completed).toBeDefined();

    const result = completed.result as Decision<ChatDetail>;

    expect(result).toMatchObject({ kind: 'finish', text: 'Hello' });
    expect(result.detail).toEqual({ providerStopReason: 'end_turn' });
    expect(completed.metadata?.usage).toEqual({ inputTokens: 10, outputTokens: 5, totalTokens: 15, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 });
  });

  test('execution.completed includes metadata with usage and durationMs', async () => {
    const gen = adaptModelStream(mockModelGen([]), ctx);
    const events = await collect(gen);

    const completed = events.find((e) => e.type === 'execution.completed') as ExecutionCompletedEvent;
    const metadata = completed.metadata as ExecutionMetadata;

    expect(metadata).toBeDefined();
    expect(metadata.usage).toEqual({ inputTokens: 10, outputTokens: 5, totalTokens: 15, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 });
    expect(metadata.modelId).toBeUndefined();
  });

  test('execution.completed metadata includes modelId from options', async () => {
    const gen = adaptModelStream(mockModelGen([]), ctx, { modelId: 'claude-3-opus' });
    const events = await collect(gen);

    const completed = events.find((e) => e.type === 'execution.completed') as ExecutionCompletedEvent;
    const metadata = completed.metadata as ExecutionMetadata;

    expect(metadata.modelId).toBe('claude-3-opus');
  });

  test('returns an ok Outcome carrying the Decision as generator return value', async () => {
    const gen = adaptModelStream(mockModelGen([]), ctx);
    const { returned } = await collectWithReturn(gen);

    expect(returned.ok).toBe(true);
    if (!returned.ok) {
      throw new Error('expected ok outcome');
    }
    expect(returned.value).toEqual({ kind: 'finish', text: 'Hello', detail: { providerStopReason: 'end_turn' } });
    expect(returned.value.detail).toEqual({ providerStopReason: 'end_turn' });
  });

  test('yields execution.failed and returns a failed Outcome on model error — no fake success sentinel', async () => {
    async function* failingGen(): AsyncGenerator<ModelStreamEvent, StreamResult> {
      yield { type: 'text_delta', text: 'partial' };
      throw new Error('model crash');
    }

    const gen = adaptModelStream(failingGen(), ctx);
    const { events, returned } = await collectWithReturn(gen);

    const failed = events.find((e) => e.type === 'execution.failed') as ExecutionFailedEvent;

    expect(failed).toBeDefined();
    expect(failed.error.code).toBe(CoreErrors.UNHANDLED.code);
    expect(failed.error.message).toBe('model crash');
    // The generator's own return now mirrors the terminal event it just yielded —
    // no fake empty-success StreamResult for a caller to mistake for a real reply.
    expect(returned.ok).toBe(false);
    if (returned.ok) {
      throw new Error('expected failed outcome');
    }
    expect(returned.error.code).toBe(CoreErrors.UNHANDLED.code);
  });

  test('producer ref includes parentExecutionId from context', async () => {
    const parentCtx: ExecutionContext = {
      executionId: 'exec-child',
      parentExecutionId: 'parent-1',
    };

    const gen = adaptModelStream(mockModelGen([]), parentCtx);
    const events = await collect(gen);

    expect(events[0]!.producer.parentExecutionId).toBe('parent-1');
  });

  test('execution.started carries no input', async () => {
    const gen = adaptModelStream(mockModelGen([]), ctx);
    const events = await collect(gen);

    const started = events[0] as ExecutionStartedEvent;
    expect(started.input).toBeUndefined();
  });

  test('uses custom modelName from options', async () => {
    const gen = adaptModelStream(mockModelGen([]), ctx, { modelName: 'claude-3-opus' });
    const events = await collect(gen);

    const started = events[0] as ExecutionStartedEvent;

    expect(started.producer.name).toBe('claude-3-opus');
    expect(started.producer.id).toBe('model:claude-3-opus');
  });

  test('handles empty event stream (direct return)', async () => {
    const gen = adaptModelStream(mockModelGen([]), ctx);
    const events = await collect(gen);

    const types = events.map((e) => e.type);

    expect(types).toEqual(['execution.started', 'execution.completed']);
  });

  test('yields execution.failed with retryable=true for an RokeError marked retryable', async () => {
    async function* failingGen(): AsyncGenerator<ModelStreamEvent, StreamResult> {
      throw new RokeError('Service unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
    }

    const gen = adaptModelStream(failingGen(), ctx);
    const events = await collect(gen);

    const failed = events.find((e) => e.type === 'execution.failed') as ExecutionFailedEvent;
    expect(failed).toBeDefined();
    expect(failed.error.code).toBe('MODEL_REQUEST_FAILED');
    expect(failed.error.retryable).toBe(true);
  });

  test('yields execution.failed with retryable=false for non-retryable errors', async () => {
    async function* failingGen(): AsyncGenerator<ModelStreamEvent, StreamResult> {
      throw new Error('model crash');
    }

    const gen = adaptModelStream(failingGen(), ctx);
    const events = await collect(gen);

    const failed = events.find((e) => e.type === 'execution.failed') as ExecutionFailedEvent;
    expect(failed).toBeDefined();
    expect(failed.error.code).toBe(CoreErrors.UNHANDLED.code);
    expect(failed.error.retryable).toBe(false);
  });
});

describe('the provider a call names on its producer', () => {
  const streamed: ModelStreamEvent[] = [
    { type: 'content_block_start', contentType: 'tool_use', name: 'search', toolUseId: 'tu_1' },
    { type: 'text_delta', text: 'Hel' },
    { type: 'text_delta', text: 'lo' },
  ];

  test('the start, every note and the completed terminal share one producer that names the provider', async () => {
    const events = await collect(adaptModelStream(mockModelGen(streamed), ctx, { modelName: 'm-1', provider: 'p' }));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.progress', 'execution.partial', 'execution.partial', 'execution.completed']);
    expect(events[0]!.producer).toEqual({ id: 'model:m-1', kind: 'model', name: 'm-1', parentExecutionId: undefined, provider: 'p' });
    expect(events.every((event) => event.producer === events[0]!.producer)).toBe(true);
  });

  test('the failed terminal of a call that throws names the provider', async () => {
    async function* failingGen(): AsyncGenerator<ModelStreamEvent, StreamResult> {
      yield { type: 'text_delta', text: 'Hel' };
      throw new RokeError('Service unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
    }

    const events = await collect(adaptModelStream(failingGen(), ctx, { provider: 'p' }));
    const failed = events.at(-1)!;

    expect(failed.type).toBe('execution.failed');
    expect(failed.producer.provider).toBe('p');
    expect(failed.producer).toBe(events[0]!.producer);
  });

  test('a call that names no provider has no provider key on any producer', async () => {
    const events = await collect(adaptModelStream(mockModelGen(streamed), ctx, { modelName: 'm-1' }));

    expect(events.some((event) => Object.hasOwn(event.producer, 'provider'))).toBe(false);
  });
});

describe('the decision a reply becomes', () => {
  async function decisionOf(message: Message, stopReason: StreamResult['stopReason']): Promise<Decision> {
    const { returned } = await collectWithReturn(adaptModelStream(mockModelGen([], { message, stopReason }), ctx));

    if (!returned.ok) {
      throw new Error('expected ok outcome');
    }

    return returned.value;
  }

  test('calls become actions, and each keeps its place and its provider bag in chat\'s layout', async () => {
    const message: Message = {
      role: 'assistant',
      content: [
        { type: 'thinking', text: 'first', provider: { signature: 's1' } },
        { type: 'tool_use', name: 'search', toolUseId: 'tu_a', input: { q: 'x' } },
        { type: 'text', text: 'then' },
        { type: 'tool_use', name: 'fetch', toolUseId: 'tu_b', input: { u: 'y' }, provider: { id: 'fc_1' } },
      ],
    };

    expect(await decisionOf(message, 'tool_use')).toEqual<Decision>({
      kind: 'act',
      actions: [{ name: 'search', input: { q: 'x' }, id: 'tu_a' }, { name: 'fetch', input: { u: 'y' }, id: 'tu_b' }],
      detail: { providerStopReason: 'tool_use' },
      body: { kind: 'chat.layout', blocks: [{ type: 'thinking', text: 'first', provider: { signature: 's1' } }, { type: 'action', index: 0 }, { type: 'text', text: 'then' }, { type: 'action', index: 1, provider: { id: 'fc_1' } }] },
    });
  });

  test('a reply of plain calls is its actions with no body', async () => {
    const message: Message = { role: 'assistant', content: [{ type: 'tool_use', name: 'search', toolUseId: 'tu_a', input: { q: 'x' } }] };

    expect(await decisionOf(message, 'tool_use')).toEqual({ kind: 'act', actions: [{ name: 'search', input: { q: 'x' }, id: 'tu_a' }], detail: { providerStopReason: 'tool_use' } });
  });

  test('a finish is its words as text and the rest as a layout, one plain text block no layout, and max_tokens a partial finish with the text alone', async () => {
    const message: Message = { role: 'assistant', content: [{ type: 'thinking', text: 'hm' }, { type: 'text', text: 'done' }] };

    expect(await decisionOf(message, 'end_turn')).toEqual({ kind: 'finish', text: 'done', detail: { providerStopReason: 'end_turn' }, body: { kind: 'chat.layout', blocks: [{ type: 'thinking', text: 'hm' }, { type: 'text_ref' }] } });
    expect(await decisionOf({ role: 'assistant', content: [{ type: 'text', text: 'done' }] }, 'end_turn')).toEqual({ kind: 'finish', text: 'done', detail: { providerStopReason: 'end_turn' } });
    expect(await decisionOf(message, 'max_tokens')).toEqual({ kind: 'finish', partial: true, text: 'done', detail: { providerStopReason: 'max_tokens' } });
  });
});

describe('adaptModelStream with RokeError', () => {
  test('forwards RokeError.code and details to execution.failed event', async () => {
    async function* failingGen(): AsyncGenerator<ModelStreamEvent, StreamResult> {
      throw new RokeError('Bedrock API error: 503 Service Unavailable', {
        code: 'MODEL_REQUEST_FAILED',
        kind: 'failure',
        retryable: true,
        details: { url: 'model/claude/invoke', status: 503, statusText: 'Service Unavailable' },
      });
    }

    const gen = adaptModelStream(failingGen(), ctx);
    const events = await collect(gen);
    const failed = events.find((e) => e.type === 'execution.failed') as ExecutionFailedEvent;

    expect(failed.error.code).toBe('MODEL_REQUEST_FAILED');
    expect(failed.error.retryable).toBe(true);
    expect(failed.error.details).toEqual({
      url: 'model/claude/invoke',
      status: 503,
      statusText: 'Service Unavailable',
    });
  });

  // Retryability lives on the failure, never in the message or the error's name: a raw throw is UNHANDLED and not retried.
  test('a raw non-RokeError throw is UNHANDLED and not retryable, whatever its message says', async () => {
    async function* failingGen(): AsyncGenerator<ModelStreamEvent, StreamResult> {
      throw new Error('Bedrock API error: 503 Service Unavailable');
    }

    const gen = adaptModelStream(failingGen(), ctx);
    const events = await collect(gen);
    const failed = events.find((e) => e.type === 'execution.failed') as ExecutionFailedEvent;

    expect(failed.error.code).toBe(CoreErrors.UNHANDLED.code);
    expect(failed.error.retryable).toBe(false);
    expect(failed.error.details).toBeUndefined();
  });

  test('a raw network-looking error is no more retryable than any other raw throw', async () => {
    async function* failingGen(): AsyncGenerator<ModelStreamEvent, StreamResult> {
      throw new Error('fetch failed: ECONNRESET');
    }

    const events = await collect(adaptModelStream(failingGen(), ctx));
    const failed = events.find((e) => e.type === 'execution.failed') as ExecutionFailedEvent;

    expect(failed.error.code).toBe(CoreErrors.UNHANDLED.code);
    expect(failed.error.retryable).toBe(false);
  });

  test('warning events are mapped to execution.progress', async () => {
    const gen = adaptModelStream(mockModelGen([
      {
        type: 'warning',
        code: 'TOOL_INPUT_PARSE_FAILED',
        message: 'Failed to parse tool input',
        details: { toolName: 'myTool' },
      },
      { type: 'text_delta', text: 'hello' },
    ]), ctx);
    const events = await collect(gen);

    const progress = events.filter((e) => e.type === 'execution.progress') as ExecutionProgressEvent[];
    expect(progress.length).toBe(1);
    expect(progress[0]!.message).toBe('Failed to parse tool input');
    expect(progress[0]!.details).toEqual(expect.objectContaining({
      warningCode: 'TOOL_INPUT_PARSE_FAILED',
      toolName: 'myTool',
    }));
  });

  test('thinking_delta maps to execution.partial with details.thinking = true', async () => {
    // Criterion 4: thinking surfaces via execution.partial, distinguishable by marker.
    const gen = adaptModelStream(mockModelGen([
      { type: 'thinking_delta', thinking: 'Let me reason.' },
      { type: 'text_delta', text: 'Answer.' },
    ]), ctx);
    const events = await collect(gen);

    const partials = events.filter((e) => e.type === 'execution.partial') as ExecutionPartialEvent[];
    expect(partials).toHaveLength(2);

    const thinkingPartial = partials.find((e) => (e.details as Record<string, unknown> | undefined)?.['thinking'] === true);
    expect(thinkingPartial).toBeDefined();
    expect(thinkingPartial!.value).toBe('Let me reason.');
    expect(thinkingPartial!.details).toEqual({ thinking: true });

    const answerPartial = partials.find((e) => !(e.details as Record<string, unknown> | undefined)?.['thinking']);
    expect(answerPartial).toBeDefined();
    expect(answerPartial!.value).toBe('Answer.');
    expect(answerPartial!.details).toBeUndefined();
  });

  test('non-reasoning run emits no thinking details on execution.partial', async () => {
    // Criterion 5: default run emits no thinking blocks/events.
    const gen = adaptModelStream(mockModelGen([
      { type: 'text_delta', text: 'Answer.' },
    ]), ctx);
    const events = await collect(gen);

    const partials = events.filter((e) => e.type === 'execution.partial') as ExecutionPartialEvent[];
    expect(partials).toHaveLength(1);
    expect(partials[0]!.details).toBeUndefined();
  });
});

describe('adaptModelStream — early termination and abort bounds', () => {
  // Uses a manual iterator (not `async function*`) so `.return()` sets the flag
  // synchronously at call time — matching the pattern in with-tool-timeout.test.ts —
  // since adaptModelStream deliberately does not await a model generator's return()
  // (a hostile generator's return() can hang as readily as its next()).
  function infiniteModelGen(onReturn: () => void): AsyncGenerator<ModelStreamEvent, StreamResult> {
    const gen: AsyncGenerator<ModelStreamEvent, StreamResult> = {
      async next() {
        return { done: false, value: { type: 'text_delta', text: 'chunk' } };
      },
      async return(value) {
        onReturn();
        return { done: true, value: value as StreamResult };
      },
      async throw(err) {
        throw err;
      },
      [Symbol.asyncIterator]() { return gen; },
      async [Symbol.asyncDispose]() { },
    };
    return gen;
  }

  test('closes the underlying model generator after the first partial when the consumer returns early', async () => {
    let modelGenClosed = false;
    const gen = adaptModelStream(infiniteModelGen(() => { modelGenClosed = true; }), ctx);

    const started = await gen.next();
    expect(started.value).toMatchObject({ type: 'execution.started' });
    const partial = await gen.next();
    expect(partial.value).toMatchObject({ type: 'execution.partial' });

    await gen.return(abandonedOutcome);

    expect(modelGenClosed).toBe(true);
  });

  test('closes the underlying model generator on guard-termination-style early return with no signal', async () => {
    // Mirrors withPolicies/takeUntil's exit path (guard trip, suspend, cancellation):
    // the consumer stops iterating with `.return()`, never an AbortSignal.
    let modelGenClosed = false;
    const noSignalCtx: ExecutionContext = { executionId: 'exec-no-signal' };
    const gen = adaptModelStream(infiniteModelGen(() => { modelGenClosed = true; }), noSignalCtx);

    await gen.next();
    await gen.next();
    await gen.return(abandonedOutcome);

    expect(modelGenClosed).toBe(true);
  });

  test('a model that ignores signal and never yields is terminated once ctx.signal aborts', async () => {
    async function* hangingModelGen(): AsyncGenerator<ModelStreamEvent, StreamResult> {
      // Parks inside its own suspension forever, never observing ctx.signal.
      await new Promise<void>(() => {});
      yield { type: 'text_delta', text: 'never' };
      return { message: { role: 'assistant', content: [] }, stopReason: 'end_turn' };
    }

    const clock = testClock();
    const caller = rootScope({ clock });
    const signalCtx: ExecutionContext = { executionId: 'exec-signal', signal: caller.signal };
    const gen = adaptModelStream(hangingModelGen(), signalCtx);

    const started = await gen.next();
    expect(started.value).toMatchObject({ type: 'execution.started' });

    const pendingFailed = gen.next();
    caller.interrupt(CoreErrors.MODEL_TIMEOUT.code);
    await clock.advance(FINALIZER_BUDGET_MS);

    const failedResult = await pendingFailed;
    expect(failedResult.done).toBe(false);
    const failedEvent = failedResult.value as ExecutionFailedEvent;
    expect(failedEvent.type).toBe('execution.failed');
    expect(failedEvent.error.code).toBe(CoreErrors.MODEL_TIMEOUT.code);
    expect(failedEvent.error.message).toBe('Model call timed out');

    const done = await gen.next();
    expect(done.done).toBe(true);
    // The returned Outcome carries the same wording as the event: withModelRetry reads it.
    expect(done.value).toMatchObject({ ok: false, error: { code: CoreErrors.MODEL_TIMEOUT.code, message: 'Model call timed out' } });
  });

  test('re-entrant return() waits for the underlying model generator cleanup and closes it once', async () => {
    let returnCalls = 0;
    let releaseReturn!: () => void;
    let cleanedUp = false;

    const underlying: AsyncGenerator<ModelStreamEvent, StreamResult> = {
      async next() {
        return { done: false, value: { type: 'text_delta', text: 'chunk' } };
      },
      return() {
        returnCalls += 1;
        return new Promise<IteratorResult<ModelStreamEvent, StreamResult>>((resolve) => {
          releaseReturn = () => {
            cleanedUp = true;
            resolve({ done: true, value: { message: { role: 'assistant', content: [] }, stopReason: 'end_turn' } });
          };
        });
      },
      async throw(err) {
        throw err;
      },
      [Symbol.asyncIterator]() {
        return underlying;
      },
      async [Symbol.asyncDispose]() {
        await underlying.return({ message: { role: 'assistant', content: [] }, stopReason: 'end_turn' });
      },
    };

    const gen = adaptModelStream(underlying, { executionId: 'exec-reentrant' });
    await gen.next(); // started
    await gen.next(); // partial

    const first = gen.return(abandonedOutcome);
    const second = gen.return(abandonedOutcome);
    releaseReturn();
    await Promise.all([first, second]);

    expect(cleanedUp).toBe(true);
    expect(returnCalls).toBe(1);
  });

  test('drains thousands of consecutive skipped tool_use_input_delta events iteratively without deep promise chains', async () => {
    const DELTA_COUNT = 5_000;

    async function* stream(): AsyncGenerator<ModelStreamEvent, StreamResult> {
      yield { type: 'content_block_start', contentType: 'tool_use', name: 'write', toolUseId: 'tu-1' };

      for (let i = 0; i < DELTA_COUNT; ++i) {
        yield { type: 'tool_use_input_delta', input: 'x' };
      }

      return {
        message: { role: 'assistant', content: [{ type: 'tool_use', name: 'write', toolUseId: 'tu-1', input: { body: 'ok' } }] },
        stopReason: 'tool_use',
        usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 },
      };
    }

    const gen = adaptModelStream(stream(), { executionId: 'exec-long-deltas' });
    const events: RuntimeEvent[] = [];

    while (true) {
      const next = await gen.next();

      if (next.done) {
        expect(next.value.ok).toBe(true);

        if (next.value.ok) {
          expect(next.value.value).toMatchObject({ kind: 'act', actions: [{ id: 'tu-1', name: 'write', input: { body: 'ok' } }] });
        }

        break;
      }

      events.push(next.value);
    }

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.progress', 'execution.completed']);
  });
});
