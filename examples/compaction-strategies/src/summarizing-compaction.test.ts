import { describe, test, expect } from 'bun:test';
import type { Message, ModelStreamEvent, RuntimeEvent, StreamResult, ChatProvider } from '@expediagroup/roke';
import { validateMessageStructure } from '@expediagroup/roke';
import { SummarizingCompaction } from './summarizing-compaction.js';
import { compactionContext } from './compaction.fixtures.js';
import { isCompactionSummary } from './summary.js';
import { chatProcess } from 'shared/process';

type SpyModel = ChatProvider & { calls: number };

function createSummarizerModel(
  text = 'Objective: ship the feature. Key decisions: use sliding window. Open work: write tests.',
  opts: { failOnAbort?: boolean } = {},
): SpyModel {
  const model: SpyModel = Object.assign(chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
    model.calls += 1;
    if (opts.failOnAbort && params.ctx.signal?.aborted) {
      throw new Error('aborted before generation');
    }
    yield { type: 'text_delta', text };
    yield { type: 'message_stop', stopReason: 'end_turn' };
    return {
      message: { role: 'assistant', content: [{ type: 'text', text }] },
      stopReason: 'end_turn',
      usage: { inputTokens: 50, outputTokens: 15, totalTokens: 65, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 },
    };
  }, 'summarizer'), { calls: 0 });
  return model;
}

function createThrowingModel(): ChatProvider {
  return function () {
    throw new Error('circuit open');
  };
}

function userText(text: string): Message {
  return { role: 'user', content: [{ type: 'text', text }] };
}

function assistantText(text: string): Message {
  return { role: 'assistant', content: [{ type: 'text', text }] };
}

function longConversation(): Message[] {
  return [
    userText('objective: build X'),
    assistantText('working on it'),
    userText('do step 1'),
    assistantText('step 1 done'),
    userText('do step 2'),
    assistantText('step 2 done'),
    userText('do step 3'),
    assistantText('step 3 done'),
  ];
}

const zeroUsage = { inputTokens: 0, outputTokens: 0, totalTokens: 0, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };

function usageWithTokens(totalTokens: number) {
  return { ...zeroUsage, totalTokens };
}

function buildConversation(exchangeCount: number): Message[] {
  const messages: Message[] = [];

  for (let i = 0; i < exchangeCount; i += 1) {
    messages.push(userText(`user-${i}`));
    messages.push(assistantText(`assistant-${i}`));
  }

  return messages;
}

function collector() {
  const events: RuntimeEvent[] = [];
  return { events, emit: (e: RuntimeEvent) => events.push(e) };
}

async function acts(strategy: SummarizingCompaction, messages: Message[], tokenUsage = zeroUsage): Promise<boolean> {
  const result = await strategy.compact(compactionContext(messages, { tokenUsage }), { emit: () => {} });

  return result.messages.length !== messages.length || result.messages.some((m, i) => m !== messages[i]);
}

describe('SummarizingCompaction — when it acts', () => {
  test('acts once there are more exchanges than keepExchanges', async () => {
    const strategy = new SummarizingCompaction({ model: createSummarizerModel(), keepExchanges: 2 });

    expect(await acts(strategy, buildConversation(5))).toBe(true);
  });

  test('declines when every exchange is kept, however many tokens the call used', async () => {
    const strategy = new SummarizingCompaction({ model: createSummarizerModel(), keepExchanges: 100 });

    expect(await acts(strategy, buildConversation(5), usageWithTokens(1001))).toBe(false);
  });

  test('is a no-op, not a model call, when nothing is older than the kept exchanges', async () => {
    const model = createSummarizerModel();

    await new SummarizingCompaction({ model, keepExchanges: 100 }).compact(compactionContext(buildConversation(5)), { emit: () => {} });

    expect(model.calls).toBe(0);
  });
});

/** A turn entry: the previous turn called a tool before answering, and the new message is last. */
function turnEntryAfterToolCall(): Message[] {
  return [
    userText('objective: build X'),
    assistantText('working on it'),
    userText('look it up'),
    { role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId: 'tu-1', input: {} }] },
    { role: 'user', content: [{ type: 'tool_result', toolUseId: 'tu-1', status: 'success', content: [{ type: 'text', text: 'found' }] }] },
    assistantText('it says found'),
    userText('next question'),
  ];
}

describe('SummarizingCompaction — the kept tail', () => {
  test('starts at a user message, so the rewrite never puts two assistant messages side by side', async () => {
    const strategy = new SummarizingCompaction({ model: createSummarizerModel(), keepExchanges: 2 });

    const result = await strategy.compact(compactionContext(turnEntryAfterToolCall()), { emit: () => {} });

    expect(validateMessageStructure(result.messages)).toEqual([]);
    expect(result.messages.map((m) => m.role)).toEqual(['user', 'assistant', 'user', 'assistant', 'user']);
    expect(result.messages[2]).toEqual(userText('look it up'));
  });

  test('starts at a user message on the sliding-window fallback too', async () => {
    const strategy = new SummarizingCompaction({ model: createThrowingModel(), keepExchanges: 2 });

    const result = await strategy.compact(compactionContext(turnEntryAfterToolCall()), { emit: () => {} });

    expect(validateMessageStructure(result.messages)).toEqual([]);
    expect(result.messages[0]).toEqual(userText('look it up'));
  });
});

function toolCall(i: number): Message[] {
  return [
    { role: 'assistant', content: [{ type: 'tool_use', name: 'step', toolUseId: `tu-${i}`, input: {} }] },
    { role: 'user', content: [{ type: 'tool_result', toolUseId: `tu-${i}`, status: 'success', content: [{ type: 'text', text: `step ${i}` }] }] },
  ];
}

describe('SummarizingCompaction — inside one request and many tool calls', () => {
  test.each([
    ['a synopsis', createSummarizerModel(), 7],
    ['the sliding-window fallback', createThrowingModel(), 5],
  ])('keeps the request and the last exchanges under %s, so the window stays bounded', async (_, model, length) => {
    const strategy = new SummarizingCompaction({ model, keepExchanges: 2 });
    const request = userText('go');
    let messages: Message[] = [request];

    for (let i = 0; i < 15; i += 1) {
      messages = [...(await strategy.compact(compactionContext([...messages, ...toolCall(i)]), { emit: () => {} })).messages];

      expect(validateMessageStructure(messages)).toEqual([]);
    }

    expect(messages).toHaveLength(length);
    expect(messages).toContain(request);
    expect(messages.slice(-4)).toEqual([...toolCall(13), ...toolCall(14)]);
  });
});

describe('SummarizingCompaction — successive compactions', () => {
  test('fold the earlier synopsis into the new one, leaving one summary pair', async () => {
    const prompts: string[] = [];
    const model: ChatProvider = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
      const prompt = params.messages[0]!.content.map((b) => (b.type === 'text' ? b.text : '')).join('');
      prompts.push(prompt);
      const text = `synopsis ${prompts.length}`;
      yield { type: 'text_delta', text };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text }] }, stopReason: 'end_turn', usage: zeroUsage };
    }, 'summarizer');
    const strategy = new SummarizingCompaction({ model, keepExchanges: 2 });
    const first = await strategy.compact(compactionContext(buildConversation(4)), { emit: () => {} });

    const second = await strategy.compact(compactionContext([...first.messages, ...buildConversation(3)]), { emit: () => {} });

    expect(second.messages.filter(isCompactionSummary)).toHaveLength(2);
    expect(prompts[1]).toContain('synopsis 1');
    expect(validateMessageStructure(second.messages)).toEqual([]);
  });
});

describe('SummarizingCompaction (T10)', () => {
  test('replaces older exchanges with a synopsis naming objective, decisions, open work', async () => {
    const model = createSummarizerModel();
    const strategy = new SummarizingCompaction({ model, keepExchanges: 2 });
    const { emit } = collector();

    const result = await strategy.compact(compactionContext(longConversation()), { emit });

    const summaryUser = result.messages.find((m) => m.role === 'user' && m.content.some((b) => b.type === 'text' && (b as { text: string }).text.includes('Objective')));
    expect(summaryUser).toBeDefined();
    expect(result.messages.length).toBeLessThan(longConversation().length);
  });

  test('summary pair carries the metadata discriminant', async () => {
    const model = createSummarizerModel();
    const strategy = new SummarizingCompaction({ model, keepExchanges: 2 });
    const { emit } = collector();

    const result = await strategy.compact(compactionContext(longConversation()), { emit });
    const summaries = result.messages.filter(isCompactionSummary);
    expect(summaries.length).toBe(2); // user synopsis + assistant ack
  });

  test('a resume of already-summarized history does not re-summarize it', async () => {
    const model = createSummarizerModel();
    const strategy = new SummarizingCompaction({ model, keepExchanges: 2 });
    const { emit } = collector();

    const first = await strategy.compact(compactionContext(longConversation()), { emit });
    expect(model.calls).toBe(1);

    // Second pass over the already-compacted history: recent exchanges only, nothing new to summarize.
    const second = await strategy.compact(compactionContext(first.messages), { emit });
    expect(model.calls).toBe(1); // no second model call
    expect(second.messages.filter(isCompactionSummary).length).toBe(2);
  });

  test('the summarization model call emits execution events and its usage is counted', async () => {
    const model = createSummarizerModel();
    const strategy = new SummarizingCompaction({ model, keepExchanges: 2 });
    const { events, emit } = collector();

    await strategy.compact(compactionContext(longConversation()), { emit });

    const started = events.find((e) => e.type === 'execution.started' && e.producer.kind === 'model');
    const completed = events.find((e) => e.type === 'execution.completed' && e.producer.kind === 'model');
    expect(started).toBeDefined();
    expect(completed).toBeDefined();
    expect((completed as { metadata?: { usage?: { totalTokens: number } } }).metadata?.usage?.totalTokens).toBe(65);
  });

  test('C6: propagates an abort during summarization as an interruption, not a degraded summary', async () => {
    const model = createSummarizerModel('unused', { failOnAbort: true });
    let warned = false;
    const strategy = new SummarizingCompaction({ model, keepExchanges: 2, onWarning: () => { warned = true; } });
    const { events, emit } = collector();
    const controller = new AbortController();
    controller.abort();

    // An abort is the caller's own deadline firing, not a recoverable summarization
    // failure — it must reach the same rethrow branch a pre-aborted signal already
    // takes below, not the "produced no text, degrade to sliding-window" path.
    await expect(
      strategy.compact(compactionContext(longConversation()), { emit, signal: controller.signal }),
    ).rejects.toMatchObject({ code: 'CANCELLED', kind: 'interrupted' });

    expect(warned).toBe(false);
    expect(events.some((e) => e.type === 'control.warning')).toBe(false);
    expect(events.some((e) => e.type === 'execution.failed')).toBe(true);
  });

  test('closes the summarizer stream when the event sink throws mid-stream', async () => {
    let modelClosed = false;
    const endlessModel: ChatProvider = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      try {
        while (true) {
          yield { type: 'text_delta', text: 'still going' };
        }
      }
      finally {
        modelClosed = true;
      }
    }, 'summarizer');
    const strategy = new SummarizingCompaction({ model: endlessModel, keepExchanges: 2 });
    let emitted = 0;
    const emit = () => {
      emitted += 1;

      if (emitted === 3) {
        throw new TypeError('sink bug');
      }
    };

    await expect(
      strategy.compact(compactionContext(longConversation()), { emit }),
    ).rejects.toThrow(TypeError);
    await new Promise((resolve) => setTimeout(resolve, 20));

    expect(modelClosed).toBe(true);
  });

  test('degrades to sliding-window drop when the summarizer model throws', async () => {
    const throwingModel = createThrowingModel();
    const warnings: string[] = [];
    const strategy = new SummarizingCompaction({
      model: throwingModel,
      keepExchanges: 2,
      onWarning: (message) => warnings.push(message),
    });
    const { events, emit } = collector();

    const result = await strategy.compact(compactionContext(longConversation()), { emit });

    expect(result.messages.filter(isCompactionSummary).length).toBe(0);
    expect(warnings.length).toBe(1);
    expect(warnings[0]).toMatch(/summarization failed/);

    // Degradation is observable on the event stream, not only via onWarning.
    const warning = events.find((e) => e.type === 'control.warning');
    expect(warning).toBeDefined();
    expect((warning as { guardName?: string }).guardName).toBe('summarizingCompaction');
    expect((warning as { message?: string }).message).toMatch(/summarization failed/);

    // Same fallback the empty-synopsis path returns for identical input.
    const emptyModel = createSummarizerModel('');
    const emptyStrategy = new SummarizingCompaction({ model: emptyModel, keepExchanges: 2 });
    const emptyResult = await emptyStrategy.compact(compactionContext(longConversation()), { emit: () => {} });
    expect(result.messages).toHaveLength(emptyResult.messages.length);
  });

  test('re-throws rather than degrading when the signal is already aborted', async () => {
    const throwingModel = createThrowingModel();
    let warned = false;
    const strategy = new SummarizingCompaction({ model: throwingModel, keepExchanges: 2, onWarning: () => { warned = true; } });
    const { emit } = collector();
    const controller = new AbortController();
    controller.abort();

    await expect(
      strategy.compact(compactionContext(longConversation()), { emit, signal: controller.signal }),
    ).rejects.toThrow('circuit open');
    expect(warned).toBe(false);
  });

  test('re-throws bug-class errors rather than degrading (they signal a defect, not a recoverable condition)', async () => {
    const buggyModel: ChatProvider = function () {
      throw new TypeError("Cannot read properties of undefined (reading 'content')");
    };
    const warnings: string[] = [];
    const strategy = new SummarizingCompaction({ model: buggyModel, keepExchanges: 2, onWarning: (m) => warnings.push(m) });
    const { events, emit } = collector();

    await expect(
      strategy.compact(compactionContext(longConversation()), { emit }),
    ).rejects.toThrow(TypeError);
    // No silent degradation: neither the callback nor the event stream fired.
    expect(warnings.length).toBe(0);
    expect(events.some((e) => e.type === 'control.warning')).toBe(false);
  });

  test('passes the synopsis pair through frame before it enters the spine', async () => {
    const model = createSummarizerModel();
    let framedCount = 0;
    function frame(messages: readonly Message[]): Message[] {
      framedCount += messages.length;
      return messages.map((m) => ({ ...m }));
    }
    const strategy = new SummarizingCompaction({ model, keepExchanges: 2, frame });
    const { emit } = collector();

    const result = await strategy.compact(compactionContext(longConversation()), { emit });
    expect(framedCount).toBe(2);
    // Discriminant survives framing.
    expect(result.messages.filter(isCompactionSummary).length).toBe(2);
  });

  test('reuses the T7 truncation transform on oversized input before summarizing (decision 12)', async () => {
    let received = '';
    const model: SpyModel = Object.assign(chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
      model.calls += 1;
      received = params.messages.map((m) => m.content.map((b) => (b.type === 'text' ? b.text : '')).join('')).join('');
      yield { type: 'text_delta', text: 'synopsis' };
      yield { type: 'message_stop', stopReason: 'end_turn' };
      return { message: { role: 'assistant', content: [{ type: 'text', text: 'synopsis' }] }, stopReason: 'end_turn' };
    }, 'summarizer'), { calls: 0 });

    const big = 'z'.repeat(2000);
    const messages: Message[] = [
      { role: 'assistant', content: [{ type: 'tool_use', name: 'fetch', toolUseId: 't1', input: { q: big } }] },
      { role: 'user', content: [{ type: 'tool_result', toolUseId: 't1', status: 'success', content: [{ type: 'text', text: big }] }] },
      userText('recent question'),
      assistantText('recent answer'),
    ];

    const strategy = new SummarizingCompaction({ model, keepExchanges: 1, truncate: { maxLength: 40 } });
    const { emit } = collector();
    await strategy.compact(compactionContext(messages), { emit });

    // The oversized payload was clipped before it reached the summarization model.
    expect(received).not.toContain(big);
    expect(received).toContain('truncated');
  });

  test('correlates the summarization sub-call to its parent via parentExecutionId', async () => {
    const model = createSummarizerModel();
    const strategy = new SummarizingCompaction({ model, keepExchanges: 2 });
    const { events, emit } = collector();

    await strategy.compact(compactionContext(longConversation()), { emit, parentExecutionId: 'turn-exec-42' });

    const started = events.find((e) => e.type === 'execution.started' && e.producer.kind === 'model');
    expect(started).toBeDefined();
    expect((started as { producer: { parentExecutionId?: string } }).producer.parentExecutionId).toBe('turn-exec-42');
  });

  test('preserves recent exchanges verbatim', async () => {
    const model = createSummarizerModel();
    const strategy = new SummarizingCompaction({ model, keepExchanges: 2 });
    const messages = longConversation();
    const { emit } = collector();

    const result = await strategy.compact(compactionContext(messages), { emit });
    // Last two messages preserved by identity.
    expect(result.messages[result.messages.length - 1]).toBe(messages[messages.length - 1]);
    expect(result.messages[result.messages.length - 2]).toBe(messages[messages.length - 2]);
  });
});
