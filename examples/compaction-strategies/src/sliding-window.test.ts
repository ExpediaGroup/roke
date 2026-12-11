import { describe, expect, test } from 'bun:test';
import type { CompactionContext, Message } from '@expediagroup/roke';
import { validateMessageStructure } from '@expediagroup/roke';
import { compactionContext } from './compaction.fixtures.js';
import { SlidingWindowCompaction } from './sliding-window.js';

function userText(text: string): Message {
  return { role: 'user', content: [{ type: 'text', text }] };
}

function assistantText(text: string): Message {
  return { role: 'assistant', content: [{ type: 'text', text }] };
}

function assistantToolUse(name: string, toolUseId: string): Message {
  return {
    role: 'assistant',
    content: [{ type: 'tool_use', name, toolUseId, input: {} }],
  };
}

function userToolResult(toolUseId: string, text = 'result'): Message {
  return {
    role: 'user',
    content: [{ type: 'tool_result', toolUseId, status: 'success', content: [{ type: 'text', text }] }],
  };
}

function makeContext(messages: Message[], totalTokens = 0, occupancy: CompactionContext['occupancy'] = { current: 0 }): CompactionContext {
  return compactionContext(messages, {
    tokenUsage: { inputTokens: 0, outputTokens: 0, totalTokens, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 },
    occupancy,
  });
}

function acts(compaction: SlidingWindowCompaction, ctx: CompactionContext): boolean {
  const result = compaction.compact(ctx);

  return result.messages.length !== ctx.messages.length || result.messages.some((m, i) => m !== ctx.messages[i]);
}

function buildConversation(exchangeCount: number): Message[] {
  const messages: Message[] = [];

  for (let i = 0; i < exchangeCount; i += 1) {
    messages.push(userText(`user-${i}`));
    messages.push(assistantText(`assistant-${i}`));
  }

  return messages;
}

describe('SlidingWindowCompaction', () => {
  test('keeps its tail from a user message, so the rewrite never opens on an assistant message', () => {
    const compaction = new SlidingWindowCompaction({ maxMessages: 2, keepExchanges: 3 });
    const turnEntry = [userText('q0'), assistantText('a0'), userText('q1'), assistantToolUse('lookup', 'tu-1'), userToolResult('tu-1'), assistantText('a1'), userText('q2')];

    const result = compaction.compact(makeContext(turnEntry));

    expect(validateMessageStructure(result.messages)).toEqual([]);
    expect(result.messages[0]).toEqual(userText('q1'));
    expect(result.messages).toHaveLength(turnEntry.length - 2);
  });

  test('inside one request and many tool calls, keeps the request and the last exchanges, so the window stays bounded', () => {
    const compaction = new SlidingWindowCompaction({ maxMessages: 6, keepExchanges: 2 });
    const request = userText('go');
    let messages: Message[] = [request];

    for (let i = 0; i < 15; i += 1) {
      messages = [...compaction.compact(makeContext([...messages, assistantToolUse('step', `tu-${i}`), userToolResult(`tu-${i}`)])).messages];

      expect(validateMessageStructure(messages)).toEqual([]);
    }

    expect(messages).toHaveLength(5);
    expect(messages[0]).toBe(request);
    expect(messages.at(-1)).toEqual(userToolResult('tu-14'));
  });

  describe('when it acts', () => {
    test('declines below maxMessages, returning the messages it was given', () => {
      const compaction = new SlidingWindowCompaction({ maxMessages: 10 });
      const ctx = makeContext(buildConversation(3));
      const result = compaction.compact(ctx);

      expect(result.messages).toEqual([...ctx.messages]);
      expect(acts(compaction, ctx)).toBe(false);
    });

    test('compacts when exceeding maxMessages', () => {
      const compaction = new SlidingWindowCompaction({ maxMessages: 4, keepExchanges: 2 });

      expect(acts(compaction, makeContext(buildConversation(5)))).toBe(true);
    });

    test('compacts when exceeding maxTokens (when maxTokens > 0)', () => {
      const compaction = new SlidingWindowCompaction({ maxTokens: 1000, keepExchanges: 2 });

      expect(acts(compaction, makeContext(buildConversation(5), 1500))).toBe(true);
    });

    test('ignores token threshold when maxTokens is 0', () => {
      const compaction = new SlidingWindowCompaction({ maxMessages: 200, maxTokens: 0, keepExchanges: 2 });

      expect(acts(compaction, makeContext(buildConversation(5), 999999))).toBe(false);
    });

    test('compacts once occupancy reaches the harness triggerTokens, below its own thresholds', () => {
      const compaction = new SlidingWindowCompaction({ maxMessages: 200, keepExchanges: 2 });
      const messages = buildConversation(5);

      expect(acts(compaction, makeContext(messages, 0, { current: 7000, trigger: 8000 }))).toBe(false);
      expect(acts(compaction, makeContext(messages, 0, { current: 8000, trigger: 8000 }))).toBe(true);
    });
  });

  describe('compact', () => {
    test('keeps last N exchanges, drops older ones', () => {
      const compaction = new SlidingWindowCompaction({ keepExchanges: 4, maxMessages: 4 });
      const messages = buildConversation(5);
      const ctx = makeContext(messages);
      const result = compaction.compact(ctx);

      expect(result.messages).toHaveLength(4);
      expect(result.messages[0]).toEqual(userText('user-3'));
      expect(result.messages[1]).toEqual(assistantText('assistant-3'));
      expect(result.messages[2]).toEqual(userText('user-4'));
      expect(result.messages[3]).toEqual(assistantText('assistant-4'));
    });

    test('preserves tool_use/tool_result pairs (atomic exchanges)', () => {
      const compaction = new SlidingWindowCompaction({ keepExchanges: 2, maxMessages: 4 });
      const messages: Message[] = [
        userText('old question'),
        assistantText('old answer'),
        userText('search something'),
        assistantToolUse('search', 'tu-1'),
        userToolResult('tu-1'),
        assistantText('found it'),
      ];
      const ctx = makeContext(messages);
      const result = compaction.compact(ctx);

      const hasToolUse = result.messages.some((m) =>
        m.content.some((b) => b.type === 'tool_use')
      );
      const hasToolResult = result.messages.some((m) =>
        m.content.some((b) => b.type === 'tool_result')
      );

      if (hasToolUse) {
        expect(hasToolResult).toBe(true);
      }

      if (hasToolResult) {
        expect(hasToolUse).toBe(true);
      }
    });

    test('defaults: maxMessages=100, maxTokens=0, keepExchanges=10', () => {
      const compaction = new SlidingWindowCompaction();
      const messages = buildConversation(50);
      const ctx = makeContext(messages);

      expect(acts(compaction, ctx)).toBe(false);

      const bigMessages = buildConversation(55);
      const bigCtx = makeContext(bigMessages);

      expect(acts(compaction, bigCtx)).toBe(true);

      const result = compaction.compact(bigCtx);

      expect(result.messages).toHaveLength(10);
    });

    test('post-compaction messages start with user role', () => {
      const compaction = new SlidingWindowCompaction({ keepExchanges: 2, maxMessages: 4 });
      const messages = buildConversation(5);
      const ctx = makeContext(messages);
      const result = compaction.compact(ctx);

      expect(result.messages[0]!.role).toBe('user');
    });

    test('always keeps at least 1 exchange even with aggressive settings', () => {
      const compaction = new SlidingWindowCompaction({ keepExchanges: 0, maxMessages: 1 });
      const messages = buildConversation(5);
      const ctx = makeContext(messages);
      const result = compaction.compact(ctx);

      expect(result.messages.length).toBeGreaterThanOrEqual(1);
    });
  });
});
