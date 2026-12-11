import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import { chatModel, createExecutable, memoryStore, messagesOf, openHarness, systemPrompt } from '@expediagroup/roke';
import type { ChatProvider, Message } from '@expediagroup/roke';
import { chatProcess } from 'shared/process';
import { argumentTruncation, truncateToolPayloads, TRUNCATION_MARKER } from './argument-truncation.js';
import { COMPACTION_SUMMARY_METADATA_KEY } from './summary.js';

const BIG = 'x'.repeat(500);

function assistantToolUse(id: string, input: Record<string, unknown>): Message {
  return { role: 'assistant', content: [{ type: 'tool_use', name: 'fetch', toolUseId: id, input }] };
}

function userToolResult(id: string, text: string): Message {
  return { role: 'user', content: [{ type: 'tool_result', toolUseId: id, status: 'success', content: [{ type: 'text', text }] }] };
}

function buildConversation(): Message[] {
  return [
    { role: 'user', content: [{ type: 'text', text: 'start' }] },
    assistantToolUse('a', { query: BIG }),
    userToolResult('a', BIG),
    assistantToolUse('b', { query: BIG }),
    userToolResult('b', BIG),
    assistantToolUse('c', { query: 'recent' }),
    userToolResult('c', 'recent result'),
  ];
}

function toolUseInput(msg: Message): Record<string, unknown> {
  const block = msg.content.find((b) => b.type === 'tool_use');
  return (block as { input: Record<string, unknown> }).input;
}

function resultText(msg: Message): string {
  const block = msg.content.find((b) => b.type === 'tool_result') as { content: Array<{ type: string; text?: string }> };
  return block.content.map((c) => c.text ?? '').join('');
}

describe('truncateToolPayloads (T7 transform)', () => {
  test('clips oversized historical payloads and leaves the last N exchanges intact', () => {
    const messages = buildConversation();
    const out = truncateToolPayloads(messages, { keepExchanges: 1, maxLength: 50 });

    // Older tool_use input clipped.
    expect(toolUseInput(out[1]!)._truncated).toBe(true);
    // Older tool_result text clipped with the marker.
    expect(resultText(out[2]!)).toContain(TRUNCATION_MARKER);

    // Recent exchange (last 1) untouched — identity preserved.
    expect(out[5]).toBe(messages[5]);
    expect(out[6]).toBe(messages[6]);
    expect(resultText(out[6]!)).toBe('recent result');
  });

  test('returns a rewritten message for a truncated one, and an untouched one by identity', () => {
    const messages = buildConversation();
    const out = truncateToolPayloads(messages, { keepExchanges: 1, maxLength: 50 });

    expect(out[1]).not.toBe(messages[1]);
    expect(out[2]).not.toBe(messages[2]);
    expect(out[0]).toBe(messages[0]);
  });

  test('preserves tool-call/tool-result pairing and message count', () => {
    const messages = buildConversation();
    const out = truncateToolPayloads(messages, { keepExchanges: 1, maxLength: 50 });
    expect(out.length).toBe(messages.length);
    // pairing: tool_use at 1 answered by tool_result at 2
    expect(out[1]!.content[0]!.type).toBe('tool_use');
    expect(out[2]!.content[0]!.type).toBe('tool_result');
  });

  test('is idempotent — re-running changes nothing and never stacks markers', () => {
    const messages = buildConversation();
    const once = truncateToolPayloads(messages, { keepExchanges: 1, maxLength: 50 });
    const twice = truncateToolPayloads(once, { keepExchanges: 1, maxLength: 50 });

    expect(resultText(twice[2]!)).toBe(resultText(once[2]!));
    // Exactly one marker, no stacking.
    const markerCount = resultText(twice[2]!).split(TRUNCATION_MARKER).length - 1;
    expect(markerCount).toBe(1);
    // Already-truncated tool_use input is left byte-identical.
    expect(toolUseInput(twice[1]!)).toEqual(toolUseInput(once[1]!));
  });

  test('skips messages carrying the summary discriminant', () => {
    const summary: Message = {
      role: 'user',
      content: [{ type: 'text', text: BIG }],
      metadata: { [COMPACTION_SUMMARY_METADATA_KEY]: true },
    };
    const messages: Message[] = [
      summary,
      assistantToolUse('a', { query: BIG }),
      userToolResult('a', BIG),
      { role: 'assistant', content: [{ type: 'text', text: 'ok' }] },
    ];
    const out = truncateToolPayloads(messages, { keepExchanges: 1, maxLength: 50 });
    // Summary message returned by identity, unmodified.
    expect(out[0]).toBe(summary);
  });
});

describe('argumentTruncation projection', () => {
  function recordingProvider(sent: Message[][]): ChatProvider {
    return chatProcess(async function* (params) {
      sent.push([...params.messages]);
      const usage = { inputTokens: 1, outputTokens: 1, totalTokens: 2, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };
      yield { type: 'message_start', role: 'assistant' };

      if (sent.length <= 2) {
        const toolUseId = `tu-${sent.length}`;
        yield { type: 'content_block_start', contentType: 'tool_use', name: 'fetch', toolUseId };
        yield { type: 'content_block_stop' };
        yield { type: 'message_stop', stopReason: 'tool_use' };

        return { message: { role: 'assistant', content: [{ type: 'tool_use', name: 'fetch', toolUseId, input: { query: BIG } }] }, stopReason: 'tool_use', usage };
      }

      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'done' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] }, stopReason: 'end_turn', usage };
    }, 'recording');
  }

  test('the provider sees clipped older results while the log keeps the full text', async () => {
    const sent: Message[][] = [];
    const fetch = createExecutable({ name: 'fetch', kind: 'action', description: 'Fetch.', schema: z.object({ query: z.string() }), execute: () => BIG });
    const harness = await openHarness({
      store: memoryStore(),
      model: chatModel({
        provider: recordingProvider(sent),
        system: systemPrompt('test'),
        project: argumentTruncation({ keepExchanges: 1, maxLength: 50 }),
      }),
      executables: [fetch],
    });
    const { session: { sessionId } } = await harness.log.create('agent', 'ada');

    for await (const event of harness.turn({ input: 'go', sessionId, ownerId: 'ada' }).events) {
      void event;
    }

    expect(sent).toHaveLength(3);
    const results = sent[2]!.filter((m) => m.content.some((b) => b.type === 'tool_result'));
    expect(results).toHaveLength(2);
    expect(resultText(results[0]!)).toContain(TRUNCATION_MARKER);
    expect(resultText(results[1]!)).toBe(BIG);

    const logged = messagesOf((await harness.log.inspect(sessionId))!.entries);
    const loggedResults = logged.filter((m) => m.content.some((b) => b.type === 'tool_result')).map(resultText);
    expect(loggedResults).toEqual([BIG, BIG]);
    expect(JSON.stringify(logged)).not.toContain(TRUNCATION_MARKER);
    await harness.close();
  });
});
