import { describe, expect, test } from 'bun:test';
import type { JsonValue } from '../core/index.js';
import type { Message } from './message.js';
import { summaryBlocks, summaryBody, summaryMetadata, summarySide } from './summary.js';

const PNG = { type: 'base64', media_type: 'image/png', data: 'AA' } as const;

// As the log holds it: the loop records a body in its JSON form.
function recorded(body: JsonValue | undefined): JsonValue {
  return JSON.parse(JSON.stringify(body)) as JsonValue;
}

function chatSummary(blocks: JsonValue[], extra: Record<string, JsonValue> = {}): JsonValue {
  return { kind: 'chat.summary', side: 'user', blocks, ...extra };
}

describe('a chat summary is the message a strategy wrote', () => {
  test('a message of words and an image round-trips: its side, its blocks with their provider bags, and its metadata', () => {
    const message: Message = {
      role: 'assistant',
      content: [{ type: 'text', text: 'earlier', provider: { id: 'b1' } }, { type: 'image', source: PNG }],
      metadata: { strategy: 'rolling' },
    };
    const body = recorded(summaryBody(message));

    expect(summarySide(body)).toBe('assistant');
    expect(summaryBlocks(body)).toEqual(message.content);
    expect(summaryMetadata(body)).toEqual({ strategy: 'rolling' });
  });

  test('a message holding a call, an answer or thinking has no summary body: a summary is words', () => {
    const messages: Message[] = [
      { role: 'assistant', content: [{ type: 'text', text: 'x' }, { type: 'tool_use', name: 't', toolUseId: 't1', input: {} }] },
      { role: 'user', content: [{ type: 'tool_result', toolUseId: 't1', status: 'success', content: [] }] },
      { role: 'assistant', content: [{ type: 'thinking', text: 'hmm' }] },
    ];

    expect(messages.map(summaryBody)).toEqual([undefined, undefined, undefined]);
  });
});

describe('any summary body reads as blocks', () => {
  test('a string is one user text block, with no metadata', () => {
    expect([summarySide('earlier'), summaryBlocks('earlier'), summaryMetadata('earlier')]).toEqual(['user', [{ type: 'text', text: 'earlier' }], undefined]);
  });

  test('an untagged value is its JSON as one user text block', () => {
    const body = { windows: 12, meanCelsius: 21.4 };

    expect([summarySide(body), summaryBlocks(body)]).toEqual(['user', [{ type: 'text', text: '{"windows":12,"meanCelsius":21.4}' }]]);
  });

  test('a block chat cannot send is sent as its JSON, so no block is lost', () => {
    const malformed = { type: 'text', text: 3 };
    const audio = { type: 'audio', source: { type: 'base64', media_type: 'audio/wav', data: 'AA' } };

    expect(summaryBlocks(chatSummary([malformed, audio, 'bare']))).toEqual([
      { type: 'text', text: JSON.stringify(malformed) },
      { type: 'text', text: JSON.stringify(audio) },
      { type: 'text', text: '"bare"' },
    ]);
  });

  test('a block carries what a provider is sent and its provider bag, and no key a strategy left on it', () => {
    const blocks: JsonValue[] = [
      { type: 'text', text: 'hi', citations: [{ n: 1 }], cache_control: { type: 'ephemeral' }, provider: { id: 'b1' } },
      { type: 'image', source: { ...PNG, width: 8 }, title: 'chart' },
    ];

    expect(summaryBlocks(chatSummary(blocks))).toEqual([{ type: 'text', text: 'hi', provider: { id: 'b1' } }, { type: 'image', source: PNG }]);
  });

  test('a side that is neither is the user\'s, and metadata that is not an object is none', () => {
    const body = chatSummary([], { side: 'system', metadata: ['x'] });

    expect([summarySide(body), summaryMetadata(body)]).toEqual(['user', undefined]);
  });
});
