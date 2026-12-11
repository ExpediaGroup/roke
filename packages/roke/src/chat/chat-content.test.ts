import { describe, expect, test } from 'bun:test';
import type { JsonValue } from '../core/index.js';
import { chatContent, chatInput, inputBlocks } from './chat-content.js';

const PNG = { type: 'base64', media_type: 'image/png', data: 'iVBORw0KGgo=' } as const;

describe('chatContent', () => {
  test('tags its blocks as chat\'s', () => {
    const blocks = [{ type: 'text', text: 'look' }, { type: 'image', source: PNG }] as const;

    expect(chatContent(blocks)).toEqual({ kind: 'chat.content', blocks: [...blocks] });
  });
});

describe('inputBlocks', () => {
  test('a string is one text block', () => {
    expect(inputBlocks('what is in this photo?')).toEqual([{ type: 'text', text: 'what is in this photo?' }]);
  });

  test('a tagged value is its blocks, each with only what a provider is sent, and any other block its JSON text', () => {
    const odd = { type: 'video', source: PNG };
    const audio = { type: 'audio', source: { type: 'base64', media_type: 'audio/wav', data: 'AA' } };
    const tagged: JsonValue = { kind: 'chat.content', blocks: [{ type: 'text', text: 'look', provider: { id: 'p' } }, { type: 'image', source: { ...PNG, width: 8 }, note: 'x' }, odd, audio, 'plain'] };

    expect(inputBlocks(tagged)).toEqual([
      { type: 'text', text: 'look' },
      { type: 'image', source: PNG },
      { type: 'text', text: JSON.stringify(odd) },
      { type: 'text', text: JSON.stringify(audio) },
      { type: 'text', text: '"plain"' },
    ]);
  });

  test('any other value is its compact JSON as one text block, with no other words', () => {
    const cases: Array<[JsonValue, string]> = [[{ a: 1 }, '{"a":1}'], [null, 'null'], [5, '5'], [['a'], '["a"]'], [true, 'true'], [{ kind: 'chat.content', blocks: 'x' }, '{"kind":"chat.content","blocks":"x"}']];

    for (const [input, text] of cases) {
      expect(inputBlocks(input)).toEqual([{ type: 'text', text }]);
    }
  });
});

describe('chatInput', () => {
  test('takes any value, and a tagged value of text and image blocks', () => {
    const accepted: JsonValue[] = ['hi', { sensor: 'boiler' }, null, 5, [], chatContent([{ type: 'text', text: 'look' }, { type: 'image', source: PNG }])];

    expect(accepted.map((input) => chatInput.safeParse(input).success)).toEqual(accepted.map(() => true));
  });

  test('refuses a tagged value holding audio, an image of an unknown media type, or a block with an unknown key', () => {
    const refused: JsonValue[] = [
      { kind: 'chat.content', blocks: [{ type: 'audio', source: { type: 'base64', media_type: 'audio/wav', data: 'AA' } }] },
      { kind: 'chat.content', blocks: [{ type: 'image', source: { ...PNG, media_type: 'image/avif' } }] },
      { kind: 'chat.content', blocks: [{ type: 'text', text: 'hi', citations: [] }] },
      { kind: 'chat.content', blocks: [{ type: 'text', text: 'hi', provider: { cache: true } }] },
      { kind: 'chat.content', blocks: [{ type: 'text', text: 'hi' }], extra: 1 },
    ];

    expect(refused.map((input) => chatInput.safeParse(input).success)).toEqual(refused.map(() => false));
  });
});
