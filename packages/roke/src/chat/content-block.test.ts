import { describe, test, expect } from 'bun:test';
import type {
  ImageBlock,
  ImageSource,
  ImageMediaType,
  ToolResultBlock,
  ToolResultTextContent,
  ToolResultImageContent,
  ToolResultContent,
  ContentBlock,
  ThinkingBlock,
} from './content-block.js';
import type { TurnRequest, TurnOpening } from '../core/index.js';

describe('content-block types', () => {
  test('CTYPE-01: ImageBlock has type:image discriminant and base64 ImageSource', () => {
    const source = {
      type: 'base64',
      media_type: 'image/png',
      data: 'iVBORw0KGgo=',
    } satisfies ImageSource;

    const block = {
      type: 'image',
      source,
    } satisfies ImageBlock;

    expect(block.type).toBe('image');
    expect(block.source.type).toBe('base64');
  });

  test('CTYPE-02: ToolResultBlock.content accepts text and image items', () => {
    const textItem = {
      type: 'text',
      text: 'result output',
    } satisfies ToolResultTextContent;

    const imageItem = {
      type: 'image',
      source: { type: 'base64', media_type: 'image/jpeg', data: '/9j/4AAQ=' },
    } satisfies ToolResultImageContent;

    const content: ToolResultContent[] = [textItem, imageItem];

    const block = {
      type: 'tool_result',
      toolUseId: 'tu_123',
      status: 'success',
      content,
    } satisfies ToolResultBlock;

    expect(block.content).toHaveLength(2);
    expect(block.content[0]?.type).toBe('text');
    expect(block.content[1]?.type).toBe('image');
  });

  test('CTYPE-03: all four ImageMediaType values are valid', () => {
    const jpeg = 'image/jpeg' satisfies ImageMediaType;
    const png = 'image/png' satisfies ImageMediaType;
    const gif = 'image/gif' satisfies ImageMediaType;
    const webp = 'image/webp' satisfies ImageMediaType;

    expect([jpeg, png, gif, webp]).toEqual([
      'image/jpeg',
      'image/png',
      'image/gif',
      'image/webp',
    ]);
  });

  test('CTYPE-04: ImageBlock accepts opaque provider payload', () => {
    const block = {
      type: 'image',
      source: { type: 'base64', media_type: 'image/webp', data: 'AAAA' },
      provider: { id: 'img_1' },
    } satisfies ImageBlock;

    expect(block.provider).toEqual({ id: 'img_1' });
  });

  test('CTYPE-05: ThinkingBlock has type:thinking discriminant and text field', () => {
    const block: ThinkingBlock = {
      type: 'thinking',
      text: 'Let me reason through this step by step.',
    };

    expect(block.type).toBe('thinking');
    expect(block.text).toBe('Let me reason through this step by step.');
    expect(block.provider).toBeUndefined();
  });

  test('CTYPE-06: ThinkingBlock accepts opaque provider payload for continuity', () => {
    const block: ThinkingBlock = {
      type: 'thinking',
      text: 'Reasoning...',
      provider: { signature: 'sig_abc123', extra: 42 },
    };

    expect(block.provider?.['signature']).toBe('sig_abc123');
    expect(block.provider?.['extra']).toBe(42);
  });

  test('CTYPE-08: ThinkingBlock is a member of the ContentBlock union', () => {
    // This test verifies the discriminant works in a union switch.
    const block: ContentBlock = { type: 'thinking', text: 'reasoning' };

    switch (block.type) {
      case 'thinking':
        expect(block.text).toBe('reasoning');
        break;
      default:
        throw new Error('Should have matched thinking');
    }
  });

  test('CTYPE-09: ThinkingBlock with empty text is valid (redacted blocks)', () => {
    const block: ThinkingBlock = {
      type: 'thinking',
      text: '',
      provider: { data: 'encrypted_opaque_blob' },
    };

    expect(block.text).toBe('');
    expect(block.provider?.['data']).toBe('encrypted_opaque_blob');
  });
});

describe('turn input types', () => {
  test('an TurnRequest and a TurnOpening carry any JSON value as input, and neither a message nor content', () => {
    const plain: TurnRequest = { input: 'hi' };
    const reading: TurnRequest = { input: { sensor: 'boiler', celsius: 95, readings: [95, 96], none: null } };
    const request: TurnOpening = { kind: 'request', input: { sensor: 'boiler' } };
    // @ts-expect-error a request's input is `input`, not `message`
    const old: TurnRequest = { message: 'hi' };
    // @ts-expect-error a TurnOpening carries input, not content
    const blocks: TurnOpening = { kind: 'request', content: [] };
    // @ts-expect-error a function is not a JSON value
    const fn: TurnRequest = { input: () => 'hi' };

    expect([plain, reading, request, old, blocks, fn]).toHaveLength(6);
  });
});
