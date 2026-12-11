/**
 * Exhaustiveness tests for tool-result content serialization for the Responses serializer.
 *
 * The type-level never checks below fail to compile if any serializer's
 * ToolResultContent switch is non-exhaustive. Runtime tests verify that each
 * variant is rendered (not dropped) and that unsupported types produce an
 * observable placeholder rather than silent omission.
 */
import { describe, test, expect } from 'bun:test';
import type { ToolResultContent } from '@expediagroup/roke';
import { convertMessages } from './responses/serialize.js';
import type { EasyInputMessage, InputContentPart } from './responses/serialize.js';
import type { Message } from '@expediagroup/roke';

// --- Type-level exhaustiveness guards ---
// These functions mirror the type switches in the serializer. If a new variant
// is added to ToolResultContent without updating the serializers, these checks
// fail to compile (the `default` branch cannot narrow `c` to `never`).

function _checkResponsesToolResultExhaustive(c: ToolResultContent): unknown {
  switch (c.type) {
    case 'text': return c.text;
    case 'image': return c.source;
    case 'audio': return c.source;
    default: {
      const _exhaustive: never = c;
      return _exhaustive;
    }
  }
}

// --- Helper ---

function makeUserMessage(content: ToolResultContent[]): Message {
  return {
    role: 'user',
    content: [
      {
        type: 'tool_result',
        toolUseId: 'toolu_test',
        status: 'success',
        content,
      },
    ],
  };
}

// --- responses ---

describe('responses tool-result serialization', () => {
  test('text-only is byte-for-byte unchanged', () => {
    const { items, warnings } = convertMessages([makeUserMessage([{ type: 'text', text: 'hello world' }])]);
    const output = items.find((i) => 'call_id' in i) as Record<string, unknown> | undefined;
    expect(output).toBeDefined();
    expect(output!.output).toBe('hello world');
    expect(warnings).toEqual([]);
  });

  test('image is lifted as preceding user message input_image (not dropped)', () => {
    const { items, warnings } = convertMessages([
      makeUserMessage([
        { type: 'text', text: 'caption' },
        { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'abc' } },
      ]),
    ]);
    expect(items.length).toBeGreaterThanOrEqual(2);

    const userMsg = items.find((i): i is EasyInputMessage => 'role' in i && Array.isArray(i.content));
    expect(userMsg).toBeDefined();
    const parts = userMsg!.content as InputContentPart[];
    const imagePart = parts.find((p): p is Extract<InputContentPart, { type: 'input_image' }> => p.type === 'input_image');
    expect(imagePart).toBeDefined();
    expect(imagePart!.image_url).toContain('data:image/png;base64,abc');

    expect(warnings).toEqual([]);
  });

  test('audio produces observable placeholder + UNSUPPORTED_AUDIO_TYPE warning (not dropped)', () => {
    const { items, warnings } = convertMessages([
      makeUserMessage([
        { type: 'audio', source: { type: 'base64', media_type: 'audio/ogg', data: 'audiodata' } },
      ]),
    ]);
    const output = items.find((i) => 'call_id' in i) as Record<string, unknown> | undefined;
    expect(output).toBeDefined();
    expect(typeof output!.output).toBe('string');
    expect((output!.output as string).length).toBeGreaterThan(0);

    expect(warnings).toHaveLength(1);
    expect(warnings[0]!.code).toBe('UNSUPPORTED_AUDIO_TYPE');
  });
});
