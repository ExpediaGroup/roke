import { describe, test, expect } from 'bun:test';
import { convertMessages } from './serialize.js';
import type { Message } from '@expediagroup/roke';

describe('convertMessages', () => {
  describe('flushPendingParts branching', () => {
    test('all text parts produce single string content', () => {
      const messages: Message[] = [
        {
          role: 'user',
          content: [
            { type: 'text', text: 'Hello' },
            { type: 'text', text: 'World' },
          ],
        },
      ];

      const { items, warnings } = convertMessages(messages);

      expect(items).toEqual([
        { role: 'user', content: 'Hello\nWorld' },
      ]);
      expect(warnings).toEqual([]);
    });

    test('mixed text and image parts produce array content', () => {
      const messages: Message[] = [
        {
          role: 'user',
          content: [
            { type: 'text', text: 'Look at this' },
            {
              type: 'image',
              source: { type: 'base64', media_type: 'image/jpeg', data: 'imgdata' },
            },
          ],
        },
      ];

      const { items } = convertMessages(messages);

      expect(items).toEqual([
        {
          role: 'user',
          content: [
            { type: 'input_text', text: 'Look at this' },
            { type: 'input_image', image_url: 'data:image/jpeg;base64,imgdata' },
          ],
        },
      ]);
    });

    test('single text part produces string content', () => {
      const messages: Message[] = [
        {
          role: 'user',
          content: [{ type: 'text', text: 'Simple message' }],
        },
      ];

      const { items } = convertMessages(messages);

      expect(items).toEqual([
        { role: 'user', content: 'Simple message' },
      ]);
    });
  });

  describe('convertAssistantMessage with interleaved tool_use and text', () => {
    test('tool_use, text, tool_use produces function_call, assistant, function_call', () => {
      const messages: Message[] = [
        {
          role: 'assistant',
          content: [
            {
              type: 'tool_use',
              name: 'search',
              toolUseId: 'call_1',
              input: { q: 'first' },
            },
            { type: 'text', text: 'Found something, checking more.' },
            {
              type: 'tool_use',
              name: 'lookup',
              toolUseId: 'call_2',
              input: { id: '99' },
            },
          ],
        },
      ];

      const { items } = convertMessages(messages);

      expect(items).toEqual([
        {
          type: 'function_call',
          call_id: 'call_1',
          name: 'search',
          arguments: '{"q":"first"}',
        },
        {
          role: 'assistant',
          content: 'Found something, checking more.',
        },
        {
          type: 'function_call',
          call_id: 'call_2',
          name: 'lookup',
          arguments: '{"id":"99"}',
        },
      ]);
    });

    test('thinking block without provider.id is dropped with a warning', () => {
      // e.g. thinking blocks from a signature-based provider carry provider.signature, not
      // provider.id — Responses API reasoning continuity requires the id.
      const messages: Message[] = [
        {
          role: 'assistant',
          content: [
            { type: 'thinking', text: 'reasoning...', provider: { signature: 'sig123' } },
            { type: 'text', text: 'Answer.' },
          ],
        },
      ];

      const { items, warnings } = convertMessages(messages);

      expect(items).toEqual([{ role: 'assistant', content: 'Answer.' }]);
      expect(warnings).toHaveLength(1);
      expect(warnings[0]!.code).toBe('THINKING_BLOCK_DROPPED');
    });

    test('thinking block with no provider at all is dropped with a warning', () => {
      const messages: Message[] = [
        {
          role: 'assistant',
          content: [{ type: 'thinking', text: 'reasoning...' }],
        },
      ];

      const { items, warnings } = convertMessages(messages);

      expect(items).toEqual([]);
      expect(warnings).toHaveLength(1);
      expect(warnings[0]!.code).toBe('THINKING_BLOCK_DROPPED');
    });

    test('thinking block with provider.id is threaded back, no warning', () => {
      const messages: Message[] = [
        {
          role: 'assistant',
          content: [{ type: 'thinking', text: 'reasoning...', provider: { id: 'rs_1' } }],
        },
      ];

      const { items, warnings } = convertMessages(messages);

      expect(items).toEqual([{ type: 'reasoning', id: 'rs_1' }]);
      expect(warnings).toEqual([]);
    });

    test('text followed by tool_use flushes text before function_call', () => {
      const messages: Message[] = [
        {
          role: 'assistant',
          content: [
            { type: 'text', text: 'Let me search.' },
            {
              type: 'tool_use',
              name: 'search',
              toolUseId: 'call_x',
              input: { query: 'test' },
            },
          ],
        },
      ];

      const { items } = convertMessages(messages);

      expect(items).toEqual([
        { role: 'assistant', content: 'Let me search.' },
        {
          type: 'function_call',
          call_id: 'call_x',
          name: 'search',
          arguments: '{"query":"test"}',
        },
      ]);
    });
  });

  describe('user message with multiple tool_results interspersed with text', () => {
    test('flushes pending text before each tool_result', () => {
      const messages: Message[] = [
        {
          role: 'user',
          content: [
            { type: 'text', text: 'Context before first result' },
            {
              type: 'tool_result',
              toolUseId: 'call_1',
              status: 'success',
              content: [{ type: 'text', text: 'output 1' }],
            },
            { type: 'text', text: 'Context between results' },
            {
              type: 'tool_result',
              toolUseId: 'call_2',
              status: 'success',
              content: [{ type: 'text', text: 'output 2' }],
            },
            { type: 'text', text: 'Final context' },
          ],
        },
      ];

      const { items, warnings } = convertMessages(messages);

      expect(items).toEqual([
        { role: 'user', content: 'Context before first result' },
        { type: 'function_call_output', call_id: 'call_1', output: 'output 1' },
        { role: 'user', content: 'Context between results' },
        { type: 'function_call_output', call_id: 'call_2', output: 'output 2' },
        { role: 'user', content: 'Final context' },
      ]);
      expect(warnings).toEqual([]);
    });

    test('consecutive tool_results without intervening text', () => {
      const messages: Message[] = [
        {
          role: 'user',
          content: [
            {
              type: 'tool_result',
              toolUseId: 'call_a',
              status: 'success',
              content: [{ type: 'text', text: 'result a' }],
            },
            {
              type: 'tool_result',
              toolUseId: 'call_b',
              status: 'success',
              content: [{ type: 'text', text: 'result b' }],
            },
          ],
        },
      ];

      const { items } = convertMessages(messages);

      expect(items).toEqual([
        { type: 'function_call_output', call_id: 'call_a', output: 'result a' },
        { type: 'function_call_output', call_id: 'call_b', output: 'result b' },
      ]);
    });

    test('image in tool_result is lifted as following user input_image part (after function_call_output), preceded by a text part naming the tool call', () => {
      const messages: Message[] = [
        {
          role: 'user',
          content: [
            {
              type: 'tool_result',
              toolUseId: 'call_img',
              status: 'success',
              content: [
                { type: 'text', text: 'caption' },
                { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'imgdata' } },
              ],
            },
          ],
        },
      ];

      const { items, warnings } = convertMessages(messages);

      expect(items).toHaveLength(2);
      expect(items[0]).toEqual({ type: 'function_call_output', call_id: 'call_img', output: 'caption' });
      expect(items[1]).toEqual({
        role: 'user',
        content: [
          { type: 'input_text', text: '[image returned by tool call call_img]' },
          { type: 'input_image', image_url: 'data:image/png;base64,imgdata' },
        ],
      });
      expect(warnings).toEqual([]);
    });

    test('parallel tool results keep function_call_output items contiguous; lifted image trails', () => {
      // A non-final tool result carrying an image must not interleave a user
      // message between sibling function_call_output items.
      const messages: Message[] = [
        {
          role: 'user',
          content: [
            {
              type: 'tool_result',
              toolUseId: 'call_a',
              status: 'success',
              content: [
                { type: 'text', text: 'shot' },
                { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'imgdata' } },
              ],
            },
            {
              type: 'tool_result',
              toolUseId: 'call_b',
              status: 'success',
              content: [{ type: 'text', text: 'plain' }],
            },
          ],
        },
      ];

      const { items } = convertMessages(messages);

      expect(items).toEqual([
        { type: 'function_call_output', call_id: 'call_a', output: 'shot' },
        { type: 'function_call_output', call_id: 'call_b', output: 'plain' },
        {
          role: 'user',
          content: [
            { type: 'input_text', text: '[image returned by tool call call_a]' },
            { type: 'input_image', image_url: 'data:image/png;base64,imgdata' },
          ],
        },
      ]);
    });

    test('audio in tool_result produces placeholder text + warning', () => {
      const messages: Message[] = [
        {
          role: 'user',
          content: [
            {
              type: 'tool_result',
              toolUseId: 'call_audio',
              status: 'success',
              content: [
                { type: 'audio', source: { type: 'base64', media_type: 'audio/wav', data: 'audiodata' } },
              ],
            },
          ],
        },
      ];

      const { items, warnings } = convertMessages(messages);

      expect(items).toHaveLength(1);
      expect(items[0]).toEqual({
        type: 'function_call_output',
        call_id: 'call_audio',
        output: '[unsupported audio type: audio/wav]',
      });
      expect(warnings).toHaveLength(1);
      expect(warnings[0]!.code).toBe('UNSUPPORTED_AUDIO_TYPE');
    });

    test('a shared warnedMessages set dedups the same message across calls (cross-turn)', () => {
      const message: Message = {
        role: 'user',
        content: [
          {
            type: 'tool_result',
            toolUseId: 'call_audio',
            status: 'success',
            content: [
              { type: 'audio', source: { type: 'base64', media_type: 'audio/wav', data: 'audiodata' } },
            ],
          },
        ],
      };
      const seen = new WeakSet<object>();

      const first = convertMessages([message], seen);
      const second = convertMessages([message], seen);

      // Same message identity (as it would appear in history on a later turn):
      // the warning fires once, not every turn.
      expect(first.warnings).toHaveLength(1);
      expect(second.warnings).toHaveLength(0);
    });
  });

  describe('multiple messages', () => {
    test('converts a full conversation with user and assistant messages', () => {
      const messages: Message[] = [
        {
          role: 'user',
          content: [{ type: 'text', text: 'Hello' }],
        },
        {
          role: 'assistant',
          content: [{ type: 'text', text: 'Hi there!' }],
        },
      ];

      const { items } = convertMessages(messages);

      expect(items).toEqual([
        { role: 'user', content: 'Hello' },
        { role: 'assistant', content: 'Hi there!' },
      ]);
    });
  });
});
