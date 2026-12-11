import { describe, expect, test } from 'bun:test';
import type { Message } from './message.js';
import { validateMessageStructure } from './message-validation.js';
import { assistantText, userText } from '../runtime/session-fold.fixtures.js';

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

describe('validateMessageStructure', () => {
  test('valid alternating conversation returns empty errors array', () => {
    const messages = [
      userText('hello'),
      assistantText('hi'),
      userText('how are you'),
      assistantText('good'),
    ];

    expect(validateMessageStructure(messages)).toEqual([]);
  });

  test('non-user first message returns error at index 0', () => {
    const messages = [assistantText('hi')];
    const errors = validateMessageStructure(messages);

    expect(errors).toHaveLength(1);
    expect(errors[0]!.index).toBe(0);
  });

  test('consecutive assistant messages returns error at the second occurrence', () => {
    const messages = [
      userText('hello'),
      assistantText('hi'),
      assistantText('also hi'),
    ];
    const errors = validateMessageStructure(messages);

    expect(errors.some((e) => e.index === 2)).toBe(true);
  });

  // Anthropic (Bedrock Messages API) and OpenAI chat both accept and concatenate consecutive
  // same-role turns — the loop already sends exactly this shape on every outputSchema turn (the
  // schema instruction is a second `user` message appended right after the turn's leading one).
  // Rejecting it here was a false negative; only consecutive-assistant stays fatal.
  test('consecutive user messages are accepted, not flagged (provider-valid shape)', () => {
    const messages = [
      userText('hello'),
      userText('schema instruction'),
      assistantText('hi'),
    ];

    expect(validateMessageStructure(messages)).toEqual([]);
  });

  test('a leading run of more than two consecutive user messages is also accepted', () => {
    const messages = [
      userText('one'),
      userText('two'),
      userText('three'),
      assistantText('hi'),
    ];

    expect(validateMessageStructure(messages)).toEqual([]);
  });

  test('orphaned tool_result (no matching tool_use) returns error', () => {
    const messages = [
      userToolResult('tu-orphan'),
    ];
    const errors = validateMessageStructure(messages);

    expect(errors.some((e) => e.message.includes('tu-orphan'))).toBe(true);
  });

  test('valid tool_use + tool_result pair returns no errors', () => {
    const messages = [
      userText('search for something'),
      assistantToolUse('search', 'tu-1'),
      userToolResult('tu-1'),
      assistantText('found it'),
    ];

    expect(validateMessageStructure(messages)).toEqual([]);
  });

  test('empty messages returns empty errors', () => {
    expect(validateMessageStructure([])).toEqual([]);
  });

  test('tool_result before its tool_use is flagged as invalid ordering', () => {
    const messages = [
      userToolResult('tu-future'),
      assistantToolUse('search', 'tu-future'),
    ];
    const errors = validateMessageStructure(messages);

    expect(errors.some((e) => e.message.includes('tu-future'))).toBe(true);
  });

  test('multiple validation errors are all reported (not short-circuit)', () => {
    const messages: Message[] = [
      assistantText('wrong start'),
      assistantText('consecutive'),
      {
        role: 'user',
        content: [{ type: 'tool_result', toolUseId: 'tu-missing', status: 'success', content: [{ type: 'text', text: 'r' }] }],
      },
    ];
    const errors = validateMessageStructure(messages);

    expect(errors.length).toBeGreaterThanOrEqual(3);
  });
});

