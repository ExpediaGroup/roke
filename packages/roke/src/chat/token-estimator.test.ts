import { describe, test, expect } from 'bun:test';
import type { Message } from './message.js';
import { estimateMessageTokens } from './token-estimator.js';
import { userText } from '../runtime/session-fold.fixtures.js';

describe('estimateMessageTokens', () => {
  test('is deterministic — same input, same output', () => {
    const messages = [userText('the quick brown fox jumps over the lazy dog')];
    expect(estimateMessageTokens(messages)).toBe(estimateMessageTokens(messages));
  });

  test('over-counts relative to the ~4 chars/token industry rule of thumb', () => {
    const text = 'x'.repeat(400); // ~100 real tokens
    const estimate = estimateMessageTokens([userText(text)]);
    expect(estimate).toBeGreaterThan(100);
  });

  test('charges a fixed high cost for image blocks', () => {
    const withImage: Message = {
      role: 'user',
      content: [{ type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'AAAA' } }],
    };
    // A 4-char base64 payload must not be estimated as ~1 token — images get a fixed cost.
    expect(estimateMessageTokens([withImage])).toBeGreaterThan(1000);
  });

  test('charges a fixed high cost for audio tool-result blocks', () => {
    const withAudio: Message = {
      role: 'user',
      content: [{
        type: 'tool_result',
        toolUseId: 't1',
        status: 'success',
        content: [{ type: 'audio', source: { type: 'base64', media_type: 'audio/mp3', data: 'AA' } }],
      }],
    };
    expect(estimateMessageTokens([withAudio])).toBeGreaterThan(1000);
  });

  test('counts tool_use input JSON', () => {
    const toolUse: Message = {
      role: 'assistant',
      content: [{ type: 'tool_use', name: 'search', toolUseId: 't1', input: { query: 'a'.repeat(300) } }],
    };
    expect(estimateMessageTokens([toolUse])).toBeGreaterThan(80);
  });

  test('grows monotonically with more messages', () => {
    const one = estimateMessageTokens([userText('hello')]);
    const two = estimateMessageTokens([userText('hello'), userText('world')]);
    expect(two).toBeGreaterThan(one);
  });
});
