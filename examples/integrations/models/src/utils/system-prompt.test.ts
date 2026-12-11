import { describe, it, expect } from 'bun:test';
import { normalizeSystemPrompt } from './system-prompt.js';

describe('normalizeSystemPrompt', () => {
  it('returns string as-is', () => {
    expect(normalizeSystemPrompt('hello')).toBe('hello');
  });

  it('joins SystemContentBlock array with newlines', () => {
    const blocks = [{ type: 'text' as const, text: 'line1' }, { type: 'text' as const, text: 'line2' }];
    expect(normalizeSystemPrompt(blocks)).toBe('line1\nline2');
  });

  it('handles single block array', () => {
    const blocks = [{ type: 'text' as const, text: 'only' }];
    expect(normalizeSystemPrompt(blocks)).toBe('only');
  });
});
