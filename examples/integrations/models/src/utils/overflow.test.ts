import { describe, test, expect } from 'bun:test';
import { isContextOverflowBody } from './overflow.js';

// Pinned overflow bodies: a Responses-compatible endpoint behind `OPENAI_BASE_URL` may be a proxy
// that re-wraps another provider's error, so each shape must classify to CONTEXT_OVERFLOW at the
// adapter boundary.

const ANTHROPIC_OVERFLOW = JSON.stringify({
  type: 'error',
  error: { type: 'invalid_request_error', message: 'prompt is too long: 215316 tokens > 200000 maximum' },
});

const OPENAI_OVERFLOW = JSON.stringify({
  error: {
    message: "This model's maximum context length is 8192 tokens. However, your messages resulted in 10000 tokens.",
    type: 'invalid_request_error',
    param: 'messages',
    code: 'context_length_exceeded',
  },
});

const ANTHROPIC_RATE_LIMIT = JSON.stringify({
  type: 'error',
  error: { type: 'rate_limit_error', message: 'Number of requests has exceeded your rate limit' },
});

const BEDROCK_THROTTLING = JSON.stringify({ message: 'Too many tokens, please wait before trying again.' });

const BEDROCK_OVERFLOW = JSON.stringify({ message: 'Input is too long for requested model.' });

const GENERIC_500 = JSON.stringify({ message: 'Internal server error' });

describe('isContextOverflowBody', () => {
  test('classifies Anthropic prompt-too-long body', () => {
    expect(isContextOverflowBody(ANTHROPIC_OVERFLOW)).toBe(true);
  });

  test('classifies OpenAI-compatible context_length_exceeded body (by code and by message)', () => {
    expect(isContextOverflowBody(OPENAI_OVERFLOW)).toBe(true);
  });

  test('does NOT classify a rate-limit error as overflow', () => {
    expect(isContextOverflowBody(ANTHROPIC_RATE_LIMIT)).toBe(false);
  });

  test('does NOT classify a Bedrock throttling body as overflow', () => {
    expect(isContextOverflowBody(BEDROCK_THROTTLING)).toBe(false);
  });

  test('classifies a Bedrock input-too-long body', () => {
    expect(isContextOverflowBody(BEDROCK_OVERFLOW)).toBe(true);
  });

  test('does NOT classify a generic 500 body as overflow', () => {
    expect(isContextOverflowBody(GENERIC_500)).toBe(false);
  });

  test('handles non-JSON bodies via message patterns', () => {
    expect(isContextOverflowBody('Error: maximum context length exceeded')).toBe(true);
    expect(isContextOverflowBody('some unrelated error text')).toBe(false);
  });
});
