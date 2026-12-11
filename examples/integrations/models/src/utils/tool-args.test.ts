import { describe, it, expect } from 'bun:test';
import { parseToolArgs } from './tool-args.js';

describe('parseToolArgs', () => {
  it('parses valid JSON', () => {
    const result = parseToolArgs('{"key": "value"}', 'test_tool');
    expect(result.input).toEqual({ key: 'value' });
    expect(result.warning).toBeUndefined();
  });

  it('returns empty object for empty string', () => {
    const result = parseToolArgs('', 'test_tool');
    expect(result.input).toEqual({});
    expect(result.warning).toBeUndefined();
  });

  it('returns warning on invalid JSON', () => {
    const result = parseToolArgs('not json', 'my_tool');
    expect(result.input).toEqual({});
    expect(result.warning).toBeDefined();
    expect(result.warning!.code).toBe('TOOL_INPUT_PARSE_FAILED');
    expect(result.warning!.details).toMatchObject({ toolName: 'my_tool', rawInput: 'not json' });
  });

  it.each(['null', '[1]', '42', '"str"'])('treats non-object JSON %s like invalid JSON', (raw) => {
    const result = parseToolArgs(raw, 'my_tool');
    expect(result.input).toEqual({});
    expect(result.warning?.code).toBe('TOOL_INPUT_PARSE_FAILED');
  });

  it('handles undefined tool name', () => {
    const result = parseToolArgs('{invalid}');
    expect(result.warning!.message).toContain('undefined');
  });
});
