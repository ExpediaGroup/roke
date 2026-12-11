import { describe, it, expect } from 'bun:test';
import { finalizeStream, finalizeStreamState } from './stream-lifecycle.js';
import type { StreamState } from './stream-lifecycle.js';
import type { ContentBlock, ModelStreamEvent, StreamResult } from '@expediagroup/roke';

const TOOL_BLOCK: ContentBlock = { type: 'tool_use', name: 'search', toolUseId: 'call_1', input: {} };

function collect(state: StreamState): { events: ModelStreamEvent[]; result: StreamResult } {
  const gen = finalizeStream(state);
  const events: ModelStreamEvent[] = [];
  let next = gen.next();

  while (!next.done) {
    events.push(next.value);
    next = gen.next();
  }

  return { events, result: next.value };
}

describe('finalizeStream — epilogue events', () => {
  it('yields message_stop', () => {
    const state: StreamState = { contentBlocks: [], stopReason: 'end_turn', usage: undefined };
    const { events } = collect(state);
    expect(events).toEqual([{ type: 'message_stop', stopReason: 'end_turn' }]);
  });

  it('yields metadata when usage present', () => {
    const usage = { inputTokens: 10, outputTokens: 5, totalTokens: 15, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };
    const state: StreamState = { contentBlocks: [], stopReason: 'tool_use', usage };
    const { events } = collect(state);
    expect(events).toEqual([
      { type: 'message_stop', stopReason: 'tool_use' },
      { type: 'metadata', usage },
    ]);
  });
});

describe('finalizeStream — StreamResult', () => {
  it('returns StreamResult from state', () => {
    const contentBlocks = [{ type: 'text' as const, text: 'hello' }];
    const state: StreamState = { contentBlocks, stopReason: 'end_turn', usage: undefined };
    const { result } = collect(state);
    expect(result).toEqual({
      message: { role: 'assistant', content: contentBlocks },
      stopReason: 'end_turn',
      usage: undefined,
    });
  });

  it('reconciles a contradicting stop reason as a backstop', () => {
    const state: StreamState = { contentBlocks: [TOOL_BLOCK], stopReason: 'end_turn', usage: undefined };
    const { result } = collect(state);
    expect(result.stopReason).toBe('tool_use');
  });
});

describe('finalizeStreamState', () => {
  it('resolves to tool_use when a tool_use block contradicts the stop reason', () => {
    const state: StreamState = { contentBlocks: [TOOL_BLOCK], stopReason: 'end_turn', usage: undefined };
    const warning = finalizeStreamState(state);

    expect(state.stopReason).toBe('tool_use');
    expect(warning).toEqual({
      type: 'warning',
      code: 'STOP_REASON_RECONCILED',
      message: 'Stop reason "end_turn" contradicted a tool_use content block; resolving to "tool_use".',
      details: { previousStopReason: 'end_turn' },
    });
  });

  it('leaves a correctly-reported tool_use untouched — no spurious warning', () => {
    const state: StreamState = { contentBlocks: [TOOL_BLOCK], stopReason: 'tool_use', usage: undefined };
    expect(finalizeStreamState(state)).toBeUndefined();
    expect(state.stopReason).toBe('tool_use');
  });

  it('reconciles stop_sequence — keys off tool_use, not an end_turn allowlist', () => {
    const state: StreamState = { contentBlocks: [TOOL_BLOCK], stopReason: 'stop_sequence', usage: undefined };
    expect(finalizeStreamState(state)?.code).toBe('STOP_REASON_RECONCILED');
    expect(state.stopReason).toBe('tool_use');
  });

  it('preserves max_tokens — a turn truncated mid-tool-call is still terminal', () => {
    const state: StreamState = { contentBlocks: [TOOL_BLOCK], stopReason: 'max_tokens', usage: undefined };
    expect(finalizeStreamState(state)).toBeUndefined();
    expect(state.stopReason).toBe('max_tokens');
  });

  it('leaves a tool-free result untouched', () => {
    const state: StreamState = {
      contentBlocks: [{ type: 'text', text: 'done' }],
      stopReason: 'end_turn',
      usage: undefined,
    };
    expect(finalizeStreamState(state)).toBeUndefined();
    expect(state.stopReason).toBe('end_turn');
  });

  it('is idempotent — a second call is a no-op', () => {
    const state: StreamState = { contentBlocks: [TOOL_BLOCK], stopReason: 'end_turn', usage: undefined };
    finalizeStreamState(state);
    expect(finalizeStreamState(state)).toBeUndefined();
    expect(state.stopReason).toBe('tool_use');
  });

  it('drops the tool_use block without reconciling when terminalReason is set', () => {
    const state: StreamState = {
      contentBlocks: [{ type: 'text', text: 'partial' }, TOOL_BLOCK],
      stopReason: 'end_turn',
      usage: undefined,
      terminalReason: 'content_filter',
    };
    const warning = finalizeStreamState(state);

    expect(state.stopReason).toBe('end_turn');
    expect(state.contentBlocks).toEqual([{ type: 'text', text: 'partial' }]);
    expect(warning).toEqual({
      type: 'warning',
      code: 'INCOMPLETE_TOOL_CALL_DROPPED',
      message: 'Turn ended "content_filter" with a tool_use content block; dropping it without executing.',
      details: { terminalReason: 'content_filter', stopReason: 'end_turn' },
    });
  });

  it('is idempotent for a terminalReason drop — a second call is a no-op', () => {
    const state: StreamState = { contentBlocks: [TOOL_BLOCK], stopReason: 'end_turn', usage: undefined, terminalReason: 'safety' };
    finalizeStreamState(state);
    expect(finalizeStreamState(state)).toBeUndefined();
    expect(state.stopReason).toBe('end_turn');
    expect(state.contentBlocks).toEqual([]);
  });

  it('ignores terminalReason when there is no tool_use block', () => {
    const state: StreamState = {
      contentBlocks: [{ type: 'text', text: 'filtered text' }],
      stopReason: 'end_turn',
      usage: undefined,
      terminalReason: 'content_filter',
    };
    expect(finalizeStreamState(state)).toBeUndefined();
    expect(state.stopReason).toBe('end_turn');
  });
});

describe('finalizeStream — reconciliation', () => {
  it('yields the warning before message_stop and a reconciled stop reason', () => {
    const state: StreamState = { contentBlocks: [TOOL_BLOCK], stopReason: 'end_turn', usage: undefined };
    const { events } = collect(state);

    expect(events[0]).toMatchObject({ type: 'warning', code: 'STOP_REASON_RECONCILED' });
    expect(events[1]).toEqual({ type: 'message_stop', stopReason: 'tool_use' });
  });
});
