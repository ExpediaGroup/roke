import type { ContentBlock, StreamStopReason, Usage, ModelStreamEvent, ModelWarningEvent, StreamResult } from '@expediagroup/roke';

export interface StreamState {
  contentBlocks: ContentBlock[];
  stopReason: StreamStopReason;
  usage: Usage | undefined;
  /** A filter, safety stop or severed stream: a tool call on the turn was cut off, so it is dropped. */
  terminalReason?: string;
}

/**
 * A provider's stop reason can be mislabeled; an emitted tool call is ground truth that the turn
 * is not over, unless `terminalReason` says it was cut off. Mutates `state`; idempotent.
 */
export function finalizeStreamState(state: StreamState): ModelWarningEvent | undefined {
  const hasToolUse = state.contentBlocks.some((block) => block.type === 'tool_use');

  if (!hasToolUse || state.stopReason === 'tool_use' || state.stopReason === 'max_tokens') {
    return undefined;
  }

  if (state.terminalReason) {
    state.contentBlocks = state.contentBlocks.filter((block) => block.type !== 'tool_use');

    return {
      type: 'warning',
      code: 'INCOMPLETE_TOOL_CALL_DROPPED',
      message: `Turn ended "${state.terminalReason}" with a tool_use content block; dropping it without executing.`,
      details: { terminalReason: state.terminalReason, stopReason: state.stopReason },
    };
  }

  const previousStopReason = state.stopReason;
  state.stopReason = 'tool_use';

  return {
    type: 'warning',
    code: 'STOP_REASON_RECONCILED',
    message: `Stop reason "${previousStopReason}" contradicted a tool_use content block; resolving to "tool_use".`,
    details: { previousStopReason },
  };
}

export function* finalizeStream(state: StreamState): Generator<ModelStreamEvent, StreamResult> {
  const warning = finalizeStreamState(state);

  if (warning) {
    yield warning;
  }

  yield { type: 'message_stop', stopReason: state.stopReason };

  if (state.usage) {
    yield { type: 'metadata', usage: state.usage };
  }

  return {
    message: { role: 'assistant', content: state.contentBlocks },
    stopReason: state.stopReason,
    usage: state.usage,
  };
}
