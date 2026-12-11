import type { ExecutionContext, Message, ChatProvider } from '@expediagroup/roke';
import { chatProcess } from 'shared/process';
import { between, sleep, toolResultsInLastTurn, USAGE } from 'shared/scripted';

export interface LatencyModelOptions {
  /** Time to first byte, drawn uniformly from the range. */
  ttftMs: readonly [number, number];
  /** Output tokens per answer and the delay between them. */
  tokens: number;
  tokenMs: number;
  toolCallsPerTurn: number;
  /** Defaults to `lookup`. */
  toolName?: string;
  onFirstCall?: (sessionId: string | undefined, at: number) => void;
}

function sessionIdOf(ctx: ExecutionContext | undefined): string | undefined {
  const value = ctx?.metadata?.sessionId;

  return typeof value === 'string' ? value : undefined;
}

/** A model that never answers: its call ends only when aborted, like a turn in flight when its host goes down. */
export function createHangingModel(): ChatProvider {
  return chatProcess(async function* (params) {
    yield { type: 'message_start', role: 'assistant' };
    await new Promise<never>((_, reject) => {
      params.ctx.signal?.addEventListener('abort', () => reject(params.ctx.signal?.reason));
    });

    throw new Error('a hanging model never answers');
  }, 'hanging-model');
}

export function createLatencyModel(options: LatencyModelOptions): ChatProvider {
  const toolName = options.toolName ?? 'lookup';
  let nextToolUseId = 0;

  return chatProcess(async function* (params) {
    options.onFirstCall?.(sessionIdOf(params.ctx), performance.now());
    await sleep(between(options.ttftMs));

    const callsSoFar = toolResultsInLastTurn(params.messages);

    if (callsSoFar < options.toolCallsPerTurn) {
      nextToolUseId += 1;
      const toolUseId = `tu-${nextToolUseId}`;

      yield { type: 'message_start', role: 'assistant' };
      yield { type: 'content_block_start', contentType: 'tool_use', name: toolName, toolUseId };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'tool_use' };

      const message: Message = {
        role: 'assistant',
        content: [{ type: 'tool_use', name: toolName, toolUseId, input: { topic: `step-${callsSoFar + 1}` } }],
      };

      return { message, stopReason: 'tool_use', usage: USAGE };
    }

    yield { type: 'message_start', role: 'assistant' };
    yield { type: 'content_block_start', contentType: 'text' };

    let text = '';

    for (let i = 0; i < options.tokens; ++i) {
      const piece = i === 0 ? 'Done.' : ' word';
      text += piece;
      yield { type: 'text_delta', text: piece };
      await sleep(options.tokenMs);
    }

    yield { type: 'content_block_stop' };
    yield { type: 'message_stop', stopReason: 'end_turn' };

    const message: Message = { role: 'assistant', content: [{ type: 'text', text }] };

    return { message, stopReason: 'end_turn', usage: USAGE };
  }, 'latency-model');
}
