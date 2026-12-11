import type { ModelStreamEvent, StreamResult, ChatProvider } from '@expediagroup/roke';
import { chatProcess } from 'shared/process';

export interface ToolCall {
  readonly name: string;
  readonly toolUseId: string;
  readonly input: Record<string, unknown>;
}

/** Plays one step per model call: a list of tool calls, or text that ends the turn. Past the script it answers 'done'. */
export function scriptedModel(steps: ReadonlyArray<string | readonly ToolCall[]>): ChatProvider {
  let calls = 0;

  async function* play(): AsyncGenerator<ModelStreamEvent, StreamResult> {
    const step = steps[calls++] ?? 'done';

    if (typeof step === 'string') {
      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: step };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: step }] }, stopReason: 'end_turn' };
    }

    for (const toolCall of step) {
      yield { type: 'content_block_start', contentType: 'tool_use', name: toolCall.name, toolUseId: toolCall.toolUseId };
      yield { type: 'tool_use_input_delta', input: JSON.stringify(toolCall.input) };
      yield { type: 'content_block_stop' };
    }

    yield { type: 'message_stop', stopReason: 'tool_use' };

    return {
      message: { role: 'assistant', content: step.map((toolCall) => ({ type: 'tool_use' as const, ...toolCall })) },
      stopReason: 'tool_use',
    };
  }

  return chatProcess(play);
}
