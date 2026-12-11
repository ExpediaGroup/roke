// The tour's model: a scripted `ChatSource` run through `chatProvider`, so every recipe runs with
// no real model and no network. Each step is one model call.
import { chatProvider } from '@expediagroup/roke';
import type { ChatCall, ChatDetail, ChatProvider, ModelStreamEvent, StreamResult, ToolResultBlock } from '@expediagroup/roke';

export interface ToolStep {
  readonly name: string;
  readonly input: Record<string, unknown>;
}

/** Text that ends the turn, tool calls, or either chosen from what the call carries. */
export type Step = string | readonly ToolStep[] | ((call: ChatCall) => string | readonly ToolStep[]);

export interface Scripted {
  readonly provider: ChatProvider<ChatDetail>;
  /** Every call the provider answered, in order. */
  readonly calls: readonly ChatCall[];
}

/** Past the script it answers 'done'. */
export function scripted(steps: readonly Step[]): Scripted {
  const calls: ChatCall[] = [];

  async function* play(call: ChatCall): AsyncGenerator<ModelStreamEvent, StreamResult> {
    const index = calls.length;
    calls.push(call);
    const planned = steps[index] ?? 'done';
    const step = typeof planned === 'function' ? planned(call) : planned;

    if (typeof step === 'string') {
      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: step };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: step }] }, stopReason: 'end_turn' };
    }

    const uses = step.map((tool, i) => ({ type: 'tool_use' as const, name: tool.name, toolUseId: `tu-${tool.name}-${index}-${i}`, input: tool.input }));

    for (const use of uses) {
      yield { type: 'content_block_start', contentType: 'tool_use', name: use.name, toolUseId: use.toolUseId };
      yield { type: 'tool_use_input_delta', input: JSON.stringify(use.input) };
      yield { type: 'content_block_stop' };
    }

    yield { type: 'message_stop', stopReason: 'tool_use' };

    return { message: { role: 'assistant', content: uses }, stopReason: 'tool_use' };
  }

  return { provider: chatProvider({ modelId: 'scripted', streamChat: play }), calls };
}

function toolResults(call: ChatCall | undefined): ToolResultBlock[] {
  return (call?.messages ?? []).flatMap((message) => message.content.flatMap((block) => (block.type === 'tool_result' ? [block] : [])));
}

export function textOf(result: ToolResultBlock): string {
  return result.content.map((block) => (block.type === 'text' ? block.text : '')).join('');
}

/** The text of the last tool result the call carries, for a step that answers with it. */
export function lastToolResultText(call: ChatCall): string {
  const last = toolResults(call).at(-1);

  return last ? textOf(last) : '';
}

/** The tool results the call carries for calls to `name`, matched to the model's tool uses by id. */
export function toolResultsFor(call: ChatCall | undefined, name: string): ToolResultBlock[] {
  const ids = new Set((call?.messages ?? []).flatMap((message) => message.content.flatMap((block) => (block.type === 'tool_use' && block.name === name ? [block.toolUseId] : []))));

  return toolResults(call).filter((block) => ids.has(block.toolUseId));
}
