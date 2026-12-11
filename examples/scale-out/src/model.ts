// Tool ids are UUIDs: a restarted pod is a fresh process, and a counter would re-mint ids already
// in the sessions it serves. Nothing is paced, so a turn's latency is the store's and the kernel's,
// not a model's.
import { z } from 'zod';
import { createExecutable } from '@expediagroup/roke';
import type { Executable, Message, ChatProvider } from '@expediagroup/roke';
import { chatProcess } from 'shared/process';
import { USAGE } from 'shared/scripted';

export const lookupTool: Executable = createExecutable({
  name: 'lookup',
  kind: 'action',
  description: 'Look up a topic.',
  schema: z.object({ topic: z.string() }),
  execute: () => 'slot image epoch fold spine record floor cursor actor mailbox window host '.repeat(16),
});

export function scriptedModel(): ChatProvider {
  return chatProcess(async function* (params) {
    const last = params.messages.at(-1);
    const answered = last?.role === 'user' && last.content.some((b) => b.type === 'tool_result');
    yield { type: 'message_start', role: 'assistant' };

    if (!answered) {
      const toolUseId = `tu-${crypto.randomUUID()}`;
      const message: Message = { role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId, input: { topic: 'x' } }] };
      yield { type: 'content_block_start', contentType: 'tool_use', name: 'lookup', toolUseId };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'tool_use' };

      return { message, stopReason: 'tool_use', usage: USAGE };
    }

    yield { type: 'content_block_start', contentType: 'text' };
    let text = '';

    for (let i = 0; i < 20; ++i) {
      const piece = i === 0 ? 'Done.' : ' word';
      text += piece;
      yield { type: 'text_delta', text: piece };
    }

    yield { type: 'content_block_stop' };
    yield { type: 'message_stop', stopReason: 'end_turn' };

    return { message: { role: 'assistant', content: [{ type: 'text', text }] }, stopReason: 'end_turn', usage: USAGE };
  }, 'scripted');
}
