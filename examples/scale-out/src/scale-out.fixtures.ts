import { PGlite } from '@electric-sql/pglite';
import type { PGliteInterface } from '@electric-sql/pglite';
import { chatModel } from '@expediagroup/roke';
import type { Message } from '@expediagroup/roke';
import { chatProcess } from 'shared/process';
import { postgresSchema } from './postgres-store.js';

// A clone of one migrated instance starts far faster than a new one, and each test gets a database of its own.
let template: Promise<PGlite> | undefined;

async function migrated(): Promise<PGlite> {
  const db = new PGlite();
  await postgresSchema(db);

  return db;
}

export async function freshDb(): Promise<PGliteInterface> {
  template ??= migrated();

  return (await template).clone();
}

/** One tool round, then an answer. Each call's id is `<prefix>-<n>`, so two processes' calls in one session never collide. */
export function oneRound(prefix: string) {
  let calls = 0;

  return chatModel({
    system: 'Answer.',
    provider: chatProcess(async function* (params) {
      const answered = params.messages.at(-1)?.content.some((block) => block.type === 'tool_result') ?? false;

      if (!answered) {
        const toolUseId = `${prefix}-${++calls}`;
        const message: Message = { role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId, input: {} }] };
        yield { type: 'content_block_start', contentType: 'tool_use', name: 'lookup', toolUseId };
        yield { type: 'content_block_stop' };
        yield { type: 'message_stop', stopReason: 'tool_use' };

        return { message, stopReason: 'tool_use' };
      }

      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'done' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] }, stopReason: 'end_turn' };
    }),
  });
}
