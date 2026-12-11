import { chatModel, memoryStore, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import type { Harness, ChatProvider } from '@expediagroup/roke';
import { z } from 'zod';

export async function openTeam({ dir, parentProvider, childProvider }: { dir: string; parentProvider: ChatProvider; childProvider: ChatProvider }): Promise<Harness> {
  // The child's own store is never written by `asExecutable`: each call runs the child as a branch of
  // the parent's session, in the parent's log, so the parent's store holds the child's working.
  const researcher = await openHarness({
    store: memoryStore(),
    model: chatModel({
      provider: childProvider,
      system: systemPrompt('A researcher. Answer the question you are given in one sentence.'),
    }),
  });

  return openHarness({
    store: sqliteStore({ dir }),
    model: chatModel({
      provider: parentProvider,
      system: systemPrompt('A lead. Ask the researcher tool, then report its answer.'),
    }),
    executables: [
      researcher.asExecutable({
        name: 'researcher',
        description: 'Asks a researcher a question and returns its answer.',
        schema: z.object({ question: z.string() }),
        input: ({ question }) => question,
      }),
    ],
  });
}
