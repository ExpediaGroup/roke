import { chatModel, createExecutable, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import type { Harness, ChatProvider } from '@expediagroup/roke';
import { z } from 'zod';

// The schema is the tool's contract twice over: the model is shown its JSON Schema, and the loop
// parses each call's input with it before the body runs, so `execute` gets typed numbers.
const add = createExecutable<{ a: number; b: number }>({
  name: 'add',
  kind: 'action',
  description: 'Adds two numbers and returns the sum.',
  schema: z.object({ a: z.number(), b: z.number() }),
  // Pure, so safe to run again after a crash: no intent record is written before it.
  idempotent: true,
  execute: ({ a, b }) => String(a + b),
});

export function openAgent({ dir, provider }: { dir: string; provider: ChatProvider }): Promise<Harness> {
  return openHarness({
    // The store is the session log's home: a second harness over the same `dir` finds every
    // session this one wrote.
    store: sqliteStore({ dir }),
    model: chatModel({
      provider,
      system: systemPrompt('A calculator. Use the add tool for arithmetic, then state the result.'),
    }),
    executables: [add],
  });
}
