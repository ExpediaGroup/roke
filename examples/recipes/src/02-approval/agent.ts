import { chatModel, createExecutable, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import type { Harness, ChatProvider } from '@expediagroup/roke';
import { z } from 'zod';

const transfer = createExecutable<{ amount: number }>({
  name: 'transfer',
  kind: 'action',
  description: 'Transfers an amount of money. A person approves every transfer before it runs.',
  schema: z.object({ amount: z.number().positive() }),
  // `immediate` pauses the turn before the body runs. The pause is in the session log, not in
  // memory, so any harness over the same store can resume it, in this process or another.
  suspend: {
    willSuspend: () => ({ mode: 'immediate', value: 'Approve this transfer?' }),
    // Asked on resume with the reviewer's payload: only `true` lets the body run. Anything else
    // answers the model with an error result that says the transfer did not run.
    approved: (payload) => payload === true,
  },
  execute: ({ amount }) => `transferred ${amount}`,
});

export function openAgent({ dir, provider }: { dir: string; provider: ChatProvider }): Promise<Harness> {
  return openHarness({
    store: sqliteStore({ dir }),
    model: chatModel({
      provider,
      system: systemPrompt('A payments assistant. Use the transfer tool to move money.'),
    }),
    executables: [transfer],
  });
}
