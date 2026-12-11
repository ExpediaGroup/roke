import { chatModel, createExecutable, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import type { Harness, ChatProvider } from '@expediagroup/roke';
import { z } from 'zod';

export function openAgent({ dir, provider, effect }: { dir: string; provider: ChatProvider; effect: () => Promise<void> }): Promise<Harness> {
  const charge = createExecutable<{ amount: number }>({
    name: 'charge',
    kind: 'action',
    description: 'Charges the customer an amount.',
    schema: z.object({ amount: z.number().positive() }),
    // Left at the default, `idempotent: false`: the loop writes a `action-intent` record before the
    // body runs. A process that dies mid-charge leaves that intent with no result, so the next
    // harness over the store knows the charge may have happened and answers the call as
    // interrupted instead of charging twice. `idempotent: true` would tell it to run the body again.
    async execute() {
      await effect();

      return 'charged';
    },
  });

  return openHarness({
    // A local SQLite file survives the process: the intent is on disk before `effect` starts.
    store: sqliteStore({ dir }),
    model: chatModel({
      provider,
      system: systemPrompt('A billing assistant. Use the charge tool to bill the customer.'),
    }),
    executables: [charge],
  });
}
