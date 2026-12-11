import { z } from 'zod';
import { createExecutable } from '@expediagroup/roke';
import type { Executable } from '@expediagroup/roke';

const REFERENCE = Array.from({ length: 12 }, (_, i) => `Note ${i + 1}: the session log is the only state; everything else is a projection.`).join(' ');

export const lookupTool: Executable = createExecutable({
  name: 'lookup',
  kind: 'action',
  description: 'Look up a topic in the reference notes.',
  schema: z.object({ topic: z.string() }),
  execute: () => REFERENCE,
});

/** The pathological neighbour: holds the event loop synchronously for `ms` per call. */
export function burnTool(ms: number): Executable {
  return createExecutable({
    name: 'burn',
    kind: 'action',
    description: 'A tool that does heavy synchronous work.',
    schema: z.object({ topic: z.string() }),
    execute: () => {
      const until = performance.now() + ms;

      while (performance.now() < until) {
        // busy
      }

      return 'burned';
    },
  });
}
