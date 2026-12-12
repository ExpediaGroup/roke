import { Host } from 'psychoscript';
import { z } from 'zod';
import { interpret } from './interpreter.js';

export const fareSchema = z.object({
  id: z.string(),
  price: z.number().positive(),
  stops: z.number().int().nonnegative(),
  bag: z.boolean().nullable(),
  terms: z.string(),
});

export type Fare = z.infer<typeof fareSchema>;

type Wait = 'fare' | 'review';
type Step = { kind: Wait; snapshot: string } | { kind: 'match'; id: string };

export async function advance(code: string, snapshot: string | undefined, input: Fare | boolean, signal?: AbortSignal): Promise<Step> {
  let pending: Fare | boolean | undefined = input;
  const expected = typeof input === 'boolean' ? 'review' : 'fare';
  let wait: Wait | undefined;

  const result = await interpret(code, snapshot, (suspend) => {
    function receive(kind: Wait) {
      return Host.fn((_, call) => {
        if (pending === undefined) {
          wait = kind;

          return suspend(call.signal);
        }

        if (kind !== expected) {
          throw new Error('Expected the watcher to await its pending input.');
        }

        const value = pending;
        pending = undefined;

        return Promise.resolve(value);
      }, { type: 'async', idempotent: true });
    }

    return { nextFare: receive('fare'), reviewBag: receive('review') };
  }, signal);

  if (result.kind === 'suspended') {
    return { kind: wait!, snapshot: result.snapshot };
  }

  return { kind: 'match', id: z.string().parse(result.value) };
}
