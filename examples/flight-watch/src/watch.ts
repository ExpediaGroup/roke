import { CoreErrors, asModel, createExecutable, openHarness, sqliteStore } from '@expediagroup/roke';
import type { JsonObject } from '@expediagroup/roke';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { z } from 'zod';
import { advance, fareSchema } from './program.js';
import type { Fare } from './program.js';
import type { Reasoner } from './reason.js';

const denied = z.object({ code: z.literal(CoreErrors.RESUME_REJECTED.code) });
const REVIEW = 'review_bag';
const BOOK = 'book';
const PRICE_LIMIT = 800;
const MAX_STOPS = 1;

interface State {
  fare?: Fare;
  snapshot?: string;
  action?: string;
  reviewed?: boolean;
  final?: string;
}

function eligible(fare: Fare) {
  return fare.price < PRICE_LIMIT && fare.stops <= MAX_STOPS;
}

function watchModel(code: string) {
  return asModel<JsonObject, State, string>({
    input: fareSchema,
    body: z.string(),
    init: () => ({}),
    evolve(state, entry) {
      if (entry.kind === 'opening' && !entry.resume && !state.final) {
        return { fare: entry.input as Fare, snapshot: state.snapshot };
      }

      if (entry.kind === 'decision') {
        return { ...state, snapshot: entry.body as string | undefined, action: entry.actions?.[0]?.name };
      }

      if (entry.kind !== 'answer') {
        return state;
      }

      if (entry.status !== 'success') {
        if (denied.safeParse(entry.output).success) {
          return { final: 'Booking denied. No reservation made.' };
        }

        return { final: `Stopped. Check the action result before retrying: ${JSON.stringify(entry.output)}` };
      }

      if (state.action === REVIEW) {
        return { ...state, reviewed: entry.output === true };
      }

      return { final: String(entry.output) };
    },
    async *decide({ state }, ctx) {
      const { fare, snapshot, reviewed, final } = state;

      if (final || !fare) {
        return { kind: 'finish', text: final ?? 'No fare.' };
      }

      yield { type: 'execution.progress', message: snapshot ? 'Resuming Psychoscript' : 'Starting Psychoscript' };
      const step = await advance(code, snapshot, reviewed ?? fare, ctx.signal);

      if (step.kind === 'fare') {
        return { kind: 'finish', text: 'Waiting for the next fare.', detail: { waiting: true }, body: step.snapshot };
      }

      if (step.kind === 'review' && eligible(fare) && fare.bag === null && reviewed === undefined) {
        return { kind: 'act', actions: [{ name: REVIEW, input: { terms: fare.terms } }], body: step.snapshot };
      }

      if (step.kind === 'match' && step.id === fare.id && eligible(fare) && (fare.bag ?? reviewed)) {
        return { kind: 'act', actions: [{ name: BOOK, input: fare }] };
      }

      throw new Error('Program requested an invalid review or an ineligible booking.');
    },
  }, { id: 'psychoscript:fare', name: 'fare watcher' });
}

export function openWatch(dir: string, code: string, review: Reasoner['review']) {
  return openHarness({
    store: sqliteStore({ dir }),
    model: watchModel(code),
    executables: [
      createExecutable({
        name: REVIEW,
        kind: 'action',
        description: 'Interpret the baggage terms for this fare.',
        schema: z.object({ terms: z.string() }),
        execute: ({ terms }, ctx) => review(terms, ctx.signal),
      }),
      createExecutable({
        name: BOOK,
        kind: 'action',
        description: 'Book the approved simulated fare.',
        schema: fareSchema,
        suspend: {
          willSuspend: () => ({ mode: 'immediate', value: 'Approve this fare?' }),
          approved: (answer) => answer === true,
        },
        async execute(fare) {
          await writeFile(join(dir, 'booking.json'), JSON.stringify(fare), { flag: 'wx' });

          return `Booked ${fare.id} for $${fare.price} (simulation).`;
        },
      }),
    ],
  });
}
