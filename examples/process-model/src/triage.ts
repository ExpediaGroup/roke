// A model that is a rule, not an LLM: no provider, no prompt, no transcript. It pages only
// when the ask offers the tool, since a call it was not shown is refused.
import { z } from 'zod';
import { CoreErrors, createExecutable, asModel } from '@expediagroup/roke';
import type { Executable } from '@expediagroup/roke';

const DEFAULT_LIMIT_CELSIUS = 80;
const PAGE_ONCALL = 'page_oncall';
const unknownOutcome = z.object({ code: z.literal(CoreErrors.ACTION_OUTCOME_UNKNOWN.code) });

const readingSchema = z.object({ sensor: z.string(), celsius: z.number() });

/** What a request sends: one sensor's reading. The harness refuses any other input before it is recorded. */
export type Reading = z.infer<typeof readingSchema>;

export const pageOncall: Executable = createExecutable({
  name: PAGE_ONCALL,
  kind: 'action',
  description: 'Page the on-call engineer about a sensor.',
  schema: z.object({ sensor: z.string() }),
  execute: ({ sensor }) => `paged for ${sensor}`,
});

/** What the rule decides over: the latest request's reading, and whether paging about it came back. */
export interface Triage {
  readonly reading: Reading | undefined;
  readonly paged: boolean;
  readonly pageUnknown?: boolean;
}

function triageOf(): Triage {
  return { reading: undefined, paged: false };
}

/** Judges each reading against `limitCelsius`: over it pages on-call, otherwise stands down. */
export function triageModel(limitCelsius = DEFAULT_LIMIT_CELSIUS) {
  return asModel<{ ruleId: string }, Triage>({
    input: readingSchema,
    init: triageOf,
    evolve(state, entry) {
      // A resume's opening holds what the approver sent, not a reading: it continues the turn's.
      if (entry.kind === 'opening' && entry.resume === undefined) {
        return { reading: entry.input as Reading, paged: false };
      }

      if (entry.kind !== 'answer') {
        return state;
      }

      if (entry.status === 'success') {
        return { ...state, paged: true };
      }

      return unknownOutcome.safeParse(entry.output).success ? { ...state, pageUnknown: true } : state;
    },
    async *decide({ state, executables: tools }) {
      const { reading, paged } = state;

      if (reading === undefined) {
        return { kind: 'finish', text: 'Nothing to judge: no request sent a reading.', detail: { ruleId: 'no-reading' } };
      }

      const { sensor, celsius } = reading;

      if (state.pageUnknown) {
        return { kind: 'finish', text: `Check whether on-call received the page about ${sensor} before paging again.`, detail: { ruleId: 'page-unknown' } };
      }

      if (paged) {
        return { kind: 'finish', text: `On-call paged about ${sensor}.`, detail: { ruleId: 'paged' } };
      }

      yield { type: 'execution.progress', message: `judging ${sensor}` };

      if (celsius <= limitCelsius) {
        return { kind: 'finish', text: `${sensor} is within limits.`, detail: { ruleId: 'within-limit' } };
      }

      if (!tools.some((tool) => tool.name === PAGE_ONCALL)) {
        return { kind: 'finish', text: `${sensor} is over the limit, and paging is not offered.`, detail: { ruleId: 'over-limit-unpaged' } };
      }

      return { kind: 'act', actions: [{ name: PAGE_ONCALL, input: { sensor } }], detail: { ruleId: 'over-limit' } };
    },
  }, { id: 'rules:triage', name: 'triage' });
}
