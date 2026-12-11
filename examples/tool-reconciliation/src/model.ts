// A scripted cashier in place of an LLM, so the example runs offline. It reads only the log: the
// request names the tool to pay with, and a later "check" asks it to verify a charge. A pending
// charge is a result like any other; whether and when to look again is the model's call, so the
// kernel schedules nothing.
import { asModel, CoreErrors } from '@expediagroup/roke';
import type { AnswerError, SpineEntry } from '@expediagroup/roke';
import { CHARGE, CHARGE_NO_LOOKUP, LOOKUP_CHARGE } from './tools.js';

export const AMOUNT_CENTS = 4200;
export const CHECK = 'check';

interface Answer {
  readonly status: 'success' | 'error';
  readonly text: string;
  /** The kernel answered the charge as interrupted: it may have run, and it was not run again. */
  readonly unknown: boolean;
}

interface Till {
  ask: string | undefined;
  chargeCallId: string | undefined;
  lookupCallIds: Set<string>;
  lastAnswer: Answer | undefined;
  lookedUpSinceAsk: boolean;
}

export interface CashierOptions {
  /** Runs once the charge's answer is in the log, before the model replies: where a scenario stops the process. */
  readonly beforeReply?: () => Promise<void>;
}

// A tool here returns words; an answer the kernel authored is an error whose output is a code and a message.
function kernelError(entry: SpineEntry): AnswerError | undefined {
  const output = entry.output;

  if (entry.status !== 'error' || typeof output !== 'object' || output === null || Array.isArray(output)) {
    return undefined;
  }

  return typeof output.code === 'string' && typeof output.message === 'string' ? { code: output.code, message: output.message } : undefined;
}

/** A tool's words, or the message of the error the kernel answered with. */
export function answerText(entry: SpineEntry): string {
  return kernelError(entry)?.message ?? (typeof entry.output === 'string' ? entry.output : '');
}

function tillOf(): Till {
  return { ask: undefined, chargeCallId: undefined, lookupCallIds: new Set(), lastAnswer: undefined, lookedUpSinceAsk: false };
}

function evolve(till: Till, entry: SpineEntry): Till {
  if (entry.kind === 'opening') {
    till.ask = typeof entry.input === 'string' ? entry.input : undefined;
    till.lookedUpSinceAsk = false;
  }

  for (const action of entry.actions ?? []) {
    if (action.name === LOOKUP_CHARGE) {
      till.lookupCallIds.add(action.id);
    }
    else {
      till.chargeCallId = action.id;
    }
  }

  if (entry.kind === 'answer') {
    till.lastAnswer = { status: entry.status!, text: answerText(entry), unknown: kernelError(entry)?.code === CoreErrors.ACTION_OUTCOME_UNKNOWN.code };
    till.lookedUpSinceAsk ||= till.lookupCallIds.has(entry.actionId!);
  }

  return till;
}

function replyTo(answer: Answer): string {
  if (answer.unknown) {
    return `The charge may or may not have gone through, and it was not retried: ${answer.text}`;
  }

  if (answer.status === 'error') {
    return `The charge is not confirmed: ${answer.text}`;
  }

  return answer.text.startsWith('pending') ? `${answer.text}. Ask me to ${CHECK} later.` : answer.text;
}

export function cashierModel(options: CashierOptions = {}) {
  return asModel<{ rule: string }, Till>({
    init: tillOf,
    evolve,
    async *decide({ state }) {
      const { ask, chargeCallId, lastAnswer, lookedUpSinceAsk } = state;

      if ((ask === CHARGE || ask === CHARGE_NO_LOOKUP) && chargeCallId === undefined) {
        return { kind: 'act', actions: [{ name: ask, input: { amountCents: AMOUNT_CENTS } }], detail: { rule: 'pay' } };
      }

      if (chargeCallId === undefined || lastAnswer === undefined) {
        return { kind: 'finish', text: 'Nothing has been charged in this session.', detail: { rule: 'nothing' } };
      }

      yield { type: 'execution.progress', message: `read the charge's answer: ${lastAnswer.status}` };
      await options.beforeReply?.();

      if (ask === CHECK && !lookedUpSinceAsk) {
        return { kind: 'act', actions: [{ name: LOOKUP_CHARGE, input: { actionId: chargeCallId } }], detail: { rule: 'verify' } };
      }

      return { kind: 'finish', text: replyTo(lastAnswer), detail: { rule: 'report' } };
    },
  }, { id: 'rules:cashier', name: 'cashier' });
}
