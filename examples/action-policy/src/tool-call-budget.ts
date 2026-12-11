import { CoreErrors, GATE_AUDIT_MESSAGE } from '@expediagroup/roke';
import type { GuardObservationResult, GuardPolicy, OnConfig, RuntimeEvent } from '@expediagroup/roke';
import { turnEntries } from './action-policy.js';

const RULE = 'toolCallBudget';

export interface ToolCallBudget {
  /** Denies a call past the budget before it starts. */
  readonly on: OnConfig;
  /** Ends the turn on that denial, before the model is called again. */
  readonly guard: GuardPolicy;
}

/**
 * Every call the model asks for counts, including ones the gate refused: a model that keeps
 * asking is what this bounds. Counted from the turn's decisions, which hold a call's siblings
 * before any of them settles.
 */
export function toolCallBudget(max: number): ToolCallBudget {
  return {
    on: {
      name: RULE,
      beforeActionExecution(context, { action }) {
        const actions = turnEntries(context.spine).flatMap((entry) => entry.actions ?? []);
        const count = actions.findIndex((candidate) => candidate.id === action.id) + 1;

        if (count <= max) {
          return { decision: 'allow' };
        }

        return {
          decision: 'deny',
          message: `the tool call budget of ${max} for this turn is spent.`,
          audit: { rule: RULE, verdict: 'deny', actionId: action.id, count, max },
        };
      },
    },
    // Matches the gate's own audit rather than the denied call's failure, which any deny shares.
    guard: {
      name: RULE,
      scope: 'local',
      observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
        if (event.type !== 'execution.progress' || event.message !== GATE_AUDIT_MESSAGE || event.details?.rule !== RULE) {
          return { state };
        }

        return {
          state,
          terminate: {
            code: CoreErrors.POLICY_DENIED.code,
            message: `Tool call budget exceeded: ${String(event.details.count)} > ${max}`,
            kind: 'failure',
          },
        };
      },
    },
  };
}
