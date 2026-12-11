// The tools. `charge` is idempotent because its body makes it so: it asks the payment service
// whether this call's charge exists before it submits one, so a rerun after a crash answers from
// the service's record instead of charging twice. The kernel reruns it under the same action id and
// sessionId, which is the key. `charge_no_lookup` submits without asking, so it stays not idempotent
// and a crash mid-body leaves its outcome unknown.
import { z } from 'zod';
import { createExecutable } from '@expediagroup/roke';
import type { Executable, ExecutionContext } from '@expediagroup/roke';
import type { Charge, PaymentService } from './payments.js';

export const CHARGE = 'charge';
export const CHARGE_NO_LOOKUP = 'charge_no_lookup';
export const LOOKUP_CHARGE = 'lookup_charge';

/** Where the crash scenarios stop the body; a recovering process passes none. */
export interface ChargePoints {
  readonly afterLookup?: () => Promise<void>;
  readonly afterCharge?: () => Promise<void>;
}

/** Counts each body's runs in this process, so the recovering one can say what it ran. */
export type BodyRuns = Map<string, number>;

const amount = z.object({ amountCents: z.number().int().positive() });

/** The key the service files the charge under: the session and the call, both from the tool's context. */
export function referenceOf(sessionId: string | undefined, actionId: string | undefined): string {
  if (sessionId === undefined || actionId === undefined) {
    throw new Error('A charge needs a session and a tool call to key it: run it as a tool in a session.');
  }

  return `${sessionId}/${actionId}`;
}

export function describeCharge(charge: Charge): string {
  return `${charge.state} ${charge.amountCents} cents under ${charge.reference}`;
}

function counted(runs: BodyRuns, name: string): void {
  runs.set(name, (runs.get(name) ?? 0) + 1);
}

export function chargeTool(payments: PaymentService, runs: BodyRuns, points: ChargePoints = {}): Executable {
  return createExecutable({
    name: CHARGE,
    kind: 'action',
    description: 'Charge the customer. Safe to run again: it finds a charge this call already made.',
    schema: amount,
    idempotent: true,
    execute: async ({ amountCents }, ctx: ExecutionContext) => {
      counted(runs, CHARGE);
      const reference = referenceOf(ctx.sessionId, ctx.actionId);
      const existing = payments.lookup(reference);

      if (existing.kind === 'found') {
        return describeCharge(existing.charge);
      }

      if (existing.kind === 'inconclusive') {
        throw new Error(`The payment service could not say whether ${reference} was charged: its read was not authoritative. Nothing was charged. Check with ${LOOKUP_CHARGE} before charging again.`);
      }

      await points.afterLookup?.();
      const charge = payments.charge(reference, amountCents);
      await points.afterCharge?.();

      return describeCharge(charge);
    },
  });
}

export function chargeNoLookupTool(payments: PaymentService, runs: BodyRuns, points: ChargePoints = {}): Executable {
  return createExecutable({
    name: CHARGE_NO_LOOKUP,
    kind: 'action',
    description: 'Charge the customer with no lookup first. Running it again charges again.',
    schema: amount,
    execute: async ({ amountCents }, ctx: ExecutionContext) => {
      counted(runs, CHARGE_NO_LOOKUP);
      const charge = payments.charge(referenceOf(ctx.sessionId, ctx.actionId), amountCents);
      await points.afterCharge?.();

      return describeCharge(charge);
    },
  });
}

export function lookupChargeTool(payments: PaymentService, runs: BodyRuns): Executable {
  return createExecutable({
    name: LOOKUP_CHARGE,
    kind: 'action',
    description: 'Look up the charge an earlier charge call made in this session, by that call\'s action id.',
    schema: z.object({ actionId: z.string() }),
    idempotent: true,
    execute: ({ actionId }, ctx: ExecutionContext) => {
      counted(runs, LOOKUP_CHARGE);
      const reference = referenceOf(ctx.sessionId, actionId);
      const found = payments.lookup(reference);

      if (found.kind === 'found') {
        return describeCharge(found.charge);
      }

      return found.kind === 'absent' ? `no charge under ${reference}` : `the payment service could not say whether ${reference} was charged`;
    },
  });
}

export function cashierTools(payments: PaymentService, runs: BodyRuns, points: ChargePoints = {}): Executable[] {
  return [chargeTool(payments, runs, points), chargeNoLookupTool(payments, runs, points), lookupChargeTool(payments, runs)];
}
