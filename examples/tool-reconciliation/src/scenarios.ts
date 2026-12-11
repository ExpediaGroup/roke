import type { CommitPolicy } from '@expediagroup/roke';
import type { ChargeState, ReadMode } from './payments.js';
import { CHARGE, CHARGE_NO_LOOKUP } from './tools.js';

export const OWNER = 'customer-7';
export const SLOTS = 2;

/** `after-record` is past the kernel's commit of the charge's result; the other two are inside the body. */
export type KillPoint = 'after-lookup' | 'after-charge' | 'after-record';

export interface Scenario {
  readonly name: string;
  readonly tool: typeof CHARGE | typeof CHARGE_NO_LOOKUP;
  readonly kill: KillPoint;
  /** The state the processor gives a new charge. */
  readonly settles: ChargeState;
  /** How the service reads while the recovering process runs. */
  readonly recoveryReads: ReadMode;
  /** A later turn asks the model to check, after the processor settles the charge. */
  readonly checkLater: boolean;
  /** The policy both processes run under. */
  readonly commit: CommitPolicy;
  /**
   * `continue` is a new turn on the session, which settles what the log holds. `retry` sends the
   * request again: under `turn` a batch of only idempotent calls commits nothing, so the log holds
   * no trace of the dead turn and the caller is left to retry it.
   */
  readonly recovery: 'continue' | 'retry';
}

const STEP: CommitPolicy = { at: 'step' };
const TURN: CommitPolicy = { at: 'turn' };

export const SCENARIOS: readonly Scenario[] = [
  { name: 'killed before the charge', tool: CHARGE, kill: 'after-lookup', settles: 'settled', recoveryReads: 'authoritative', checkLater: false, commit: STEP, recovery: 'continue' },
  { name: 'killed after the charge', tool: CHARGE, kill: 'after-charge', settles: 'settled', recoveryReads: 'authoritative', checkLater: false, commit: STEP, recovery: 'continue' },
  { name: 'killed after the result', tool: CHARGE, kill: 'after-record', settles: 'settled', recoveryReads: 'authoritative', checkLater: false, commit: STEP, recovery: 'continue' },
  { name: 'pending at recovery', tool: CHARGE, kill: 'after-charge', settles: 'pending', recoveryReads: 'authoritative', checkLater: true, commit: STEP, recovery: 'continue' },
  { name: 'lagging read at recovery', tool: CHARGE, kill: 'after-lookup', settles: 'settled', recoveryReads: 'lagging', checkLater: false, commit: STEP, recovery: 'continue' },
  { name: 'not idempotent', tool: CHARGE_NO_LOOKUP, kill: 'after-charge', settles: 'settled', recoveryReads: 'authoritative', checkLater: false, commit: STEP, recovery: 'continue' },
  { name: 'staged under turn', tool: CHARGE, kill: 'after-charge', settles: 'settled', recoveryReads: 'authoritative', checkLater: false, commit: TURN, recovery: 'retry' },
];
