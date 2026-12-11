// Cancel from any process that reaches the store: the halt's claim is the cut (DESIGN_LOG, "A stop
// is a record, and the canceller's claim is the cut"), so the running turn's next commit is fenced
// wherever it runs.
import { CoreErrors } from '@expediagroup/roke';
import type { Halted, RequestHalt, SessionLog } from '@expediagroup/roke';

export interface CancelOptions {
  /** How often a refused halt is tried again. */
  readonly pollMs: number;
  /** Past this the last `SESSION_BUSY` is thrown. */
  readonly giveUpMs: number;
  /** Default `Date.now`. */
  readonly now?: () => number;
  /** Default a timer. */
  readonly sleep?: (ms: number) => Promise<void>;
}

export interface Cancelled {
  readonly halted: Halted;
  /** From the first try to the halt that landed: the rest of the running turn's lease. */
  readonly waitedMs: number;
}

function timer(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Over a lease the halt's claim is refused `SESSION_BUSY` while the running turn holds it, and the
 * kernel never renews a lease, so the halt lands once the turn's lease lapses. A halt that names the
 * message's `requestId` settles it when nothing admitted it, so a redelivery is refused.
 */
export async function cancelAcross(log: SessionLog, sessionId: string, halt: RequestHalt, options: CancelOptions): Promise<Cancelled> {
  const { pollMs, giveUpMs, now = Date.now, sleep = timer } = options;
  const started = now();

  for (;;) {
    try {
      const halted = await log.halt(sessionId, halt);

      return { halted, waitedMs: now() - started };
    }
    catch (error) {
      if (!CoreErrors.SESSION_BUSY.is(error) || now() - started >= giveUpMs) {
        throw error;
      }
    }

    await sleep(pollMs);
  }
}
