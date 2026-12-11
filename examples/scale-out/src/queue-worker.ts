// A pod with its own queue and no host: it takes a message, runs one bare-harness turn for it and
// acks. The queue may deliver a message twice; the request id makes that safe, because the kernel
// continues a request from the opening an earlier run committed (DESIGN_LOG, "A request is a
// record, and a settlement is written in the turn's commit").
import { CoreErrors, openHarness } from '@expediagroup/roke';
import type { TurnResult, CommitPolicy, Executable, Model, RecordStore } from '@expediagroup/roke';
import { drain } from 'shared/turn';

export interface QueuedTurn {
  readonly requestId: string;
  readonly sessionId: string;
  readonly ownerId: string;
  readonly message: string;
}

export interface Delivery {
  readonly receipt: string;
  readonly turn: QueuedTurn;
}

/** At least once: a message taken and never acked is delivered again once its visibility lapses. */
export interface TurnQueue {
  /** The oldest visible message, hidden from every other receive until it is acked or its visibility lapses. */
  receive(): Promise<Delivery | undefined>;
  /** False when the receipt is stale: the message was delivered again since, and that delivery owns it. */
  ack(receipt: string): Promise<boolean>;
  /** Hidden for the queue's retry delay, then delivered again. */
  retry(receipt: string): Promise<void>;
}

export interface QueueWorkerOptions {
  readonly store: RecordStore;
  readonly model: Model;
  readonly tools?: Executable[];
  readonly queue: TurnQueue;
}

export type Handled =
  | { readonly kind: 'idle' }
  | { readonly kind: 'acked'; readonly requestId: string; readonly result: TurnResult }
  | { readonly kind: 'stale'; readonly requestId: string; readonly result: TurnResult }
  | { readonly kind: 'retried'; readonly requestId: string };

export interface QueueWorker {
  /** Takes one message and runs its turn to a result. A pod calls it in a loop and sleeps on `idle`. */
  next(): Promise<Handled>;
}

// Over a network store only the safety commits pay a round trip (DESIGN_LOG, "Records land at
// named flush points; the loop names the moment, the log decides the commit").
const COMMIT: CommitPolicy = { at: 'turn' };

// Another pod holds the session's lease and nothing was written, so the message waits for it.
function busy(result: TurnResult): boolean {
  return result.outcome === 'failure' && result.error?.code === CoreErrors.SESSION_BUSY.code;
}

export function queueWorker(options: QueueWorkerOptions): QueueWorker {
  const { store, model, tools, queue } = options;

  async function run(turn: QueuedTurn): Promise<TurnResult> {
    // One harness per turn: a pod keeps nothing between messages that another pod would need.
    const agent = await openHarness({ store, model, executables: tools, commit: COMMIT });
    const result = await drain(agent.turn({ input: turn.message, sessionId: turn.sessionId, ownerId: turn.ownerId, requestId: turn.requestId }));
    await agent.close();

    return result;
  }

  async function next(): Promise<Handled> {
    const delivery = await queue.receive();

    if (!delivery) {
      return { kind: 'idle' };
    }

    const { receipt, turn } = delivery;
    const result = await run(turn);

    if (busy(result)) {
      await queue.retry(receipt);

      return { kind: 'retried', requestId: turn.requestId };
    }

    // Any other result is the request's outcome, a fenced one included: whoever fenced it owns the session now.
    const acked = await queue.ack(receipt);

    return { kind: acked ? 'acked' : 'stale', requestId: turn.requestId, result };
  }

  return { next };
}
