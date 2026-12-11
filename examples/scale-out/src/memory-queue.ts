// The stand-in for the port's own queue (SQS, or a jobs table): at-least-once with a visibility
// timeout, which is the delivery a queue in front of several pods gives.
import type { Delivery, QueuedTurn, TurnQueue } from './queue-worker.js';

export interface MemoryQueueOptions {
  /** How long a received message stays hidden before it is delivered again. */
  readonly visibilityMs: number;
  /** How long a retried message stays hidden. */
  readonly retryMs: number;
  /** Default `Date.now`. */
  readonly now?: () => number;
}

interface Slot {
  readonly turn: QueuedTurn;
  visibleAt: number;
  receipt: string | undefined;
}

export interface MemoryQueue extends TurnQueue {
  send(turn: QueuedTurn): void;
  /** Messages not yet acked, visible or not. */
  readonly size: number;
}

export function memoryQueue(options: MemoryQueueOptions): MemoryQueue {
  const { visibilityMs, retryMs, now = Date.now } = options;
  const slots: Slot[] = [];
  let receipts = 0;

  function holding(receipt: string): Slot | undefined {
    return slots.find((slot) => slot.receipt === receipt);
  }

  async function receive(): Promise<Delivery | undefined> {
    const at = now();
    const slot = slots.find((candidate) => candidate.visibleAt <= at);

    if (!slot) {
      return undefined;
    }

    slot.visibleAt = at + visibilityMs;
    slot.receipt = `r${++receipts}`;

    return { receipt: slot.receipt, turn: slot.turn };
  }

  async function ack(receipt: string): Promise<boolean> {
    const slot = holding(receipt);

    if (!slot) {
      return false;
    }

    slots.splice(slots.indexOf(slot), 1);

    return true;
  }

  async function retry(receipt: string): Promise<void> {
    const slot = holding(receipt);

    if (slot) {
      slot.visibleAt = now() + retryMs;
    }
  }

  return {
    send(turn) {
      slots.push({ turn, visibleAt: now(), receipt: undefined });
    },
    get size() {
      return slots.length;
    },
    receive,
    ack,
    retry,
  };
}
