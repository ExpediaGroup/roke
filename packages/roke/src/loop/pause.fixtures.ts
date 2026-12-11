import type { ExecutionProgressEvent, JsonObject, PauseMetadata, RuntimeEvent } from '../core/index.js';

export type CallPause = Exclude<PauseMetadata, { reason: 'budget_exhausted' }>;

export interface PausedCall {
  readonly actionId: string;
  readonly actionName: string;
  readonly actionInput: JsonObject;
}

/** Every call a session's pause holds, in its order; a tool pause is at least one. */
export function pausedCalls(pause: PauseMetadata | undefined): readonly PausedCall[] {
  if (pause === undefined || pause.reason === 'budget_exhausted') {
    throw new Error(`expected a tool pause, got ${pause?.reason ?? 'none'}`);
  }

  return pause.reason === 'immediate' ? pause.calls : [pause];
}

/** The one call a single-call pause holds. */
export function toolPause(pause: PauseMetadata | undefined): PausedCall {
  const calls = pausedCalls(pause);

  if (calls.length !== 1) {
    throw new Error(`expected a pause on one call, got ${calls.length}`);
  }

  return calls[0]!;
}

/** The `execution.progress` events carrying exactly `message`, narrowed so `details` is readable. */
export function progressEvents(events: readonly RuntimeEvent[], message: string): ExecutionProgressEvent[] {
  return events.flatMap((event) => (event.type === 'execution.progress' && event.message === message ? [event] : []));
}
