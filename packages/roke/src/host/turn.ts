/**
 * Copyright 2026 Expedia, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import type { TurnResult, CommitPosition, EphemeralInput, EventBuilders, JsonValue, OnConfig, RequestDelivery, RequestInput, RequestNoticeDetails, RuntimeError, RuntimeEvent } from '../core/index.js';
import { CoreErrors, eventsFor, isTerminalOf, rootExecutionIdOf, toRuntimeError } from '../core/index.js';
import { refusedResult } from '../runtime/index.js';
import type { SettledRequest } from '../runtime/index.js';
import { isAfterTurnStart, ORCH_REF, suspendedOf } from '../loop/index.js';
import type { StreamingTurn } from '../loop/index.js';
import type { Harness } from '../harness/index.js';
import type { ZodType } from 'zod';
import type { Channel, Listener } from './channel.js';
import { requestNotice } from './channel.js';

/** The host authorizes no caller: whoever holds the session id is served. Authorize at the transport, with `SessionLog.ownerOf`. */
export interface TurnInput {
  /** What the turn opens with, as `Harness.turn` takes it: any JSON value, checked against the model's `input` before it is admitted. Left out only with `resume`. */
  input?: JsonValue;
  /** A repeat shares the queued or running turn (its own `events` end at once), or returns the settled result. */
  requestId?: string;
  /** When set, `input` is not sent. The harness `approval` decides paused calls from it, so whoever sends it approves them: authorize it as the approver. */
  resume?: unknown;
  /** Written to the log verbatim for `replayMetadata`: scopes or claims, never a secret. */
  delegation?: JsonValue;
  /** Never written to the log: a replayed attempt runs under what `replayMetadata` supplies. */
  metadata?: Record<string, unknown>;
  /** Hook configs for this turn, after the harness's own. A replayed attempt runs without them. */
  on?: OnConfig | readonly OnConfig[];
  /** A replayed attempt runs without it. */
  outputSchema?: ZodType;
  /**
   * Default `queue`: runs after what is admitted before it. `steer` is taken by the running turn
   * before its next model call, and settles with that turn; with none running, it is a turn.
   */
  deliver?: RequestDelivery;
}

export interface AdmittedRequest {
  readonly requestId: string;
  readonly input: RequestInput;
  readonly metadata?: Readonly<Record<string, unknown>>;
  readonly on?: OnConfig | readonly OnConfig[];
  readonly outputSchema?: ZodType;
}

export type ReplayNotice = NonNullable<RequestNoticeDetails['request started']['replay']>;

export interface RunTurnOptions {
  harness: Pick<Harness, 'turn' | 'resume'>;
  sessionId: string;
  request: AdmittedRequest;
  attempt: number;
  deliver: RequestDelivery;
  /** Set on an attempt the host replays from the log. */
  replay?: ReplayNotice;
  signal: AbortSignal;
  channel: Channel;
  hostEvents: EventBuilders;
}

export interface CommittedTurn {
  readonly result: TurnResult;
  /** `undefined` when the turn did not commit, so its request is still owed. */
  readonly committed: CommitPosition | undefined;
}

// The record boundary checks that a resume payload is JSON; an input is accepted as a turn would accept it.
export function requestInputOf(input: TurnInput, harness: Pick<Harness, 'acceptedInput'>): RequestInput {
  if (input.resume !== undefined) {
    return { kind: 'resume', payload: input.resume as JsonValue };
  }

  return { kind: 'input', input: harness.acceptedInput(input.input) };
}

export function ephemeralOf(input: TurnInput): EphemeralInput[] {
  const carried: EphemeralInput[] = [];

  if (input.metadata !== undefined) {
    carried.push('metadata');
  }

  if (input.on !== undefined) {
    carried.push('on');
  }

  if (input.outputSchema !== undefined) {
    carried.push('outputSchema');
  }

  return carried;
}

function startTurn(options: RunTurnOptions): StreamingTurn {
  const { harness, sessionId, request, signal } = options;
  const { requestId, input, metadata, on, outputSchema } = request;

  if (input.kind === 'resume') {
    return harness.resume(sessionId, input.payload, { signal, metadata, on, outputSchema, requestId });
  }

  return harness.turn({ input: input.input, requestId, sessionId, signal, metadata, on, outputSchema });
}

/**
 * `onAfterTurn` gets the result as an `afterTurn` execution begins, so the caller can settle before it
 * ends. A turn that throws still closes one lifecycle and resolves a failed result.
 */
export async function runTurn(options: RunTurnOptions, onAfterTurn: (result: TurnResult) => void): Promise<CommittedTurn> {
  const { sessionId, channel, hostEvents, request, attempt, deliver: delivery, replay } = options;
  const turn = startTurn(options);
  let rootId: string | undefined;
  let isRootTerminal: ((event: RuntimeEvent) => boolean) | undefined;
  let started = false;
  let terminal = false;

  function deliver(event: RuntimeEvent): void {
    if (rootId === undefined) {
      rootId = rootExecutionIdOf(event);
      isRootTerminal = rootId === undefined ? undefined : isTerminalOf(rootId);

      // Ahead of the root's start, so the start it names is the next top-level one on the channel.
      if (rootId !== undefined) {
        const details = { requestId: request.requestId, attempt, deliver: delivery, executionId: rootId };
        channel.publish(requestNotice(hostEvents, { message: 'request started', details: replay === undefined ? details : { ...details, replay } }), rootId);
      }
    }

    started ||= event.type === 'execution.started' && event.executionId === rootId;
    const rootTerminal = isRootTerminal?.(event) ?? false;
    terminal ||= rootTerminal;

    if (rootTerminal && event.type === 'execution.failed' && event.error.kind === 'defect') {
      channel.publish(hostEvents.progress('defect caught', { code: event.error.code, error: event.error.message }), rootId);
    }

    channel.publish(event, rootId);
  }

  try {
    for await (const event of turn.events) {
      if (isAfterTurnStart(event)) {
        onAfterTurn(await turn.result);
      }

      deliver(event);
    }

    return { result: await turn.result, committed: await turn.committed };
  }
  catch (error) {
    const runtimeError = toRuntimeError(error);
    const build = eventsFor(rootId ?? crypto.randomUUID(), ORCH_REF);

    if (!started) {
      deliver(build.started());
    }

    // A throw after the terminal is reported, never a second terminal.
    if (terminal) {
      channel.publish(hostEvents.progress('turn threw after its terminal event', { code: runtimeError.code, error: runtimeError.message }), rootId);
    }
    else {
      deliver(build.failed(runtimeError));
    }

    return { result: refusedResult(sessionId, runtimeError), committed: await turn.committed };
  }
}

// Stamped on the session's channel but delivered to the turn's own listener only.
export function rejectTurn(listener: Listener, error: RuntimeError, channel: Channel): void {
  const rootId = crypto.randomUUID();
  const build = eventsFor(rootId, ORCH_REF);

  for (const event of [build.started(), build.failed(error)]) {
    listener.push(channel.stamp(event, rootId));
  }

  listener.close();
}

// The terminal is the one the stored outcome folds from, so the events and the result agree.
export function settledTurn(listener: Listener, settled: SettledRequest & { result: TurnResult }, channel: Channel, hostEvents: EventBuilders): void {
  const rootId = crypto.randomUUID();
  const build = eventsFor(rootId, ORCH_REF);
  const { requestId, attempt, seq, result, trimmed } = settled;
  const notice = hostEvents.progress('request settled earlier', { requestId, attempt, outcome: result.outcome, seq, ...(trimmed ? { trimmed } : {}) });

  for (const event of [build.started(), notice, settledTerminal(build, settled)]) {
    listener.push(channel.stamp(event, rootId));
  }

  listener.close();
}

function settledTerminal(build: EventBuilders, settled: SettledRequest & { result: TurnResult }): RuntimeEvent {
  const { requestId, result, pause } = settled;

  if (result.outcome === 'success') {
    return build.completed(result);
  }

  if (result.outcome === 'suspended' && pause !== undefined && pause.reason !== 'budget_exhausted') {
    return suspendedOf(build, pause);
  }

  const reason = result.terminationReason ?? `Request ${requestId} settled ${result.outcome}`;

  return build.failed(toRuntimeError(CoreErrors.REQUEST_SETTLED.create(reason, { requestId, outcome: result.outcome })));
}
