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

import type { TurnOutcome, RequestDelivery, RequestNotice, RequestNoticeDetails } from '../core/index.js';
import { isRequestNotice } from '../core/index.js';
import type { PendingHalt, RequestInbox } from '../runtime/index.js';
import { isStreamNotice } from './channel.js';
import type { HostEvent } from './channel.js';

/**
 * One request's status, folded from `log.requests` and the channel. `owed`, `running` and `taken`
 * are live; `settled` is final. A cancel or an abandonment is a `settled` failure: its why is the
 * stored result's error, `log.settlementOf(sessionId, requestId).result.error`.
 *
 * @see the package README, "Following a session from one stream".
 */
export type RequestStatus =
  | {
      readonly kind: 'owed';
      /** The admission's seq: a halt covers it when `seq < halt.seq`, or when the seq is unknown. Absent when a write failed for a request neither the seed nor the stream showed admitted. */
      readonly seq?: number;
      /** The admission is the first; each attempt the host opened one more. */
      readonly attempts: number;
      readonly deliver: RequestDelivery;
      /** The latest halt written after the admission; whoever holds the claim settles it. */
      readonly halt?: PendingHalt;
    }
  | {
      readonly kind: 'running';
      /** Absent when the stream showed the start but neither the seed nor the stream showed the admission. */
      readonly seq?: number;
      readonly attempt: number;
      /** The turn's root execution. */
      readonly executionId: string;
      readonly deliver: RequestDelivery;
      readonly halt?: PendingHalt;
    }
  | {
      /**
       * A steer a running turn took: no attempt of its own, its outcome that turn's `request settled`.
       * If the carrying turn fails to commit, it stays `taken` until its replay's `request started` or a reseed.
       */
      readonly kind: 'taken';
      readonly seq?: number;
      /** The carrying turn's root execution. */
      readonly executionId: string;
      readonly halt?: PendingHalt;
    }
  | {
      readonly kind: 'settled';
      /** Both absent when only the ledger remembers it, or when this channel carried the settlement without them (`request settled while it ran`). */
      readonly attempt?: number;
      readonly outcome?: TurnOutcome;
    };

/** Keyed by request id; a seed inserts pending requests first, in admission order. The subscriber's own: the fold writes it in place. */
export type RequestView = Map<string, RequestStatus>;

export type RequestViewChange =
  | { readonly kind: 'kept' }
  | { readonly kind: 'changed'; readonly requestIds: readonly string[] }
  /** The view can no longer be trusted; replace it with a fresh `seedRequestView`. The view is left as it was. */
  | { readonly kind: 'reseed' };

type LiveStatus = Extract<RequestStatus, { kind: 'owed' | 'running' | 'taken' }>;

type Rule<M extends keyof RequestNoticeDetails> = (view: RequestView, notice: HostEvent & Extract<RequestNotice, { message: M }>) => readonly string[];

const KEPT: readonly string[] = [];
const KEPT_CHANGE: RequestViewChange = Object.freeze({ kind: 'kept' });
const RESEED_CHANGE: RequestViewChange = Object.freeze({ kind: 'reseed' });
const NO_CARRIED: { readonly seq?: number; readonly halt?: PendingHalt } = Object.freeze({});

function isLive(status: RequestStatus | undefined): status is LiveStatus {
  return status !== undefined && status.kind !== 'settled';
}

/** The prior live entry's `seq` and `halt`, which a later status keeps. */
function carried(status: RequestStatus | undefined): { readonly seq?: number; readonly halt?: PendingHalt } {
  if (!isLive(status) || (status.seq === undefined && status.halt === undefined)) {
    return NO_CARRIED;
  }

  if (status.seq !== undefined && status.halt !== undefined) {
    return { seq: status.seq, halt: status.halt };
  }

  return status.seq !== undefined ? { seq: status.seq } : { halt: status.halt };
}

// A request whose admission the view never saw was running when the halt landed, so admitted below it.
function coveredBy(status: LiveStatus, cut: number): boolean {
  const admittedBelow = status.seq === undefined || status.seq < cut;
  const newerHalt = status.halt === undefined || status.halt.seq < cut;

  return admittedBelow && newerHalt;
}

// Keyed by the details map, as `OWNERS` is: a notice added there without a rule does not compile.
const RULES: { readonly [M in keyof RequestNoticeDetails]: Rule<M> } = {
  'request admitted'(view, notice) {
    const { requestId, seq, deliver } = notice.details;

    if (view.has(requestId)) {
      return KEPT;
    }

    view.set(requestId, { kind: 'owed', seq, attempts: 1, deliver });

    return [requestId];
  },
  'request started'(view, notice) {
    const { requestId, attempt, executionId, deliver } = notice.details;
    const prior = view.get(requestId);

    if (prior?.kind === 'settled') {
      return KEPT;
    }

    view.set(requestId, { kind: 'running', ...carried(prior), attempt, executionId, deliver });

    return [requestId];
  },
  'request settled'(view, notice) {
    const { requestId, attempt, outcome } = notice.details;
    view.set(requestId, { kind: 'settled', attempt, outcome });

    return [requestId];
  },
  // It follows the settlement the view already took, or a write failure that left the request owed.
  'request cancelled'() {
    return KEPT;
  },
  // It follows the settlement, or a write failure after which the log still owes the request.
  'request abandoned'() {
    return KEPT;
  },
  'request halted'(view, notice) {
    const { action, seq, reason } = notice.details;
    const halt: PendingHalt = { action, seq, reason };
    const covered: string[] = [];

    for (const [requestId, status] of view) {
      if (!isLive(status) || !coveredBy(status, seq)) {
        continue;
      }

      view.set(requestId, { ...status, halt });
      covered.push(requestId);
    }

    return covered;
  },
  'request write failed'(view, notice) {
    const { requestId, op } = notice.details;

    if (requestId === undefined || op === 'halt') {
      return KEPT;
    }

    const prior = view.get(requestId);

    if (prior?.kind !== 'running') {
      return KEPT;
    }

    view.set(requestId, { kind: 'owed', ...carried(prior), attempts: prior.attempt, deliver: prior.deliver });

    return [requestId];
  },
  'steer taken'(view, notice) {
    const { requestId } = notice.details;
    const prior = view.get(requestId);

    if (prior?.kind === 'settled') {
      return KEPT;
    }

    view.set(requestId, { kind: 'taken', ...carried(prior), executionId: notice.executionId });

    return [requestId];
  },
  'request settled while it ran'(view, notice) {
    const { requestId } = notice.details;

    if (view.get(requestId)?.kind === 'settled') {
      return KEPT;
    }

    view.set(requestId, { kind: 'settled' });

    return [requestId];
  },
  // The turn's own `request settled` follows through the commit.
  'request cancelled before it ran'() {
    return KEPT;
  },
  'request answered earlier'() {
    return KEPT;
  },
};

function applyRule<M extends keyof RequestNoticeDetails>(view: RequestView, notice: HostEvent & Extract<RequestNotice, { message: M }>): readonly string[] {
  const rule: Rule<M> = RULES[notice.message];

  return rule(view, notice);
}

// Another process settles what is left, or another writer's claim settles what this channel will not show.
function needsReseed(event: HostEvent): boolean {
  if (event.type !== 'execution.progress' || event.producer.kind !== 'host') {
    return false;
  }

  if (isStreamNotice(event)) {
    return event.message === 'ring reset' || event.message === 'events dropped';
  }

  if (event.message === 'actor evicted') {
    const reason = event.details?.reason;

    return reason === 'fenced' || reason === 'busy';
  }

  return event.message === 'slot released' || event.message === 'slot fenced';
}

/**
 * A session's requests as the log holds them: pending as `owed` in admission order, then settled.
 * Take it once the subscription's iterator exists, and again whenever `foldRequestView` answers `reseed`.
 * The log knows no `running`; a reconnect with `after` inside a turn replays its `request started`.
 *
 * @see the package README, "Following a session from one stream".
 */
export function seedRequestView(inbox: RequestInbox): RequestView {
  const view: RequestView = new Map();

  for (const request of inbox.pending) {
    const halt = request.halt === undefined ? {} : { halt: request.halt };
    view.set(request.requestId, { kind: 'owed', seq: request.seq, attempts: request.attempts, deliver: request.deliver ?? 'queue', ...halt });
  }

  for (const [requestId, request] of inbox.settled) {
    const attempt = request.attempt === undefined ? {} : { attempt: request.attempt };
    const outcome = request.result === undefined ? {} : { outcome: request.result.outcome };
    view.set(requestId, { kind: 'settled', ...attempt, ...outcome });
  }

  return view;
}

/**
 * Folds one channel event into `view` in place and says what changed, so a UI redraws those rows
 * alone. Reach for it over handling `isRequestNotice` yourself: every notice has a rule, and the
 * reseed triggers are one tested rule. On `reseed` the view is left as it was; replace it with a
 * fresh `seedRequestView`. It never deletes an entry, so a view keeps every settlement it saw until then.
 *
 * @see the package README, "Following a session from one stream".
 */
export function foldRequestView(view: RequestView, event: HostEvent): RequestViewChange {
  if (event.type !== 'execution.progress') {
    return KEPT_CHANGE;
  }

  if (needsReseed(event)) {
    return RESEED_CHANGE;
  }

  if (!isRequestNotice(event)) {
    return KEPT_CHANGE;
  }

  const requestIds = applyRule(view, event);

  return requestIds.length === 0 ? KEPT_CHANGE : { kind: 'changed', requestIds };
}
