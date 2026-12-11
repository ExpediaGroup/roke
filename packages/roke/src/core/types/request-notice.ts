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

import type { TurnOutcome } from './api.js';
import type { ExecutionProgressEvent, RuntimeEvent } from './execution.js';
import type { EphemeralInput, RequestDelivery, SettlementTrim } from '../session-record/session-record.js';

/** Each request notice's `details`, by `message`. */
export type RequestNoticeDetails = {
  'request admitted': { readonly requestId: string; readonly seq: number; readonly deliver: RequestDelivery };
  /** The next top-level turn `execution.started` on the channel is `executionId`'s. `replay` is set on an attempt the host replays from the log. */
  'request started': {
    readonly requestId: string;
    readonly attempt: number;
    readonly deliver: RequestDelivery;
    readonly executionId: string;
    readonly replay?: { readonly metadata: 'provider' | 'none'; readonly ephemeral: readonly EphemeralInput[] };
  };
  /** From the host for a settlement it wrote, or from the turn's commit for each request the commit settled. */
  'request settled': {
    readonly requestId: string;
    readonly attempt: number;
    readonly outcome: TurnOutcome;
    readonly trimmed?: readonly SettlementTrim[];
  };
  'request cancelled': { readonly requestId: string; readonly reason: string };
  'request abandoned': { readonly requestId: string; readonly attempts: number };
  /** The cut: every request admitted below `seq` is covered. */
  'request halted': { readonly action: 'cancel'; readonly seq: number; readonly reason: string };
  'request write failed': { readonly requestId?: string; readonly op: 'settled' | 'attempt' | 'halt'; readonly code: string; readonly error: string };
  'steer taken': { readonly requestId: string };
  'request settled while it ran': { readonly requestId: string; readonly seq?: number };
  'request cancelled before it ran': { readonly requestId: string; readonly seq: number; readonly reason?: string };
  'request answered earlier': { readonly requestId: string; readonly attempt: number };
};

/**
 * What a session's channel says about its requests, narrowed on `message`: the host's (producer
 * kind `host`) for admission, start, a settlement it wrote, a cancel, an abandonment, a halt and a
 * failed write; the turn's own (producer kind `turn`) for a steer it took and each settlement its
 * commit wrote. A delta over the log, which stays the source: `seedRequestView` and
 * `foldRequestView` in `roke/host` fold these; reach for this to handle one notice yourself.
 *
 * @see the package README, "Following a session from one stream".
 */
export type RequestNotice = {
  [M in keyof RequestNoticeDetails]: ExecutionProgressEvent & { readonly message: M; readonly details: RequestNoticeDetails[M] };
}[keyof RequestNoticeDetails];

type NoticeOwner = 'host' | 'turn' | 'both';

// Keyed by the details map, so a notice added there without an owner does not compile.
const OWNERS: { readonly [M in keyof RequestNoticeDetails]: NoticeOwner } = {
  'request admitted': 'host',
  'request started': 'host',
  'request settled': 'both',
  'request cancelled': 'host',
  'request abandoned': 'host',
  'request halted': 'host',
  'request write failed': 'host',
  'steer taken': 'turn',
  'request settled while it ran': 'turn',
  'request cancelled before it ran': 'turn',
  'request answered earlier': 'turn',
};

const OWNERS_BY_MESSAGE: ReadonlyMap<string, NoticeOwner> = new Map(Object.entries(OWNERS) as Array<[string, NoticeOwner]>);

/**
 * A request notice from the producer that owns it, so a model's or an action's progress with the same
 * message is not one. `seedRequestView` and `foldRequestView` in `roke/host` fold these; reach for
 * this to handle one notice yourself. `isTerminalEvent` says when a turn ended, this says which
 * request it was and how it settled.
 *
 * @see the package README, "Following a session from one stream".
 */
export function isRequestNotice(event: RuntimeEvent): event is RequestNotice {
  if (event.type !== 'execution.progress') {
    return false;
  }

  const expected = OWNERS_BY_MESSAGE.get(event.message);

  if (expected === undefined) {
    return false;
  }

  return expected === 'both'
    ? event.producer.kind === 'host' || event.producer.kind === 'turn'
    : expected === event.producer.kind;
}
