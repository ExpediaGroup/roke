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

import type { SpineEntry } from './model.js';
import type { GatedCall, Usage } from './execution.js';
import type { JsonObject, JsonValue } from '../session-record/session-record.js';

/**
 * What a paused session waits on. `reason` is the pause's mode (the event's `details.mode`); an
 * `'immediate'` pause holds every gated call of its batch, the other two a single call.
 */
export type PauseMetadata =
  | {
    reason: 'immediate';
    timestamp: number;
    calls: readonly GatedCall[];
    terminationMessage: string;
  }
  | {
    reason: 'defer' | 'reenter';
    timestamp: number;
    actionId: string;
    actionName: string;
    actionInput: JsonObject;
    value?: JsonValue;
    /** Handed back as `ctx.resume.state`. */
    state?: JsonValue;
    terminationMessage: string;
  }
  // `code` is the originating guard's, so a re-emitted terminal reports the true cause, not a generic budget code.
  | { reason: 'budget_exhausted'; timestamp: number; terminationMessage: string; code?: string };

/** `'delegate'` is a delegate's run inside one call of its origin. */
export type BranchKind = 'fork' | 'delegate';

/** `seq` is the seq a fork copied through, or the parent's `action-intent` for a delegate's call. */
export interface BranchOrigin {
  readonly sessionId: string;
  readonly seq: number;
  readonly actionId?: string;
}

export interface SessionData {
  sessionId: string;
  harnessId: string;
  ownerId: string;
  /** Read-only: an open session's is its writer's live spine, and the writer is the one way to add to it. */
  readonly spine: readonly SpineEntry[];
  lastActivity: number;
  createdAt: number;
  title?: string;
  sessionState?: Record<string, unknown>;
  pauseMetadata?: PauseMetadata;
  lastTokenUsage?: Usage;
  /** Fixed when the session is created. */
  branch?: BranchKind;
  origin?: BranchOrigin;
}

/**
 * Where a commit landed; `position` is after it. A session's later commit in one lineage has a greater
 * position; order across sessions is the store's own claim. `sqliteStore`'s positions are its slot's
 * commit order, so there `(lineage, position)` is a cursor into the slot's change feed.
 */
export interface CommitPosition {
  readonly slot: number;
  readonly position: number;
  readonly lineage: number;
}

export type SessionSummary = Pick<SessionData, 'sessionId' | 'title' | 'createdAt' | 'lastActivity' | 'branch' | 'origin'>;

export interface SessionListOptions {
  cursor?: string;
  /** The store enforces its own default and maximum. */
  limit?: number;
  /** Default false; forks are always listed. */
  delegates?: boolean;
}

export interface SessionListResult {
  sessions: SessionSummary[];
  /** Present iff more pages exist. */
  cursor?: string;
}
