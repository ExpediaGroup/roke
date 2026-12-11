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

// A store holds facts and metadata, nothing above them. A snapshot store ("save this state")
// cannot say which actions started, so this contract has no way to express one.
import type { BranchKind, BranchOrigin, CommitPosition } from '../types/session.js';
import type { EntryKind } from '../types/model.js';
import type { EntryId } from './session-record.js';

export interface SearchableText {
  readonly id: EntryId;
  readonly kind: EntryKind;
  readonly text: string;
}

/** A store keeps `stored` and never interprets it; one without `search` ignores `searchable` and `unindex`. */
export interface StoredRow {
  readonly seq: number;
  readonly kind: string;
  readonly stored: string;
  readonly searchable?: readonly SearchableText[];
  /** Removed from the index in the same commit. */
  readonly unindex?: readonly EntryId[];
}

export interface SearchHit {
  readonly seq: number;
  readonly id: EntryId;
  readonly kind: EntryKind;
  readonly snippet: string;
}

export interface SessionMeta {
  readonly sessionId: string;
  readonly ownerId: string;
  readonly harnessId: string;
  readonly title?: string;
  readonly createdAt: number;
  readonly lastActivity: number;
  /** 0 for a session with no records. */
  readonly head: number;
  /** The first seq `read` returns. */
  readonly floor: number;
  /** The count the last `append` carried. */
  readonly pending: number;
  /** Fixed when the session is created. */
  readonly branch?: BranchKind;
  readonly origin?: BranchOrigin;
}

export interface NewSession {
  readonly sessionId: string;
  readonly ownerId: string;
  readonly harnessId: string;
  readonly createdAt: number;
  readonly branch?: BranchKind;
  readonly origin?: BranchOrigin;
}

export interface AppendRequest {
  /** Checked before the head: a newer claim fails the append with `CoreErrors.SESSION_FENCED`. */
  readonly epoch: number;
  readonly expectedHead: number;
  /** Non-empty and contiguous from `expectedHead + 1`, in `seq` order; an empty batch is a `RangeError`. */
  readonly rows: readonly StoredRow[];
  /** The store may prune the records below it in the same commit. */
  readonly floor?: number;
  /** The requests the session owes once these rows are in. */
  readonly pending: number;
  readonly at: number;
}

export interface PrunedRecords {
  readonly below: number;
  readonly records: number;
}

export interface Appended {
  /**
   * Greater than the session's previous commit's position in the same lineage; nothing is asked of
   * order across sessions. An unpartitioned store reports slot 0; one whose positions never rewind
   * reports one lineage.
   */
  readonly committed: CommitPosition;
  readonly pruned?: PrunedRecords;
}

/** Read as of one head. */
export interface SessionRead {
  readonly head: number;
  readonly floor: number;
  readonly rows: readonly StoredRow[];
}

export interface ListRequest {
  /** Compared against last activity. */
  readonly before: number;
  readonly limit: number;
  /** Forks are always listed. */
  readonly delegates: boolean;
}

export interface SessionClaim {
  /** Strictly greater than any epoch the store gave before for the session. */
  readonly epoch: number;
  readonly head: number;
}

export interface StoreCloseBound {
  readonly timeoutMs?: number;
  readonly signal?: AbortSignal;
}

/**
 * An `append` commits all its rows or none, guarded first by the epoch (`CoreErrors.SESSION_FENCED`), then
 * by the head (`CoreErrors.SESSION_WRITE_CONFLICT`). The head keeps the log linear; the epoch stops a stale
 * owner whose head still matches from appending after a takeover. `claim` is unconditional, so the fence
 * gives safety, not mutual exclusion; leases and routing are the deployment's job.
 */
export interface RecordStore {
  /** Partitions minted session ids are placed across; 1 for a store that does not partition. */
  readonly slots: number;

  /** Reads the head in the same step. Fails with `CoreErrors.SESSION_NOT_FOUND` for a session the store does not hold; a leasing store may refuse with `CoreErrors.SESSION_BUSY`. */
  claim(sessionId: string): Promise<SessionClaim>;
  /**
   * Called once per turn after its final commit, never for a failed claim; a superseded epoch
   * releases nothing, nor does one already released. A claim the log makes with no open (an
   * admission, attempt, settlement, halt, save or resume claim) is released once its write commits
   * or is refused, or at once when it writes nothing. The fence is the epoch, not the lease: an
   * append under the latest epoch commits whether or not its lease is still held.
   */
  release?(sessionId: string, epoch: number): Promise<void>;
  /** Writes nothing when the id is already held. */
  create(session: NewSession): Promise<{ readonly meta: SessionMeta; readonly created: boolean }>;
  meta(sessionId: string): Promise<SessionMeta | undefined>;
  /** Direct branches only, oldest first; `[]` for an unknown session. */
  branches(sessionId: string): Promise<SessionMeta[]>;
  /** Most recently active first. */
  list(ownerId: string, request: ListRequest): Promise<SessionMeta[]>;
  title(sessionId: string, title: string): Promise<void>;
  /** Deletes delegate branches transitively, never forks. Returns every id it deleted. */
  delete(sessionId: string): Promise<string[]>;

  read(sessionId: string): Promise<SessionRead | undefined>;
  /** Fails with `CoreErrors.SESSION_NOT_FOUND` for a session the store does not hold. */
  append(sessionId: string, request: AppendRequest): Promise<Appended>;
  /** Fails with `CoreErrors.SESSION_NOT_FOUND` for a session the store does not hold, and when the facts it would copy were pruned. */
  fork(sessionId: string, throughSeq: number, newId: string): Promise<SessionMeta>;

  /** Least recently active first. */
  pendingSessions(): Promise<string[]>;

  /** Restricted to `liveIds`, best first; the store decides how to match plain-text `query`. */
  search?(sessionId: string, query: string, liveIds: readonly EntryId[], limit: number): Promise<SearchHit[]>;

  /**
   * Called once, last, under `closeTimeoutMs`; a close that outlives it is detached. Omit it to let
   * the store outlive the harness. Resolves to the report carried on `HarnessClosed.store`.
   */
  close?(bound?: StoreCloseBound): Promise<unknown>;
}
