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

import { Database, isPrimaryKeyViolation } from './sqlite.js';
import type { Statement } from './sqlite.js';
import { existsSync, mkdirSync, readFileSync, renameSync, rmSync } from 'node:fs';
import { writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { CoreErrors, toRuntimeError } from '../core/index.js';
import type { Appended, AppendRequest, BranchKind, BranchOrigin, ListRequest, EntryId, NewSession, PrunedRecords, RecordStore, SearchableText, SearchHit, SessionClaim, SessionMeta, SessionRead } from '../core/index.js';
import { timeout } from '../runtime/index.js';
import type { Blobs } from './blobs.js';
import { readChanges, validChangesRequest } from './change-feed.js';
import type { Change, ChangesOptions, ChangesPage, ChangesRequest, UnreadableCause } from './change-feed.js';
import { NO_BLOB } from './blobs.js';
import { SessionErrors, sessionFenced, sessionNotFound, sessionRecordsPruned, writeConflict } from './errors.js';
import { takeImage } from './image-worker.js';
import type { TakenImage } from './image-worker.js';
import { slotOf, slotForOwner } from './ids.js';
import { lineageOf } from './lineage.js';
import type { Lineage, LineageColumns } from './lineage.js';

const IN_MEMORY = ':memory:';

/** A file at any other version or page size is refused, never migrated. */
const SLOT_SCHEMA = `
  CREATE TABLE sessions (
    session_id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    harness_id TEXT NOT NULL,
    title TEXT,
    created_at INTEGER NOT NULL,
    last_activity INTEGER NOT NULL,
    head INTEGER NOT NULL DEFAULT 0,
    pending INTEGER NOT NULL DEFAULT 0,
    floor INTEGER NOT NULL DEFAULT 1,
    floored_at INTEGER NOT NULL DEFAULT 0,
    owner_epoch INTEGER NOT NULL DEFAULT 0,
    branch_kind TEXT,
    origin_session_id TEXT,
    origin_seq INTEGER,
    origin_action_id TEXT,
    CHECK ((branch_kind IS NULL) = (origin_session_id IS NULL) AND (branch_kind IS NULL) = (origin_seq IS NULL) AND (branch_kind IS NOT NULL OR origin_action_id IS NULL))
  );
  CREATE INDEX sessions_by_owner ON sessions (owner_id, last_activity DESC);
  CREATE INDEX sessions_listed_by_owner ON sessions (owner_id, last_activity DESC) WHERE branch_kind IS NOT 'delegate';
  CREATE INDEX sessions_by_origin ON sessions (origin_session_id);
  CREATE TABLE records (
    session_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL,
    stored TEXT NOT NULL,
    PRIMARY KEY (session_id, seq)
  ) WITHOUT ROWID;
  CREATE VIRTUAL TABLE entry_text USING fts5(text, session_id UNINDEXED, id UNINDEXED, seq UNINDEXED, kind UNINDEXED);
  CREATE TABLE text_rows (
    session_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    id TEXT NOT NULL,
    text_rowid INTEGER NOT NULL,
    PRIMARY KEY (session_id, seq, text_rowid)
  ) WITHOUT ROWID;
  CREATE INDEX text_rows_by_id ON text_rows (session_id, id);
  CREATE TABLE changes (
    pos INTEGER NOT NULL,
    session_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    from_seq INTEGER,
    to_seq INTEGER,
    at INTEGER NOT NULL
  );
  CREATE INDEX changes_by_pos ON changes (pos);
  CREATE INDEX changes_by_session ON changes (session_id);
  CREATE INDEX changes_tombstones ON changes (at) WHERE kind = 'deleted';
  CREATE TABLE meta (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL
  ) WITHOUT ROWID;
  INSERT INTO meta (key, value) VALUES ('epoch', 0), ('head', 0), ('tombstones_purged_through', 0);
`;

export const SLOT_SCHEMA_VERSION = 1;

/** Part of the schema. At 4 KB an answer or spine record spills to overflow pages and a cold read pays a seek per page. */
export const SLOT_PAGE_SIZE = 16_384;

// page_size applies only before the first table and before WAL. 1 MB cache (64 × 16 KB pages)
// keeps per-slot memory bounded when many slots are open.
const PRAGMAS = `
  PRAGMA page_size = ${SLOT_PAGE_SIZE};
  PRAGMA journal_mode = WAL;
  PRAGMA synchronous = NORMAL;
  PRAGMA cache_size = -1024;
`;

/** A half-made or foreign file is not new: it is closed untouched and refused. */
function openSlotFile(path: string): Database {
  const db = new Database(path);

  try {
    // Read version, table count and page size in one snapshot: without a read transaction, a
    // concurrent process committing SLOT_SCHEMA between the first two queries leaves version === 0
    // beside tables > 0 and triggers a false SLOT_SCHEMA_MISMATCH.
    const { version, tables, pageSize } = db.inTransaction(() => ({
      version: db.getOnce<{ user_version: number }, []>('PRAGMA user_version')!.user_version,
      tables: db.getOnce<{ count: number }, []>('SELECT COUNT(*) AS count FROM sqlite_master')!.count,
      pageSize: db.getOnce<{ page_size: number }, []>('PRAGMA page_size')!.page_size,
    }), { deferred: true });

    if (version !== SLOT_SCHEMA_VERSION && (version !== 0 || tables > 0)) {
      throw SessionErrors.SLOT_SCHEMA_MISMATCH.create(
        `slot file ${path} is at schema version ${version}; this kernel reads only version ${SLOT_SCHEMA_VERSION}. Delete the file and any image of it so the slot is rebuilt`,
        { path, found: version, expected: SLOT_SCHEMA_VERSION },
      );
    }

    if (version === SLOT_SCHEMA_VERSION && pageSize !== SLOT_PAGE_SIZE) {
      throw SessionErrors.SLOT_SCHEMA_MISMATCH.create(
        `slot file ${path} has ${pageSize}-byte pages; this kernel reads only ${SLOT_PAGE_SIZE}-byte pages. Delete the file and any image of it so the slot is rebuilt`,
        { path, foundPageSize: pageSize, expectedPageSize: SLOT_PAGE_SIZE },
      );
    }

    db.exec(PRAGMAS);

    if (version === 0) {
      // Acquire the write lock before re-checking user_version so two processes opening a brand-new
      // slot file simultaneously do not both run SLOT_SCHEMA against the same database.
      db.inTransaction(() => {
        const current = db.getOnce<{ user_version: number }, []>('PRAGMA user_version')!.user_version;

        if (current === 0) {
          db.exec(SLOT_SCHEMA);
          db.exec(`PRAGMA user_version = ${SLOT_SCHEMA_VERSION}`);
        }
      });
    }

    return db;
  }
  catch (error) {
    db.close();
    throw error;
  }
}

type ConversationRow = LineageColumns & {
  session_id: string;
  owner_id: string;
  harness_id: string;
  title: string | null;
  created_at: number;
  last_activity: number;
  head: number;
  pending: number;
  floor: number;
  floored_at: number;
  owner_epoch: number;
};

function metaOf(row: ConversationRow): SessionMeta {
  return {
    sessionId: row.session_id,
    ownerId: row.owner_id,
    harnessId: row.harness_id,
    title: row.title ?? undefined,
    createdAt: row.created_at,
    lastActivity: row.last_activity,
    head: row.head,
    floor: row.floor,
    pending: row.pending,
    ...lineageOf(row),
  };
}

interface RecordRow {
  seq: number;
  kind: string;
  stored: string;
}

const SNIPPET_TOKENS = 12;

/** FTS operators in the input are text, never syntax; a one-character word matches almost everything, so it is dropped. */
function ftsQuery(query: string): string | undefined {
  const terms = query.match(/[\p{L}\p{N}_]{2,}/gu);

  return terms ? terms.map((term) => `"${term}"`).join(' OR ') : undefined;
}

/** What `slots/<n>/current` holds. */
export interface SlotImagePointer {
  readonly key: string;
  readonly epoch: number;
  readonly head: number;
  readonly lineage: number;
}

function parsePointer(bytes: Uint8Array): SlotImagePointer {
  const parsed: unknown = JSON.parse(new TextDecoder().decode(bytes));

  if (typeof parsed !== 'object' || parsed === null) {
    throw new Error('slot image pointer is not an object');
  }

  const { key, epoch, head, lineage } = parsed as Record<string, unknown>;

  if (typeof key !== 'string' || !Number.isInteger(epoch) || !Number.isInteger(head) || !Number.isInteger(lineage)) {
    throw new Error('slot image pointer is missing key, epoch, head, or lineage');
  }

  return { key, epoch: epoch as number, head: head as number, lineage: lineage as number };
}

/** 48 random bits: a safe integer, so it lives in `meta.value` and survives JSON. */
function newLineage(): number {
  const bytes = crypto.getRandomValues(new Uint8Array(6));

  return bytes.reduce((value, byte) => value * 256 + byte, 0);
}

/** Runs before the rename, so no file ever runs under the image's lineage; opened bare, so no epoch is claimed. */
function startLineage(path: string, pointer: SlotImagePointer): void {
  const db = new Database(path);

  try {
    db.inTransaction(() => {
      db.runOnce('INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)', 'lineage', newLineage());
      db.runOnce('INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)', 'restored_from', pointer.lineage);
      db.runOnce('INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)', 'restored_at', pointer.head);
    });
  }
  finally {
    db.close();
  }
}

function pointerKey(index: number): string {
  return `slots/${index}/current`;
}

function imageKey(index: number, epoch: number, head: number): string {
  return `slots/${index}/${epoch}-${head}.db`;
}

const IMAGE_KEY = /^slots\/\d+\/(\d+)-(\d+)\.db$/;

function parseImageKey(key: string): { epoch: number; head: number } | undefined {
  const match = IMAGE_KEY.exec(key);

  return match ? { epoch: Number(match[1]), head: Number(match[2]) } : undefined;
}

function isOlderImage(image: { epoch: number; head: number }, than: SlotImagePointer): boolean {
  return image.epoch < than.epoch || (image.epoch === than.epoch && image.head < than.head);
}

export type SlotImageResult =
  | { readonly kind: 'imaged'; readonly slot: number; readonly key: string }
  | { readonly kind: 'fenced'; readonly slot: number; readonly epoch: number; readonly claimedBy: number }
  | { readonly kind: 'failed'; readonly slot: number; readonly error: unknown };

/** Ids, counts and keys only. After `fenced`, this log's writes to the slot are refused until the handle is closed. */
export type SlotEvent =
  | { readonly kind: 'claimed'; readonly slot: number; readonly epoch: number }
  | { readonly kind: 'restored'; readonly slot: number; readonly key: string; readonly epoch: number; readonly head: number }
  | { readonly kind: 'imaged'; readonly slot: number; readonly key: string }
  | { readonly kind: 'fenced'; readonly slot: number; readonly epoch: number; readonly claimedBy: number }
  /** An image whose result is `failed`; a fence reports `fenced`. */
  | { readonly kind: 'image failed'; readonly slot: number; readonly code: string; readonly error: string }
  | { readonly kind: 'images pruned'; readonly slot: number; readonly keys: readonly string[] }
  | { readonly kind: 'branched'; readonly slot: number; readonly sessionId: string; readonly branch: BranchKind; readonly origin: BranchOrigin }
  /** A stored feed row the read could not parse; the page carries a `gap` in its place. Repeats on every read that reaches it. */
  | { readonly kind: 'change unreadable'; readonly slot: number; readonly position: number; readonly sessionId: string; readonly rowKind: string; readonly cause: UnreadableCause }
  /** An `observe` listener threw and was removed, as `harness.observe` drops a throwing listener. */
  | { readonly kind: 'observer dropped'; readonly slot: number; readonly error: string };

/** Bounds each `Blobs` call, so a hung sink cannot hold a slot open or a shutdown back. */
export interface BlobsBound {
  /** Default 30 s. */
  timeoutMs?: number;
  signal?: AbortSignal;
}

/** Without blobs, `images` is empty: the local delete is the whole erasure. */
export interface Erased {
  readonly sessions: readonly string[];
  readonly images: readonly string[];
}

export interface PruneImagesOptions extends BlobsBound {
  /** Older images to leave beyond the pointer's current one, newest first. */
  keep: number;
}

const DEFAULT_BLOB_TIMEOUT_MS = 30_000;
// Each slot's pointer swap is independent of the others.
const BLOB_CONCURRENCY = 4;
// Reads only: a write must always look, or it would create an empty slot over an image published inside the window.
const RESTORE_MISS_TTL_MS = 5_000;

async function inParallel<T, R>(items: readonly T[], limit: number, run: (item: T) => Promise<R>): Promise<R[]> {
  const results: R[] = new Array<R>(items.length);
  let next = 0;
  let failed = false;

  async function worker(): Promise<void> {
    while (!failed && next < items.length) {
      const i = next;
      next += 1;

      try {
        results[i] = await run(items[i]!);
      }
      catch (error) {
        failed = true;
        throw error;
      }
    }
  }

  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));

  return results;
}

/** The call itself is not cancelled: `Blobs` takes no signal. */
function bounded<T>(bound: BlobsBound | undefined, work: () => Promise<T>): Promise<T> {
  return timeout(work, bound?.timeoutMs ?? DEFAULT_BLOB_TIMEOUT_MS, { signal: bound?.signal, reason: SessionErrors.BLOB_TIMEOUT.code });
}

const SMALL_SEARCH_LIMIT = 16;
const EXTRA_CANDIDATES = 2;
const RECENT_SEARCH_IDS = 64;

function searchSql(filter: string): string {
  return `
    SELECT seq, id, kind, snippet(entry_text, 0, '', '', '…', ${SNIPPET_TOKENS}) AS snippet
    FROM entry_text
    WHERE entry_text MATCH ? AND session_id = ? ${filter}
    ORDER BY bm25(entry_text)
    LIMIT ?
  `;
}

const CANDIDATES_SQL = searchSql('');
const SEARCH_SQL = searchSql('AND id IN (SELECT value FROM json_each(?))');

// Spelled as `sessions_listed_by_owner`'s own WHERE: SQLite uses a partial index only when the
// query's WHERE implies it, and a bound flag never does.
const LIST_SQL = "SELECT * FROM sessions WHERE owner_id = ?1 AND last_activity < ?2 AND branch_kind IS NOT 'delegate' ORDER BY last_activity DESC LIMIT ?3";

const LIST_WITH_DELEGATES_SQL = 'SELECT * FROM sessions WHERE owner_id = ?1 AND last_activity < ?2 ORDER BY last_activity DESC LIMIT ?3';

interface ChangeRowInsert {
  readonly position: number;
  readonly sessionId: string;
  readonly kind: Change['kind'];
  readonly at: number;
  readonly fromSeq?: number;
  readonly toSeq?: number;
}

const CUT_THROUGH_SQL = `
  SELECT MAX(pos) AS through FROM changes
  WHERE session_id = ?1 AND (kind = 'gap' OR (kind = 'records' AND from_seq < ?2))
`;

type BatchedOp =
  | {
    readonly kind: 'create';
    readonly session: NewSession;
    readonly resolve: (value: { meta: SessionMeta; created: boolean }) => void;
    readonly reject: (error: unknown) => void;
  }
  | {
    readonly kind: 'claim';
    readonly sessionId: string;
    readonly resolve: (value: SessionClaim) => void;
    readonly reject: (error: unknown) => void;
  }
  | {
    readonly kind: 'commit';
    readonly sessionId: string;
    readonly request: AppendRequest;
    readonly resolve: (value: { position: number; pruned: PrunedRecords | undefined }) => void;
    readonly reject: (error: unknown) => void;
  };

type OpOutcome<T = unknown> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: unknown };

/** `db.query()` prepares once per SQL string and caches; hot-path statements are pre-bound on open. */
class Slot {
  readonly index: number;
  readonly db: Database;
  readonly epoch: number;
  /** Redrawn by a restore, so two copies that could have grown apart never pass for one. */
  readonly lineage: number;
  readonly restoredFrom: number | undefined;
  /** The position through which this file's history and its source image's are one. */
  readonly restoredAt: number | undefined;
  /** Once set, this handle writes nothing. */
  fencedBy: number | undefined;
  /** The head this handle last saw the pointer hold, so an unchanged slot images with no `Blobs` call. The epoch is the handle's own. */
  imaged: { head: number; key: string } | undefined;
  private readonly report: (event: SlotEvent) => void;
  private readonly now: () => number;
  private readonly tombstoneRetentionMs: number;
  private readonly retention: Retention;
  /**
   * Lets a commit with nothing expired skip the purge. May be early, never late: after a purge it
   * is re-read outside the purge's transaction, which can roll back.
   */
  private oldestTombstoneAt: number | undefined;
  private oldestTombstoneStale = false;

  // Pre-bound statements for the per-turn hot path (skips Map lookup on every call).
  private readonly stmtSessionRow: Statement<ConversationRow, [string]>;
  private readonly stmtClaim: Statement<{ owner_epoch: number; head: number }, [string, number]>;
  private readonly stmtReadRecords: Statement<RecordRow, [string, number]>;
  private readonly stmtUpdateSession: Statement<{ floor: number }, [number, number, number, string, number, number, number]>;
  private readonly stmtInsertRecord: Statement<unknown, [string, number, string, string]>;
  private readonly stmtIndexText: Statement<unknown, [string, string, string, number, string]>;
  private readonly stmtIndexTextRow: Statement<unknown, [string, number, string]>;
  private readonly stmtAdvanceHead: Statement<{ value: number }, []>;
  private readonly stmtInsertChange: Statement<unknown, [number, string, string, number | null, number | null, number]>;
  private readonly stmtMeta: Statement<{ value: number }, [string]>;

  // Microtask group-commit queue: concurrent async writes on one slot share a single WAL commit.
  private pendingOps: BatchedOp[] = [];
  private batchScheduled = false;

  constructor(index: number, path: string, slots: number, report: (event: SlotEvent) => void, now: () => number, tombstoneRetentionMs: number, retention: Retention, epochFloor: number) {
    this.index = index;
    this.report = report;
    this.now = now;
    this.tombstoneRetentionMs = tombstoneRetentionMs;
    this.retention = retention;
    this.db = openSlotFile(path);

    try {
      this.stmtSessionRow = this.db.query<ConversationRow, [string]>('SELECT * FROM sessions WHERE session_id = ?');
      this.stmtClaim = this.db.query<{ owner_epoch: number; head: number }, [string, number]>(
        "UPDATE sessions SET owner_epoch = owner_epoch + 1 WHERE session_id = ? AND (SELECT value FROM meta WHERE key = 'epoch') = ? RETURNING owner_epoch, head",
      );
      this.stmtReadRecords = this.db.query<RecordRow, [string, number]>('SELECT seq, kind, stored FROM records WHERE session_id = ? AND seq >= ? ORDER BY seq');
      this.stmtUpdateSession = this.db.query<{ floor: number }, [number, number, number, string, number, number, number]>(
        "UPDATE sessions SET head = ?, last_activity = ?, pending = ? WHERE session_id = ? AND owner_epoch = ? AND head = ? AND (SELECT value FROM meta WHERE key = 'epoch') = ? RETURNING floor",
      );
      this.stmtInsertRecord = this.db.query('INSERT INTO records (session_id, seq, kind, stored) VALUES (?, ?, ?, ?)');
      this.stmtIndexText = this.db.query('INSERT INTO entry_text (text, session_id, id, seq, kind) VALUES (?, ?, ?, ?, ?)');
      this.stmtIndexTextRow = this.db.query('INSERT INTO text_rows (session_id, seq, id, text_rowid) VALUES (?, ?, ?, last_insert_rowid())');
      this.stmtAdvanceHead = this.db.query<{ value: number }, []>("UPDATE meta SET value = value + 1 WHERE key = 'head' RETURNING value");
      this.stmtInsertChange = this.db.query('INSERT INTO changes (pos, session_id, kind, from_seq, to_seq, at) VALUES (?, ?, ?, ?, ?, ?)');
      this.stmtMeta = this.db.query<{ value: number }, [string]>('SELECT value FROM meta WHERE key = ?');

      const init = this.db.inTransaction(() => {
        this.requireSlotCount(slots);
        // Always one past the file's, so two handles on one disk still fence each other at an equal floor.
        const epoch = this.db.getOnce<{ value: number }, [number]>("UPDATE meta SET value = MAX(value + 1, ?) WHERE key = 'epoch' RETURNING value", epochFloor)!.value;
        this.db.runOnce("INSERT OR IGNORE INTO meta (key, value) VALUES ('lineage', ?)", newLineage());

        return {
          epoch,
          lineage: this.stmtMeta.get('lineage')!.value,
          restoredFrom: this.restoredMeta('restored_from'),
          restoredAt: this.restoredMeta('restored_at'),
          oldestTombstoneAt: this.readOldestTombstone(),
        };
      });

      this.epoch = init.epoch;
      this.lineage = init.lineage;
      this.restoredFrom = init.restoredFrom;
      this.restoredAt = init.restoredAt;
      this.oldestTombstoneAt = init.oldestTombstoneAt;
    }
    catch (error) {
      this.db.close();
      throw error;
    }
  }

  private scheduleBatch(): void {
    if (this.batchScheduled) {
      return;
    }

    this.batchScheduled = true;
    queueMicrotask(() => {
      this.flushBatch();
    });
  }

  /** Flushes any queued microtask-batched writes synchronously so readers always see linearizable state. */
  flushBatch(): void {
    if (this.pendingOps.length === 0) {
      return;
    }

    const ops = this.pendingOps;
    this.pendingOps = [];
    this.batchScheduled = false;

    if (ops.length === 1) {
      this.runSingleOp(ops[0]!);
      return;
    }

    const outcomes: OpOutcome[] = new Array<OpOutcome>(ops.length);

    try {
      this.db.inTransaction(() => {
        for (let i = 0; i < ops.length; ++i) {
          const op = ops[i]!;

          // Domain refusals are checked before any SQL write and returned as values. Any SQLite
          // error during a write escapes un-caught so the shared transaction rolls back atomically
          // (no partial create, no autocommit leak after auto-rollback) and replays individually.
          if (op.kind === 'claim') {
            outcomes[i] = this.execClaim(op.sessionId);
          }
          else if (op.kind === 'create') {
            outcomes[i] = this.execCreate(op.session);
          }
          else {
            outcomes[i] = this.execCommit(op.sessionId, op.request);
          }
        }
      });
    }
    catch {
      // An unexpected write-phase failure rolled back the batch; mark tombstone cache stale in case
      // a rolled-back op mutated it, then replay each op individually so one failing write never
      // takes down another session's commit.
      this.oldestTombstoneStale = true;

      for (const op of ops) {
        this.runSingleOp(op);
      }
      return;
    }

    for (let i = 0; i < ops.length; ++i) {
      this.settleOp(ops[i]!, outcomes[i]!);
    }
  }

  private settleOp(op: BatchedOp, outcome: OpOutcome): void {
    if (outcome.ok) {
      (op.resolve as (value: unknown) => void)(outcome.value);
    }
    else {
      op.reject(outcome.error);
    }
  }

  private execClaim(sessionId: string): OpOutcome<SessionClaim> {
    if (this.fencedBy !== undefined) {
      return { ok: false, error: toSessionFence(sessionId, this.fencedError(this.fencedBy)) };
    }

    const claimed = this.stmtClaim.get(sessionId, this.epoch);

    if (!claimed) {
      const fenceError = this.writableError();

      return { ok: false, error: toSessionFence(sessionId, fenceError ?? sessionNotFound(sessionId)) };
    }

    return { ok: true, value: { epoch: claimed.owner_epoch, head: claimed.head } };
  }

  private execCreate(session: NewSession): OpOutcome<{ meta: SessionMeta; created: boolean }> {
    const fenceError = this.writableError();

    if (fenceError) {
      return { ok: false, error: fenceError };
    }

    const existing = this.stmtSessionRow.get(session.sessionId);

    if (existing) {
      return { ok: true, value: { meta: metaOf(existing), created: false } };
    }

    return { ok: true, value: this.writeNewSession(session) };
  }

  private execCommit(sessionId: string, request: AppendRequest): OpOutcome<{ position: number; pruned: PrunedRecords | undefined }> {
    const moved = this.tryMoveSession(sessionId, request);

    if (!moved.ok) {
      return { ok: false, error: toSessionFence(sessionId, moved.error) };
    }

    return { ok: true, value: this.writeMovedCommit(sessionId, request, moved.floor) };
  }

  private runSingleOp(op: BatchedOp): void {
    try {
      if (op.kind === 'claim') {
        // One statement on the turn path: no explicit transaction wrapper for a lone claim.
        this.settleOp(op, this.execClaim(op.sessionId));
      }
      else if (op.kind === 'create') {
        this.settleOp(op, this.db.inTransaction(() => this.execCreate(op.session)));
      }
      else {
        this.settleOp(op, this.db.inTransaction(() => this.execCommit(op.sessionId, op.request)));
      }
    }
    catch (error) {
      if (op.kind === 'commit' && isPrimaryKeyViolation(error)) {
        op.reject(writeConflict(op.sessionId, op.request.rows[0]!.seq));
        return;
      }

      op.reject(op.kind === 'create' ? error : toSessionFence(op.sessionId, error));
    }
  }

  createBatched(session: NewSession): Promise<{ meta: SessionMeta; created: boolean }> {
    return new Promise((resolve, reject) => {
      this.pendingOps.push({ kind: 'create', session, resolve, reject });
      this.scheduleBatch();
    });
  }

  claimBatched(sessionId: string): Promise<SessionClaim> {
    return new Promise((resolve, reject) => {
      this.pendingOps.push({ kind: 'claim', sessionId, resolve, reject });
      this.scheduleBatch();
    });
  }

  commitBatched(sessionId: string, request: AppendRequest): Promise<{ position: number; pruned: PrunedRecords | undefined }> {
    const { rows } = request;

    if (rows.length === 0 || rows[0]!.seq !== request.expectedHead + 1 || rows.some((row, i) => row.seq !== rows[0]!.seq + i)) {
      return Promise.reject(new RangeError(`rows for ${sessionId} must be contiguous from ${request.expectedHead + 1}`));
    }

    return new Promise((resolve, reject) => {
      this.pendingOps.push({ kind: 'commit', sessionId, request, resolve, reject });
      this.scheduleBatch();
    });
  }

  private readOldestTombstone(): number | undefined {
    return this.db.query<{ at: number | null }, []>("SELECT min(at) AS at FROM changes WHERE kind = 'deleted'").get()?.at ?? undefined;
  }

  sessionRow(sessionId: string): ConversationRow | null {
    this.flushBatch();
    return this.stmtSessionRow.get(sessionId);
  }

  private insertConversation(sessionId: string, harnessId: string, ownerId: string, at: number, lineage?: Lineage): void {
    this.db.query('INSERT INTO sessions (session_id, owner_id, harness_id, created_at, last_activity, head, branch_kind, origin_session_id, origin_seq, origin_action_id) VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?)')
      .run(sessionId, ownerId, harnessId, at, at, lineage?.branch ?? null, lineage?.origin.sessionId ?? null, lineage?.origin.seq ?? null, lineage?.origin.actionId ?? null);
  }

  private writeNewSession(session: NewSession): { meta: SessionMeta; created: boolean } {
    const { sessionId, harnessId, ownerId, createdAt, branch, origin } = session;
    const lineage = branch && origin ? { branch, origin } : undefined;

    this.insertConversation(sessionId, harnessId, ownerId, createdAt, lineage);
    const position = this.bumpHead();

    if (lineage) {
      this.insertChange({ position, sessionId, kind: 'branched', at: createdAt });
    }

    const meta: SessionMeta = {
      sessionId,
      ownerId,
      harnessId,
      title: undefined,
      createdAt,
      lastActivity: createdAt,
      head: 0,
      floor: 1,
      pending: 0,
      ...(lineage ? { branch: lineage.branch, origin: lineage.origin } : {}),
    };

    return { meta, created: true };
  }

  /** A fork outlives its origin, but a deleted origin lists nothing. */
  branches(sessionId: string): ConversationRow[] {
    this.flushBatch();

    if (!this.stmtSessionRow.get(sessionId)) {
      return [];
    }

    return this.db.query<ConversationRow, [string]>('SELECT * FROM sessions WHERE origin_session_id = ? ORDER BY created_at, session_id').all(sessionId);
  }

  /** Two indexed reads, whatever the log's age. */
  read(sessionId: string): SessionRead | undefined {
    this.flushBatch();
    const row = this.stmtSessionRow.get(sessionId);

    if (!row) {
      return undefined;
    }

    const rows = this.stmtReadRecords.all(sessionId, row.floor);

    return { head: row.head, floor: row.floor, rows };
  }

  /** A newer epoch in the file means another log opened the slot; a write here would fold against state it cannot see. */
  private writableError(): Error | undefined {
    if (this.fencedBy !== undefined) {
      return this.fencedError(this.fencedBy);
    }

    const claimed = this.stmtMeta.get('epoch')!.value;

    if (claimed !== this.epoch) {
      return this.fence(claimed);
    }

    return undefined;
  }

  private assertWritable(): void {
    const error = this.writableError();

    if (error) {
      throw error;
    }
  }

  /** Refuses every later write through this handle; reported once per claim found. */
  fence(claimedBy: number): Error {
    if (this.fencedBy !== claimedBy) {
      this.fencedBy = claimedBy;
      this.report({ kind: 'fenced', slot: this.index, epoch: this.epoch, claimedBy });
    }

    return this.fencedError(claimedBy);
  }

  fencedError(claimedBy: number): Error {
    return SessionErrors.SLOT_FENCED.create(`slot ${this.index} was claimed by epoch ${claimedBy}; this log holds epoch ${this.epoch}`, { slot: this.index, epoch: this.epoch, claimedBy });
  }

  private tryMoveSession(sessionId: string, request: AppendRequest): { readonly ok: true; readonly floor: number } | { readonly ok: false; readonly error: Error } {
    if (this.fencedBy !== undefined) {
      return { ok: false, error: this.fencedError(this.fencedBy) };
    }

    const { rows, expectedHead, pending, at } = request;
    const head = rows[rows.length - 1]!.seq;
    const moved = this.stmtUpdateSession.get(head, at, pending, sessionId, request.epoch, expectedHead, this.epoch);

    if (!moved) {
      try {
        this.assertWritable();
      }
      catch (error) {
        return { ok: false, error: error as Error };
      }

      return { ok: false, error: this.refusal(sessionId, request.epoch, rows[0]!.seq) };
    }

    return { ok: true, floor: moved.floor };
  }

  private writeMovedCommit(sessionId: string, request: AppendRequest, currentFloor: number): { position: number; pruned: PrunedRecords | undefined } {
    const { rows, floor, at } = request;
    const head = rows[rows.length - 1]!.seq;

    for (const staged of rows) {
      this.stmtInsertRecord.run(sessionId, staged.seq, staged.kind, staged.stored);

      if (staged.unindex && staged.unindex.length > 0) {
        this.unindexText(sessionId, staged.unindex);
      }

      if (staged.searchable) {
        for (const indexed of staged.searchable) {
          this.indexText(sessionId, staged.seq, indexed);
        }
      }
    }

    const position = this.bumpHead();
    this.insertChange({ position, sessionId, kind: 'records', at, fromSeq: rows[0]!.seq, toSeq: head });
    const pruned = floor === undefined ? undefined : this.moveFloor(sessionId, currentFloor, floor, head, at);

    return { position, pruned };
  }

  /** Read only on refusal. Ownership before head: the epoch keeps ownership right, the head keeps the log linear. */
  private refusal(sessionId: string, epoch: number, seq: number): Error {
    const row = this.stmtSessionRow.get(sessionId);

    if (!row) {
      return sessionNotFound(sessionId);
    }

    return epoch !== row.owner_epoch ? sessionFenced(sessionId, epoch, row.owner_epoch) : writeConflict(sessionId, seq);
  }

  /** `floored_at` keeps the head that moved the floor: a fork before it would copy a spine the floor no longer describes. */
  private moveFloor(sessionId: string, current: number, floor: number, head: number, at: number): PrunedRecords | undefined {
    if (floor !== current) {
      this.db.query('UPDATE sessions SET floor = ?, floored_at = ? WHERE session_id = ?').run(floor, head, sessionId);
    }

    if (this.retention === 'all') {
      return undefined;
    }

    return this.prune(sessionId, floor, at);
  }

  /**
   * The session's one gap row moves to the highest position cut, so a cursor below it is told and
   * one above is not. The committing change ends at or above the floor, so it is never deleted.
   */
  private prune(sessionId: string, floor: number, at: number): PrunedRecords | undefined {
    const { changes } = this.db.query('DELETE FROM records WHERE session_id = ? AND seq < ?').run(sessionId, floor);

    // A text row lives exactly as long as its record.
    if (changes === 0) {
      return undefined;
    }

    this.db.query('DELETE FROM entry_text WHERE rowid IN (SELECT text_rowid FROM text_rows WHERE session_id = ? AND seq < ?)').run(sessionId, floor);
    this.db.query('DELETE FROM text_rows WHERE session_id = ? AND seq < ?').run(sessionId, floor);

    const through = this.db.query<{ through: number | null }, [string, number]>(CUT_THROUGH_SQL).get(sessionId, floor)!.through;

    if (through !== null) {
      this.db.query("DELETE FROM changes WHERE session_id = ? AND (kind = 'gap' OR (kind = 'records' AND to_seq < ?))").run(sessionId, floor);
      this.insertChange({ position: through, sessionId, kind: 'gap', at, fromSeq: floor });
    }

    return { below: floor, records: changes };
  }

  /** FTS filters its session column only by scanning the slot, so each text rowid is also kept in indexed `text_rows`. */
  private indexText(sessionId: string, seq: number, indexed: SearchableText): void {
    this.stmtIndexText.run(indexed.text, sessionId, indexed.id, seq, indexed.kind);
    this.stmtIndexTextRow.run(sessionId, seq, indexed.id);
  }

  /** By the map's `(session_id, id)` index: `entry_text`'s own id column is unindexed, so deleting by it would scan the slot. */
  private unindexText(sessionId: string, ids: readonly EntryId[]): void {
    const named = JSON.stringify(ids);
    this.db.query('DELETE FROM entry_text WHERE rowid IN (SELECT text_rowid FROM text_rows WHERE session_id = ? AND id IN (SELECT value FROM json_each(?)))').run(sessionId, named);
    this.db.query('DELETE FROM text_rows WHERE session_id = ? AND id IN (SELECT value FROM json_each(?))').run(sessionId, named);
  }

  private insertChange(change: ChangeRowInsert): void {
    this.stmtInsertChange.run(change.position, change.sessionId, change.kind, change.fromSeq ?? null, change.toSeq ?? null, change.at);

    if (change.kind === 'deleted') {
      this.oldestTombstoneAt = Math.min(this.oldestTombstoneAt ?? change.at, change.at);
    }
  }

  meta(key: 'epoch' | 'head' | 'slots' | 'lineage' | 'tombstones_purged_through'): number {
    this.flushBatch();
    return this.stmtMeta.get(key)!.value;
  }

  private restoredMeta(key: 'restored_from' | 'restored_at'): number | undefined {
    return this.stmtMeta.get(key)?.value;
  }

  /** Any pointer but this copy's own, or the exact image it was restored from, is a copy that grew apart. */
  ownsPointer(pointer: SlotImagePointer): boolean {
    return pointer.lineage === this.lineage || (pointer.lineage === this.restoredFrom && pointer.head === this.restoredAt);
  }

  pendingSessions(): { sessionId: string; lastActivity: number }[] {
    this.flushBatch();
    return this.db.query<{ session_id: string; last_activity: number }, []>('SELECT session_id, last_activity FROM sessions WHERE pending > 0 ORDER BY last_activity').all()
      .map((row) => ({ sessionId: row.session_id, lastActivity: row.last_activity }));
  }

  /** Every writing transaction bumps the head, so the purge rides here: the bump already says the image changed. */
  private bumpHead(): number {
    this.purgeTombstones();

    return this.advanceHead();
  }

  private advanceHead(): number {
    return this.stmtAdvanceHead.get()!.value;
  }

  // The watermark only rises: a cursor below any tombstone ever purged may have missed that delete.
  private purgeTombstones(): boolean {
    const cutoff = this.now() - this.tombstoneRetentionMs;

    if (this.oldestTombstoneStale) {
      this.oldestTombstoneAt = this.readOldestTombstone();
      this.oldestTombstoneStale = false;
    }

    if (this.oldestTombstoneAt === undefined || this.oldestTombstoneAt >= cutoff) {
      return false;
    }

    const purged = this.db.query<{ pos: number }, [number]>("DELETE FROM changes WHERE kind = 'deleted' AND at < ? RETURNING pos").all(cutoff);
    this.oldestTombstoneStale = true;

    if (purged.length === 0) {
      return false;
    }

    this.db.query("UPDATE meta SET value = MAX(value, ?) WHERE key = 'tombstones_purged_through'").run(purged.reduce((high, row) => Math.max(high, row.pos), 0));

    return true;
  }

  /**
   * Ahead of an image, which a slot with no writes since would carry expired ids in. Bumps the
   * head only when it purged, so an unchanged slot still images as unchanged.
   */
  expireTombstones(): void {
    this.flushBatch();
    this.db.inTransaction(() => {
      if (this.fencedBy !== undefined || this.stmtMeta.get('epoch')!.value !== this.epoch || !this.purgeTombstones()) {
        return;
      }

      this.advanceHead();
    });
  }

  private requireSlotCount(slots: number): void {
    this.db.runOnce('INSERT OR IGNORE INTO meta (key, value) VALUES (?, ?)', 'slots', slots);
    const stored = this.stmtMeta.get('slots')!.value;

    if (stored !== slots) {
      throw SessionErrors.SLOT_COUNT_MISMATCH.create(`this directory was laid out with ${stored} slots; the log was configured with ${slots}`, { stored, configured: slots });
    }
  }

  search(sessionId: string, match: string, liveIds: readonly EntryId[], limit: number): SearchHit[] {
    this.flushBatch();
    // A staged compaction can leave dead entries in the index until the next commit.
    if (limit <= SMALL_SEARCH_LIMIT) {
      const take = limit + EXTRA_CANDIDATES;
      const candidates = this.db.query<SearchHit, [string, string, number]>(CANDIDATES_SQL).all(match, sessionId, take);
      const hits: SearchHit[] = [];

      for (const row of candidates) {
        const recent = liveIds.length > RECENT_SEARCH_IDS && liveIds.includes(row.id, -RECENT_SEARCH_IDS);

        if (!recent && !liveIds.includes(row.id)) {
          continue;
        }

        hits.push(row);

        if (hits.length === limit) {
          return hits;
        }
      }

      if (candidates.length < take) {
        return hits;
      }
    }

    return this.db.query<SearchHit, [string, string, string, number]>(SEARCH_SQL).all(match, sessionId, JSON.stringify(liveIds), limit);
  }

  /** A consistent copy, WAL included. */
  image(tempPath: string): Uint8Array {
    this.flushBatch();

    try {
      this.db.runOnce('VACUUM INTO ?', tempPath);
      const buf = readFileSync(tempPath);

      return buf.byteOffset === 0 && buf.byteLength === buf.buffer.byteLength
        ? new Uint8Array(buf.buffer)
        : new Uint8Array(buf);
    }
    finally {
      for (const suffix of ['', '-journal', '-wal', '-shm']) {
        rmSync(`${tempPath}${suffix}`, { force: true });
      }
    }
  }

  checkpoint(): void {
    this.flushBatch();
    this.db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
  }

  list(ownerId: string, before: number, limit: number, delegates: boolean): ConversationRow[] {
    this.flushBatch();
    return this.db.query<ConversationRow, [string, number, number]>(delegates ? LIST_WITH_DELEGATES_SQL : LIST_SQL).all(ownerId, before, limit);
  }

  // Every write that changes what an image would hold bumps `head`, or `imageSlot` reads the slot
  // as unchanged and a restore brings back what was deleted. The feed reads the current title, so
  // only the latest title change is kept, and only for a session the slot holds.
  title(sessionId: string, title: string, at: number): void {
    this.flushBatch();
    this.db.inTransaction(() => {
      this.assertWritable();
      const held = this.db.query('UPDATE sessions SET title = ? WHERE session_id = ?').run(title, sessionId).changes > 0;

      if (!held) {
        return;
      }

      const position = this.bumpHead();
      this.db.query("DELETE FROM changes WHERE session_id = ? AND kind = 'title'").run(sessionId);
      this.insertChange({ position, sessionId, kind: 'title', at });
    });
  }

  // The `deleted` change is the feed's tombstone, outliving every other row of the session; a
  // repeated delete keeps the first. Delegate branches go with their origin; a fork stays.
  delete(sessionId: string, at: number): string[] {
    this.flushBatch();
    return this.db.inTransaction((): string[] => {
      this.assertWritable();
      const ids = [sessionId, ...this.delegateBranches(sessionId)];
      const deleted = new Set(this.db.query<{ session_id: string }, [string]>('DELETE FROM sessions WHERE session_id IN (SELECT value FROM json_each(?)) RETURNING session_id')
        .all(JSON.stringify(ids)).map((row) => row.session_id));
      const held = ids.filter((id) => deleted.has(id));

      if (held.length === 0) {
        return [];
      }

      this.dropRows(held);
      const position = this.bumpHead();
      this.db.query('DELETE FROM changes WHERE session_id IN (SELECT value FROM json_each(?))').run(JSON.stringify(held));

      for (const id of held) {
        this.insertChange({ position, sessionId: id, kind: 'deleted', at });
      }

      return held;
    });
  }

  // No tombstone names an erased session: every one in the slot is purged, and the watermark at the
  // erase's own position resets each consumer that could have read one.
  erase(ownerId: string): string[] {
    this.flushBatch();
    return this.db.inTransaction((): string[] => {
      this.assertWritable();
      const erased = this.db.query<{ session_id: string }, [string]>('DELETE FROM sessions WHERE owner_id = ? RETURNING session_id').all(ownerId).map((row) => row.session_id);

      if (erased.length > 0) {
        this.dropRows(erased);
        this.db.query('DELETE FROM changes WHERE session_id IN (SELECT value FROM json_each(?))').run(JSON.stringify(erased));
      }

      const purged = this.db.query("DELETE FROM changes WHERE kind = 'deleted'").run().changes;

      if (erased.length === 0 && purged === 0) {
        return [];
      }

      // Not `bumpHead`: its purge by age has nothing left to take.
      const position = this.advanceHead();
      this.db.query("UPDATE meta SET value = MAX(value, ?) WHERE key = 'tombstones_purged_through'").run(position);
      this.oldestTombstoneStale = true;

      return erased;
    });
  }

  private dropRows(ids: readonly string[]): void {
    const named = JSON.stringify(ids);
    this.db.query('DELETE FROM entry_text WHERE rowid IN (SELECT text_rowid FROM text_rows WHERE session_id IN (SELECT value FROM json_each(?)))').run(named);

    for (const table of ['records', 'text_rows']) {
      this.db.query(`DELETE FROM ${table} WHERE session_id IN (SELECT value FROM json_each(?))`).run(named);
    }
  }

  /** Transitive, parents before children. */
  private delegateBranches(sessionId: string): string[] {
    const children = this.db.query<{ session_id: string }, [string]>("SELECT session_id FROM sessions WHERE origin_session_id = ? AND branch_kind = 'delegate'");
    const found: string[] = [];
    let frontier = [sessionId];

    while (frontier.length > 0) {
      frontier = frontier.flatMap((id) => children.all(id).map((row) => row.session_id));
      found.push(...frontier);
    }

    return found;
  }

  /** A fork copies records, so under `'floor'` a fork point before the commit that moved the floor would read pruned ones. */
  fork(sessionId: string, throughSeq: number, forkId: string, at: number): void {
    this.flushBatch();
    this.db.inTransaction(() => {
      this.assertWritable();
      const row = this.stmtSessionRow.get(sessionId);

      if (!row) {
        throw sessionNotFound(sessionId);
      }

      if (!Number.isInteger(throughSeq) || throughSeq < 0 || throughSeq > row.head) {
        throw new RangeError(`cannot fork ${sessionId} at seq ${throughSeq}: it must be an integer from 0 through its head ${row.head}`);
      }

      if (this.retention === 'floor' && throughSeq < row.floored_at) {
        throw sessionRecordsPruned(sessionId, throughSeq, row.floor);
      }

      // Under 'all' a fork before the floor's last move starts over: its fold raises the floor as each state record says.
      const reachesFloor = throughSeq >= row.floored_at;
      const floor = reachesFloor ? row.floor : 1;
      const flooredAt = reachesFloor ? row.floored_at : 0;

      // A fork's copies of admissions are addressed to the source, so the fork owes nothing (`pending = 0`).
      this.db.query(
        "INSERT INTO sessions (session_id, owner_id, harness_id, created_at, last_activity, head, pending, floor, floored_at, branch_kind, origin_session_id, origin_seq, origin_action_id) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 'fork', ?, ?, NULL)",
      ).run(forkId, row.owner_id, row.harness_id, at, at, throughSeq, floor, flooredAt, sessionId, throughSeq);
      this.db.query('INSERT INTO records (session_id, seq, kind, stored) SELECT ?, seq, kind, stored FROM records WHERE session_id = ? AND seq <= ?').run(forkId, sessionId, throughSeq);
      const texts = this.db.query<SearchableText & { seq: number }, [string, number]>('SELECT t.text, t.id, t.seq, t.kind FROM text_rows m JOIN entry_text t ON t.rowid = m.text_rowid WHERE m.session_id = ? AND m.seq <= ? ORDER BY m.seq')
        .all(sessionId, throughSeq);

      for (const text of texts) {
        this.indexText(forkId, text.seq, text);
      }

      const position = this.bumpHead();
      this.insertChange({ position, sessionId: forkId, kind: 'branched', at });
      this.insertChange({ position, sessionId: forkId, kind: 'records', at, fromSeq: floor, toSeq: throughSeq });
    });
  }

  /**
   * A deferred transaction's first read pins the WAL snapshot without taking a write lock, so
   * another process committing mid-read cannot hand a page no single state of the slot had.
   */
  changes(request: ChangesRequest): ChangesPage {
    this.flushBatch();
    const { page, unreadable } = this.db.inTransaction(() => {
      const bounds = {
        head: this.stmtMeta.get('head')!.value,
        tombstonesPurgedThrough: this.stmtMeta.get('tombstones_purged_through')!.value,
        lineage: this.lineage,
        restoredFrom: this.restoredFrom,
        restoredAt: this.restoredAt,
      };

      return readChanges(this.db, this.index, bounds, request);
    }, { deferred: true });

    for (const row of unreadable) {
      this.report({ kind: 'change unreadable', slot: this.index, position: row.position, sessionId: row.sessionId, rowKind: row.rowKind, cause: row.cause });
    }

    return page;
  }

  private closed = false;

  close(): void {
    if (this.closed) {
      return;
    }

    this.closed = true;
    this.flushBatch();
    this.db.close();
  }
}

type Retention = 'floor' | 'all';

const DEFAULT_TOMBSTONE_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;

export interface SqliteStoreOptions {
  /** `':memory:'` for a throwaway store. */
  dir: string;
  slots?: number;
  now?: () => number;
  /**
   * Default seven days; no value keeps a tombstone forever, since its session id's slot is derived
   * from the user id. Expired ones go at the slot's next write or image; a cursor below gets `reset`.
   */
  tombstoneRetentionMs?: number;
  /** Default `'floor'`: records below the floor are pruned at the commit that moves it. `'all'` keeps every record, so a fork reaches any seq; the slot, its images and restores grow with the history. */
  retention?: Retention;
  /** With it set, a slot whose file is missing locally is restored from its latest image before first use. */
  blobs?: Blobs;
  /**
   * The floor of a slot's epoch, asked each time the slot's handle opens (its first touch, and the
   * first after `closeSlot` or `closeHandles`): the handle takes the larger of it and one past the
   * file's epoch. A deployment hands its lease's epoch here, so lease, slot and image-pointer epochs
   * are one number that only grows. Concurrent first touches may each ask it: the first answer to
   * arrive opens the handle and the others are dropped, so it reads the lease rather than takes it.
   * A non-negative safe integer, or the touch rejects with a `RangeError`. Unset is 0: one past the
   * file's.
   */
  slotEpoch?: (slot: number) => number | Promise<number>;
}

/** `RecordStore` promises one code for a writer that no longer owns the session; other calls keep `SLOT_FENCED`. */
function toSessionFence(sessionId: string, error: unknown): unknown {
  if (!SessionErrors.SLOT_FENCED.is(error)) {
    return error;
  }

  return CoreErrors.SESSION_FENCED.create(error.message, { ...error.details, sessionId, scope: 'slot' });
}

async function epochFloor(slotEpoch: (slot: number) => number | Promise<number>, index: number): Promise<number> {
  const floor = await slotEpoch(index);

  if (!Number.isSafeInteger(floor) || floor < 0) {
    throw new RangeError(`slotEpoch must return a non-negative safe integer, got ${String(floor)} for slot ${index}`);
  }

  return floor;
}

/** Every conversation a user has lives in the user's slot, so a turn's state is local. */
export class SqliteStore implements RecordStore {
  readonly slots: number;
  private readonly dir: string;
  private readonly files: (Slot | undefined)[];
  private readonly now: () => number;
  private readonly tombstoneRetentionMs: number;
  private readonly retention: Retention;
  private readonly blobs: Blobs | undefined;
  private readonly slotEpoch: ((slot: number) => number | Promise<number>) | undefined;
  private readonly restores = new Map<number, Promise<void>>();
  private readonly restoreMisses = new Map<number, number>();
  /** Each slot's latest `imageSlot`, which the next one chains behind. */
  private readonly imaging = new Map<number, Promise<string>>();
  private readonly listeners = new Set<(event: SlotEvent) => void>();

  constructor(options: SqliteStoreOptions) {
    this.dir = options.dir;
    this.slots = options.dir === IN_MEMORY ? 1 : (options.slots ?? 128);
    this.files = new Array<Slot | undefined>(this.slots).fill(undefined);
    this.now = options.now ?? Date.now;
    this.tombstoneRetentionMs = options.tombstoneRetentionMs ?? DEFAULT_TOMBSTONE_RETENTION_MS;
    this.retention = options.retention ?? 'floor';
    this.blobs = options.blobs;
    this.slotEpoch = options.slotEpoch;

    if (this.retention !== 'floor' && this.retention !== 'all') {
      throw new RangeError(`retention must be 'floor' or 'all', got ${String(this.retention)}`);
    }

    if (!Number.isSafeInteger(this.tombstoneRetentionMs) || this.tombstoneRetentionMs < 0) {
      throw new RangeError(`tombstoneRetentionMs must be a non-negative safe integer, got ${this.tombstoneRetentionMs}`);
    }

    if (options.dir !== IN_MEMORY) {
      mkdirSync(options.dir, { recursive: true });
    }
  }

  /**
   * Synchronous, after the fact: a listener that throws is dropped and `observer dropped` is
   * reported to the remaining listeners, without failing the committed operation or hiding the
   * event from them (matching `harness.observe`).
   */
  observe(listener: (event: SlotEvent) => void): () => void {
    this.listeners.add(listener);

    return () => {
      this.listeners.delete(listener);
    };
  }

  /** The host's slot capability: the store is its own slot owner, so nothing is forwarded. */
  get slotOwnership(): SqliteStore {
    return this;
  }

  private readonly closingSlots = new Map<number, { readonly slot: Slot; doneImaging: boolean; promise: Promise<SlotImageResult | undefined> }>();

  get openHandles(): number {
    return this.files.filter(Boolean).length + this.closingSlots.size;
  }

  slotOf(sessionId: string): number {
    return slotOf(sessionId, this.slots);
  }

  /** The slot a new session of the owner lands in. */
  slotForOwner(ownerId: string): number {
    return slotForOwner(ownerId, this.slots);
  }

  async create(session: NewSession): Promise<{ meta: SessionMeta; created: boolean }> {
    const index = this.slotOf(session.sessionId);
    const slot = await this.openSlot(index);
    const { meta, created } = await slot.createBatched(session);

    if (created && session.branch && session.origin) {
      this.report({ kind: 'branched', slot: index, sessionId: session.sessionId, branch: session.branch, origin: session.origin });
    }

    return { meta, created };
  }

  async claim(sessionId: string): Promise<SessionClaim> {
    const slot = await this.openSlot(this.slotOf(sessionId));

    return slot.claimBatched(sessionId);
  }

  async meta(sessionId: string): Promise<SessionMeta | undefined> {
    const slot = await this.openExisting(this.slotOf(sessionId));
    const row = slot?.sessionRow(sessionId);

    return row ? metaOf(row) : undefined;
  }

  async branches(sessionId: string): Promise<SessionMeta[]> {
    const slot = await this.openExisting(this.slotOf(sessionId));

    return slot ? slot.branches(sessionId).map(metaOf) : [];
  }

  async list(ownerId: string, request: ListRequest): Promise<SessionMeta[]> {
    const slot = await this.openExisting(slotForOwner(ownerId, this.slots));

    return slot ? slot.list(ownerId, request.before, request.limit, request.delegates).map(metaOf) : [];
  }

  async title(sessionId: string, title: string): Promise<void> {
    (await this.openSlot(this.slotOf(sessionId))).title(sessionId, title, this.now());
  }

  async delete(sessionId: string): Promise<string[]> {
    return (await this.openSlot(this.slotOf(sessionId))).delete(sessionId, this.now());
  }

  /**
   * Images are whole slots, so the user's slot is imaged and every older image pruned. Retryable: if
   * imaging or pruning fails the rows are already gone, and a retry images the changed head.
   */
  async erase(ownerId: string, bound?: BlobsBound): Promise<Erased> {
    const index = slotForOwner(ownerId, this.slots);
    const sessions = (await this.openSlot(index)).erase(ownerId);

    if (!this.blobs) {
      return { sessions, images: [] };
    }

    await this.imageSlot(index, bound);

    return { sessions, images: await this.pruneImages(index, { keep: 0, ...bound }) };
  }

  async read(sessionId: string): Promise<SessionRead | undefined> {
    const slot = await this.openExisting(this.slotOf(sessionId));

    return slot?.read(sessionId);
  }

  async append(sessionId: string, request: AppendRequest): Promise<Appended> {
    const index = this.slotOf(sessionId);
    const slot = await this.openSlot(index);
    const { position, pruned } = await slot.commitBatched(sessionId, request);

    const committed = { slot: index, position, lineage: slot.lineage };

    return pruned ? { committed, pruned } : { committed };
  }

  async fork(sessionId: string, throughSeq: number, newId: string): Promise<SessionMeta> {
    const index = this.slotOf(sessionId);
    const slot = await this.openSlot(index);
    slot.fork(sessionId, throughSeq, newId, this.now());
    this.report({ kind: 'branched', slot: index, sessionId: newId, branch: 'fork', origin: { sessionId, seq: throughSeq } });

    return metaOf(slot.sessionRow(newId)!);
  }

  /**
   * Least recently active first. Without `slot`, every slot is scanned. A slot with no file here
   * and no image to restore holds nothing, so the scan skips it rather than create it.
   */
  async pendingSessions(slot?: number): Promise<string[]> {
    if (slot === undefined) {
      const perSlot = await inParallel(Array.from({ length: this.slots }, (_, index) => index), BLOB_CONCURRENCY, (index) => this.pendingIn(index));

      return perSlot.flat().sort((a, b) => a.lastActivity - b.lastActivity).map((pending) => pending.sessionId);
    }

    this.requireSlotIndex(slot);

    return (await this.pendingIn(slot)).map((pending) => pending.sessionId);
  }

  private async pendingIn(index: number): Promise<{ sessionId: string; lastActivity: number }[]> {
    const slot = await this.openExisting(index);

    return slot ? slot.pendingSessions() : [];
  }

  private requireSlotIndex(slot: number): void {
    if (!Number.isInteger(slot) || slot < 0 || slot >= this.slots) {
      throw new RangeError(`Invalid slot: ${String(slot)} (this store has ${this.slots})`);
    }
  }

  async search(sessionId: string, query: string, liveIds: readonly EntryId[], limit: number): Promise<SearchHit[]> {
    if (limit <= 0 || liveIds.length === 0) {
      return [];
    }

    const match = ftsQuery(query);

    if (!match) {
      return [];
    }

    const slot = await this.openExisting(this.slotOf(sessionId));

    return slot ? slot.search(sessionId, match, liveIds, limit) : [];
  }

  /** At-least-once: a consumer applies a change by `(sessionId, seq)` and keeps its own cursor. */
  async changes(slot: number, options: ChangesOptions): Promise<ChangesPage> {
    const request = validChangesRequest(slot, this.slots, options);

    return (await this.openSlot(slot)).changes(request);
  }

  /** The next touch re-opens the file, as after a process restart. */
  closeHandles(): void {
    for (const [i, slot] of this.files.entries()) {
      slot?.close();
      this.files[i] = undefined;
    }
  }

  /** A slot that could not be imaged is reported, not thrown, so the rest still shut down. */
  async close(bound?: BlobsBound): Promise<SlotImageResult[]> {
    for (const slot of this.files) {
      slot?.checkpoint();
    }

    try {
      return await this.imageAll(bound);
    }
    finally {
      await Promise.allSettled([...this.closingSlots.values()].map((entry) => entry.promise));
      this.closeHandles();
    }
  }

  /**
   * Checkpoints, images and closes one slot's handle while the others keep serving; the next touch
   * reopens it. A slot with no open handle resolves `undefined`, as does any slot without blobs.
   */
  async closeSlot(index: number, bound?: BlobsBound): Promise<SlotImageResult | undefined> {
    this.requireSlotIndex(index);
    const closing = this.closingSlots.get(index);

    if (closing) {
      return closing.promise;
    }

    const slot = this.files[index];

    if (!slot) {
      return undefined;
    }

    this.files[index] = undefined;
    slot.checkpoint();

    if (!this.blobs) {
      slot.close();

      return undefined;
    }

    const entry = { slot, doneImaging: false, promise: Promise.resolve<SlotImageResult | undefined>(undefined) };
    const run = this.imageOne(index, bound, slot, () => {
      entry.doneImaging = true;
    }).finally(() => {
      slot.close();
      this.closingSlots.delete(index);
    });
    entry.promise = run;
    this.closingSlots.set(index, entry);

    return run;
  }

  /**
   * A pointer from another lineage or a newer epoch means another copy or log owns the slot: the
   * handle is fenced, so later commits fail instead of landing in a file nobody will image again.
   * A lost pointer swap is a race, not a claim, and fences nothing. A slot whose head has not moved
   * since this handle last saw the pointer is not read again: it has published nothing a fence
   * would refuse. Calls on one slot run one after another, each after the one before it.
   */
  imageSlot(index: number, bound?: BlobsBound): Promise<string> {
    return this.imageSlotWith(index, bound, undefined);
  }

  private imageSlotWith(index: number, bound: BlobsBound | undefined, targetSlot: Slot | undefined): Promise<string> {
    const previous = this.imaging.get(index) ?? Promise.resolve();
    const next = previous
      .catch(() => undefined)
      .then(() => this.imageSlotNow(index, bound, targetSlot))
      .catch((error: unknown) => this.imageFailed(index, error, targetSlot))
      .then(({ key, published }) => {
        if (published) {
          this.report({ kind: 'imaged', slot: index, key });
        }

        return key;
      });
    this.imaging.set(index, next);
    const cleanup = (): void => {
      if (this.imaging.get(index) === next) {
        this.imaging.delete(index);
      }
    };
    next.then(cleanup, cleanup);

    return next;
  }

  private imageFailed(index: number, error: unknown, targetSlot?: Slot): never {
    const closing = this.closingSlots.get(index);
    const slot = targetSlot ?? (!closing?.doneImaging ? closing?.slot : undefined) ?? this.files[index];

    if (SessionErrors.SLOT_FENCED.is(error) && slot?.fencedBy !== undefined) {
      throw error;
    }

    const failure = toRuntimeError(error);
    this.report({ kind: 'image failed', slot: index, code: failure.code, error: failure.message });

    throw error;
  }

  private async imageSlotNow(index: number, bound: BlobsBound | undefined, targetSlot?: Slot): Promise<{ key: string; published: boolean }> {
    const blobs = this.requireBlobs();
    const closing = this.closingSlots.get(index);
    const slot = targetSlot ?? (!closing?.doneImaging ? closing?.slot : undefined) ?? await this.openSlot(index);

    if (slot.fencedBy !== undefined) {
      throw slot.fencedError(slot.fencedBy);
    }

    slot.expireTombstones();

    if (slot.imaged?.head === slot.meta('head')) {
      return { key: slot.imaged.key, published: false };
    }

    const current = await bounded(bound, () => blobs.get(pointerKey(index)));
    const pointer = current ? parsePointer(current.bytes) : undefined;

    if (pointer && (!slot.ownsPointer(pointer) || pointer.epoch > slot.epoch)) {
      throw slot.fence(pointer.epoch);
    }

    if (pointer && pointer.epoch === slot.epoch && pointer.head === slot.meta('head')) {
      slot.imaged = { head: pointer.head, key: pointer.key };

      return { key: pointer.key, published: false };
    }

    const { bytes: image, head } = await this.takeImage(index, slot, bound?.signal);
    const key = imageKey(index, slot.epoch, head);
    // A retry after a failed pointer swap finds its own image here; refusing it would wedge every
    // retry. Bytes, not tags: another node can reach the same epoch and head with other contents.
    try {
      await bounded(bound, () => blobs.put(key, image, { ifMatch: NO_BLOB }));
    }
    catch (error) {
      if (!CoreErrors.BLOB_PRECONDITION_FAILED.is(error)) {
        throw error;
      }

      const stored = await bounded(bound, () => blobs.get(key));

      if (!stored || Buffer.compare(stored.bytes, image) !== 0) {
        throw CoreErrors.BLOB_PRECONDITION_FAILED.create(`${key} holds a different image of slot ${index}`, { slot: index, epoch: slot.epoch, head });
      }
    }

    const advanced = new TextEncoder().encode(JSON.stringify({ key, epoch: slot.epoch, head, lineage: slot.lineage }));
    await bounded(bound, () => blobs.put(pointerKey(index), advanced, { ifMatch: current?.tag ?? NO_BLOB }));
    slot.imaged = { head, key };

    return { key, published: true };
  }

  private report(event: SlotEvent): void {
    for (const listener of [...this.listeners]) {
      if (!this.listeners.has(listener)) {
        continue;
      }

      try {
        listener(event);
      }
      catch (error) {
        this.listeners.delete(listener);
        this.report({ kind: 'observer dropped', slot: event.slot, error: toRuntimeError(error).message });
      }
    }
  }

  /** A fenced or failed slot does not stop the others. Without blobs there is nowhere to image to, and nothing is. */
  async imageAll(bound?: BlobsBound): Promise<SlotImageResult[]> {
    if (!this.blobs) {
      return [];
    }

    const open = this.files.flatMap((slot, index) => (slot ? [index] : []));

    return inParallel(open, BLOB_CONCURRENCY, (index) => this.imageOne(index, bound));
  }

  private imageOne(index: number, bound: BlobsBound | undefined, targetSlot?: Slot, onSettled?: () => void): Promise<SlotImageResult> {
    return this.imageSlotWith(index, bound, targetSlot).then(
      (key): SlotImageResult => {
        onSettled?.();

        return { kind: 'imaged', slot: index, key };
      },
      (error: unknown): SlotImageResult => {
        onSettled?.();
        const closing = this.closingSlots.get(index);
        const slot = targetSlot ?? (!closing?.doneImaging ? closing?.slot : undefined) ?? this.files[index];

        if (SessionErrors.SLOT_FENCED.is(error) && slot?.fencedBy !== undefined) {
          return { kind: 'fenced', slot: index, epoch: slot.epoch, claimedBy: slot.fencedBy };
        }

        return { kind: 'failed', slot: index, error };
      },
    );
  }

  /** Images from a newer claim than the pointer's are not older and stay. */
  async pruneImages(index: number, options: PruneImagesOptions): Promise<string[]> {
    const blobs = this.requireBlobs();
    const current = await bounded(options, () => blobs.get(pointerKey(index)));

    if (!current) {
      return [];
    }

    const pointer = parsePointer(current.bytes);
    const older: { key: string; epoch: number; head: number }[] = [];

    for await (const key of blobs.list(`slots/${index}/`)) {
      const image = parseImageKey(key);

      if (image && key !== pointer.key && isOlderImage(image, pointer)) {
        older.push({ key, ...image });
      }
    }

    older.sort((a, b) => (b.epoch - a.epoch) || (b.head - a.head));
    const doomed = older.slice(options.keep).map((image) => image.key);
    await inParallel(doomed, BLOB_CONCURRENCY, (key) => bounded(options, () => blobs.delete(key)));

    if (doomed.length > 0) {
      this.report({ kind: 'images pruned', slot: index, keys: [...doomed] });
    }

    return doomed;
  }


  private slotPath(index: number): string {
    return this.dir === IN_MEMORY ? IN_MEMORY : join(this.dir, `slot-${String(index).padStart(4, '0')}.db`);
  }

  /**
   * A file-backed slot keeps committing while a worker copies it, so its head is read from the
   * copy. An in-memory slot has no file another connection could open, so it is copied in place.
   */
  private async takeImage(index: number, slot: Slot, signal?: AbortSignal): Promise<TakenImage> {
    const tempPath = join(this.imageDir(), `.image-${crypto.randomUUID()}`);

    if (this.dir === IN_MEMORY) {
      return { bytes: slot.image(tempPath), head: slot.meta('head'), epoch: slot.epoch };
    }

    const taken = await takeImage(this.slotPath(index), tempPath, signal);

    if (taken.epoch !== slot.epoch) {
      throw CoreErrors.BLOB_PRECONDITION_FAILED.create(`slot ${index} was claimed by epoch ${taken.epoch} while it was imaged; this log holds epoch ${slot.epoch}`, { slot: index, epoch: slot.epoch, found: taken.epoch });
    }

    return taken;
  }

  private imageDir(): string {
    return this.dir === IN_MEMORY ? tmpdir() : this.dir;
  }

  private requireBlobs(): Blobs {
    if (!this.blobs) {
      throw new Error('this log has no blobs configured');
    }

    return this.blobs;
  }

  private restorable(index: number): boolean {
    return this.blobs !== undefined && this.dir !== IN_MEMORY && !existsSync(this.slotPath(index));
  }

  private async openExisting(index: number): Promise<Slot | undefined> {
    const closing = this.closingSlots.get(index);

    if (closing) {
      await closing.promise.catch(() => undefined);
    }

    if (this.files[index] === undefined && this.dir !== IN_MEMORY && !existsSync(this.slotPath(index))) {
      if (!this.missedRecently(index)) {
        await this.restoreIfMissing(index);
      }

      if (!existsSync(this.slotPath(index))) {
        return undefined;
      }
    }

    return this.openSlot(index);
  }

  private async openSlot(index: number): Promise<Slot> {
    const closing = this.closingSlots.get(index);

    if (closing) {
      await closing.promise.catch(() => undefined);
    }

    const open = this.files[index];

    if (open) {
      return open;
    }

    await this.restoreIfMissing(index);

    return this.slot(index, this.slotEpoch ? await epochFloor(this.slotEpoch, index) : 0);
  }

  private missedRecently(index: number): boolean {
    const missUntil = this.restoreMisses.get(index);

    if (missUntil === undefined) {
      return false;
    }

    if (this.now() >= missUntil) {
      this.restoreMisses.delete(index);
      return false;
    }

    return true;
  }

  private restoreIfMissing(index: number): Promise<void> | undefined {
    const attempt = this.restores.get(index);

    if (attempt || !this.restorable(index)) {
      return attempt;
    }

    const started = this.restore(index).finally(() => {
      this.restores.delete(index);
    });
    this.restores.set(index, started);

    return started;
  }

  private async restore(index: number): Promise<void> {
    const blobs = this.requireBlobs();
    const current = await bounded(undefined, () => blobs.get(pointerKey(index)));

    if (!current) {
      this.restoreMisses.set(index, this.now() + RESTORE_MISS_TTL_MS);

      return;
    }

    this.restoreMisses.delete(index);

    const pointer = parsePointer(current.bytes);
    const image = await bounded(undefined, () => blobs.get(pointer.key));

    if (!image) {
      throw new Error(`slot ${index} points at image ${pointer.key}, which is not stored`);
    }

    const path = this.slotPath(index);
    // Clean any stale legacy restore journal left by an earlier crash.
    rmSync(`${path}.restoring-journal`, { force: true });
    const temp = `${path}.restoring-${crypto.randomUUID()}`;
    let moved = false;

    try {
      await writeFile(temp, image.bytes);

      if (this.files[index] !== undefined || existsSync(path)) {
        return;
      }

      startLineage(temp, pointer);
      renameSync(temp, path);
      moved = true;
    }
    finally {
      if (!moved) {
        for (const suffix of ['', '-journal', '-wal', '-shm']) {
          rmSync(`${temp}${suffix}`, { force: true });
        }
      }
    }

    this.report({ kind: 'restored', slot: index, key: pointer.key, epoch: pointer.epoch, head: pointer.head });
  }

  private slot(index: number, epochFloor: number): Slot {
    const open = this.files[index];

    if (open) {
      return open;
    }

    const created = new Slot(index, this.slotPath(index), this.slots, (event) => this.report(event), this.now, this.tombstoneRetentionMs, this.retention, epochFloor);
    this.restoreMisses.delete(index);
    this.files[index] = created;
    this.report({ kind: 'claimed', slot: index, epoch: created.epoch });

    return created;
  }

}

export function sqliteStore(options: SqliteStoreOptions): SqliteStore {
  return new SqliteStore(options);
}
