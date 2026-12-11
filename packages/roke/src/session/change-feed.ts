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

// A position is the slot's `meta.head`, the counter images are named by. The log keeps no consumer's cursor.
import { parseSessionRecord } from '../core/index.js';
import type { BranchKind, BranchOrigin, SessionRecord } from '../core/index.js';
import { lineageOf } from './lineage.js';
import type { LineageColumns } from './lineage.js';
import type { Database } from './sqlite.js';

export type Change = {
  readonly position: number;
  readonly sessionId: string;
  /**
   * When the row was written. A gap stands at the highest position it cut, but its `at` is the pruning save's,
   * or that of the unreadable row it degraded from, so `at` is not monotone in `position`.
   */
  readonly at: number;
} & (
  | {
    /** `records` holds what the log still retains of `[from, to]`. */
    readonly kind: 'records';
    readonly from: number;
    readonly to: number;
    readonly records: readonly SessionRecord[];
  }
  | {
    /**
     * Changes after the cursor were pruned. The gap stands at the position of the last change it cut, so it
     * is read before anything that survived; `SessionLog.inspect(sessionId)` is the rebuild.
     */
    readonly kind: 'gap';
    readonly retainedFromSeq: number;
  }
  | { readonly kind: 'title'; readonly title: string }
  | {
    readonly kind: 'branched';
    readonly branch: BranchKind;
    readonly origin: BranchOrigin;
  }
  | { readonly kind: 'deleted' }
);

/** Where a consumer stands in a slot's feed. Store it whole and pass it back whole: `seq` is part of where it stands. */
export interface ChangesCursor {
  readonly after: number;
  readonly lineage: number;
  /** Set only by a page that ended inside the `records` change at `after`. */
  readonly seq?: number;
}

/** A cursor is the last page's `cursor` or a commit's `(lineage, position)`. `after: 0` is never a `reset`. */
export type ChangesOptions = {
  /** Positions per page, 1 to 1000. Default 100. A page also carries at most `PAGE_RECORDS` records, splitting a `records` change that would exceed it. */
  limit?: number;
} & (
  | { after: 0; lineage?: number; seq?: never }
  | ChangesCursor
);

export type ChangesPage =
  | {
    readonly kind: 'changes';
    readonly slot: number;
    readonly changes: readonly Change[];
    /** What the cursor may advance to once every change on this page is applied, whichever lineage the request came from. */
    readonly cursor: ChangesCursor;
    readonly more: boolean;
  }
  | {
    /** Discard everything projected from this slot and read from `0`. */
    readonly kind: 'reset';
    readonly slot: number;
    readonly after: number;
    readonly position: number;
  };

/** `lineage` is only ever absent at `after` 0, which needs none. */
export interface ChangesRequest {
  readonly after: number;
  readonly lineage: number | undefined;
  readonly seq: number | undefined;
  readonly limit: number;
}

/** Parsed records per page; with `MAX_RECORD_BYTES` a 256 MiB worst case. */
export const PAGE_RECORDS = 1000;
const DEFAULT_LIMIT = 100;
const MAX_LIMIT = 1000;

export function validChangesRequest(slot: number, slotCount: number, options: ChangesOptions): ChangesRequest {
  if (!Number.isInteger(slot) || slot < 0 || slot >= slotCount) {
    throw new RangeError(`slot must be an integer in [0, ${slotCount}), got ${slot}`);
  }

  if (!Number.isSafeInteger(options.after) || options.after < 0) {
    throw new RangeError(`after must be a non-negative safe integer, got ${options.after}`);
  }

  // Untyped callers can omit what the type requires.
  if (options.after > 0 && !Number.isSafeInteger(options.lineage)) {
    throw new RangeError(`lineage must be a safe integer with a positive after, got ${options.lineage}`);
  }

  const limit = options.limit ?? DEFAULT_LIMIT;

  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_LIMIT) {
    throw new RangeError(`limit must be an integer in [1, ${MAX_LIMIT}], got ${limit}`);
  }

  if (options.seq !== undefined && (options.after === 0 || !Number.isSafeInteger(options.seq) || options.seq < 0)) {
    throw new RangeError(`seq must be a non-negative safe integer with a positive after, got ${options.seq}`);
  }

  return { after: options.after, lineage: options.lineage, seq: options.seq, limit };
}

type ChangeRow = LineageColumns & {
  pos: number;
  session_id: string;
  kind: string;
  from_seq: number | null;
  to_seq: number | null;
  at: number;
  title: string | null;
  floor: number | null;
};

// Positions first, rows second: a pruning save writes its gap and its records at one position, so a row limit could split it.
const POSITIONS_SQL = 'SELECT DISTINCT c.pos AS pos FROM changes c WHERE c.pos > ?1 ORDER BY c.pos LIMIT ?2';

const ROW_COLUMNS = `
  SELECT c.pos, c.session_id, c.kind, c.from_seq, c.to_seq, c.at, v.title, v.floor, v.branch_kind, v.origin_session_id, v.origin_seq, v.origin_action_id
  FROM changes c LEFT JOIN sessions v ON v.session_id = c.session_id
`;

const ROWS_SQL = `${ROW_COLUMNS} WHERE c.pos > ?1 AND c.pos <= ?2 ORDER BY c.pos, c.kind != 'gap', c.rowid`;

// A `branched` row at a fork's position sorts before its records and was on the page that split them.
const RESUMED_ROWS_SQL = `${ROW_COLUMNS} WHERE c.pos = ?1 AND c.kind IN ('gap', 'records') ORDER BY c.kind != 'gap', c.rowid`;

// A position holds at most one records change, so `c.rowid` orders as `r.seq` does and SQLite streams to the
// limit unsorted. The resumed change's range starts past `?3`, so a resume seeks rather than scanning what it skips.
const PAGE_RECORDS_SQL = `
  SELECT c.pos, r.seq, r.stored
  FROM changes c JOIN records r ON r.session_id = c.session_id
    AND r.seq BETWEEN MAX(c.from_seq, CASE WHEN c.pos = ?1 THEN ?3 + 1 ELSE 0 END) AND c.to_seq
  WHERE c.kind = 'records' AND c.pos >= ?1 AND c.pos <= ?2
  ORDER BY c.pos, c.rowid, r.seq
  LIMIT ?4
`;

interface PageRecords {
  readonly byPosition: ReadonlyMap<number, readonly SessionRecord[]>;
  /** Where the budget ended the page: after `seq` inside the change at `position`, or after the whole position when `seq` is absent. */
  readonly cut: { readonly position: number; readonly seq: number | undefined } | undefined;
}

// One record past the budget says whether the change the budget ends in goes on.
function pageRecords(db: Database, request: ChangesRequest, through: number): PageRecords {
  const start = request.seq === undefined ? request.after + 1 : request.after;
  const rows = db.query<{ pos: number; seq: number; stored: string }, [number, number, number, number]>(PAGE_RECORDS_SQL)
    .all(start, through, request.seq ?? 0, PAGE_RECORDS + 1);
  const byPosition = new Map<number, SessionRecord[]>();
  const count = Math.min(rows.length, PAGE_RECORDS);
  let currentPos = -1;
  let currentRecords: SessionRecord[] | undefined;

  for (let i = 0; i < count; ++i) {
    const row = rows[i]!;

    if (row.pos !== currentPos) {
      currentPos = row.pos;
      currentRecords = byPosition.get(currentPos);

      if (currentRecords === undefined) {
        currentRecords = [];
        byPosition.set(currentPos, currentRecords);
      }
    }

    currentRecords!.push(parseSessionRecord(JSON.parse(row.stored)));
  }

  const excess = rows[PAGE_RECORDS];

  if (!excess) {
    return { byPosition, cut: undefined };
  }

  const last = rows[PAGE_RECORDS - 1]!;

  return { byPosition, cut: { position: last.pos, seq: excess.pos === last.pos ? last.seq : undefined } };
}

export type UnreadableCause = 'no seq range' | 'no title' | 'no lineage' | 'unknown kind';

/** A stored row the read cannot turn into a change. The page carries a `gap` in its place. */
export interface UnreadableRow {
  readonly kind: 'unreadable';
  readonly position: number;
  readonly sessionId: string;
  readonly at: number;
  /** The stored `kind` column, whatever it holds. */
  readonly rowKind: string;
  readonly cause: UnreadableCause;
  /** The session's current floor, or `INITIAL_FLOOR` when the slot holds no row for it. */
  readonly floor: number;
}

/** `sessions.floor DEFAULT 1`. */
const INITIAL_FLOOR = 1;

function unreadable(row: ChangeRow, cause: UnreadableCause): UnreadableRow {
  return { kind: 'unreadable', position: row.pos, sessionId: row.session_id, at: row.at, rowKind: row.kind, cause, floor: row.floor ?? INITIAL_FLOOR };
}

function toChange(row: ChangeRow, request: ChangesRequest, records: PageRecords): Change | UnreadableRow {
  const base = { position: row.pos, sessionId: row.session_id, at: row.at };

  if (row.kind === 'records') {
    if (row.from_seq === null || row.to_seq === null) {
      return unreadable(row, 'no seq range');
    }

    // A slice's `[from, to]` is the part of the committed range this page carries.
    const { cut } = records;
    const from = request.seq !== undefined && request.after === row.pos ? Math.max(row.from_seq, request.seq + 1) : row.from_seq;
    const to = cut?.position === row.pos && cut.seq !== undefined ? cut.seq : row.to_seq;

    return { ...base, kind: 'records', from, to, records: records.byPosition.get(row.pos) ?? [] };
  }

  if (row.kind === 'gap') {
    if (row.from_seq === null) {
      return unreadable(row, 'no seq range');
    }

    return { ...base, kind: 'gap', retainedFromSeq: row.from_seq };
  }

  if (row.kind === 'title') {
    if (row.title === null) {
      return unreadable(row, 'no title');
    }

    return { ...base, kind: 'title', title: row.title };
  }

  if (row.kind === 'branched') {
    const lineage = lineageOf(row);

    if (!lineage) {
      return unreadable(row, 'no lineage');
    }

    return { ...base, kind: 'branched', ...lineage };
  }

  if (row.kind === 'deleted') {
    return { ...base, kind: 'deleted' };
  }

  return unreadable(row, 'unknown kind');
}

// A gap already sends a consumer to `inspect`, which folds from the floor; a `deleted` would erase on corrupt data.
function asGap(row: UnreadableRow): Change {
  return { kind: 'gap', position: row.position, sessionId: row.sessionId, at: row.at, retainedFromSeq: row.floor };
}

/** Read from the slot's `meta` in the page's own snapshot. */
export interface FeedBounds {
  readonly head: number;
  readonly lineage: number;
  /** Both absent if the slot was never restored. */
  readonly restoredFrom: number | undefined;
  readonly restoredAt: number | undefined;
  readonly tombstonesPurgedThrough: number;
}

type Cursor = Pick<ChangesRequest, 'after' | 'lineage'>;

// The source's positions equal this slot's only through the image it was restored at.
function inSlotHistory(cursor: Cursor, bounds: FeedBounds): boolean {
  if (cursor.lineage === bounds.lineage) {
    return true;
  }

  return bounds.restoredAt !== undefined && cursor.lineage === bounds.restoredFrom && cursor.after <= bounds.restoredAt;
}

// `0` passes first, or a reset would reset forever; lineage next, since another history's positions do not compare.
function cursorIsStale(cursor: Cursor, bounds: FeedBounds): boolean {
  if (cursor.after === 0) {
    return false;
  }

  if (!inSlotHistory(cursor, bounds)) {
    return true;
  }

  return cursor.after > bounds.head || cursor.after < bounds.tombstonesPurgedThrough;
}

// The caller reads `bounds` and runs this in one read transaction, so the bounds and the page come from one snapshot.
export function readChanges(db: Database, slot: number, bounds: FeedBounds, request: ChangesRequest): { page: ChangesPage; unreadable: readonly UnreadableRow[] } {
  const { after, limit } = request;
  const { head } = bounds;

  if (cursorIsStale(request, bounds)) {
    return { page: { kind: 'reset', slot, after, position: head }, unreadable: [] };
  }

  const positions = db.query<{ pos: number }, [number, number]>(POSITIONS_SQL).all(after, limit + 1);

  if (positions.length === 0 && request.seq === undefined) {
    return {
      page: { kind: 'changes', slot, changes: [], cursor: { after: head, lineage: bounds.lineage }, more: false },
      unreadable: [],
    };
  }

  const morePositions = positions.length > limit;
  const lastPosition = morePositions ? positions[limit - 1]!.pos : head;
  const records = pageRecords(db, request, lastPosition);
  const through = records.cut?.position ?? lastPosition;
  const resumedRows = request.seq === undefined ? [] : db.query<ChangeRow, [number]>(RESUMED_ROWS_SQL).all(after);
  const rows = [...resumedRows, ...db.query<ChangeRow, [number, number]>(ROWS_SQL).all(after, through)];
  const changes: Change[] = [];
  const unreadable: UnreadableRow[] = [];

  for (const row of rows) {
    const change = toChange(row, request, records);

    if (change.kind !== 'unreadable') {
      changes.push(change);
      continue;
    }

    unreadable.push(change);
    changes.push(asGap(change));
  }

  const seq = records.cut?.seq;
  const more = morePositions || records.cut !== undefined;
  const cursor: ChangesCursor = { after: through, lineage: bounds.lineage, ...(seq === undefined ? {} : { seq }) };

  return { page: { kind: 'changes', slot, changes, cursor, more }, unreadable };
}
