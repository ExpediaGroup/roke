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

// The reference `RecordStore`: it keeps what the contract names and nothing else, so reading it shows what a store owes.
import type { Appended, AppendRequest, CommitPosition, ListRequest, EntryId, NewSession, PrunedRecords, RecordStore, SearchableText, SearchHit, SessionClaim, SessionMeta, SessionRead, StoredRow } from '../core/index.js';
import { sessionFenced, sessionNotFound, sessionRecordsPruned, writeConflict } from './errors.js';

const SNIPPET_CHARS = 80;
const TERM = /[\p{L}\p{N}_]{2,}/gu;

interface Held {
  meta: SessionMeta;
  rows: StoredRow[];
  /** So a fork before the floor last moved is refused under `'floor'`. */
  flooredAt: number;
  /** An append under an older one is fenced. */
  epoch: number;
}

type Retention = 'floor' | 'all';

export interface MemoryStoreOptions {
  now?: () => number;
  /** Default `'floor'`: records below the floor are pruned at the commit that moves it. `'all'` keeps every record, so a fork reaches any seq. */
  retention?: Retention;
}

function terms(query: string): string[] {
  return (query.toLowerCase().match(TERM) ?? []);
}

function snippetOf(text: string, term: string): string {
  const at = Math.max(0, text.toLowerCase().indexOf(term) - SNIPPET_CHARS / 2);

  return text.slice(at, at + SNIPPET_CHARS);
}

/** For each entry an append's rows retire text of, the position in the append of the last row that does. */
function retiringRows(rows: readonly StoredRow[]): Map<EntryId, number> {
  const last = new Map<EntryId, number>();

  rows.forEach((row, i) => {
    for (const id of row.unindex ?? []) {
      last.set(id, i);
    }
  });

  return last;
}

// `position` is -1 for a row already held. Copies, never edits: a fork holds the same row objects.
function withoutRetired(row: StoredRow, position: number, retiring: ReadonlyMap<EntryId, number>): StoredRow {
  function retired(indexed: SearchableText): boolean {
    return (retiring.get(indexed.id) ?? -1) > position;
  }

  if (!row.searchable?.some(retired)) {
    return row;
  }

  return { ...row, searchable: row.searchable.filter((indexed) => !retired(indexed)) };
}

/** It partitions nothing, so it reports one slot. */
export class MemoryStore implements RecordStore {
  readonly slots = 1;
  private readonly sessions = new Map<string, Held>();
  private readonly now: () => number;
  private readonly retention: Retention;
  private position = 0;
  // A new instance starts its positions over, so it is a new history.
  private readonly lineage = crypto.getRandomValues(new Uint32Array(1))[0]!;

  constructor(options: MemoryStoreOptions = {}) {
    this.now = options.now ?? Date.now;
    this.retention = options.retention ?? 'floor';

    if (this.retention !== 'floor' && this.retention !== 'all') {
      throw new RangeError(`retention must be 'floor' or 'all', got ${String(this.retention)}`);
    }
  }

  async create(session: NewSession): Promise<{ meta: SessionMeta; created: boolean }> {
    const held = this.sessions.get(session.sessionId);

    if (held) {
      return { meta: held.meta, created: false };
    }

    const { sessionId, ownerId, harnessId, createdAt, branch, origin } = session;
    const meta: SessionMeta = { sessionId, ownerId, harnessId, createdAt, lastActivity: createdAt, head: 0, floor: 1, pending: 0, ...(branch ? { branch, origin } : {}) };
    this.sessions.set(sessionId, { meta, rows: [], flooredAt: 0, epoch: 0 });

    return { meta, created: true };
  }

  async claim(sessionId: string): Promise<SessionClaim> {
    const held = this.sessions.get(sessionId);

    if (!held) {
      throw sessionNotFound(sessionId);
    }

    held.epoch += 1;

    return { epoch: held.epoch, head: held.meta.head };
  }

  async meta(sessionId: string): Promise<SessionMeta | undefined> {
    return this.sessions.get(sessionId)?.meta;
  }

  async branches(sessionId: string): Promise<SessionMeta[]> {
    if (!this.sessions.has(sessionId)) {
      return [];
    }

    const matches: SessionMeta[] = [];

    for (const held of this.sessions.values()) {
      if (held.meta.origin?.sessionId === sessionId) {
        matches.push(held.meta);
      }
    }

    return matches.sort((a, b) => (a.createdAt - b.createdAt) || a.sessionId.localeCompare(b.sessionId));
  }

  async list(ownerId: string, request: ListRequest): Promise<SessionMeta[]> {
    const matches: SessionMeta[] = [];

    for (const held of this.sessions.values()) {
      const { meta } = held;

      if (meta.ownerId === ownerId && meta.lastActivity < request.before && (request.delegates || meta.branch !== 'delegate')) {
        matches.push(meta);
      }
    }

    matches.sort((a, b) => b.lastActivity - a.lastActivity);

    return matches.length > request.limit ? matches.slice(0, request.limit) : matches;
  }

  async title(sessionId: string, title: string): Promise<void> {
    const held = this.sessions.get(sessionId);

    if (held) {
      held.meta = { ...held.meta, title };
    }
  }

  async delete(sessionId: string): Promise<string[]> {
    if (!this.sessions.has(sessionId)) {
      return [];
    }

    const doomed = [sessionId];

    for (const id of doomed) {
      for (const { meta } of this.sessions.values()) {
        if (meta.branch === 'delegate' && meta.origin?.sessionId === id) {
          doomed.push(meta.sessionId);
        }
      }
    }

    for (const id of doomed) {
      this.sessions.delete(id);
    }

    return doomed;
  }

  async read(sessionId: string): Promise<SessionRead | undefined> {
    const held = this.sessions.get(sessionId);

    return held && { head: held.meta.head, floor: held.meta.floor, rows: held.rows.filter((row) => row.seq >= held.meta.floor) };
  }

  async append(sessionId: string, request: AppendRequest): Promise<Appended> {
    const held = this.sessions.get(sessionId);
    const { rows, expectedHead } = request;

    if (!held) {
      throw sessionNotFound(sessionId);
    }

    if (request.epoch !== held.epoch) {
      throw sessionFenced(sessionId, request.epoch, held.epoch);
    }

    if (rows.length === 0 || rows.some((row, i) => row.seq !== expectedHead + 1 + i)) {
      throw new RangeError(`rows for ${sessionId} must be contiguous from ${expectedHead + 1}`);
    }

    if (held.meta.head !== expectedHead) {
      throw writeConflict(sessionId, expectedHead + 1);
    }

    const head = rows[rows.length - 1]!.seq;
    const retiring = retiringRows(rows);

    if (retiring.size > 0) {
      for (let i = 0; i < held.rows.length; ++i) {
        held.rows[i] = withoutRetired(held.rows[i]!, -1, retiring);
      }
    }

    held.rows.push(...(retiring.size > 0 ? rows.map((row, i) => withoutRetired(row, i, retiring)) : rows));

    held.meta = { ...held.meta, head, lastActivity: request.at, pending: request.pending };
    this.position += 1;
    const pruned = request.floor === undefined ? undefined : this.moveFloor(held, request.floor);

    return pruned ? { committed: this.committed(), pruned } : { committed: this.committed() };
  }

  private committed(): CommitPosition {
    return { slot: 0, position: this.position, lineage: this.lineage };
  }

  private moveFloor(held: Held, floor: number): PrunedRecords | undefined {
    if (floor === held.meta.floor) {
      return undefined;
    }

    held.meta = { ...held.meta, floor };
    held.flooredAt = held.meta.head;

    if (this.retention === 'all') {
      return undefined;
    }

    const kept = held.rows.filter((row) => row.seq >= floor);
    const records = held.rows.length - kept.length;
    held.rows = kept;

    return records > 0 ? { below: floor, records } : undefined;
  }

  async fork(sessionId: string, throughSeq: number, newId: string): Promise<SessionMeta> {
    const source = this.sessions.get(sessionId);

    if (!source) {
      throw sessionNotFound(sessionId);
    }

    if (!Number.isInteger(throughSeq) || throughSeq < 0 || throughSeq > source.meta.head) {
      throw new RangeError(`cannot fork ${sessionId} at seq ${throughSeq}: it must be an integer from 0 through its head ${source.meta.head}`);
    }

    if (this.retention === 'floor' && throughSeq < source.flooredAt) {
      throw sessionRecordsPruned(sessionId, throughSeq, source.meta.floor);
    }

    // Under 'all' a fork before the floor's last move starts over: its fold raises the floor as each state record says.
    const reachesFloor = throughSeq >= source.flooredAt;
    const { ownerId, harnessId } = source.meta;
    const floor = reachesFloor ? source.meta.floor : 1;
    const flooredAt = reachesFloor ? source.flooredAt : 0;
    const at = this.now();
    // A fork's copies of admissions are addressed to the source, so the fork owes nothing.
    const meta: SessionMeta = { sessionId: newId, ownerId, harnessId, createdAt: at, lastActivity: at, head: throughSeq, floor, pending: 0, branch: 'fork', origin: { sessionId, seq: throughSeq } };
    this.sessions.set(newId, { meta, rows: source.rows.filter((row) => row.seq <= throughSeq), flooredAt, epoch: 0 });
    this.position += 1;

    return meta;
  }

  async pendingSessions(): Promise<string[]> {
    const pending: SessionMeta[] = [];

    for (const held of this.sessions.values()) {
      if (held.meta.pending > 0) {
        pending.push(held.meta);
      }
    }

    pending.sort((a, b) => a.lastActivity - b.lastActivity);
    const ids: string[] = [];

    for (let i = 0; i < pending.length; ++i) {
      ids.push(pending[i]!.sessionId);
    }

    return ids;
  }

  async search(sessionId: string, query: string, liveIds: readonly EntryId[], limit: number): Promise<SearchHit[]> {
    if (limit <= 0 || liveIds.length === 0) {
      return [];
    }

    const held = this.sessions.get(sessionId);
    const wanted = terms(query);
    const live = new Set(liveIds);

    if (!held || wanted.length === 0) {
      return [];
    }

    const matches: { hit: SearchHit; score: number }[] = [];

    for (const row of held.rows) {
      for (const indexed of row.searchable ?? []) {
        const hit = this.hitOf(row, indexed, wanted, live);

        if (hit) {
          matches.push(hit);
        }
      }
    }

    return matches.sort((a, b) => b.score - a.score).slice(0, limit).map((match) => match.hit);
  }

  private hitOf(row: StoredRow, indexed: SearchableText, wanted: readonly string[], live: ReadonlySet<EntryId>): { hit: SearchHit; score: number } | undefined {
    if (!live.has(indexed.id)) {
      return undefined;
    }

    const text = indexed.text.toLowerCase();
    let score = 0;
    let firstTerm: string | undefined;

    for (let i = 0; i < wanted.length; ++i) {
      const term = wanted[i]!;

      if (text.includes(term)) {
        score += 1;
        firstTerm ??= term;
      }
    }

    if (score === 0) {
      return undefined;
    }

    return { hit: { seq: row.seq, id: indexed.id, kind: indexed.kind, snippet: snippetOf(indexed.text, firstTerm!) }, score };
  }
}

export function memoryStore(options?: MemoryStoreOptions): MemoryStore {
  return new MemoryStore(options);
}
