// A `RecordStore` of our own, over plain `Map`s. A store holds rows it never interprets and the
// metadata beside them; the session log above it does the folding. What it owes is the contract
// `recordStoreConformance` checks: atomic appends guarded by an epoch then a head, forks, a floor,
// and the exact errors the log reacts to.
import { CoreErrors } from '@expediagroup/roke';
import type { Appended, AppendRequest, CommitPosition, ListRequest, NewSession, PrunedRecords, RecordStore, SessionClaim, SessionMeta, SessionRead, StoredRow } from '@expediagroup/roke';

interface Held {
  meta: SessionMeta;
  rows: StoredRow[];
  /** The head when the floor last moved: a fork before it would need records already pruned. */
  flooredAt: number;
  /** Raised by every claim; an append under an older one is from a writer that lost the session. */
  epoch: number;
}

function notFound(sessionId: string): Error {
  return CoreErrors.SESSION_NOT_FOUND.create(`no session ${sessionId}`, { sessionId });
}

class MapStore implements RecordStore {
  // One partition: every session id the log mints lands in slot 0.
  readonly slots = 1;
  private readonly sessions = new Map<string, Held>();
  private position = 0;
  // A commit position names its history, so a change-feed reader can tell a new store from an old one.
  private readonly lineage = crypto.getRandomValues(new Uint32Array(1))[0]!;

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
      throw notFound(sessionId);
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

    return [...this.sessions.values()]
      .map((held) => held.meta)
      .filter((meta) => meta.origin?.sessionId === sessionId)
      .sort((a, b) => (a.createdAt - b.createdAt) || a.sessionId.localeCompare(b.sessionId));
  }

  async list(ownerId: string, request: ListRequest): Promise<SessionMeta[]> {
    return [...this.sessions.values()]
      .map((held) => held.meta)
      .filter((meta) => meta.ownerId === ownerId && meta.lastActivity < request.before && (request.delegates || meta.branch !== 'delegate'))
      .sort((a, b) => b.lastActivity - a.lastActivity)
      .slice(0, request.limit);
  }

  async title(sessionId: string, title: string): Promise<void> {
    const held = this.sessions.get(sessionId);

    if (held) {
      held.meta = { ...held.meta, title };
    }
  }

  // A sub-agent's branch goes with its parent; a fork is the user's and stays.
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
      throw notFound(sessionId);
    }

    // The epoch first: a writer that lost the session is fenced even when its head still matches.
    if (request.epoch !== held.epoch) {
      throw CoreErrors.SESSION_FENCED.create(`session ${sessionId} was claimed under epoch ${held.epoch}`, { sessionId, epoch: request.epoch, claimedBy: held.epoch, scope: 'session' });
    }

    // All or nothing: an empty batch or a batch with a gap is refused before any row of it lands.
    if (rows.length === 0 || rows.some((row, i) => row.seq !== expectedHead + 1 + i)) {
      throw new RangeError(`rows for ${sessionId} must be contiguous from ${expectedHead + 1}`);
    }

    if (held.meta.head !== expectedHead) {
      throw CoreErrors.SESSION_WRITE_CONFLICT.create(`another writer committed seq ${expectedHead + 1} of ${sessionId} first`, { sessionId, seq: expectedHead + 1 });
    }

    held.rows.push(...rows);
    held.meta = { ...held.meta, head: rows[rows.length - 1]!.seq, lastActivity: request.at, pending: request.pending };
    this.position += 1;
    const pruned = request.floor === undefined ? undefined : this.moveFloor(held, request.floor);

    return pruned ? { committed: this.committed(), pruned } : { committed: this.committed() };
  }

  private committed(): CommitPosition {
    return { slot: 0, position: this.position, lineage: this.lineage };
  }

  // The log decides where the floor is; the store drops what is under it in the same commit.
  private moveFloor(held: Held, floor: number): PrunedRecords | undefined {
    if (floor !== held.meta.floor) {
      held.meta = { ...held.meta, floor };
      held.flooredAt = held.meta.head;
    }

    const kept = held.rows.filter((row) => row.seq >= floor);
    const records = held.rows.length - kept.length;
    held.rows = kept;

    return records > 0 ? { below: floor, records } : undefined;
  }

  async fork(sessionId: string, throughSeq: number, newId: string): Promise<SessionMeta> {
    const source = this.sessions.get(sessionId);

    if (!source) {
      throw notFound(sessionId);
    }

    if (!Number.isInteger(throughSeq) || throughSeq < 0 || throughSeq > source.meta.head) {
      throw new RangeError(`cannot fork ${sessionId} at seq ${throughSeq}: it must be an integer from 0 through its head ${source.meta.head}`);
    }

    if (throughSeq < source.flooredAt) {
      throw CoreErrors.SESSION_NOT_FOUND.create(`cannot fork ${sessionId} at seq ${throughSeq}: its records were pruned`, { sessionId, throughSeq, floor: source.meta.floor });
    }

    const { ownerId, harnessId, floor } = source.meta;
    const at = Date.now();
    // A fork owes nothing: the admissions it copies are addressed to the source.
    const meta: SessionMeta = { sessionId: newId, ownerId, harnessId, createdAt: at, lastActivity: at, head: throughSeq, floor, pending: 0, branch: 'fork', origin: { sessionId, seq: throughSeq } };
    this.sessions.set(newId, { meta, rows: source.rows.filter((row) => row.seq <= throughSeq), flooredAt: source.flooredAt, epoch: 0 });
    this.position += 1;

    return meta;
  }

  async pendingSessions(): Promise<string[]> {
    return [...this.sessions.values()]
      .map((held) => held.meta)
      .filter((meta) => meta.pending > 0)
      .sort((a, b) => a.lastActivity - b.lastActivity)
      .map((meta) => meta.sessionId);
  }
}

export function createStore(): RecordStore {
  return new MapStore();
}
