// A store built the way one without multi-row transactions is: an append puts each row under its
// own key, `(sessionId, epoch, seq)`, then moves the session's head item with one
// compare-and-set. A crash between the two leaves rows the head does not cover, and `read` never
// serves them: it reads the head first and each seq up to it under the epoch that committed it.
// Nothing is checked before the puts, as nothing can be atomically in a real store of this kind:
// a stale writer puts its rows and fails its CAS, and the ranges on the head item keep its rows
// unread. A range is added by each claim that commits, about one per turn, and a floor move drops
// the ranges wholly below it. `failBeforeCas` is the crash. It keeps its items in memory, so it
// shows the recipe and nothing else; it offers no search.
import type { Appended, AppendRequest, CommitPosition, ListRequest, NewSession, RecordStore, SessionClaim, SessionMeta, SessionRead, StoredRow } from '../core/index.js';
import { sessionFenced, sessionNotFound, sessionRecordsPruned, writeConflict } from './errors.js';

export interface PutThenCasOptions {
  /** Asked between an append's row puts and its head CAS; `true` fails the append there, its rows put and its head unmoved. */
  readonly failBeforeCas?: () => boolean;
}

/** The epoch that committed a run of seqs, from `from` up to the next run's start. */
interface CommittedRun {
  readonly from: number;
  readonly epoch: number;
}

/** The session's head item: everything a CAS moves at once. */
interface HeadItem {
  readonly meta: SessionMeta;
  /** The latest epoch a claim gave. */
  readonly epoch: number;
  readonly runs: readonly CommittedRun[];
  /** The head at which the floor last moved, so a fork before it is refused. */
  readonly flooredAt: number;
}

function rowKey(sessionId: string, epoch: number, seq: number): string {
  return `${sessionId}\u0000${epoch}\u0000${seq}`;
}

function epochAt(runs: readonly CommittedRun[], seq: number): number {
  let i = runs.length - 1;

  while (runs[i]!.from > seq) {
    i -= 1;
  }

  return runs[i]!.epoch;
}

function withRun(runs: readonly CommittedRun[], from: number, epoch: number): readonly CommittedRun[] {
  return runs.at(-1)?.epoch === epoch ? runs : [...runs, { from, epoch }];
}

/** The runs from the one that covers `floor` on: a run whose every seq is below the floor is never read again. */
function withoutRunsBelow(runs: readonly CommittedRun[], floor: number): readonly CommittedRun[] {
  let first = 0;

  while (first + 1 < runs.length && runs[first + 1]!.from <= floor) {
    first += 1;
  }

  return first === 0 ? runs : runs.slice(first);
}

export class PutThenCasStore implements RecordStore {
  readonly slots = 1;
  private readonly heads = new Map<string, HeadItem>();
  private readonly rows = new Map<string, StoredRow>();
  private readonly failBeforeCas: () => boolean;
  private position = 0;
  private readonly lineage = crypto.getRandomValues(new Uint32Array(1))[0]!;

  constructor(options: PutThenCasOptions = {}) {
    this.failBeforeCas = options.failBeforeCas ?? (() => false);
  }

  /** Every row item the store holds for the session, the ones no head covers included. */
  rowItems(sessionId: string): number {
    return [...this.rows.keys()].filter((key) => key.startsWith(`${sessionId}\u0000`)).length;
  }

  /** The committed ranges the session's head item carries. */
  runItems(sessionId: string): number {
    return this.heads.get(sessionId)?.runs.length ?? 0;
  }

  async create(session: NewSession): Promise<{ meta: SessionMeta; created: boolean }> {
    const held = this.heads.get(session.sessionId);

    if (held) {
      return { meta: held.meta, created: false };
    }

    const { sessionId, ownerId, harnessId, createdAt, branch, origin } = session;
    const meta: SessionMeta = { sessionId, ownerId, harnessId, createdAt, lastActivity: createdAt, head: 0, floor: 1, pending: 0, ...(branch ? { branch, origin } : {}) };
    this.heads.set(sessionId, { meta, epoch: 0, runs: [{ from: 1, epoch: 0 }], flooredAt: 0 });

    return { meta, created: true };
  }

  async claim(sessionId: string): Promise<SessionClaim> {
    const held = this.heads.get(sessionId);

    if (!held) {
      throw sessionNotFound(sessionId);
    }

    this.heads.set(sessionId, { ...held, epoch: held.epoch + 1 });

    return { epoch: held.epoch + 1, head: held.meta.head };
  }

  async meta(sessionId: string): Promise<SessionMeta | undefined> {
    return this.heads.get(sessionId)?.meta;
  }

  async branches(sessionId: string): Promise<SessionMeta[]> {
    if (!this.heads.has(sessionId)) {
      return [];
    }

    return [...this.heads.values()]
      .map((held) => held.meta)
      .filter((meta) => meta.origin?.sessionId === sessionId)
      .sort((a, b) => (a.createdAt - b.createdAt) || a.sessionId.localeCompare(b.sessionId));
  }

  async list(ownerId: string, request: ListRequest): Promise<SessionMeta[]> {
    return [...this.heads.values()]
      .map((held) => held.meta)
      .filter((meta) => meta.ownerId === ownerId && meta.lastActivity < request.before && (request.delegates || meta.branch !== 'delegate'))
      .sort((a, b) => b.lastActivity - a.lastActivity)
      .slice(0, request.limit);
  }

  async title(sessionId: string, title: string): Promise<void> {
    const held = this.heads.get(sessionId);

    if (held) {
      this.heads.set(sessionId, { ...held, meta: { ...held.meta, title } });
    }
  }

  async delete(sessionId: string): Promise<string[]> {
    if (!this.heads.has(sessionId)) {
      return [];
    }

    const doomed = [sessionId];

    for (const id of doomed) {
      for (const { meta } of this.heads.values()) {
        if (meta.branch === 'delegate' && meta.origin?.sessionId === id) {
          doomed.push(meta.sessionId);
        }
      }
    }

    for (const id of doomed) {
      this.heads.delete(id);
      this.dropRows(id, () => true);
    }

    return doomed;
  }

  /** The head item first, then each seq it covers under the epoch that committed it: a row past the head, or under an epoch that never committed its seq, is never read. */
  async read(sessionId: string): Promise<SessionRead | undefined> {
    const held = this.heads.get(sessionId);

    if (!held) {
      return undefined;
    }

    const { head, floor } = held.meta;
    const rows: StoredRow[] = [];

    for (let seq = floor; seq <= head; ++seq) {
      rows.push(this.rows.get(rowKey(sessionId, epochAt(held.runs, seq), seq))!);
    }

    return { head, floor, rows };
  }

  async append(sessionId: string, request: AppendRequest): Promise<Appended> {
    const { epoch, expectedHead, rows } = request;
    const before = this.heads.get(sessionId);

    if (!before) {
      throw sessionNotFound(sessionId);
    }

    if (rows.length === 0 || rows.some((row, i) => row.seq !== expectedHead + 1 + i)) {
      throw new RangeError(`rows for ${sessionId} must be contiguous from ${expectedHead + 1}`);
    }

    for (const row of rows) {
      this.putIfAbsent(sessionId, rowKey(sessionId, epoch, row.seq), row);
    }

    if (this.failBeforeCas()) {
      throw new Error(`crashed between the row puts and the head CAS of ${sessionId}`);
    }

    return this.moveHead(sessionId, request);
  }

  async fork(sessionId: string, throughSeq: number, newId: string): Promise<SessionMeta> {
    const source = this.heads.get(sessionId);

    if (!source) {
      throw sessionNotFound(sessionId);
    }

    if (!Number.isInteger(throughSeq) || throughSeq < 0 || throughSeq > source.meta.head) {
      throw new RangeError(`cannot fork ${sessionId} at seq ${throughSeq}: it must be an integer from 0 through its head ${source.meta.head}`);
    }

    if (throughSeq < source.flooredAt) {
      throw sessionRecordsPruned(sessionId, throughSeq, source.meta.floor);
    }

    const { ownerId, harnessId, floor } = source.meta;
    const at = Date.now();

    for (let seq = floor; seq <= throughSeq; ++seq) {
      this.rows.set(rowKey(newId, 0, seq), this.rows.get(rowKey(sessionId, epochAt(source.runs, seq), seq))!);
    }

    const meta: SessionMeta = { sessionId: newId, ownerId, harnessId, createdAt: at, lastActivity: at, head: throughSeq, floor, pending: 0, branch: 'fork', origin: { sessionId, seq: throughSeq } };
    this.heads.set(newId, { meta, epoch: 0, runs: [{ from: 1, epoch: 0 }], flooredAt: source.flooredAt });
    this.position += 1;

    return meta;
  }

  async pendingSessions(): Promise<string[]> {
    return [...this.heads.values()]
      .map((held) => held.meta)
      .filter((meta) => meta.pending > 0)
      .sort((a, b) => a.lastActivity - b.lastActivity)
      .map((meta) => meta.sessionId);
  }

  /** A conditional put: the same row again is a retry and writes nothing; another row under the key is another writer's. */
  private putIfAbsent(sessionId: string, key: string, row: StoredRow): void {
    const held = this.rows.get(key);

    if (held && held.stored !== row.stored) {
      throw writeConflict(sessionId, row.seq);
    }

    this.rows.set(key, row);
  }

  /** The compare-and-set: the head item moves only if it is still the one the append checked. */
  private moveHead(sessionId: string, request: AppendRequest): Appended {
    const held = this.heads.get(sessionId)!;

    if (held.epoch !== request.epoch) {
      throw sessionFenced(sessionId, request.epoch, held.epoch);
    }

    if (held.meta.head !== request.expectedHead) {
      throw writeConflict(sessionId, request.expectedHead + 1);
    }

    const head = request.rows[request.rows.length - 1]!.seq;
    const floor = request.floor ?? held.meta.floor;
    const moved = floor !== held.meta.floor;
    const pruned = Math.max(0, Math.min(floor, head + 1) - held.meta.floor);
    const runs = withRun(held.runs, request.expectedHead + 1, request.epoch);
    this.heads.set(sessionId, {
      meta: { ...held.meta, head, floor, lastActivity: request.at, pending: request.pending },
      epoch: held.epoch,
      runs: moved ? withoutRunsBelow(runs, floor) : runs,
      flooredAt: moved ? head : held.flooredAt,
    });
    if (moved) {
      this.dropRows(sessionId, (seq) => seq < floor);
    }

    this.position += 1;
    const committed: CommitPosition = { slot: 0, position: this.position, lineage: this.lineage };

    return pruned > 0 ? { committed, pruned: { below: floor, records: pruned } } : { committed };
  }

  private dropRows(sessionId: string, below: (seq: number) => boolean): void {
    for (const key of [...this.rows.keys()]) {
      const [owner, , seq] = key.split('\u0000');

      if (owner === sessionId && below(Number(seq))) {
        this.rows.delete(key);
      }
    }
  }
}

export function putThenCasStore(options?: PutThenCasOptions): PutThenCasStore {
  return new PutThenCasStore(options);
}
