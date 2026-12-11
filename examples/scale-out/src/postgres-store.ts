// A `RecordStore` over Postgres: one `sessions` table and one `rows` table, so any process that
// reaches the database can serve any session. Postgres has transactions, so `append` is one, not
// the put-then-CAS recipe a store without them needs.
import { CoreErrors } from '@expediagroup/roke';
import type { Appended, AppendRequest, ListRequest, NewSession, RecordStore, SessionClaim, SessionMeta, SessionRead, StoredRow } from '@expediagroup/roke';

/** The one call the store makes: a PGlite instance, a transaction on one, or a thin wrapper over a node-postgres pool. */
export interface SqlRunner {
  query<R>(text: string, params?: unknown[]): Promise<{ rows: R[] }>;
}

export interface PostgresDb extends SqlRunner {
  /** Commits when `body` resolves and rolls back when it rejects. */
  transaction<T>(body: (tx: SqlRunner) => Promise<T>): Promise<T>;
}

export interface PostgresLease {
  /** How long a claim holds the session against every other claim, release or not. */
  readonly ttlMs: number;
  /** Names this process in the refusal another process gets while the lease holds. */
  readonly holder: string;
}

export interface PostgresStoreOptions {
  readonly db: PostgresDb;
  /** Absent: `claim` is unconditional and the epoch alone fences, as the contract's default. */
  readonly lease?: PostgresLease;
  /** Stamps a fork's creation and times the lease. Default `Date.now`. */
  readonly now?: () => number;
}

interface SessionRow {
  session_id: string;
  owner_id: string;
  harness_id: string;
  title: string | null;
  created_at: number;
  last_activity: number;
  head: number;
  floor: number;
  pending: number;
  branch: 'fork' | 'delegate' | null;
  origin_session_id: string | null;
  origin_seq: number | null;
  origin_action_id: string | null;
}

interface Guard {
  epoch: number;
  head: number;
  floor: number;
}

interface ReadRow {
  head: number;
  floor: number;
  seq: number | null;
  kind: string | null;
  stored: string | null;
}

const SESSION_COLUMNS = 'session_id, owner_id, harness_id, title, created_at, last_activity, head, floor, pending, branch, origin_session_id, origin_seq, origin_action_id';
const LINEAGE_SPAN = 2 ** 31;

// The lease lives on the session row beside the epoch, so a claim is one UPDATE and an append
// checks the fence on the row it already locks. `floored_at` is the head when the floor last
// moved: a fork before it would need records the floor pruned.
const SCHEMA = `
CREATE TABLE IF NOT EXISTS sessions (
  session_id text PRIMARY KEY,
  owner_id text NOT NULL,
  harness_id text NOT NULL,
  title text,
  created_at double precision NOT NULL,
  last_activity double precision NOT NULL,
  head integer NOT NULL DEFAULT 0,
  floor integer NOT NULL DEFAULT 1,
  pending integer NOT NULL DEFAULT 0,
  floored_at integer NOT NULL DEFAULT 0,
  branch text,
  origin_session_id text,
  origin_seq integer,
  origin_action_id text,
  epoch integer NOT NULL DEFAULT 0,
  holder text,
  expires_at double precision
);
CREATE INDEX IF NOT EXISTS sessions_by_owner ON sessions (owner_id, last_activity DESC);
CREATE INDEX IF NOT EXISTS sessions_by_origin ON sessions (origin_session_id);
CREATE INDEX IF NOT EXISTS sessions_pending ON sessions (last_activity) WHERE pending > 0;
CREATE TABLE IF NOT EXISTS rows (
  session_id text NOT NULL REFERENCES sessions (session_id) ON DELETE CASCADE,
  seq integer NOT NULL,
  kind text NOT NULL,
  stored text NOT NULL,
  PRIMARY KEY (session_id, seq)
);
CREATE SEQUENCE IF NOT EXISTS commit_position;
CREATE TABLE IF NOT EXISTS store_lineage (
  only_row boolean PRIMARY KEY DEFAULT true CHECK (only_row),
  lineage double precision NOT NULL
);
`;

/** Idempotent: every process may run it at start. The lineage is minted once, with the database, because its positions never rewind. */
export async function postgresSchema(db: PostgresDb): Promise<void> {
  await db.transaction(async (tx) => {
    for (const statement of SCHEMA.split(';').map((text) => text.trim()).filter((text) => text.length > 0)) {
      await tx.query(statement);
    }

    await tx.query('INSERT INTO store_lineage (lineage) VALUES ($1) ON CONFLICT DO NOTHING', [Math.floor(Math.random() * LINEAGE_SPAN)]);
  });
}

function metaOf(row: SessionRow): SessionMeta {
  const meta: SessionMeta = {
    sessionId: row.session_id,
    ownerId: row.owner_id,
    harnessId: row.harness_id,
    ...(row.title === null ? {} : { title: row.title }),
    createdAt: row.created_at,
    lastActivity: row.last_activity,
    head: row.head,
    floor: row.floor,
    pending: row.pending,
  };

  if (row.branch === null || row.origin_session_id === null || row.origin_seq === null) {
    return meta;
  }

  const origin = { sessionId: row.origin_session_id, seq: row.origin_seq, ...(row.origin_action_id === null ? {} : { actionId: row.origin_action_id }) };

  return { ...meta, branch: row.branch, origin };
}

function sessionNotFound(sessionId: string): Error {
  return CoreErrors.SESSION_NOT_FOUND.create(`this store does not hold session ${sessionId}`, { sessionId });
}

function sessionFenced(sessionId: string, epoch: number, claimedBy: number): Error {
  return CoreErrors.SESSION_FENCED.create(`session ${sessionId} was claimed under epoch ${claimedBy}; this writer holds epoch ${epoch}`, { sessionId, epoch, claimedBy, scope: 'session' });
}

function writeConflict(sessionId: string, seq: number): Error {
  return CoreErrors.SESSION_WRITE_CONFLICT.create(`another writer committed seq ${seq} of ${sessionId} first`, { sessionId, seq });
}

function assertContiguous(sessionId: string, request: AppendRequest): void {
  const { rows, expectedHead } = request;

  if (rows.length === 0 || rows.some((row, i) => row.seq !== expectedHead + 1 + i)) {
    throw new RangeError(`rows for ${sessionId} must be contiguous from ${expectedHead + 1}`);
  }
}

function assertLease(lease: PostgresLease | undefined): void {
  if (lease && !(lease.ttlMs > 0 && Number.isFinite(lease.ttlMs))) {
    throw new RangeError(`lease ttlMs must be a positive finite number, got ${String(lease.ttlMs)}`);
  }
}

/** One partition: placement is the database's business, not the session id's. Search is not offered. */
export class PostgresStore implements RecordStore {
  readonly slots = 1;
  private readonly db: PostgresDb;
  private readonly lease: PostgresLease | undefined;
  private readonly now: () => number;

  constructor(options: PostgresStoreOptions) {
    assertLease(options.lease);
    this.db = options.db;
    this.lease = options.lease;
    this.now = options.now ?? Date.now;
  }

  async create(session: NewSession): Promise<{ meta: SessionMeta; created: boolean }> {
    const { sessionId, ownerId, harnessId, createdAt, branch, origin } = session;
    const inserted = await this.db.query<SessionRow>(
      `INSERT INTO sessions (session_id, owner_id, harness_id, created_at, last_activity, branch, origin_session_id, origin_seq, origin_action_id)
       VALUES ($1, $2, $3, $4, $4, $5, $6, $7, $8) ON CONFLICT (session_id) DO NOTHING RETURNING ${SESSION_COLUMNS}`,
      [sessionId, ownerId, harnessId, createdAt, branch ? branch : null, branch ? origin?.sessionId ?? null : null, branch ? origin?.seq ?? null : null, branch ? origin?.actionId ?? null : null],
    );

    if (inserted.rows[0]) {
      return { meta: metaOf(inserted.rows[0]), created: true };
    }

    const held = await this.meta(sessionId);

    if (!held) {
      throw sessionNotFound(sessionId);
    }

    return { meta: held, created: false };
  }

  async claim(sessionId: string): Promise<SessionClaim> {
    if (!this.lease) {
      return this.claimUnconditionally(sessionId);
    }

    const at = this.now();
    const taken = await this.db.query<SessionClaim>(
      `UPDATE sessions SET epoch = epoch + 1, holder = $2, expires_at = $3
       WHERE session_id = $1 AND (holder IS NULL OR expires_at <= $4) RETURNING epoch, head`,
      [sessionId, this.lease.holder, at + this.lease.ttlMs, at],
    );

    if (taken.rows[0]) {
      return taken.rows[0];
    }

    return this.refuseClaim(sessionId);
  }

  private async claimUnconditionally(sessionId: string): Promise<SessionClaim> {
    const taken = await this.db.query<SessionClaim>('UPDATE sessions SET epoch = epoch + 1 WHERE session_id = $1 RETURNING epoch, head', [sessionId]);

    if (!taken.rows[0]) {
      throw sessionNotFound(sessionId);
    }

    return taken.rows[0];
  }

  // Only a refused claim pays this second read, to tell a held session from a missing one.
  private async refuseClaim(sessionId: string): Promise<never> {
    const held = await this.db.query<{ holder: string; expires_at: number }>('SELECT holder, expires_at FROM sessions WHERE session_id = $1', [sessionId]);
    const lease = held.rows[0];

    if (!lease) {
      throw sessionNotFound(sessionId);
    }

    throw CoreErrors.SESSION_BUSY.create(`session ${sessionId} is leased to ${lease.holder}`, { sessionId, holder: lease.holder, expiresAt: lease.expires_at });
  }

  // The epoch is kept: the releasing writer may still append under it until someone claims again.
  async release(sessionId: string, epoch: number): Promise<void> {
    if (!this.lease) {
      return;
    }

    await this.db.query('UPDATE sessions SET holder = NULL, expires_at = NULL WHERE session_id = $1 AND epoch = $2', [sessionId, epoch]);
  }

  async meta(sessionId: string): Promise<SessionMeta | undefined> {
    const found = await this.db.query<SessionRow>(`SELECT ${SESSION_COLUMNS} FROM sessions WHERE session_id = $1`, [sessionId]);

    return found.rows[0] && metaOf(found.rows[0]);
  }

  async branches(sessionId: string): Promise<SessionMeta[]> {
    const found = await this.db.query<SessionRow>(
      `SELECT ${SESSION_COLUMNS} FROM sessions
       WHERE origin_session_id = $1 AND EXISTS (SELECT 1 FROM sessions WHERE session_id = $1)
       ORDER BY created_at, session_id`,
      [sessionId],
    );

    return found.rows.map(metaOf);
  }

  async list(ownerId: string, request: ListRequest): Promise<SessionMeta[]> {
    const found = await this.db.query<SessionRow>(
      `SELECT ${SESSION_COLUMNS} FROM sessions
       WHERE owner_id = $1 AND last_activity < $2 AND ($3 OR branch IS DISTINCT FROM 'delegate')
       ORDER BY last_activity DESC LIMIT $4`,
      [ownerId, request.before, request.delegates, request.limit],
    );

    return found.rows.map(metaOf);
  }

  async title(sessionId: string, title: string): Promise<void> {
    await this.db.query('UPDATE sessions SET title = $2 WHERE session_id = $1', [sessionId, title]);
  }

  // Forks are never followed: only an agent branch dies with its parent. The rows go by cascade.
  async delete(sessionId: string): Promise<string[]> {
    const deleted = await this.db.query<{ session_id: string }>(
      `WITH RECURSIVE doomed (session_id) AS (
         SELECT session_id FROM sessions WHERE session_id = $1
         UNION ALL
         SELECT child.session_id FROM sessions child JOIN doomed ON child.origin_session_id = doomed.session_id WHERE child.branch = 'delegate'
       )
       DELETE FROM sessions WHERE session_id IN (SELECT session_id FROM doomed) RETURNING session_id`,
      [sessionId],
    );

    return deleted.rows.map((row) => row.session_id);
  }

  // One statement, so the head and the rows are of one snapshot.
  async read(sessionId: string): Promise<SessionRead | undefined> {
    const found = await this.db.query<ReadRow>(
      `SELECT s.head, s.floor, r.seq, r.kind, r.stored FROM sessions s
       LEFT JOIN rows r ON r.session_id = s.session_id AND r.seq >= s.floor
       WHERE s.session_id = $1 ORDER BY r.seq`,
      [sessionId],
    );
    const first = found.rows[0];

    if (!first) {
      return undefined;
    }

    const rows: StoredRow[] = [];

    for (const row of found.rows) {
      if (row.seq !== null && row.kind !== null && row.stored !== null) {
        rows.push({ seq: row.seq, kind: row.kind, stored: row.stored });
      }
    }

    return { head: first.head, floor: first.floor, rows };
  }

  async append(sessionId: string, request: AppendRequest): Promise<Appended> {
    assertContiguous(sessionId, request);

    return this.db.transaction(async (tx) => {
      const guard = await this.locked(tx, sessionId);

      if (request.epoch !== guard.epoch) {
        throw sessionFenced(sessionId, request.epoch, guard.epoch);
      }

      if (guard.head !== request.expectedHead) {
        throw writeConflict(sessionId, request.expectedHead + 1);
      }

      return this.commit(tx, sessionId, request, guard);
    });
  }

  // The row lock serializes every writer of the session, so the fence and the head are checked against what is committed.
  private async locked(tx: SqlRunner, sessionId: string): Promise<Guard> {
    const found = await tx.query<Guard>('SELECT epoch, head, floor FROM sessions WHERE session_id = $1 FOR UPDATE', [sessionId]);

    if (!found.rows[0]) {
      throw sessionNotFound(sessionId);
    }

    return found.rows[0];
  }

  private async commit(tx: SqlRunner, sessionId: string, request: AppendRequest, guard: Guard): Promise<Appended> {
    const { rows } = request;
    const head = rows[rows.length - 1]!.seq;
    const floor = request.floor ?? guard.floor;

    await tx.query(
      'INSERT INTO rows (session_id, seq, kind, stored) SELECT $1, * FROM unnest($2::integer[], $3::text[], $4::text[])',
      [sessionId, rows.map((row) => row.seq), rows.map((row) => row.kind), rows.map((row) => row.stored)],
    );

    // The sequence is taken under the session's lock, so a session's later commits always land after its earlier ones.
    const stamped = await tx.query<{ position: number; lineage: number }>(
      `UPDATE sessions SET head = $2, last_activity = $3, pending = $4, floor = $5,
         floored_at = CASE WHEN $5 <> floor THEN $2 ELSE floored_at END
       WHERE session_id = $1
       RETURNING nextval('commit_position')::double precision AS position, (SELECT lineage FROM store_lineage) AS lineage`,
      [sessionId, head, request.at, request.pending, floor],
    );
    const { position, lineage } = stamped.rows[0]!;
    const committed = { slot: 0, position, lineage };

    if (request.floor === undefined) {
      return { committed };
    }

    const pruned = await tx.query<{ records: number }>(
      'WITH gone AS (DELETE FROM rows WHERE session_id = $1 AND seq < $2 RETURNING 1) SELECT count(*)::integer AS records FROM gone',
      [sessionId, request.floor],
    );
    const records = pruned.rows[0]!.records;

    return records > 0 ? { committed, pruned: { below: request.floor, records } } : { committed };
  }

  async fork(sessionId: string, throughSeq: number, newId: string): Promise<SessionMeta> {
    return this.db.transaction(async (tx) => {
      const found = await tx.query<SessionRow & { floored_at: number }>(`SELECT ${SESSION_COLUMNS}, floored_at FROM sessions WHERE session_id = $1 FOR SHARE`, [sessionId]);
      const source = found.rows[0];

      if (!source) {
        throw sessionNotFound(sessionId);
      }

      if (!Number.isInteger(throughSeq) || throughSeq < 0 || throughSeq > source.head) {
        throw new RangeError(`cannot fork ${sessionId} at seq ${throughSeq}: it must be an integer from 0 through its head ${source.head}`);
      }

      if (throughSeq < source.floored_at) {
        throw CoreErrors.SESSION_NOT_FOUND.create(`cannot fork ${sessionId} at seq ${throughSeq}: records below the retention floor ${source.floor} were pruned`, { sessionId, throughSeq, floor: source.floor });
      }

      return this.copy(tx, source, throughSeq, newId);
    });
  }

  // A fork's copies of admissions are addressed to the source, so the fork owes nothing.
  private async copy(tx: SqlRunner, source: SessionRow & { floored_at: number }, throughSeq: number, newId: string): Promise<SessionMeta> {
    const at = this.now();
    const inserted = await tx.query<SessionRow>(
      `INSERT INTO sessions (session_id, owner_id, harness_id, created_at, last_activity, head, floor, pending, floored_at, branch, origin_session_id, origin_seq)
       VALUES ($1, $2, $3, $4, $4, $5, $6, 0, $7, 'fork', $8, $5) RETURNING ${SESSION_COLUMNS}`,
      [newId, source.owner_id, source.harness_id, at, throughSeq, source.floor, source.floored_at, source.session_id],
    );

    await tx.query('INSERT INTO rows (session_id, seq, kind, stored) SELECT $1, seq, kind, stored FROM rows WHERE session_id = $2 AND seq <= $3', [newId, source.session_id, throughSeq]);

    return metaOf(inserted.rows[0]!);
  }

  async pendingSessions(): Promise<string[]> {
    const found = await this.db.query<{ session_id: string }>('SELECT session_id FROM sessions WHERE pending > 0 ORDER BY last_activity', []);

    return found.rows.map((row) => row.session_id);
  }
}

export function postgresStore(options: PostgresStoreOptions): PostgresStore {
  return new PostgresStore(options);
}
