// The pods' own queue as a jobs table in the same Postgres: at least once with a visibility timeout,
// the delivery SQS gives. `SKIP LOCKED` lets every pod's loops take messages without waiting on
// each other. The results table is how the driver hears an answer; it is not part of the queue.
import type { Delivery, QueuedTurn, TurnQueue } from './queue-worker.js';
import type { SqlRunner } from './postgres-store.js';

const SCHEMA = `
CREATE TABLE IF NOT EXISTS jobs (
  id bigserial PRIMARY KEY,
  request_id text NOT NULL,
  session_id text NOT NULL,
  owner_id text NOT NULL,
  message text NOT NULL,
  visible_at double precision NOT NULL,
  receipt text
);
CREATE INDEX IF NOT EXISTS jobs_visible ON jobs (visible_at);
CREATE TABLE IF NOT EXISTS turn_results (
  request_id text PRIMARY KEY,
  session_id text NOT NULL,
  outcome text NOT NULL,
  code text,
  ms double precision NOT NULL,
  round_trips integer NOT NULL,
  store_calls integer NOT NULL,
  pod text NOT NULL
)
`;

export async function queueSchema(db: SqlRunner): Promise<void> {
  for (const statement of SCHEMA.split(';').map((text) => text.trim()).filter((text) => text.length > 0)) {
    await db.query(statement);
  }
}

export interface PostgresQueueOptions {
  readonly db: SqlRunner;
  readonly visibilityMs: number;
  readonly retryMs: number;
  /** Default `Date.now`. */
  readonly now?: () => number;
}

interface JobRow {
  request_id: string;
  session_id: string;
  owner_id: string;
  message: string;
  receipt: string;
}

export function postgresQueue(options: PostgresQueueOptions): TurnQueue {
  const { db, visibilityMs, retryMs, now = Date.now } = options;

  async function receive(): Promise<Delivery | undefined> {
    const at = now();
    const taken = await db.query<JobRow>(
      `UPDATE jobs SET visible_at = $2, receipt = $3
       WHERE id = (SELECT id FROM jobs WHERE visible_at <= $1 ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1)
       RETURNING request_id, session_id, owner_id, message, receipt`,
      [at, at + visibilityMs, crypto.randomUUID()],
    );
    const job = taken.rows[0];

    if (!job) {
      return undefined;
    }

    const turn: QueuedTurn = { requestId: job.request_id, sessionId: job.session_id, ownerId: job.owner_id, message: job.message };

    return { receipt: job.receipt, turn };
  }

  async function ack(receipt: string): Promise<boolean> {
    const deleted = await db.query<{ id: string }>('DELETE FROM jobs WHERE receipt = $1 RETURNING id', [receipt]);

    return deleted.rows.length > 0;
  }

  async function retry(receipt: string): Promise<void> {
    await db.query('UPDATE jobs SET visible_at = $2 WHERE receipt = $1', [receipt, now() + retryMs]);
  }

  return { receive, ack, retry };
}

export async function enqueue(db: SqlRunner, turn: QueuedTurn, now: number = Date.now()): Promise<void> {
  await db.query('INSERT INTO jobs (request_id, session_id, owner_id, message, visible_at) VALUES ($1, $2, $3, $4, $5)', [turn.requestId, turn.sessionId, turn.ownerId, turn.message, now]);
}
