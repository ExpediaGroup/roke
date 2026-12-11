// One pod of the shared-store deployment: queue loops over one Postgres, no host and no volume.
// Each loop has its own store and connection counter, and runs one turn at a time, so a turn's
// round trips are exactly the counter's movement across it. SIGTERM stops the loops taking
// messages and exits once their turns end.
import { Pool } from 'pg';
import { chatModel, systemPrompt } from '@expediagroup/roke';
import { countingStore } from './counting.js';
import { lookupTool, scriptedModel } from './model.js';
import { poolDb } from './pool-db.js';
import { postgresQueue } from './postgres-queue.js';
import { postgresStore } from './postgres-store.js';
import { queueWorker } from './queue-worker.js';

const name = `pod-${process.env.ORDINAL}`;
const loops = Number(process.env.LOOPS ?? '8');
const ttlMs = Number(process.env.LEASE_TTL_MS ?? '5000');
const IDLE_MS = 10;

const pool = new Pool({ connectionString: process.env.DATABASE_URL, max: loops * 2 });
const queue = postgresQueue({ db: poolDb(pool), visibilityMs: ttlMs, retryMs: 250 });
const results = poolDb(pool);
const model = chatModel({ provider: scriptedModel(), system: systemPrompt('You are a terse assistant. Use tools when asked.') });
let stopping = false;

async function loop(index: number): Promise<void> {
  const db = poolDb(pool);
  const counted = countingStore(postgresStore({ db, lease: { ttlMs, holder: `${name}/${index}` } }));
  const worker = queueWorker({ store: counted.store, model, tools: [lookupTool], queue });

  while (!stopping) {
    const roundTrips = db.roundTrips;
    const calls = counted.calls();
    const started = performance.now();
    const handled = await worker.next();

    if (handled.kind === 'idle') {
      await Bun.sleep(IDLE_MS);
      continue;
    }

    if (handled.kind !== 'acked') {
      continue;
    }

    const { result } = handled;
    await results.query(
      `INSERT INTO turn_results (request_id, session_id, outcome, code, ms, round_trips, store_calls, pod)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (request_id) DO NOTHING`,
      [handled.requestId, result.sessionId, result.outcome, result.error?.code ?? null, performance.now() - started, db.roundTrips - roundTrips, counted.calls() - calls, name],
    );
  }
}

const running = Promise.all(Array.from({ length: loops }, (_, index) => loop(index)));

process.on('SIGTERM', function () {
  stopping = true;
  const started = performance.now();
  void running.then(async function () {
    await pool.end();
    console.log(JSON.stringify({ event: 'drained', pod: name, ms: Math.round(performance.now() - started) }));
    process.exit(0);
  });
});

console.log(JSON.stringify({ event: 'ready', pod: name, loops, ttlMs }));
