// One driver, two deployments, one table. The same workload (sessions sending turns with request
// ids, retried under the same id until answered) runs against routed SQLite slots and then against
// a shared Postgres, each through a rolling restart and a crash; the routed one also moves a slot
// under load and restarts its old owner on the stale volume. Every acknowledged turn is looked for
// in the log at the end.
import { resolve } from 'node:path';
import { Pool } from 'pg';
import { SessionLog, slotOf } from '@expediagroup/roke';
import { p, printTable } from 'shared/measure';
import { poolDb } from './pool-db.js';
import { enqueue, queueSchema } from './postgres-queue.js';
import { postgresSchema, postgresStore } from './postgres-store.js';
import type { QueuedTurn } from './queue-worker.js';
import type { Call, CallAnswer } from './routed/calls.js';
import { requestTransfer } from './routed/lease.js';
import { ownerOfSlot, podName } from './routed/placement.js';

const REPLICAS = 3;
const SLOTS = 32;
const USERS = Number(process.env.USERS ?? '48');
const THINK_MS = Number(process.env.THINK_MS ?? '50');
const STEADY_MS = Number(process.env.STEADY_MS ?? '10000');
const SETTLE_MS = 4_000;
const RETRY_MS = 50;
const RESULT_TIMEOUT_MS = 20_000;
const POLL_MS = 10;
const PROJECT = 'roke-scale-out';
const NODE_PORTS = [3100, 3101, 3102];
const LEASE_URL = 'http://localhost:3200';
const DATABASE_URL = 'postgres://postgres:roke@localhost:5433/roke';
const here = resolve(import.meta.dir, '..');

async function sh(args: string[]): Promise<string> {
  const proc = Bun.spawn(args, { cwd: here, stdout: 'pipe', stderr: 'pipe' });
  const [out, err, code] = await Promise.all([new Response(proc.stdout).text(), new Response(proc.stderr).text(), proc.exited]);

  if (code !== 0) {
    throw new Error(`${args.join(' ')} exited ${code}: ${err.trim()}`);
  }

  return out;
}

function compose(...args: string[]): Promise<string> {
  return sh(['docker', 'compose', '-p', PROJECT, '--profile', 'routed', '--profile', 'shared', ...args]);
}

const started = performance.now();

function note(text: string): void {
  console.log(`${((performance.now() - started) / 1000).toFixed(2).padStart(7)} s  ${text}`);
}

// ---------------------------------------------------------------------------------------------
// The workload, the same for both deployments.

interface Answered {
  readonly ms?: number;
  readonly roundTrips?: number;
  readonly storeCalls?: number;
}

/** `undefined` is any answer that is not a success: the driver sends the same request id again. */
interface Deployment {
  readonly name: string;
  create(ownerId: string): Promise<string>;
  turn(turn: QueuedTurn): Promise<Answered | undefined>;
  settled(sessionId: string): Promise<ReadonlySet<string>>;
  /** Store calls and turns so far, for a deployment whose turns do not report their own. */
  counters?(): Promise<{ readonly turns: number; readonly storeCalls: number }>;
  chaos(load: Load): Promise<string[]>;
}

interface Acked extends Answered {
  readonly requestId: string;
  readonly at: number;
  /** From the first send of the request to its answer, retries and redeliveries included. */
  readonly waitedMs: number;
}

interface Load {
  readonly sessions: readonly { readonly sessionId: string; readonly ownerId: string }[];
  readonly acked: Map<string, Acked[]>;
  retries: number;
  running: boolean;
}

async function drive(deployment: Deployment, load: Load, session: { sessionId: string; ownerId: string }): Promise<void> {
  const acked = load.acked.get(session.sessionId)!;

  for (let n = 0; load.running; ++n) {
    const turn: QueuedTurn = { requestId: `${session.sessionId}/${n}`, sessionId: session.sessionId, ownerId: session.ownerId, message: 'research this' };
    const sent = performance.now();

    for (;;) {
      const answered = await deployment.turn(turn);

      if (answered) {
        const at = performance.now();
        acked.push({ ...answered, requestId: turn.requestId, at, waitedMs: at - sent });
        break;
      }

      load.retries += 1;

      if (!load.running) {
        return;
      }

      await Bun.sleep(RETRY_MS);
    }

    await Bun.sleep(THINK_MS);
  }
}

interface Row {
  readonly deployment: string;
  readonly acked: number;
  readonly lost: number;
  readonly retries: number;
  readonly p50: number;
  readonly p99: number;
  readonly worstWaitMs: number;
  readonly storeCalls: number;
  readonly roundTrips: number | undefined;
}

async function run(deployment: Deployment): Promise<Row> {
  const users = Array.from({ length: USERS }, (_, i) => `user-${i}`);
  const sessions = await Promise.all(users.map(async (ownerId) => ({ sessionId: await deployment.create(ownerId), ownerId })));
  const load: Load = { sessions, acked: new Map(sessions.map((session) => [session.sessionId, []])), retries: 0, running: true };
  const drivers = sessions.map((session) => drive(deployment, load, session));
  note(`${deployment.name}: load, ${USERS} sessions, a turn ${THINK_MS} ms after each answer`);

  const steadyFrom = performance.now();
  const countersBefore = await deployment.counters?.();
  await Bun.sleep(STEADY_MS);
  const countersAfter = await deployment.counters?.();
  const steadyTo = performance.now();
  note(`${deployment.name}: steady window closed`);

  const findings = await deployment.chaos(load);
  await Bun.sleep(SETTLE_MS);
  load.running = false;
  await Promise.all(drivers);
  note(`${deployment.name}: load stopped`);

  let acked = 0;
  let lost = 0;

  for (const { sessionId } of sessions) {
    const kept = await deployment.settled(sessionId);
    const answered = load.acked.get(sessionId)!;
    acked += answered.length;
    lost += answered.filter((turn) => !kept.has(turn.requestId)).length;
  }

  const steady = [...load.acked.values()].flat().filter((turn) => turn.at >= steadyFrom && turn.at <= steadyTo);
  const latencies = steady.flatMap((turn) => (turn.ms === undefined ? [] : [turn.ms]));
  const counted = steady.filter((turn) => turn.storeCalls !== undefined);
  const storeCalls = countersBefore && countersAfter
    ? (countersAfter.storeCalls - countersBefore.storeCalls) / (countersAfter.turns - countersBefore.turns)
    : counted.reduce((sum, turn) => sum + turn.storeCalls!, 0) / counted.length;
  const roundTrips = counted.length > 0 && counted[0]!.roundTrips !== undefined ? counted.reduce((sum, turn) => sum + turn.roundTrips!, 0) / counted.length : undefined;

  for (const finding of findings) {
    note(`${deployment.name}: ${finding}`);
  }

  const worstWaitMs = Math.max(...[...load.acked.values()].flat().map((turn) => turn.waitedMs));

  return { deployment: deployment.name, acked, lost, retries: load.retries, p50: p(latencies, 50), p99: p(latencies, 99), worstWaitMs, storeCalls, roundTrips };
}

// ---------------------------------------------------------------------------------------------
// Routed SQLite slots: three nodes, a lease service, a router in every node.

let nextNode = 0;

async function post<T>(url: string, body: unknown): Promise<T> {
  const response = await fetch(url, { method: 'POST', body: JSON.stringify(body) });

  if (!response.ok) {
    throw new Error(`${url} answered ${response.status}: ${await response.text()}`);
  }

  return await response.json() as T;
}

/** Round-robin over the nodes, as a Service would; any node routes any call. */
async function call(body: Call): Promise<CallAnswer> {
  const port = NODE_PORTS[nextNode++ % NODE_PORTS.length]!;

  try {
    const response = await fetch(`http://localhost:${port}/call`, { method: 'POST', body: JSON.stringify(body) });

    return await response.json() as CallAnswer;
  }
  catch {
    return { kind: 'unavailable', reason: `localhost:${port} is down` };
  }
}

async function callUntilServed(body: Call): Promise<CallAnswer & { kind: 'served' }> {
  for (;;) {
    const answer = await call(body);

    if (answer.kind === 'served') {
      return answer;
    }

    await Bun.sleep(RETRY_MS);
  }
}

async function healthy(port: number): Promise<boolean> {
  try {
    return (await fetch(`http://localhost:${port}/healthz`)).ok;
  }
  catch {
    return false;
  }
}

async function waitHealthy(port: number): Promise<number> {
  const waitStarted = performance.now();

  while (!(await healthy(port))) {
    await Bun.sleep(50);
  }

  return performance.now() - waitStarted;
}

interface Released {
  readonly drained: boolean;
  readonly image: unknown;
  readonly errors: readonly string[];
  readonly claimed: number;
}

/** roke-2's slot with the most sessions: the one whose move the load feels most. */
function busiestSlotOf(owner: number, load: Load): number {
  const counts = new Map<number, number>();

  for (const { sessionId } of load.sessions) {
    const slot = slotOf(sessionId, SLOTS);

    if (ownerOfSlot(slot, { replicas: REPLICAS }) === owner) {
      counts.set(slot, (counts.get(slot) ?? 0) + 1);
    }
  }

  return [...counts.entries()].sort((a, b) => b[1] - a[1])[0]![0];
}

function ackedOn(load: Load, slot: number): number {
  return load.sessions.filter(({ sessionId }) => slotOf(sessionId, SLOTS) === slot).reduce((sum, { sessionId }) => sum + load.acked.get(sessionId)!.length, 0);
}

async function moveSlot(load: Load, findings: string[]): Promise<{ slot: number; before: number }> {
  const from = 2;
  const to = 0;
  const slot = busiestSlotOf(from, load);
  const before = ackedOn(load, slot);
  note(`move slot ${slot} (${load.sessions.filter(({ sessionId }) => slotOf(sessionId, SLOTS) === slot).length} sessions) from ${podName(from)} to ${podName(to)} under load`);

  const releaseStarted = performance.now();
  const released = await post<Released>(`http://localhost:${NODE_PORTS[from]}/admin/release`, { slot });
  note(`${podName(from)}: host.release(${slot}) in ${(performance.now() - releaseStarted).toFixed(0)} ms, drained ${released.drained}, image ${JSON.stringify(released.image)}, errors [${released.errors.join(', ')}], claimed epoch ${released.claimed}`);

  const transferred = await requestTransfer(LEASE_URL, { slot, from: podName(from), to: podName(to), claimed: released.claimed });
  note(`lease: ${JSON.stringify(transferred)}`);

  const acquired = await post<unknown>(`http://localhost:${NODE_PORTS[to]}/admin/acquire`, { slot });
  note(`${podName(to)}: opened slot ${slot}: ${JSON.stringify(acquired)}`);
  findings.push(`slot ${slot} moved in ${(performance.now() - releaseStarted).toFixed(0)} ms; its sessions had ${before} turns acked before the move`);

  return { slot, before };
}

async function restartOldOwner(load: Load, moved: { slot: number; before: number }, findings: string[]): Promise<void> {
  const { slot, before } = moved;
  const ordinal = 2;
  note(`${podName(ordinal)}: restart on its stale volume, which still holds slot ${slot}'s file`);
  await compose('stop', '-t', '60', podName(ordinal));
  await compose('start', podName(ordinal));
  await waitHealthy(NODE_PORTS[ordinal]!);

  const stale = await post<unknown>(`http://localhost:${NODE_PORTS[ordinal]}/admin/image`, { slot });
  note(`${podName(ordinal)}: images its stale copy of slot ${slot}: ${JSON.stringify(stale)}`);
  const owner = await post<unknown>(`http://localhost:${NODE_PORTS[0]}/admin/image`, { slot });
  note(`${podName(0)}: images slot ${slot}: ${JSON.stringify(owner)}`);
  findings.push(`old owner's image of slot ${slot}: ${JSON.stringify(stale)}; the new owner's after it: ${JSON.stringify(owner)}; turns acked on the slot since the move: ${ackedOn(load, slot) - before}`);
}

const routed: Deployment = {
  name: 'routed SQLite slots',
  async create(ownerId) {
    const answer = await callUntilServed({ kind: 'create', ownerId });

    return (answer.value as { sessionId: string }).sessionId;
  },
  async turn(turn) {
    const answer = await call({ kind: 'send', sessionId: turn.sessionId, requestId: turn.requestId, message: turn.message });

    if (answer.kind !== 'served' || answer.value.kind !== 'answered' || answer.value.outcome !== 'success') {
      return undefined;
    }

    return { ms: answer.value.ms };
  },
  async settled(sessionId) {
    const answer = await callUntilServed({ kind: 'settled', sessionId });

    return new Set(answer.value.kind === 'settled' ? answer.value.requestIds : []);
  },
  async counters() {
    const all = await Promise.all(NODE_PORTS.map(async (port) => await (await fetch(`http://localhost:${port}/stats`)).json() as { turns: number; storeCalls: number }));

    return { turns: all.reduce((sum, node) => sum + node.turns, 0), storeCalls: all.reduce((sum, node) => sum + node.storeCalls, 0) };
  },
  async chaos(load) {
    const findings: string[] = [];
    note('roke-0: rolling restart (SIGTERM, drain, start on the same volume)');
    await compose('stop', '-t', '60', 'roke-0');
    await compose('start', 'roke-0');
    note(`roke-0: healthy again after ${(await waitHealthy(NODE_PORTS[0]!)).toFixed(0)} ms more`);
    await Bun.sleep(SETTLE_MS);

    note('roke-1: crash (kill -9, start on the same volume)');
    await compose('kill', '-s', 'SIGKILL', 'roke-1');
    await compose('start', 'roke-1');
    note(`roke-1: healthy again after ${(await waitHealthy(NODE_PORTS[1]!)).toFixed(0)} ms more`);
    await Bun.sleep(SETTLE_MS);

    // The new owner restores the slot from the kernel's image, which Litestream turns off.
    if (process.env.REPLICATION === 'litestream') {
      findings.push('no slot move under Litestream: the move restores from the kernel\'s image');

      return findings;
    }

    const moved = await moveSlot(load, findings);
    await Bun.sleep(SETTLE_MS);
    await restartOldOwner(load, moved, findings);

    return findings;
  },
};

async function bootRouted(): Promise<void> {
  note('compose up: a lease service and 3 nodes, a volume each, one shared blob volume');
  await compose('up', '-d', '--build', 'lease', 'roke-0', 'roke-1', 'roke-2');
  await Promise.all(NODE_PORTS.map(waitHealthy));
  note('all nodes healthy');
}

// ---------------------------------------------------------------------------------------------
// A shared Postgres: three pods of queue loops, no host, no volume.

async function connect(): Promise<Pool> {
  for (;;) {
    const pool = new Pool({ connectionString: DATABASE_URL, max: 16 });

    try {
      await pool.query('SELECT 1');

      return pool;
    }
    catch {
      await pool.end();
      await Bun.sleep(200);
    }
  }
}

interface ResultRow {
  request_id: string;
  outcome: string;
  code: string | null;
  ms: number;
  round_trips: number;
  store_calls: number;
}

/** One query per tick answers every request waiting on a result. */
function resultPoller(pool: Pool) {
  const db = poolDb(pool);
  const waiting = new Map<string, (row: ResultRow) => void>();
  let stopped = false;

  async function poll(): Promise<void> {
    while (!stopped) {
      if (waiting.size > 0) {
        const found = await db.query<ResultRow>('SELECT request_id, outcome, code, ms, round_trips, store_calls FROM turn_results WHERE request_id = ANY($1)', [[...waiting.keys()]]);

        for (const row of found.rows) {
          waiting.get(row.request_id)?.(row);
          waiting.delete(row.request_id);
        }
      }

      await Bun.sleep(POLL_MS);
    }
  }

  const polling = poll();

  return {
    wait(requestId: string): Promise<ResultRow | undefined> {
      return new Promise((resolveRow) => {
        const timer = setTimeout(() => {
          waiting.delete(requestId);
          resolveRow(undefined);
        }, RESULT_TIMEOUT_MS);
        waiting.set(requestId, (row) => {
          clearTimeout(timer);
          resolveRow(row);
        });
      });
    },
    async stop(): Promise<void> {
      stopped = true;
      await polling;
    },
  };
}

function sharedDeployment(pool: Pool): Deployment & { stop(): Promise<void> } {
  const db = poolDb(pool);
  const log = new SessionLog(postgresStore({ db }));
  const results = resultPoller(pool);

  async function restartPod(kind: 'rolling restart' | 'crash', name: string): Promise<void> {
    note(`${name}: ${kind === 'crash' ? 'crash (kill -9 mid-turn, start again)' : 'rolling restart (SIGTERM, finish the turns in hand, start again)'}`);

    if (kind === 'crash') {
      await compose('kill', '-s', 'SIGKILL', name);
    }
    else {
      await compose('stop', '-t', '60', name);
    }

    await compose('start', name);
    note(`${name}: started`);
  }

  return {
    name: 'shared Postgres',
    async create(ownerId) {
      return (await log.create('agent', ownerId)).session.sessionId;
    },
    async turn(turn) {
      await enqueue(db, turn);
      const row = await results.wait(turn.requestId);

      if (!row) {
        return undefined;
      }

      // A copy delivered after the first was answered finds its request settled.
      if (row.code === 'DUPLICATE_REQUEST') {
        return {};
      }

      if (row.outcome !== 'success') {
        await db.query('DELETE FROM turn_results WHERE request_id = $1', [turn.requestId]);

        return undefined;
      }

      return { ms: row.ms, roundTrips: row.round_trips, storeCalls: row.store_calls };
    },
    async settled(sessionId) {
      const folded = await log.inspect(sessionId);

      return new Set([...(folded?.requests.settled.values() ?? [])].filter((request) => request.result?.outcome !== 'failure').map((request) => request.requestId));
    },
    async chaos() {
      await restartPod('rolling restart', 'pod-0');
      await Bun.sleep(SETTLE_MS);
      await restartPod('crash', 'pod-1');
      // Past the lease's TTL, so the dead pod's sessions are taken over before the load stops.
      await Bun.sleep(SETTLE_MS * 2);

      return [];
    },
    stop: () => results.stop(),
  };
}

async function bootShared(): Promise<Pool> {
  note('compose up: one Postgres');
  await compose('up', '-d', 'postgres');
  const pool = await connect();
  const db = poolDb(pool);
  await postgresSchema(db);
  await queueSchema(db);
  note('compose up: 3 pods of queue loops over it');
  await compose('up', '-d', '--build', 'pod-0', 'pod-1', 'pod-2');

  return pool;
}

// ---------------------------------------------------------------------------------------------

function cells(row: Row): string[] {
  return [
    row.deployment,
    String(row.acked),
    String(row.lost),
    String(row.retries),
    row.p50.toFixed(1),
    row.p99.toFixed(1),
    (row.worstWaitMs / 1000).toFixed(2),
    row.storeCalls.toFixed(2),
    row.roundTrips === undefined ? '0' : row.roundTrips.toFixed(2),
  ];
}

const which = process.env.DEPLOYMENT ?? 'both';
const rows: Row[] = [];

note('bundle the node, the lease service and the pod');
await sh(['bun', 'build', 'src/routed/node.ts', '--target=bun', '--outfile', '.data/build/node.js']);
await sh(['bun', 'build', 'src/routed/lease-service.ts', '--target=bun', '--outfile', '.data/build/lease-service.js']);
await sh(['bun', 'build', 'src/pod.ts', '--target=bun', '--external', 'pg-native', '--outfile', '.data/build/pod.js']);
await compose('down', '-v', '--remove-orphans');

if (which !== 'shared') {
  await bootRouted();
  rows.push(await run(routed));
}

if (which !== 'routed') {
  const pool = await bootShared();
  const shared = sharedDeployment(pool);
  rows.push(await run(shared));
  await shared.stop();
  await pool.end();
}

if (process.env.KEEP !== '1') {
  await compose('down', '-v');
}

printTable(`${new Date().toLocaleDateString('en-CA')}, ${USERS} sessions, ${STEADY_MS / 1000} s steady window; latency and calls from the steady window; acked, lost and the worst wait over the whole run`, [
  ['deployment', 'acked', 'lost', 'retried', 'p50 ms', 'p99 ms', 'worst wait s', 'store calls/turn', 'network round trips/turn'],
  ...rows.map(cells),
]);
