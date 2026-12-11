import { rmSync } from 'node:fs';
import { z } from 'zod';
import { REMEMBERED_SETTLEMENTS, sqliteStore, memoryStore, openHarness, chatModel, systemPrompt } from '@expediagroup/roke';
import type { SessionLog, SqliteStore } from '@expediagroup/roke';
import type { TurnResult, ChatProvider, Executable } from '@expediagroup/roke';
import { createHost } from '@expediagroup/roke/host';
import type { Host } from '@expediagroup/roke/host';
import { timed, timeFlushes, timeSaves } from './measure.js';
import { p, pool, stallProbe } from 'shared/measure';
import { createLatencyModel } from './model.js';
import { burnTool, lookupTool } from './tools.js';

const SCALE = Number(process.env.SCALE ?? '1');
const SLOTS = Number(process.env.SLOTS ?? '128');
const RESIDENT = 5_000 * SCALE;
const HYDRATES = 1_000 * SCALE;
const ACTIVE = 100 * SCALE;
const CONVERSATIONS_PER_USER = 500;
const BURNERS = 5;
const BURN_MS = 50;
const CONCURRENCY = 256;
const SUB_AGENT_TURNS = 100 * SCALE;
const SUB_AGENT_CALLS = 3;

const dir = '.data/one-log-host-bench';
rmSync(dir, { recursive: true, force: true });

interface Row {
  scenario: string;
  metric: string;
  value: string;
  target: string;
  ok: boolean;
}

const rows: Row[] = [];

function record(scenario: string, metric: string, value: number, unit: 'us' | 'ms' | 'b' | 'kb' | 'mb' | 'n', targetMax: number): void {
  rows.push({ scenario, metric, value: fmt(value, unit), target: `≤ ${fmt(targetMax, unit)}`, ok: value <= targetMax });
}

function fmt(v: number, unit: string): string {
  if (unit === 'us') {
    return v >= 1000 ? `${(v / 1000).toFixed(2)} ms` : `${v.toFixed(0)} µs`;
  }

  if (unit === 'ms') {
    return `${v.toFixed(1)} ms`;
  }

  if (unit === 'b') {
    return `${Math.round(v)} B`;
  }

  if (unit === 'kb') {
    return `${v.toFixed(1)} KB`;
  }

  if (unit === 'mb') {
    return `${v.toFixed(0)} MB`;
  }

  return String(Math.round(v));
}

interface Node {
  log: SessionLog<SqliteStore>;
  host: Host;
  flushUs: number[];
  saveUs: number[];
}

async function node(model: ChatProvider, tools: Executable[]): Promise<Node> {
  const harness = await openHarness({
    store: sqliteStore({ dir, slots: SLOTS }),
    model: chatModel({ provider: model, system: systemPrompt('You are a terse assistant. Use tools when asked.') }),
    executables: tools,
    loopConfig: { budget: { maxIterations: 12, maxDurationMs: 60_000 } },
  });
  const { log } = harness;
  const flushUs = timeFlushes(log);
  const saveUs = timeSaves(log);
  const host = createHost({ harness });

  return { log, host, flushUs, saveUs };
}

async function firstTurn(host: Host, ownerId: string, message: string): Promise<string> {
  const sessionId = await host.create({ ownerId });
  await host.send(sessionId, { input: message, metadata: { sessionId } }).result;

  return sessionId;
}

/** The next send on each session is a cold hydrate. */
function evictAll(host: Host): void {
  host.configure({ maxResident: 0 });
  host.configure({ maxResident: Infinity });
}

/** JS heap, not RSS: Bun does not hand freed pages back to the OS, so RSS never shrinks on evict. */
function heapMb(): number {
  Bun.gc(true);

  return process.memoryUsage().heapUsed / 1024 / 1024;
}

async function residentCost(): Promise<{ node: Node; sessions: string[] }> {
  const model = createLatencyModel({ ttftMs: [0, 0], tokens: 1, tokenMs: 0, toolCallsPerTurn: 1 });
  const { log, host, flushUs, saveUs } = await node(model, [lookupTool]);
  const before = heapMb();

  const users = Array.from({ length: RESIDENT }, (_, i) => `user-${i}`);
  const sessions: string[] = [];
  const started = performance.now();
  await pool(users, CONCURRENCY, async (ownerId) => { sessions.push(await firstTurn(host, ownerId, 'hello')); });
  const elapsed = performance.now() - started;

  const withActors = heapMb();
  evictAll(host);
  const evicted = heapMb();

  record('1 resident', `create+turn, per session (${RESIDENT} sessions, ${CONCURRENCY} wide)`, elapsed / RESIDENT, 'ms', 2);
  record('1 resident', 'heap per session, actor resident', ((withActors - before) * 1024) / RESIDENT, 'kb', 50);
  record('1 resident', 'heap per session, actor evicted', ((evicted - before) * 1024) / RESIDENT, 'kb', 1);
  record('1 resident', 'open slot handles', log.store.openHandles, 'n', SLOTS);
  record('1 resident', 'process RSS after scenario', process.memoryUsage().rss / 1024 / 1024, 'mb', 4_096);

  return { node: { log, host, flushUs, saveUs }, sessions };
}

async function hydrate(resident: string[]): Promise<void> {
  const sessions = Array.from({ length: HYDRATES }, (_, i) => resident[(i * 3) % RESIDENT]!);

  const firstCall = new Map<string, number>();
  const model = createLatencyModel({
    ttftMs: [0, 0], tokens: 1, tokenMs: 0, toolCallsPerTurn: 0,
    onFirstCall: (sessionId, at) => {
      if (sessionId && !firstCall.has(sessionId)) {
        firstCall.set(sessionId, at);
      }
    },
  });
  const probe = await node(model, [lookupTool]);

  async function measure(label: string, targetUs: number): Promise<void> {
    firstCall.clear();
    const hydrateUs: number[] = [];
    const admittedUs: number[] = [];
    const sendAt = new Map<string, number>();

    for (const sessionId of sessions) {
      probe.log.evict(sessionId);
      hydrateUs.push((await timed(() => probe.log.get(sessionId))).us);
    }

    for (const sessionId of sessions) {
      const sentAt = performance.now();
      sendAt.set(sessionId, sentAt);
      const turn = probe.host.send(sessionId, { input: 'again', metadata: { sessionId } });
      await turn.admitted;
      admittedUs.push((performance.now() - sentAt) * 1000);
      await turn.result;
    }

    const toModel = sessions.map((s) => ((firstCall.get(s) ?? 0) - (sendAt.get(s) ?? 0)) * 1000).filter((x) => x > 0);
    record('2 hydrate', `${label}: store hydrate p50`, p(hydrateUs, 50), 'us', targetUs / 2);
    record('2 hydrate', `${label}: store hydrate p99`, p(hydrateUs, 99), 'us', targetUs);
    record('2 hydrate', `${label}: send → admitted, serial, p50`, p(admittedUs, 50), 'us', targetUs);
    record('2 hydrate', `${label}: send → admitted, serial, p99`, p(admittedUs, 99), 'us', targetUs * 4);
    record('2 hydrate', `${label}: send → first model call, serial, p50`, p(toModel, 50), 'us', targetUs * 2);
    record('2 hydrate', `${label}: send → first model call, serial, p99`, p(toModel, 99), 'us', targetUs * 4);
  }

  await measure('warm handles', 1_000);
  evictAll(probe.host);
  probe.log.store.closeHandles();
  await measure('cold handles', 5_000);
  await probe.host.close();
}

async function activeLoad(label: string, burners: number): Promise<void> {
  const model = createLatencyModel({ ttftMs: [300, 1500], tokens: 40, tokenMs: 15, toolCallsPerTurn: 6 });
  const { host, flushUs, saveUs } = await node(model, [lookupTool]);

  const burnModel = createLatencyModel({ ttftMs: [300, 1500], tokens: 40, tokenMs: 15, toolCallsPerTurn: 6, toolName: 'burn' });
  const burner = await node(burnModel, [burnTool(BURN_MS)]);

  const probe = stallProbe();
  const turnMs: number[] = [];
  const admittedUs: number[] = [];

  const normal = Array.from({ length: ACTIVE }, (_, i) => `active-${i}`).map(async (ownerId) => {
    const started = performance.now();
    const sessionId = await host.create({ ownerId });
    const sentAt = performance.now();
    const turn = host.send(sessionId, { input: 'research this', metadata: { sessionId } });
    await turn.admitted;
    admittedUs.push((performance.now() - sentAt) * 1000);
    await turn.result;
    turnMs.push(performance.now() - started);
  });
  const burning = Array.from({ length: burners }, (_, i) => `burner-${i}`).map((ownerId) => firstTurn(burner.host, ownerId, 'burn'));

  await Promise.all([...normal, ...burning]);
  const stalls = probe.stop();

  record(label, `flush p50 (${flushUs.length} flushes, ${(flushUs.length / ACTIVE).toFixed(1)} per turn)`, p(flushUs, 50), 'us', 500);
  record(label, 'flush p99', p(flushUs, 99), 'us', 2_000);
  record(label, 'total loop time in flushes', flushUs.reduce((a, b) => a + b, 0) / 1000, 'ms', 1_000);
  record(label, 'turn-end save p50, settlement included', p(saveUs, 50), 'us', 1_000);
  record(label, 'turn-end save p99', p(saveUs, 99), 'us', 4_000);
  record(label, `send → admitted p50 (${ACTIVE} concurrent first sends)`, p(admittedUs, 50), 'us', 20_000);
  record(label, 'send → admitted p99', p(admittedUs, 99), 'us', 50_000);
  record(label, 'event-loop stall p99', p(stalls, 99), 'ms', burners ? BURN_MS * 1.5 : 5);
  record(label, 'event-loop stall max', Math.max(...stalls), 'ms', burners ? BURN_MS * burners : 20);
  record(label, `turn latency p99, ${ACTIVE} normal sessions`, p(turnMs, 99), 'ms', 15_000);

  await host.close();
  await burner.host.close();
}

async function history(): Promise<void> {
  const model = createLatencyModel({ ttftMs: [0, 0], tokens: 1, tokenMs: 0, toolCallsPerTurn: 0 });
  const { log, host } = await node(model, []);
  const user = 'heavy-user';

  const ids: string[] = [];
  await pool(Array.from({ length: CONVERSATIONS_PER_USER }), 32, async () => {
    ids.push(await firstTurn(host, user, 'new topic'));
  });

  const listUs: number[] = [];

  for (let i = 0; i < 100; ++i) {
    listUs.push((await timed(() => log.listByOwner(user, { limit: 50 }))).us);
  }

  record('5 history', `list 50 of ${CONVERSATIONS_PER_USER} conversations p99`, p(listUs, 99), 'us', 500);

  evictAll(host);
  log.store.closeHandles();
  log.evictAll();
  const reopened = ids[Math.floor(ids.length / 2)]!;
  record('5 history', 'open one cold conversation: hydrate', (await timed(() => log.get(reopened))).us, 'us', 5_000);
  await host.send(reopened, { input: 'reopen', metadata: { sessionId: reopened } }).result;

  // A host session's first record is its first request's admission, pruned once the request
  // settles, so the earliest fork point is the first turn's state, the record after its settlement.
  const [settled] = (await log.requests(ids[0]!)).settled.values();
  const forkId = (await log.fork(ids[0]!, settled!.seq! + 1));
  const forked = await log.get(forkId);
  record('5 history', 'fork at the first turn\'s commit → spine length', forked!.spine.length, 'n', 2);

  const ledger = await fullLedger(log, user);
  record('5 history', 'state payload, no ledger', ledger.without, 'b', 2_048);
  record('5 history', `state payload, full ledger (${REMEMBERED_SETTLEMENTS} ids)`, ledger.with, 'b', 4_096);

  await host.close();
}

/** Settles more requests than the ledger keeps, then compacts the spine so the floor prunes every settlement. */
async function fullLedger(log: SessionLog, ownerId: string): Promise<{ without: number; with: number }> {
  const { session } = await log.create('bench', ownerId);
  const opened = (await log.open(session.sessionId))!;
  const opening = opened.writer().append({ kind: 'entry', entry: 'opening', input: 'hi' });
  const decision = opened.writer().append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'hello' });
  await opened.save(session);
  const without = await stateBytes(log, session.sessionId);

  for (let i = 0; i < REMEMBERED_SETTLEMENTS + 1; ++i) {
    const result: TurnResult = { sessionId: session.sessionId, text: 'done', stopReason: 'finished', outcome: 'success', metadata: { iterations: 1, elapsedMs: 1, actionLog: [] } };
    await log.settle(session.sessionId, { requestId: crypto.randomUUID(), attempt: 1, result });
  }

  // The final decision is pinned, so the summary goes before it.
  opened.writer().compaction({ drop: [opening.id], insert: [{ before: decision.id, summaries: [{ body: 'summary' }] }] }, 'compaction (bench)');
  await opened.save(session);
  await opened.release();

  return { without, with: await stateBytes(log, session.sessionId) };
}

/** Under the host the child is a branch in the parent's log, so the flush count per parent turn includes the branch's. */
async function delegate(): Promise<void> {
  const childModel = createLatencyModel({ ttftMs: [0, 0], tokens: 1, tokenMs: 0, toolCallsPerTurn: SUB_AGENT_CALLS });
  const child = await openHarness({
    store: memoryStore(),
    model: chatModel({ provider: childModel, system: systemPrompt('You are a research sub-agent. Look things up.') }),
    executables: [lookupTool],
    loopConfig: { budget: { maxIterations: 12, maxDurationMs: 60_000 } },
  });
  const research = child.asExecutable({ name: 'research', description: 'Delegate research to a sub-agent.', schema: z.object({ topic: z.string() }) });
  const parentModel = createLatencyModel({ ttftMs: [0, 0], tokens: 1, tokenMs: 0, toolCallsPerTurn: 1, toolName: 'research' });
  const { log, host, flushUs } = await node(parentModel, [research]);

  const sessions: string[] = [];

  for (let i = 0; i < SUB_AGENT_TURNS; ++i) {
    sessions.push(await host.create({ ownerId: `parent-${i}` }));
  }

  const turnUs: number[] = [];

  for (const sessionId of sessions) {
    turnUs.push((await timed(() => host.send(sessionId, { input: 'research this', metadata: { sessionId } }).result)).us);
  }

  record('6 sub-agent', `parent turn p50 (${SUB_AGENT_TURNS} serial, child makes ${SUB_AGENT_CALLS} calls)`, p(turnUs, 50), 'us', 10_000);
  record('6 sub-agent', 'parent turn p99', p(turnUs, 99), 'us', 40_000);
  record('6 sub-agent', 'flushes per parent turn', flushUs.length / SUB_AGENT_TURNS, 'n', 16);
  evictAll(host);
  record('6 sub-agent', 'resident cursors, actors evicted', log.residentCursors, 'n', 0);

  await host.close();
  await child.close();
}

async function stateBytes(log: SessionLog, sessionId: string): Promise<number> {
  return Buffer.byteLength(JSON.stringify((await log.inspect(sessionId))!.state));
}

console.log(`one-log-host bench · SCALE=${SCALE} · ${RESIDENT} resident · ${HYDRATES} hydrates · ${ACTIVE} active · ${SLOTS} slots\n`);

const resident = await residentCost();
await hydrate(resident.sessions);
await resident.node.host.close();
await activeLoad('3 write path', 0);
await activeLoad('4 fairness', BURNERS);
await history();
await delegate();

const width = Math.max(...rows.map((r) => r.metric.length));
console.log(`${'scenario'.padEnd(14)} ${'metric'.padEnd(width)}  ${'measured'.padStart(10)}  ${'target'.padStart(10)}`);

for (const r of rows) {
  console.log(`${r.scenario.padEnd(14)} ${r.metric.padEnd(width)}  ${r.value.padStart(10)}  ${r.target.padStart(10)}  ${r.ok ? 'ok' : 'MISS'}`);
}
