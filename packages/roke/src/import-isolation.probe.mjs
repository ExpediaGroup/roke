// Axiom 8: a primitive imports and runs on its own. Run in a fresh process (Bun or Node), this
// imports one entry point, runs its loop to a result when it is the loop entry or, over a chat model, the chat entry, runs a session
// over the in-memory store when it is the session entry, serves a turn through a host over the
// in-memory store when it is the host entry, and prints the file URLs of every module
// that was evaluated, plus `builtin:<id>` for every builtin looked up with `process.getBuiltinModule`
// (how the SQLite driver is loaded), as JSON on the last line of stdout.
// Usage: <runtime> import-isolation.probe.mjs <entry file URL> [open-sqlite]
// `open-sqlite` opens a SQLite store after the session flow: the positive control that a driver
// lookup is recorded at all.
import { createRequire, register } from 'node:module';
import { MessageChannel } from 'node:worker_threads';

const entry = process.argv[2];
const openSqlite = process.argv[3] === 'open-sqlite';
const loaded = new Set();
const isBun = typeof Bun !== 'undefined';
const getBuiltinModule = process.getBuiltinModule;

process.getBuiltinModule = function (id) {
  loaded.add(`builtin:${id}`);

  return getBuiltinModule.call(process, id);
};

if (!isBun) {
  const { port1, port2 } = new MessageChannel();
  port1.on('message', (url) => loaded.add(url));
  port1.unref();
  const hooks = `export async function initialize(port) { globalThis.port = port; }
    export async function load(url, context, next) { globalThis.port.postMessage(url); return next(url, context); }`;
  register(`data:text/javascript,${encodeURIComponent(hooks)}`, { data: port2, transferList: [port2] });
}

const exports = await import(entry);

const extension = entry.slice(entry.lastIndexOf('.'));

/** Runs a loop to a result over `model`, built from the loop and runtime entries beside `entry`. */
async function runLoop(loopModule, runtime, model) {
  const spine = runtime.createSpine();
  spine.append({ kind: 'entry', entry: 'opening', input: 'Hello' });
  const input = {
    model,
    spine,
    registry: new loopModule.ExecutableRegistry([]),
    config: { budget: { maxIterations: 3, maxDurationMs: 10_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } },
    state: new runtime.LoopState({}),
    session: { sessionId: 'probe', ownerId: 'probe', harnessId: 'probe' },
    request: { kind: 'request', input: 'Hello' },
  };
  const events = [];

  for await (const event of loopModule.createLoop('probe').execute(input, { executionId: 'probe-1' })) {
    events.push(event);
  }

  if (!events.some((event) => event.type === 'execution.completed')) {
    throw new Error('the loop did not complete');
  }
}

const usage = { inputTokens: 1, outputTokens: 1, totalTokens: 2, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };

async function* play() {
  yield { type: 'message_start', role: 'assistant' };
  return { message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] }, stopReason: 'end_turn', usage };
}

if (typeof exports.createLoop === 'function') {
  const runtime = await import(new URL(`../runtime/index${extension}`, entry).href);
  const model = runtime.asModel({
    ...runtime.stateless,
    async *decide() {
      yield { type: 'usage', usage };
      return { kind: 'finish', text: 'done' };
    },
  }, { id: 'model:probe', name: 'probe' });
  await runLoop(exports, runtime, model);
}

if (typeof exports.chatModel === 'function') {
  const runtime = await import(new URL(`../runtime/index${extension}`, entry).href);
  const loopModule = await import(new URL(`../loop/index${extension}`, entry).href);
  const provider = exports.chatProvider({ modelId: 'probe', streamChat: play });
  await runLoop(loopModule, runtime, exports.chatModel({ provider, prompt: { identity: 'Probe.', instructions: 'Answer.' } }));
}

if (typeof exports.SessionLog === 'function' && typeof exports.memoryStore === 'function') {
  const log = new exports.SessionLog(exports.memoryStore());
  const { session: created } = await log.create('probe', 'probe');
  const open = await log.open(created.sessionId);
  open.writer().append({ kind: 'entry', entry: 'opening', input: 'Hello' });
  await open.save(open.session);
  await open.release();

  if ((await log.get(created.sessionId)).spine.length !== 1) {
    throw new Error('the session did not round-trip through the memory store');
  }

  if (openSqlite) {
    const store = exports.sqliteStore({ dir: ':memory:' });
    await store.meta('probe');
    store.closeHandles();
  }
}

if (typeof exports.createHost === 'function') {
  const session = await import(new URL(`../session/index${extension}`, entry).href);
  const harnessModule = await import(new URL(`../harness/index${extension}`, entry).href);
  const runtime = await import(new URL(`../runtime/index${extension}`, entry).href);
  const model = runtime.asModel({ ...runtime.stateless, decide: async function* () { return { kind: 'finish', text: 'done' }; } }, { id: 'rules:probe', name: 'probe' });
  const harness = await harnessModule.openHarness({ store: session.memoryStore(), model });
  const host = exports.createHost({ harness });
  const sessionId = await host.create({ ownerId: 'probe' });
  const result = await host.send(sessionId, { input: 'Hello' }).result;
  const recovered = await host.recover();
  const report = await host.close();

  if (result.outcome !== 'success' || recovered.sessions !== 0 || report.store !== undefined) {
    throw new Error('the host did not serve a turn over the memory store');
  }
}

if (isBun) {
  for (const key of Object.keys(createRequire(import.meta.url).cache)) {
    loaded.add(key);
  }
}
else {
  await new Promise((resolve) => setTimeout(resolve, 50));
}

console.log(JSON.stringify([...loaded]));
