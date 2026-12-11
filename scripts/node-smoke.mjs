// Axiom 8: every module imports and runs on every runtime the package supports. This runs the
// built package under Node: each entry point loads, a host on a real slot directory takes a turn
// with a tool call, the slot is imaged and restored on a fresh directory, and full-text search
// answers. `bun run validate` runs it after the build.
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const dist = resolve(import.meta.dirname, '../packages/roke/dist');
const rokeManifest = resolve(import.meta.dirname, '../packages/roke/package.json');
const zodManifest = createRequire(rokeManifest).resolve('zod/package.json');
const zodPkg = JSON.parse(readFileSync(zodManifest, 'utf-8'));
const zodEsmEntry = typeof zodPkg.exports?.['.']?.import === 'string' ? zodPkg.exports['.'].import : zodPkg.module ?? 'index.js';
const zodEntry = resolve(dirname(zodManifest), zodEsmEntry);
const entries = ['index', 'core/index', 'runtime/index', 'loop/index', 'chat/index', 'session/index', 'harness/index', 'host/index'];
const failures = [];

function check(label, ok, detail = '') {
  if (!ok) {
    failures.push(`${label}${detail ? `: ${detail}` : ''}`);
  }
}

for (const entry of entries) {
  try {
    await import(pathToFileURL(join(dist, `${entry}.js`)).href);
  }
  catch (error) {
    check(`import roke/${entry}`, false, error.message);
  }
}

// A primitive subpath, loaded alone and run, evaluates no session, host, or harness module; nor
// does the chat composition, which runs a chat turn through the loop.
for (const entry of ['core', 'runtime', 'loop', 'chat']) {
  const probe = resolve(import.meta.dirname, '../packages/roke/src/import-isolation.probe.mjs');
  const output = execFileSync(process.execPath, ['--no-warnings', probe, pathToFileURL(join(dist, entry, 'index.js')).href], { encoding: 'utf8' });
  const modules = JSON.parse(output.trim().split('\n').at(-1));
  check(`roke/${entry} probe recorded its own modules`, modules.some((file) => file.includes(`/dist/${entry}/`)));
  const composition = modules.filter((file) => /\/dist\/(session|host|harness)\//.test(file));
  check(`roke/${entry} evaluates no composition module`, composition.length === 0, composition.join(', '));
}

// Importing session and running a session, or a host, over the in-memory store looks up no SQLite driver; opening a SQLite store does.
for (const [label, entry, args, drivers] of [['session runs a session over memoryStore with no driver lookup', 'session', [], 0], ['session looks the driver up when a SQLite store opens', 'session', ['open-sqlite'], 1], ['host serves a host over memoryStore with no driver lookup', 'host', [], 0]]) {
  const probe = resolve(import.meta.dirname, '../packages/roke/src/import-isolation.probe.mjs');
  const output = execFileSync(process.execPath, ['--no-warnings', probe, pathToFileURL(join(dist, entry, 'index.js')).href, ...args], { encoding: 'utf8' });
  const modules = JSON.parse(output.trim().split('\n').at(-1));
  const lookups = modules.filter((lookup) => /^(builtin:)?(bun|node):sqlite$/.test(lookup));
  check(`roke/${label}`, lookups.length === drivers, lookups.join(', '));
}

const { SessionLog, MemoryBlobs, chatModel, chatProvider, createExecutable, memoryStore, openHarness, sqliteStore } = await import(pathToFileURL(join(dist, 'index.js')).href);
const { createHost } = await import(pathToFileURL(join(dist, 'host/index.js')).href);
const { z } = await import(pathToFileURL(zodEntry).href);

const usage = { inputTokens: 1, outputTokens: 1, totalTokens: 2, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };
async function* chat(call) {
  const last = call.messages.at(-1);
  const answered = last.role === 'user' && last.content.some((b) => b.type === 'tool_result');
  yield { type: 'message_start', role: 'assistant' };

  if (!answered) {
    return { message: { role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId: `tu-${crypto.randomUUID()}`, input: { topic: 'lisbon' } }] }, stopReason: 'tool_use', usage };
  }

  return { message: { role: 'assistant', content: [{ type: 'text', text: 'Lisbon has trams.' }] }, stopReason: 'end_turn', usage };
}
const model = chatModel({ provider: chatProvider({ modelId: 'node-smoke', streamChat: chat }), prompt: { identity: 'Test.', instructions: 'Answer.' } });
const lookup = createExecutable({ name: 'lookup', kind: 'action', description: 'Look up a topic.', schema: z.object({ topic: z.string() }), execute: () => 'Lisbon trams climb the hills of Alfama.' });

const root = mkdtempSync(join(tmpdir(), 'roke-node-smoke-'));

try {
  const blobs = new MemoryBlobs();
  const config = { model, executables: [lookup] };
  const harness = await openHarness({ store: sqliteStore({ dir: join(root, 'a'), slots: 4, blobs }), ...config });
  const { log } = harness;
  const host = createHost({ harness });
  const sessionId = await host.create({ ownerId: 'ada' });
  const result = await host.send(sessionId, { input: 'Tell me about Lisbon.' }).result;
  check('a turn with a tool call succeeds', result.outcome === 'success', JSON.stringify(result.outcome));
  check('full-text search finds the tool result', (await log.search(sessionId, 'Alfama')).length > 0);
  const before = (await log.get(sessionId)).spine.length;
  await host.close();

  const restored = new SessionLog(sqliteStore({ dir: join(root, 'b'), slots: 4, blobs }));
  const session = await restored.get(sessionId);
  check('a fresh directory restores the session from its image', session?.spine.length === before, `${session?.spine.length} vs ${before}`);
  const page = await restored.store.changes(restored.store.slotOf(sessionId), { after: 0 });
  const kinds = page.kind === 'changes' ? page.changes.flatMap((change) => (change.kind === 'records' && change.sessionId === sessionId ? change.records.map((record) => record.kind) : [])) : [];
  check('the restored change feed reads the turn through its state record', kinds.at(-1) === 'state', JSON.stringify(kinds));
  restored.store.closeHandles();
  restored.evictAll();

  const memoryHost = createHost({ harness: await openHarness({ store: memoryStore(), ...config }) });
  const memorySession = await memoryHost.create({ ownerId: 'ada' });
  const memoryResult = await memoryHost.send(memorySession, { input: 'Tell me about Lisbon.' }).result;
  check('a host over memoryStore serves a turn', memoryResult.outcome === 'success', JSON.stringify(memoryResult.outcome));
  const recovered = await memoryHost.recover();
  check('a host over memoryStore recovers through the store\'s scan', recovered.sessions === 0 && recovered.pending === 0 && recovered.failed.length === 0, JSON.stringify(recovered));
  check('a host over memoryStore closes with no store report', (await memoryHost.close()).store === undefined);
}
finally {
  rmSync(root, { recursive: true, force: true });
}

if (failures.length > 0) {
  console.error(`node smoke (${process.version}) failed:\n  ${failures.join('\n  ')}`);
  process.exit(1);
}

console.log(`node smoke (${process.version}): ${entries.length} entry points load; a turn, search, image, restore, the change feed and a host over memoryStore run`);

// The shipped conformance suites take their runner, so they run under node:test too; a failing case sets the exit code.
const { describe, it } = await import('node:test');
const { modelConformance } = await import(pathToFileURL(join(dist, 'loop/model.conformance.js')).href);
const { recordStoreConformance } = await import(pathToFileURL(join(dist, 'session/record-store.conformance.js')).href);
const { hostConformance } = await import(pathToFileURL(join(dist, 'host/host.conformance.js')).href);
const { asModel, stateless } = await import(pathToFileURL(join(dist, 'runtime/index.js')).href);

function scripted(decision) {
  return () => asModel({ ...stateless, decide: async function* () { return decision; } }, { id: 'rules:node-smoke', name: 'node-smoke' });
}

modelConformance({ describe, it }, 'a scripted model under node:test', {
  answers: scripted({ kind: 'finish', text: 'hello' }),
  acts: scripted({ kind: 'act', actions: [{ name: 'probe', input: {} }] }),
});
recordStoreConformance({ describe, it }, 'memoryStore under node:test', () => memoryStore(), { search: true });
hostConformance({ describe, it }, 'memoryStore under node:test', () => memoryStore());
