import { describe, it, expect } from 'bun:test';
import { readdirSync, readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

// Axiom 8: a primitive subpath imports and runs without evaluating the managed composition.
// Each case runs in a fresh process, since this file's own imports would fill the module cache.
// Everything is found from this file's own directory, so the test holds wherever `src/` is copied.
const PROBE = resolve(import.meta.dir, 'import-isolation.probe.mjs');
const COMPOSITION = ['session/', 'host/', 'harness/'];
// A fresh process per case starts slowly beside the other test workers; the default 5 s is a race, not a bound.
const SPAWN_TIMEOUT_MS = 30_000;

/** Whether an evaluated module (a path, or a file URL under Node's loader) lies under `prefix` in this `src/`. */
function under(file: string, prefix: string): boolean {
  const path = file.startsWith('file:') ? fileURLToPath(file) : file;

  return path.startsWith(`${import.meta.dir}/${prefix}`);
}

function composition(file: string): boolean {
  return COMPOSITION.some((prefix) => under(file, prefix));
}

async function modulesEvaluatedBy(entry: string, ...probeArgs: string[]): Promise<string[]> {
  const proc = Bun.spawn([process.execPath, '--conditions=localdev', PROBE, pathToFileURL(resolve(import.meta.dir, entry.endsWith('.ts') ? entry : `${entry}/index.ts`)).href, ...probeArgs], { stdout: 'pipe', stderr: 'pipe' });
  const [stdout, stderr, exitCode] = await Promise.all([new Response(proc.stdout).text(), new Response(proc.stderr).text(), proc.exited]);

  expect(stderr).toBe('');
  expect(exitCode).toBe(0);

  return JSON.parse(stdout.trim().split('\n').at(-1)!) as string[];
}

describe('primitive subpaths evaluate no composition module', () => {
  it.each(['core', 'runtime', 'loop'])('roke/%s', async (entry) => {
    const modules = await modulesEvaluatedBy(entry);

    expect(modules.some((file) => under(file, `${entry}/`))).toBe(true);
    expect(modules.filter((file) => composition(file) || under(file, 'chat/'))).toEqual([]);
  }, SPAWN_TIMEOUT_MS);
});

// Lint refuses these too; the test holds where lint is not run, and names the files. A type
// import is erased, so the cases above cannot see one: this reads the source.
const SRC = import.meta.dir;

// A regex, not a parser: enough to keep TSDoc prose that says "message" from reading as a hit.
function stripComments(code: string): string {
  return code.replace(/\/\*[\s\S]*?\*\//g, '').replace(/\/\/.*$/gm, '');
}

/** Every type name `chat/index.ts` exports, read from the barrel so the list cannot drift from it. */
function chatTypeNames(): string[] {
  const barrel = stripComments(readFileSync(resolve(SRC, 'chat/index.ts'), 'utf8'));

  return [...barrel.matchAll(/export type \{([^}]*)\}/g)].flatMap((match) => match[1]!.split(',').map((name) => name.trim()).filter((name) => name !== ''));
}

const CHAT_TYPES = chatTypeNames();
const CHAT_TYPE = new RegExp(`\\b(${CHAT_TYPES.join('|')})\\b(?!['-])`);
// Every module specifier: `from '…'`, a bare `import '…'`, and `import('…')` in a type or a value.
const SPECIFIER = /(?:\bfrom\s*|\bimport\s*\(?\s*)'([^']+)'/g;

/** Every shipped `.ts` file under `src/<module>`: no test, perf test or fixture. */
function shippedSources(module: string): string[] {
  const dir = resolve(SRC, module);

  return readdirSync(dir, { recursive: true, encoding: 'utf8' })
    .filter((file) => file.endsWith('.ts') && !file.endsWith('.test.ts') && !file.endsWith('.fixtures.ts'))
    .map((file) => resolve(dir, file));
}

/** A relative specifier that lands on the package root barrel, which re-exports chat, or inside `src/chat/`. */
function reachesChat(file: string, specifier: string): boolean {
  if (!specifier.startsWith('.')) {
    return false;
  }

  const target = resolve(dirname(file), specifier);

  return target === resolve(SRC, 'index.js') || target === resolve(SRC, 'index.ts') || target.startsWith(`${resolve(SRC, 'chat')}/`) || target === resolve(SRC, 'chat');
}

function offends(file: string): boolean {
  const code = stripComments(readFileSync(file, 'utf8'));

  return [...code.matchAll(SPECIFIER)].some((match) => reachesChat(file, match[1]!)) || CHAT_TYPE.test(code);
}

describe('the primitives name no chat type', () => {
  it('reads the chat types from the chat barrel', () => {
    expect(CHAT_TYPES).toEqual(expect.arrayContaining(['Message', 'ContentBlock', 'ToolUseBlock', 'StreamResult', 'ModelStreamEvent', 'StreamStopReason', 'ChatContext']));
  });

  it.each(['core', 'runtime', 'loop'])('%s: no shipped source imports chat or the root barrel, or names a chat type', (module) => {
    const offenders = shippedSources(module).filter(offends).map((file) => file.slice(SRC.length + 1));

    expect(offenders).toEqual([]);
  });

  it.each(['core', 'runtime', 'loop'])('%s: the barrel exports none of them', (module) => {
    const barrel = stripComments(readFileSync(resolve(SRC, module, 'index.ts'), 'utf8'));

    expect(barrel).not.toMatch(CHAT_TYPE);
  });
});

// The chat composition is built on the primitives: it loads, and runs a chat turn through the loop, with no storage.
describe('roke/chat evaluates no session, harness or host module', () => {
  it('imports and runs a loop over chatModel without them', async () => {
    const modules = await modulesEvaluatedBy('chat');

    expect(modules.some((file) => under(file, 'chat/chat-model.'))).toBe(true);
    expect(modules.filter((file) => composition(file))).toEqual([]);
  }, SPAWN_TIMEOUT_MS);
});

// The model conformance suite ships beside the loop primitive and runs against any model, so it
// value-imports core, runtime and loop only.
describe('roke/loop/conformance evaluates no composition module', () => {
  it('imports without session, host or harness', async () => {
    const modules = await modulesEvaluatedBy('loop/model.conformance.ts');

    expect(modules.some((file) => under(file, 'loop/model.conformance.'))).toBe(true);
    expect(modules.filter((file) => composition(file) || under(file, 'chat/'))).toEqual([]);
  }, SPAWN_TIMEOUT_MS);
});

// Importing session, and running a session over the in-memory store, looks up no SQLite driver;
// opening a SQLite store does, which is what shows the probe can see a lookup at all.
const SQLITE_DRIVER_LOOKUP = /^(builtin:)?(bun|node):sqlite$/;

describe('roke/session loads no SQLite driver until a SQLite store opens', () => {
  it('imports and runs a session over memoryStore with no driver lookup', async () => {
    const modules = await modulesEvaluatedBy('session');

    expect(modules.some((file) => under(file, 'session/memory-store.'))).toBe(true);
    expect(modules.filter((entry) => SQLITE_DRIVER_LOOKUP.test(entry))).toEqual([]);
  }, SPAWN_TIMEOUT_MS);

  it('looks the driver up when a SQLite store opens its first file', async () => {
    const modules = await modulesEvaluatedBy('session', 'open-sqlite');

    expect(modules.filter((entry) => SQLITE_DRIVER_LOOKUP.test(entry))).toHaveLength(1);
  }, SPAWN_TIMEOUT_MS);

  it('keeps SessionLog free of any value import of the SQLite store', () => {
    const source = readFileSync(resolve(import.meta.dir, 'session/session-log.ts'), 'utf8');

    // `import type` is erased, so only a value import would load the store.
    expect(source).not.toMatch(/^(import|export) (?!type )[^;]*from '\.\/sqlite/m);
  });
});

// The session barrel evaluates `sqlite-store.ts` either way; what a host over memoryStore must not do is look the driver up.
describe('roke/host over memoryStore looks up no SQLite driver', () => {
  it('imports and serves a turn through a host over memoryStore with no driver lookup', async () => {
    const modules = await modulesEvaluatedBy('host');

    expect(modules.some((file) => under(file, 'host/host.'))).toBe(true);
    expect(modules.filter((entry) => SQLITE_DRIVER_LOOKUP.test(entry))).toEqual([]);
  }, SPAWN_TIMEOUT_MS);
});

describe('roke/host reads the store contract codes from core', () => {
  it('names the store fence and busy lease through the core definitions, not literals', () => {
    const source = readFileSync(resolve(import.meta.dir, 'host/host.ts'), 'utf8');

    expect(source).not.toMatch(/'SESSION_(FENCED|BUSY)'/);
  });
});
