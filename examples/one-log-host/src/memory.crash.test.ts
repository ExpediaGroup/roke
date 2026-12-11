import { expect, test } from 'bun:test';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SessionLog, sqliteStore } from '@expediagroup/roke';
import { catchUpAll, createFileMemoryStore, createMemoryStore } from './memory.js';
import type { MemoryStore } from './memory.js';

const CHILD = join(import.meta.dir, 'memory.crash.fixtures.ts');

async function waitFor(condition: () => boolean, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;

  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error('timed out waiting for the child to reach its marker');
    }

    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

function texts(store: MemoryStore): string[] {
  return store.recall('ana').map((memory) => memory.text);
}

/** Runs the child in `mode`, kills it on its marker, and hands the directory and store file to `after`. */
async function crashConsumer(mode: 'after-turn' | 'mid-apply', after: (dir: string, storePath: string) => Promise<void>): Promise<void> {
  const dir = mkdtempSync(join(tmpdir(), 'memory-crash-'));
  const storePath = join(dir, 'memories.json');
  const marker = join(dir, 'marker');
  const child = Bun.spawn(['bun', '--conditions=localdev', 'run', CHILD, dir, storePath, marker, mode], { stdout: 'inherit', stderr: 'inherit' });

  try {
    await waitFor(() => existsSync(marker), 15_000);
    child.kill('SIGKILL');
    await child.exited;

    expect(child.signalCode).toBe('SIGKILL');
    await after(dir, storePath);
  }
  finally {
    child.kill('SIGKILL');
    rmSync(dir, { recursive: true, force: true });
  }
}

test('SIGKILL after commit and before afterTurn completes: a restarted consumer over the same directory and store file recalls the memory', async () => {
  await crashConsumer('after-turn', async (dir, storePath) => {
    const store = createFileMemoryStore(storePath);

    expect(texts(store)).toEqual([]);

    await catchUpAll(new SessionLog(sqliteStore({ dir, slots: 4 })), store);

    expect(texts(store)).toEqual(['I prefer aisle seats']);
    expect(texts(createFileMemoryStore(storePath))).toEqual(['I prefer aisle seats']);
  });
}, 30_000);

test('SIGKILL during the consumer\'s apply, before its cursor advanced: the restart catches up from the old cursor to the store one clean pass builds', async () => {
  await crashConsumer('mid-apply', async (dir, storePath) => {
    const log = new SessionLog(sqliteStore({ dir, slots: 4 }));
    const store = createFileMemoryStore(storePath);
    const slot = log.store.slotOf((await log.listByOwner('ana')).sessions[0]!.sessionId);

    expect(texts(store)).toEqual(['I prefer aisle seats']);
    expect(store.cursor(slot)).toBeUndefined();

    await catchUpAll(log, store);
    const clean = createMemoryStore();
    await catchUpAll(log, clean);

    expect(store.recall('ana')).toEqual(clean.recall('ana'));
    expect(store.cursor(slot)).toEqual(clean.cursor(slot));
    expect(texts(store)).toEqual(['I prefer aisle seats', 'I like trains']);
  });
}, 30_000);
