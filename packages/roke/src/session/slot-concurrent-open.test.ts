import { describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Database, SLOT_BUSY_TIMEOUT_MS } from './sqlite.js';
import { sqliteStore } from './sqlite-store.js';

const CHILD = join(import.meta.dir, 'slot-concurrent-open.fixtures.ts');

/** Enough opens that two processes meet on the file's lock without a wait. */
const ROUNDS = 200;

function spawnChild(dir: string, mode: 'open' | 'write' | 'fresh' = 'open', rounds = ROUNDS) {
  return Bun.spawn(['bun', 'run', CHILD, dir, String(rounds), mode], { stdout: mode === 'write' ? 'pipe' : 'ignore', stderr: 'pipe' });
}

async function outcomeOf(child: ReturnType<typeof spawnChild>): Promise<{ code: number | null; stdout: string; stderr: string }> {
  const [stdout, stderr] = await Promise.all([
    child.stdout ? new Response(child.stdout).text() : Promise.resolve(''),
    new Response(child.stderr).text(),
  ]);
  const code = await child.exited;

  return { code, stdout, stderr };
}

describe('two processes over one slot file', () => {
  test('open and write it at once without either failing on the lock', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'roke-concurrent-open-'));
    const children = [spawnChild(dir), spawnChild(dir)];

    try {
      const results = await Promise.all(children.map(outcomeOf));

      expect(results.map(({ code, stderr }) => ({ code, stderr }))).toEqual([
        { code: 0, stderr: '' },
        { code: 0, stderr: '' },
      ]);
    }
    finally {
      // A hung child would outlive the test's timeout and write into a deleted directory.
      for (const child of children) {
        child.kill();
      }
      rmSync(dir, { recursive: true, force: true });
    }
  }, 60_000);

  test('write concurrently and refuse only as a slot fence with distinct epochs', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'roke-concurrent-write-'));
    const children = [spawnChild(dir, 'write'), spawnChild(dir, 'write')];

    try {
      const results = await Promise.all(children.map(outcomeOf));

      expect(results.map(({ code, stderr }) => ({ code, stderr }))).toEqual([
        { code: 0, stderr: '' },
        { code: 0, stderr: '' },
      ]);

      const epochs = results.flatMap((result) => JSON.parse(result.stdout) as number[]);

      expect(epochs.length).toBe(ROUNDS * 2);
      expect(new Set(epochs).size).toBe(epochs.length);
    }
    finally {
      for (const child of children) {
        child.kill();
      }
      rmSync(dir, { recursive: true, force: true });
    }
  }, 60_000);

  test('initialize many fresh slot files at once without a false schema mismatch', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'roke-concurrent-fresh-'));
    const slots = 50;
    const children = [spawnChild(dir, 'fresh', slots), spawnChild(dir, 'fresh', slots)];

    try {
      const results = await Promise.all(children.map(outcomeOf));

      expect(results.map(({ code, stderr }) => ({ code, stderr }))).toEqual([
        { code: 0, stderr: '' },
        { code: 0, stderr: '' },
      ]);
    }
    finally {
      for (const child of children) {
        child.kill();
      }
      rmSync(dir, { recursive: true, force: true });
    }
  }, 60_000);

  test('every connection the store opens waits on a lock, read-only ones included', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'roke-busy-timeout-'));

    try {
      const store = sqliteStore({ dir, slots: 1 });
      await store.changes(0, { after: 0 });
      store.closeHandles();
      const path = join(dir, 'slot-0000.db');
      const writable = new Database(path);
      const readable = new Database(path, { readonly: true });
      const timeouts = [writable, readable].map((db) => db.query<{ timeout: number }, []>('PRAGMA busy_timeout').get()!.timeout);
      writable.close();
      readable.close();

      expect(timeouts).toEqual([SLOT_BUSY_TIMEOUT_MS, SLOT_BUSY_TIMEOUT_MS]);
    }
    finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('Database.inTransaction', () => {
  test('a failed BEGIN IMMEDIATE leaves depth at 0 so the next call starts a real top-level transaction', () => {
    const dir = mkdtempSync(join(tmpdir(), 'roke-begin-fail-'));
    const path = join(dir, 'slot.db');
    const holder = new Database(path);
    const contender = new Database(path);

    try {
      holder.exec('PRAGMA journal_mode = WAL');
      holder.exec('CREATE TABLE t (x INTEGER)');
      contender.exec('PRAGMA busy_timeout = 1');

      holder.exec('BEGIN IMMEDIATE');
      expect(() => contender.inTransaction(() => 'blocked')).toThrow();
      holder.exec('COMMIT');

      // If depth had stuck at 1, contender.inTransaction would emit SAVEPOINT (deferred) instead
      // of BEGIN IMMEDIATE and holder's BEGIN IMMEDIATE would succeed before contender writes.
      holder.exec('PRAGMA busy_timeout = 1');
      const result = contender.inTransaction(() => {
        expect(() => holder.exec('BEGIN IMMEDIATE')).toThrow();
        contender.query('INSERT INTO t (x) VALUES (?)').run(42);

        return 'committed';
      });

      expect(result).toBe('committed');
      expect(holder.query<{ x: number }, []>('SELECT x FROM t').get()?.x).toBe(42);
    }
    finally {
      holder.close();
      contender.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
