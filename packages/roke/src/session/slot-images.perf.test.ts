import { afterAll, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { createHash } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DirectoryBlobs, MemoryBlobs } from './blobs.js';
import { saveWith } from '../loop/test-helpers.fixtures.js';
import { userText } from '../runtime/session-fold.fixtures.js';
import { SessionLog } from './session-log.js';
import { sqliteStore } from './sqlite-store.js';
import type { SqliteStore } from './sqlite-store.js';

// These compare the event loop's longest gap to the cost of the same copy done in place, so they
// run with the perf gates, alone, where a busy machine cannot stretch one side of the ratio.
const root = mkdtempSync(join(tmpdir(), 'slot-images-perf-'));

afterAll(() => rmSync(root, { recursive: true, force: true }));

function fresh(): string {
  return mkdtempSync(join(root, 'log-'));
}

async function seedSession(log: SessionLog<SqliteStore>): Promise<void> {
  const { session } = await log.create('agent', 'u1');
  await saveWith(log, session, [userText('hi')]);
}

describe('slot image cost to the event loop', () => {
  test('the event loop keeps turning while a slot is imaged', async () => {
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 1, blobs: new MemoryBlobs() }));
    await seedSession(log);
    padSlot(dir, 40);
    const inPlaceMs = vacuumInPlaceMs(dir);

    const gaps = await loopGapsWhile(() => log.store.imageSlot(0));

    expect(Math.max(...gaps)).toBeLessThan(inPlaceMs / 2);
  });

  test('imaging into DirectoryBlobs keeps the loop turning', async () => {
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 1, blobs: new DirectoryBlobs(join(fresh(), 'blobs')) }));
    await seedSession(log);
    padSlot(dir, 40);
    const writeAndHashMs = syncWriteAndHashMs(dir);
    // The reference copy leaves a slot's worth of garbage; its collection is not the image's stall.
    Bun.gc(true);

    const gaps = await loopGapsWhile(() => log.store.imageSlot(0));

    expect(Math.max(...gaps)).toBeLessThan(writeAndHashMs / 2);
  });
});

/** Grows the slot file by `mb` megabytes of filler in a table of its own, so a copy takes long enough to see. */
function padSlot(dir: string, mb: number): void {
  const db = new Database(join(dir, 'slot-0000.db'));
  db.exec('CREATE TABLE IF NOT EXISTS padding (bytes BLOB)');
  const insert = db.query('INSERT INTO padding (bytes) VALUES (?)');
  const chunk = new Uint8Array(1024 * 1024).map((_, i) => i % 251);

  for (let i = 0; i < mb; ++i) {
    insert.run(chunk);
  }

  db.close();
}

/** How long the same copy holds the thread when it runs here: what an image cost the event loop before. */
function vacuumInPlaceMs(dir: string): number {
  const target = join(fresh(), 'in-place.db');
  const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
  const started = performance.now();
  db.query('VACUUM INTO ?').run(target);
  const elapsed = performance.now() - started;
  db.close();
  rmSync(target);

  return elapsed;
}

/** How long writing and hashing a copy of the slot holds the thread: what a put into DirectoryBlobs cost the loop before. */
function syncWriteAndHashMs(dir: string): number {
  const bytes = readFileSync(join(dir, 'slot-0000.db'));
  const target = join(fresh(), 'copy.db');
  const started = performance.now();
  writeFileSync(target, bytes);
  createHash('sha256').update(bytes).digest('hex');
  const elapsed = performance.now() - started;
  rmSync(target);

  return elapsed;
}

/** Drift of a 1 ms timer while `work` runs, closing sample included: how long anything held the loop. */
async function loopGapsWhile(work: () => Promise<unknown>): Promise<number[]> {
  const gaps: number[] = [];
  let last = performance.now();
  const timer = setInterval(() => {
    const now = performance.now();
    gaps.push(now - last);
    last = now;
  }, 1);

  await work();
  clearInterval(timer);
  gaps.push(performance.now() - last);

  return gaps;
}
