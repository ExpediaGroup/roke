import { afterAll, describe, expect, spyOn, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { CoreErrors } from '../core/index.js';
import { MemoryBlobs, NO_BLOB } from './blobs.js';
import type { BlobPutOptions, Blobs } from './blobs.js';
import { newSessionId } from './ids.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { bodiesOf, messagesIn, saveWith } from '../loop/test-helpers.fixtures.js';
import { userText } from '../runtime/session-fold.fixtures.js';
import { SessionLog } from './session-log.js';
import { Database as SlotDatabase } from './sqlite.js';
import { SLOT_PAGE_SIZE, sqliteStore } from './sqlite-store.js';
import type { SlotEvent, SqliteStore } from './sqlite-store.js';
import { currentLineage } from './change-feed.fixtures.js';

const root = mkdtempSync(join(tmpdir(), 'slot-images-'));
/** Hashes to slot 0 of 2, where `u1` hashes to slot 1. */
const USER_IN_SLOT_ZERO = 'u2';

afterAll(() => rmSync(root, { recursive: true, force: true }));

function fresh(): string {
  return mkdtempSync(join(root, 'log-'));
}

async function keys(blobs: Blobs, prefix: string): Promise<string[]> {
  return (await collect(blobs.list(prefix))).sort();
}

async function pointer(blobs: Blobs, index: number): Promise<{ key: string; epoch: number; head: number; lineage: number } | undefined> {
  const stored = await blobs.get(`slots/${index}/current`);

  return stored ? JSON.parse(new TextDecoder().decode(stored.bytes)) : undefined;
}

async function storedImages(blobs: Blobs, index: number): Promise<string> {
  const decoder = new TextDecoder();
  const images: string[] = [];

  for (const key of await keys(blobs, `slots/${index}/`)) {
    images.push(decoder.decode((await blobs.get(key))!.bytes));
  }

  return images.join('\n');
}

async function seedSession(log: SessionLog<SqliteStore>, text = 'hi'): Promise<string> {
  const { session } = await log.create('agent', 'u1');
  await saveWith(log, session, [userText(text)]);

  return session.sessionId;
}

function epochsOf(dir: string, sessionId: string): number[] {
  const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
  const rows = db.prepare<{ stored: string }, [string]>('SELECT stored FROM records WHERE session_id = ? ORDER BY seq').all(sessionId);
  db.close();

  return rows.map((row) => (JSON.parse(row.stored) as { epoch: number }).epoch);
}

/** Runs `between` the first time the pointer is about to be written, so a test can slip another writer in. */
function interposed(inner: Blobs, between: () => Promise<void>): Blobs {
  let armed = true;

  return {
    async put(key: string, bytes: Uint8Array, options?: BlobPutOptions) {
      if (armed && key.endsWith('/current')) {
        armed = false;
        await between();
      }

      return inner.put(key, bytes, options);
    },
    get: (key) => inner.get(key),
    list: (prefix) => inner.list(prefix),
    delete: (key) => inner.delete(key),
  };
}

/**
 * Claims the slot file through a second connection just before the next transaction on it opens,
 * as another process opening the slot between a handle's earlier reads and its write would.
 */
function claimedAtNextTransaction(dir: string): { mockRestore(): void } {
  const inTransaction = SlotDatabase.prototype.inTransaction;
  const spy = spyOn(SlotDatabase.prototype, 'inTransaction').mockImplementation(function (this: SlotDatabase, work: () => unknown, options?: { deferred?: boolean }) {
    spy.mockRestore();
    const other = new Database(join(dir, 'slot-0000.db'));
    other.run("UPDATE meta SET value = value + 1 WHERE key = 'epoch'");
    other.close();

    return inTransaction.call(this, work, options);
  } as typeof inTransaction);

  return spy;
}

/** What a write could change in a one-slot file. */
function slotContents(dir: string): { epoch: number; head: number; sessions: unknown[]; changes: unknown[]; records: number } {
  const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
  const meta = (key: string) => db.prepare<{ value: number }, [string]>('SELECT value FROM meta WHERE key = ?').get(key)!.value;
  const contents = {
    epoch: meta('epoch'),
    head: meta('head'),
    sessions: db.prepare('SELECT session_id, title FROM sessions ORDER BY session_id').all(),
    changes: db.prepare('SELECT pos, session_id, kind FROM changes ORDER BY pos, rowid').all(),
    records: db.prepare<{ n: number }, []>('SELECT count(*) AS n FROM records').get()!.n,
  };
  db.close();

  return contents;
}

/** A store whose tags are versions it counts, as S3's etags are not hashes of the bytes the kernel sent. */
function versioned(inner: Blobs): Blobs {
  const versions = new Map<string, string>();
  let written = 0;

  return {
    async put(key: string, bytes: Uint8Array, options?: BlobPutOptions) {
      const current = versions.get(key) ?? NO_BLOB;

      if (options?.ifMatch !== undefined && options.ifMatch !== current) {
        throw CoreErrors.BLOB_PRECONDITION_FAILED.create(`blob "${key}" moved`, { key, expected: options.ifMatch, found: current });
      }

      await inner.put(key, bytes);
      versions.set(key, `v${++written}`);
    },
    async get(key: string) {
      const stored = await inner.get(key);

      return stored ? { bytes: stored.bytes, tag: versions.get(key)! } : undefined;
    },
    list: (prefix) => inner.list(prefix),
    async delete(key: string) {
      versions.delete(key);
      await inner.delete(key);
    },
  };
}

/** Every `get` and `put` the sink is asked for, as `op:key`; each read waits `delayMs` first. */
function counted(inner: Blobs, delayMs = 0): { blobs: Blobs; calls: string[] } {
  const calls: string[] = [];

  return {
    calls,
    blobs: {
      async get(key) {
        calls.push(`get:${key}`);

        if (delayMs > 0) {
          await new Promise((resolve) => setTimeout(resolve, delayMs));
        }

        return inner.get(key);
      },
      async put(key, bytes, options) {
        calls.push(`put:${key}`);

        return inner.put(key, bytes, options);
      },
      list: (prefix) => inner.list(prefix),
      delete: (key) => inner.delete(key),
    },
  };
}

describe('slot images', () => {
  test('imageSlot stores an immutable image named by epoch and head and points current at it; nothing new means nothing written', async () => {
    const blobs = new MemoryBlobs();
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    const sessionId = await seedSession(log);

    const first = await log.store.imageSlot(0);

    expect(first).toBe('slots/0/1-2.db');
    expect(await pointer(blobs, 0)).toEqual({ key: first, epoch: 1, head: 2, lineage: expect.any(Number) });
    expect(await log.store.imageSlot(0)).toBe(first);
    expect(await keys(blobs, 'slots/0/')).toEqual(['slots/0/1-2.db', 'slots/0/current']);

    const session = (await log.get(sessionId))!;
    await saveWith(log, session, [userText('more')]);

    expect(await log.store.imageSlot(0)).toBe('slots/0/1-3.db');
    expect(await pointer(blobs, 0)).toMatchObject({ key: 'slots/0/1-3.db', head: 3 });
    expect(await keys(blobs, 'slots/0/')).toEqual(['slots/0/1-2.db', 'slots/0/1-3.db', 'slots/0/current']);
  });

  test('a slot unchanged since its last image is not read again: no Blobs call, and the same key', async () => {
    const { blobs, calls } = counted(new MemoryBlobs());
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    await seedSession(log);
    const first = await log.store.imageSlot(0);
    calls.length = 0;

    expect(await log.store.imageSlot(0)).toBe(first);
    expect(calls).toEqual([]);
  });

  test('two concurrent imageSlot calls on one slot run one after the other and both resolve to the one image', async () => {
    const { blobs, calls } = counted(new MemoryBlobs(), 5);
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    await seedSession(log);
    calls.length = 0;
    const settled: string[] = [];

    const both = await Promise.all([
      log.store.imageSlot(0).then((key) => { settled.push('first'); return key; }),
      log.store.imageSlot(0).then((key) => { settled.push('second'); return key; }),
    ]);

    expect(both).toEqual(['slots/0/1-2.db', 'slots/0/1-2.db']);
    expect(settled).toEqual(['first', 'second']);
    expect(calls).toEqual(['get:slots/0/current', 'put:slots/0/1-2.db', 'put:slots/0/current']);
  });

  test('imageAll without blobs images nothing and resolves empty', async () => {
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1 }));
    await seedSession(log);

    expect(await log.store.imageAll()).toEqual([]);
  });

  test('an image keeps the slot\'s 16 KB pages, so its restore opens under the page-size check', async () => {
    const blobs = new MemoryBlobs();
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));
    const sessionId = await seedSession(log);
    const key = await log.store.imageSlot(0);
    const copy = join(fresh(), 'image.db');
    writeFileSync(copy, (await blobs.get(key!))!.bytes);
    const image = new Database(copy, { readonly: true });
    const pageSize = image.prepare<{ page_size: number }, []>('PRAGMA page_size').get();
    image.close();

    expect(pageSize).toEqual({ page_size: SLOT_PAGE_SIZE });

    await log.store.close();
    rmSync(dir, { recursive: true, force: true });
    const restored = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));

    expect(messagesIn((await restored.get(sessionId))!.spine)).toEqual([userText('hi')]);
  });

  test('a slot whose file is missing is restored from its image on the first async read, and the new claim bumps the epoch', async () => {
    const blobs = new MemoryBlobs();
    const dir = fresh();
    const first = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));
    const sessionId = await seedSession(first);
    await first.store.close();

    expect(epochsOf(dir, sessionId)).toEqual([1, 1]);
    rmSync(dir, { recursive: true, force: true });

    const second = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));

    const restored = (await second.get(sessionId))!;
    expect(messagesIn(restored.spine)).toEqual([userText('hi')]);
    expect(readdirSync(dir)).toContain('slot-0000.db');

    await saveWith(second, restored, [userText('again')]);
    expect(epochsOf(dir, sessionId)).toEqual([1, 1, 2, 2]);
    expect(await second.store.imageSlot(0)).toBe('slots/0/2-3.db');
  });

  test('a boot scan restores a slot present only as an image and finds its pending session, and creates no file for a slot with no image', async () => {
    const blobs = new MemoryBlobs();
    const dir = fresh();
    const first = sqliteStore({ dir, slots: 2, blobs });
    const sessionId = newSessionId(USER_IN_SLOT_ZERO, 1);
    await first.create({ sessionId, ownerId: USER_IN_SLOT_ZERO, harnessId: 'agent', createdAt: 1_000 });
    const { epoch } = await first.claim(sessionId);
    await first.append(sessionId, { epoch, expectedHead: 0, rows: [{ seq: 1, kind: 'entry', stored: '{}' }], pending: 1, at: 2_000 });
    await first.close();
    rmSync(dir, { recursive: true, force: true });

    const second = sqliteStore({ dir, slots: 2, blobs });

    expect(await second.pendingSessions()).toEqual([sessionId]);
    expect(readdirSync(dir).filter((name) => name.endsWith('.db'))).toEqual(['slot-0000.db']);
    second.closeHandles();
  });

  test('a restore miss is negatively cached briefly so repeat reads skip blobs, and an image published later restores once the miss expires', async () => {
    const inner = new MemoryBlobs();
    let pointerGets = 0;
    const counted: Blobs = {
      async get(key) {
        if (key.endsWith('/current')) {
          pointerGets += 1;
        }

        return inner.get(key);
      },
      put: (key, bytes, options) => inner.put(key, bytes, options),
      list: (prefix) => inner.list(prefix),
      delete: (key) => inner.delete(key),
    };
    let clock = 1_000;
    const dir = fresh();
    const receiver = sqliteStore({ dir, slots: 2, blobs: counted, now: () => clock });
    const sessionId = newSessionId(USER_IN_SLOT_ZERO, 1);

    expect(await receiver.pendingSessions(0)).toEqual([]);
    expect(await receiver.meta(sessionId)).toBeUndefined();
    expect(await receiver.list(USER_IN_SLOT_ZERO, { before: Number.MAX_SAFE_INTEGER, limit: 10, delegates: false })).toEqual([]);
    expect(pointerGets).toBe(1);
    expect(readdirSync(dir)).toEqual([]);

    const sender = sqliteStore({ dir: fresh(), slots: 2, blobs: inner });
    await sender.create({ sessionId, ownerId: USER_IN_SLOT_ZERO, harnessId: 'agent', createdAt: 1_000 });
    const { epoch } = await sender.claim(sessionId);
    await sender.append(sessionId, { epoch, expectedHead: 0, rows: [{ seq: 1, kind: 'entry', stored: '{}' }], pending: 1, at: 2_000 });
    await sender.close();

    clock += 5_000;
    expect(await receiver.pendingSessions(0)).toEqual([sessionId]);
    expect(pointerGets).toBe(2);
    expect(readdirSync(dir).filter((name) => name.endsWith('.db'))).toEqual(['slot-0000.db']);
    receiver.closeHandles();
  });

  test('a claim inside the restore-miss window still restores an image published after the miss', async () => {
    const blobs = new MemoryBlobs();
    const receiver = sqliteStore({ dir: fresh(), slots: 2, blobs, now: () => 1_000 });
    const sessionId = newSessionId(USER_IN_SLOT_ZERO, 1);

    expect(await receiver.meta(sessionId)).toBeUndefined();

    const sender = sqliteStore({ dir: fresh(), slots: 2, blobs });
    await sender.create({ sessionId, ownerId: USER_IN_SLOT_ZERO, harnessId: 'agent', createdAt: 1_000 });
    const { epoch } = await sender.claim(sessionId);
    await sender.append(sessionId, { epoch, expectedHead: 0, rows: [{ seq: 1, kind: 'entry', stored: '{}' }], pending: 1, at: 2_000 });
    await sender.close();

    await receiver.claim(sessionId);
    expect(await receiver.meta(sessionId)).toMatchObject({ ownerId: USER_IN_SLOT_ZERO });
    receiver.closeHandles();
  });

  test('a boot scan bounds concurrent blob reads', async () => {
    const inner = new MemoryBlobs();
    let inFlight = 0;
    let peak = 0;
    const blobs: Blobs = {
      async get() {
        inFlight += 1;
        peak = Math.max(peak, inFlight);
        await Bun.sleep(5);
        inFlight -= 1;

        return undefined;
      },
      put: (key, bytes, options) => inner.put(key, bytes, options),
      list: (prefix) => inner.list(prefix),
      delete: (key) => inner.delete(key),
    };
    const store = sqliteStore({ dir: fresh(), slots: 32, blobs });

    expect(await store.pendingSessions()).toEqual([]);
    expect(peak).toBeGreaterThan(1);
    expect(peak).toBeLessThanOrEqual(8);
  });

  test('two concurrent first touches of a missing slot share one restore', async () => {
    const inner = new MemoryBlobs();
    const dir = fresh();
    const first = new SessionLog(sqliteStore({ dir, slots: 1, blobs: inner }));
    const a = await seedSession(first, 'a1');
    const b = await seedSession(first, 'b1');
    await first.store.close();
    rmSync(dir, { recursive: true, force: true });

    let imageGets = 0;
    const slow: Blobs = {
      put: (key, bytes, options) => inner.put(key, bytes, options),
      list: (prefix) => inner.list(prefix),
      delete: (key) => inner.delete(key),
      async get(key) {
        if (key.endsWith('.db') && ++imageGets === 2) {
          await new Promise((resolve) => setTimeout(resolve, 20));
        }

        return inner.get(key);
      },
    };
    const log = new SessionLog(sqliteStore({ dir, slots: 1, blobs: slow }));
    const [sa, sb] = await Promise.all([log.get(a), log.get(b)]);

    expect(imageGets).toBe(1);
    await saveWith(log, sa!, [userText('a2')]);
    await saveWith(log, sb!, [userText('b2')]);
    log.store.closeHandles();
    log.evictAll();

    const reopened = new SessionLog(sqliteStore({ dir, slots: 1 }));
    expect(messagesIn((await reopened.get(a))!.spine)).toEqual([userText('a1'), userText('a2')]);
    expect(messagesIn((await reopened.get(b))!.spine)).toEqual([userText('b1'), userText('b2')]);
  });

  test.each<[string, (log: SessionLog<SqliteStore>, sessionId: string) => Promise<unknown>]>([
    ['delete', (log, id) => log.delete(id)],
    ['fork', async (log, id) => (await log.fork(id, 1))],
    ['updateTitle', (log, id) => log.updateTitle(id, 'named')],
  ])('%s moves the head, so the next image is a new one', async (_name, write) => {
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs: new MemoryBlobs() }));
    const sessionId = await seedSession(log);
    const before = await log.store.imageSlot(0);

    await write(log, sessionId);

    expect(await log.store.imageSlot(0)).not.toBe(before);
  });

  test('a root session created after an image, with nothing else written, is in the next image and survives a restore', async () => {
    const blobs = new MemoryBlobs();
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));
    await seedSession(log);
    await log.store.imageSlot(0);
    const { session: created } = await log.create('agent', 'u1');

    expect(await log.store.imageSlot(0)).toBe('slots/0/1-3.db');
    await log.store.close();
    rmSync(dir, { recursive: true, force: true });
    const restored = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));

    expect(await restored.get(created.sessionId)).toMatchObject({ sessionId: created.sessionId, spine: [] });
  });

  test('a restore reflects a delete and a fork made after the previous image', async () => {
    const blobs = new MemoryBlobs();
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));
    const sessionId = await seedSession(log);
    await log.store.imageSlot(0);
    const forkId = (await log.fork(sessionId, 1));
    await log.delete(sessionId);
    await log.store.close();
    rmSync(dir, { recursive: true, force: true });

    const restored = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));

    expect(await restored.get(sessionId)).toBeUndefined();
    expect(messagesIn((await restored.get(forkId))!.spine)).toEqual([userText('hi')]);
  });

  test('a log without blobs opens a missing slot as a fresh file, as before', async () => {
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 1 }));

    expect((await log.inspect('0.x.y'))).toBeUndefined();
  });

  test('an older claim cannot move the pointer: a newer epoch on the pointer refuses the image and fences the handle', async () => {
    const blobs = new MemoryBlobs();
    const dir = fresh();
    const older = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));
    await seedSession(older);
    const newer = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));
    await seedSession(newer, 'claimed');

    expect(await newer.store.imageSlot(0)).toBe('slots/0/2-4.db');
    await expect(older.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED', details: { slot: 0, epoch: 1, claimedBy: 2 } });
    expect(await pointer(blobs, 0)).toMatchObject({ epoch: 2, head: 4 });
    expect(await keys(blobs, 'slots/0/')).toEqual(['slots/0/2-4.db', 'slots/0/current']);
  });

  test('a pointer moved between the read and the swap fails the swap, and the image already stored stays put', async () => {
    const store = new MemoryBlobs();
    const other = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs: store }));
    await seedSession(other);
    await seedSession(other, 'second');
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs: interposed(store, () => other.store.imageSlot(0).then(() => undefined)) }));
    const sessionId = await seedSession(log);

    await expect(log.store.imageSlot(0)).rejects.toMatchObject({ code: 'BLOB_PRECONDITION_FAILED' });
    expect(await pointer(store, 0)).toEqual({ key: 'slots/0/1-4.db', epoch: 1, head: 4, lineage: expect.any(Number) });
    expect(await keys(store, 'slots/0/')).toEqual(['slots/0/1-2.db', 'slots/0/1-4.db', 'slots/0/current']);
    expect(messagesIn((await log.get(sessionId))!.spine)).toEqual([userText('hi')]);
  });

  test('a retry after the pointer put failed once reuses the stored image and advances the pointer', async () => {
    const store = new MemoryBlobs();
    let failing = true;
    const blobs: Blobs = {
      async put(key, bytes, options) {
        if (failing && key.endsWith('/current')) {
          failing = false;
          throw new Error('sink down');
        }

        return store.put(key, bytes, options);
      },
      get: (key) => store.get(key),
      list: (prefix) => store.list(prefix),
      delete: (key) => store.delete(key),
    };
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    await seedSession(log);

    await expect(log.store.imageSlot(0)).rejects.toThrow('sink down');
    expect(await pointer(store, 0)).toBeUndefined();
    expect(await log.store.imageSlot(0)).toBe('slots/0/1-2.db');
    expect(await pointer(store, 0)).toMatchObject({ key: 'slots/0/1-2.db', epoch: 1, head: 2 });
  });

  test('a stored image with the same bytes is reused under a store whose tags are not content hashes', async () => {
    const store = versioned(new MemoryBlobs());
    let failing = true;
    const blobs: Blobs = {
      async put(key, bytes, options) {
        if (failing && key.endsWith('/current')) {
          failing = false;
          throw new Error('sink down');
        }

        return store.put(key, bytes, options);
      },
      get: (key) => store.get(key),
      list: (prefix) => store.list(prefix),
      delete: (key) => store.delete(key),
    };
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    await seedSession(log);

    await expect(log.store.imageSlot(0)).rejects.toThrow('sink down');
    expect(await log.store.imageSlot(0)).toBe('slots/0/1-2.db');
    expect(await pointer(store, 0)).toMatchObject({ key: 'slots/0/1-2.db', epoch: 1, head: 2 });
  });

  test('an image key that already holds different bytes is refused and the pointer stays put', async () => {
    const blobs = new MemoryBlobs();
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    await seedSession(log);
    await blobs.put('slots/0/1-2.db', new TextEncoder().encode('another node\'s slot'), { ifMatch: NO_BLOB });

    await expect(log.store.imageSlot(0)).rejects.toMatchObject({ code: 'BLOB_PRECONDITION_FAILED' });
    expect(await pointer(blobs, 0)).toBeUndefined();
  });

  test('imageAll reports a slot claimed elsewhere as fenced and still images the rest; close still closes every handle', async () => {
    const blobs = new MemoryBlobs();
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 2, blobs }));
    await seedSession(log);
    const { session: inSlotZero } = await log.create('agent', USER_IN_SLOT_ZERO);
    await saveWith(log, inSlotZero, [userText('x')]);
    const other = new SessionLog(sqliteStore({ dir: fresh(), slots: 2, blobs }));
    const claimed = await seedSession(other);
    other.store.closeHandles();
    other.evictAll();
    await other.get(claimed);
    await other.store.imageSlot(1);

    const results = await log.store.close();

    expect(log.store.openHandles).toBe(0);
    expect(results).toEqual([
      { kind: 'imaged', slot: 0, key: 'slots/0/1-2.db' },
      { kind: 'fenced', slot: 1, epoch: 1, claimedBy: 2 },
    ]);
  });

  test('once the tombstone window has passed, the next image drops the deleted session\'s id, and pruneImages leaves it in no stored image', async () => {
    const blobs = new MemoryBlobs();
    const clock = { now: 1_000 };
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs, now: () => clock.now, tombstoneRetentionMs: 500 }));
    const erasedId = await seedSession(log, 'erase me');
    const { session: kept } = await log.create('agent', 'u2');
    await saveWith(log, kept, [userText('stays')]);
    await log.store.imageSlot(0);
    await log.delete(erasedId);
    const withTombstone = await log.store.imageSlot(0);

    expect(withTombstone).toBe('slots/0/1-5.db');
    expect(await storedImages(blobs, 0)).toContain(erasedId);

    clock.now = 1_501;
    const current = await log.store.imageSlot(0);
    const pruned = await log.store.pruneImages(0, { keep: 0 });

    expect(current).toBe('slots/0/1-6.db');
    expect(pruned.sort()).toEqual(['slots/0/1-4.db', 'slots/0/1-5.db']);
    expect(await keys(blobs, 'slots/0/')).toEqual([current, 'slots/0/current']);
    const image = await storedImages(blobs, 0);
    expect(image.includes(erasedId)).toBe(false);
    expect(image.includes('erase me')).toBe(false);
    expect(image.includes('stays')).toBe(true);
    expect(await log.store.pruneImages(0, { keep: 0 })).toEqual([]);
  });

  test('imaging a handle another open has superseded purges nothing and ends as it did before expiry, whether or not a tombstone had expired', async () => {
    const blobs = new MemoryBlobs();
    const dir = fresh();
    const clock = { now: 1_000 };
    const open = () => new SessionLog(sqliteStore({ dir, slots: 1, blobs, now: () => clock.now, tombstoneRetentionMs: 500 }));
    const older = open();
    await older.delete(await seedSession(older));
    const events: SlotEvent[] = [];
    older.store.observe((event) => events.push(event));
    clock.now = 2_000;
    await open().get('0.none.none');

    await expect(older.store.imageSlot(0)).rejects.toMatchObject({ code: 'BLOB_PRECONDITION_FAILED' });
    const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
    const kept = db.prepare<{ n: number }, []>("SELECT count(*) AS n FROM changes WHERE kind = 'deleted'").get()!.n;
    db.close();

    expect(kept).toBe(1);
    expect(events).toMatchObject([{ kind: 'image failed', slot: 0, code: 'BLOB_PRECONDITION_FAILED' }]);
  });

  test('a handle claimed elsewhere between imaging\'s epoch check and the purge\'s transaction purges nothing and leaves the head', async () => {
    const dir = fresh();
    const clock = { now: 1_000 };
    const log = new SessionLog(sqliteStore({ dir, slots: 1, blobs: new MemoryBlobs(), now: () => clock.now, tombstoneRetentionMs: 500 }));
    await log.delete(await seedSession(log));
    clock.now = 2_000;
    const before = slotContents(dir);
    const claim = claimedAtNextTransaction(dir);

    await expect(log.store.imageSlot(0)).rejects.toMatchObject({ code: 'BLOB_PRECONDITION_FAILED' });
    claim.mockRestore();
    expect(slotContents(dir)).toEqual({ ...before, epoch: 2 });
  });

  test('a slot with an unexpired tombstone and nothing committed since the last image is imaged as unchanged', async () => {
    const blobs = new MemoryBlobs();
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs, now: () => 1_000, tombstoneRetentionMs: 500 }));
    await log.delete(await seedSession(log));
    const first = await log.store.imageSlot(0);

    expect(await log.store.imageSlot(0)).toBe(first);
    expect(await keys(blobs, 'slots/0/')).toEqual([first, 'slots/0/current']);
  });

  test('an image put that never resolves ends with BLOB_TIMEOUT at the bound', async () => {
    const inner = new MemoryBlobs();
    const hung: Blobs = {
      get: (key) => inner.get(key),
      list: (prefix) => inner.list(prefix),
      delete: (key) => inner.delete(key),
      put: () => new Promise(() => undefined),
    };
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs: hung }));
    await seedSession(log);

    await expect(log.store.imageSlot(0, { timeoutMs: 20 })).rejects.toMatchObject({ code: 'BLOB_TIMEOUT', kind: 'interrupted' });
    expect((await log.store.close({ timeoutMs: 20 })).map((result) => result.kind)).toEqual(['failed']);
    expect(log.store.openHandles).toBe(0);
  });

  test('close checkpoints the WAL and images every open slot', async () => {
    const blobs = new MemoryBlobs();
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 2, blobs }));
    await seedSession(log);
    await log.store.close();

    expect(await keys(blobs, 'slots/')).toEqual(['slots/1/1-2.db', 'slots/1/current']);
    expect(readdirSync(dir).filter((name) => name.endsWith('-wal')).every((name) => Bun.file(join(dir, name)).size === 0)).toBe(true);
  });

  test('a commit that lands while the slot is imaged is not claimed by the image: the key names the head the bytes hold', async () => {
    const blobs = new MemoryBlobs();
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));
    const sessionId = await seedSession(log);
    padSlot(dir, 40);

    const imaging = log.store.imageSlot(0);
    const session = (await log.get(sessionId))!;
    await saveWith(log, session, [userText('during')]);
    const key = await imaging;

    const stored = (await blobs.get(key))!;
    const copy = join(fresh(), 'image.db');
    await Bun.write(copy, stored.bytes);
    const db = new Database(copy, { readonly: true });
    const head = db.query<{ value: number }, []>("SELECT value FROM meta WHERE key = 'head'").get()!.value;
    db.close();

    expect(key).toBe(`slots/0/1-${head}.db`);
    expect(await pointer(blobs, 0)).toMatchObject({ key, head });
    expect(await log.store.imageSlot(0)).toBe('slots/0/1-3.db');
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

function observed(log: SessionLog<SqliteStore>): SlotEvent[] {
  const events: SlotEvent[] = [];
  log.store.observe((event) => events.push(event));

  return events;
}

function metaValue(dir: string, key: string): number | undefined {
  const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
  const row = db.prepare<{ value: number }, [string]>('SELECT value FROM meta WHERE key = ?').get(key);
  db.close();

  return row?.value;
}

/** Rows of any of `ids` in the slot's file, sessions, records, texts and changes alike. */
function rowsNaming(dir: string, slot: number, ids: readonly string[]): number {
  const db = new Database(join(dir, `slot-${String(slot).padStart(4, '0')}.db`), { readonly: true });
  const named = JSON.stringify(ids);
  const count = ['sessions', 'records', 'text_rows', 'changes'].reduce((total, table) => total + db.prepare<{ n: number }, [string]>(`SELECT count(*) AS n FROM ${table} WHERE session_id IN (SELECT value FROM json_each(?))`).get(named)!.n, 0);
  db.close();

  return count;
}

function tombstonesIn(dir: string, slot: number): number {
  const db = new Database(join(dir, `slot-${String(slot).padStart(4, '0')}.db`), { readonly: true });
  const { n } = db.prepare<{ n: number }, []>("SELECT count(*) AS n FROM changes WHERE kind = 'deleted'").get()!;
  db.close();

  return n;
}

describe('erase', () => {
  test('erases every session the user owns, forks and sub-agent branches included, from the slot and every stored image, without waiting out the tombstone window', async () => {
    const blobs = new MemoryBlobs();
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 2, blobs }));
    const deleted = await seedSession(log, 'deleted before');
    await log.delete(deleted);
    const origin = await seedSession(log, 'erase me');
    const forkId = await log.fork(origin, 1);
    const { branch } = await log.openBranch({ origin: { sessionId: origin, seq: 1, actionId: 't1' }, harnessId: 'child' });
    const { session: neighbour } = await log.create('agent', 'u3');
    await saveWith(log, neighbour, [userText('stays')]);
    const { session: elsewhere } = await log.create('agent', USER_IN_SLOT_ZERO);
    await saveWith(log, elsewhere, [userText('other slot')]);
    const older = await log.store.imageSlot(1);
    await log.store.imageSlot(0);
    const slotZero = await keys(blobs, 'slots/0/');
    const events = observed(log);

    const erased = await log.erase('u1');
    const current = (await pointer(blobs, 1))!.key;
    const image = await storedImages(blobs, 1);

    expect([...erased.sessions].sort()).toEqual([origin, forkId, branch.sessionId].sort());
    expect(erased.images).toEqual([older]);
    expect(events).toEqual([{ kind: 'imaged', slot: 1, key: current }, { kind: 'images pruned', slot: 1, keys: [older] }]);
    expect(await keys(blobs, 'slots/1/')).toEqual([current, 'slots/1/current']);
    expect([deleted, ...erased.sessions, 'erase me', 'deleted before'].filter((named) => image.includes(named))).toEqual([]);
    expect(image.includes('stays')).toBe(true);
    expect(rowsNaming(dir, 1, [deleted, ...erased.sessions])).toBe(0);
    expect(tombstonesIn(dir, 1)).toBe(0);
    expect(await keys(blobs, 'slots/0/')).toEqual(slotZero);
    expect(await Promise.all(erased.sessions.map((sessionId) => log.get(sessionId)))).toEqual(erased.sessions.map(() => undefined));

    const restored = new SessionLog(sqliteStore({ dir: fresh(), slots: 2, blobs }));

    expect((await restored.listByOwner('u1', { delegates: true })).sessions).toEqual([]);
    expect((await restored.listByOwner('u3')).sessions.map((summary) => summary.sessionId)).toEqual([neighbour.sessionId]);
  });

  test('an erase whose image fails drops only the erased cursors: a held neighbour in the slot still saves, and a retry images and prunes', async () => {
    const sink = new MemoryBlobs();
    let failing = false;
    const blobs: Blobs = {
      async put(key, bytes, options) {
        if (failing) {
          throw new Error('sink down');
        }

        return sink.put(key, bytes, options);
      },
      get: (key) => sink.get(key),
      list: (prefix) => sink.list(prefix),
      delete: (key) => sink.delete(key),
    };
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 2, blobs }));
    const sessionId = await seedSession(log);
    const { session: neighbour } = await log.create('agent', 'u3');
    await saveWith(log, neighbour, [userText('stays')]);
    const { session: elsewhere } = await log.create('agent', USER_IN_SLOT_ZERO);
    await saveWith(log, elsewhere, [userText('other slot')]);
    const older = await log.store.imageSlot(1);
    await log.get(sessionId);
    await log.get(elsewhere.sessionId);
    const held = (await log.open(neighbour.sessionId))!;
    failing = true;

    expect(log.residentCursors).toBe(3);
    await expect(log.erase('u1')).rejects.toThrow('sink down');
    expect(log.residentCursors).toBe(2);
    expect(await log.get(sessionId)).toBeUndefined();

    for (const body of bodiesOf(userText('after the failed erase'))) {
      held.writer().append(body);
    }

    expect((await held.save(held.session)).kinds).toEqual(['entry', 'state']);
    await held.release();

    failing = false;

    expect(await log.erase('u1')).toEqual({ sessions: [], images: [older] });
    expect((await storedImages(sink, 1)).includes(sessionId)).toBe(false);
  });

  test('a user with nothing in a slot with no tombstone bumps nothing, and older images are still pruned', async () => {
    const blobs = new MemoryBlobs();
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));
    const sessionId = await seedSession(log);
    const older = await log.store.imageSlot(0);
    await saveWith(log, (await log.get(sessionId))!, [userText('again')]);
    const current = await log.store.imageSlot(0);
    const head = metaValue(dir, 'head');

    expect(await log.erase('nobody')).toEqual({ sessions: [], images: [older] });
    expect(metaValue(dir, 'head')).toBe(head);
    expect(metaValue(dir, 'tombstones_purged_through')).toBe(0);
    expect(await keys(blobs, 'slots/0/')).toEqual([current, 'slots/0/current']);
  });

  test('without blobs the local delete is the whole erasure', async () => {
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
    const sessionId = await seedSession(log);

    expect(await log.erase('u1')).toEqual({ sessions: [sessionId], images: [] });
    expect(rowsNaming(dir, 0, [sessionId])).toBe(0);
    expect(await log.get(sessionId)).toBeUndefined();
  });

  test('a turn holding an erased session reads nothing of it, and its next save fails with SESSION_NOT_FOUND', async () => {
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1 }));
    const sessionId = await seedSession(log);
    const open = (await log.open(sessionId))!;

    await log.erase('u1');

    expect(await log.get(sessionId)).toBeUndefined();

    for (const body of bodiesOf(userText('after'))) {
      open.writer().append(body);
    }

    await expect(open.save(open.session)).rejects.toMatchObject({ code: CoreErrors.SESSION_NOT_FOUND.code });
    await open.release();

    expect(log.residentCursors).toBe(0);
  });
});

describe('restore lineage', () => {
  /** Imaged at head 2 by a source that keeps running. */
  async function imagedSource(blobs: Blobs): Promise<{ source: SessionLog<SqliteStore>; sessionId: string }> {
    const source = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    const sessionId = await seedSession(source);
    await source.store.imageSlot(0);

    return { source, sessionId };
  }

  /** A node that restores the image on its first touch, then commits something of its own. */
  async function restoredAndGrown(blobs: Blobs, sessionId: string, text: string): Promise<{ log: SessionLog<SqliteStore>; dir: string }> {
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));
    const session = (await log.get(sessionId))!;
    await saveWith(log, session, [userText(text)]);

    return { log, dir };
  }

  test('a restored slot has a lineage of its own and records the pointer it came from; two restores of one image differ', async () => {
    const blobs = new MemoryBlobs();
    const { sessionId } = await imagedSource(blobs);
    const imaged = (await pointer(blobs, 0))!;
    const one = await restoredAndGrown(blobs, sessionId, 'one');
    const two = await restoredAndGrown(blobs, sessionId, 'two');
    one.log.store.closeHandles();
    two.log.store.closeHandles();

    expect(metaValue(one.dir, 'lineage')).not.toBe(imaged.lineage);
    expect(metaValue(one.dir, 'restored_from')).toBe(imaged.lineage);
    expect(metaValue(one.dir, 'restored_at')).toBe(imaged.head);
    expect(metaValue(two.dir, 'lineage')).not.toBe(metaValue(one.dir, 'lineage'));
    expect(metaValue(two.dir, 'restored_from')).toBe(imaged.lineage);
  });

  test('a restore of a restored copy\'s image records that copy as its source, not the earlier one', async () => {
    const blobs = new MemoryBlobs();
    const { sessionId } = await imagedSource(blobs);
    const first = await restoredAndGrown(blobs, sessionId, 'one');
    await first.log.store.imageSlot(0);
    const firstLineage = await currentLineage(first.log.store);
    const imaged = (await pointer(blobs, 0))!;
    const second = await restoredAndGrown(blobs, sessionId, 'two');
    second.log.store.closeHandles();

    expect(imaged.head).toBe(3);
    expect(metaValue(second.dir, 'restored_from')).toBe(firstLineage);
    expect(metaValue(second.dir, 'restored_at')).toBe(imaged.head);
    expect(metaValue(second.dir, 'lineage')).not.toBe(firstLineage);
  });

  test('a stale journal beside the restore temp file does not touch the restored bytes', async () => {
    const blobs = new MemoryBlobs();
    const { sessionId } = await imagedSource(blobs);
    const dir = fresh();
    writeFileSync(join(dir, 'slot-0000.db.restoring-journal'), new Uint8Array(4096).fill(7));
    const log = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));

    expect(messagesIn((await log.get(sessionId))!.spine)).toEqual([userText('hi')]);
    expect(readdirSync(dir)).not.toContain('slot-0000.db.restoring-journal');
  });

  test('a slot reopened from its own file keeps its lineage and its restore record', async () => {
    const blobs = new MemoryBlobs();
    const { sessionId } = await imagedSource(blobs);
    const { log, dir } = await restoredAndGrown(blobs, sessionId, 'one');
    const lineage = await currentLineage(log.store);
    log.store.closeHandles();

    expect(await currentLineage(log.store)).toBe(lineage);
    log.store.closeHandles();
    expect(metaValue(dir, 'restored_at')).toBe(2);
  });

  test('a restored copy images over the pointer it was restored from, and the pointer then carries the copy\'s own lineage', async () => {
    const blobs = new MemoryBlobs();
    const { sessionId } = await imagedSource(blobs);
    const before = (await pointer(blobs, 0))!;
    const { log } = await restoredAndGrown(blobs, sessionId, 'one');

    await log.store.imageSlot(0);

    expect(await pointer(blobs, 0)).toMatchObject({ key: 'slots/0/2-3.db', lineage: await currentLineage(log.store) });
    expect((await pointer(blobs, 0))?.lineage).not.toBe(before.lineage);
  });

  test('of two restores of one image the second to image is fenced, the first\'s pointer stands, and its later save fails', async () => {
    const blobs = new MemoryBlobs();
    const { sessionId } = await imagedSource(blobs);
    const first = await restoredAndGrown(blobs, sessionId, 'one');
    const second = await restoredAndGrown(blobs, sessionId, 'two');
    const events = observed(second.log);
    const imaged = await first.log.store.imageSlot(0);
    const stood = await pointer(blobs, 0);

    await expect(second.log.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED' });
    expect(events.filter((event) => event.kind === 'fenced')).toHaveLength(1);
    expect(await pointer(blobs, 0)).toEqual(stood);
    expect(stood?.key).toBe(imaged);

    const session = (await second.log.get(sessionId))!;
    await expect(saveWith(second.log, session, [userText('would have replaced the first restore')])).rejects.toMatchObject({ code: 'SESSION_FENCED' });
  });

  test('a fenced handle\'s claim is refused in the one statement, takes no epoch, and the live handle\'s next claim is one past its last', async () => {
    const blobs = new MemoryBlobs();
    const { sessionId } = await imagedSource(blobs);
    const first = await restoredAndGrown(blobs, sessionId, 'one');
    const second = await restoredAndGrown(blobs, sessionId, 'two');
    await first.log.store.imageSlot(0);
    await expect(second.log.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED' });

    const { epoch } = await first.log.store.claim(sessionId);

    await expect(second.log.store.claim(sessionId)).rejects.toMatchObject({ code: 'SESSION_FENCED', details: { sessionId, scope: 'slot' } });
    expect((await first.log.store.claim(sessionId)).epoch).toBe(epoch + 1);
  });

  test('a restored copy beside a source that has imaged again is fenced, and the source\'s pointer stands', async () => {
    const blobs = new MemoryBlobs();
    const { source, sessionId } = await imagedSource(blobs);
    const { log } = await restoredAndGrown(blobs, sessionId, 'on the restored copy');
    const session = (await source.get(sessionId))!;
    await saveWith(source, session, [userText('on the source')]);
    const imaged = await source.store.imageSlot(0);
    const stood = await pointer(blobs, 0);

    await expect(log.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED' });
    expect(await pointer(blobs, 0)).toEqual(stood);
    expect(stood?.key).toBe(imaged);
  });
});

describe('fencing and slot events', () => {
  /** A second node: its own directory, the same sink, so its first touch restores the slot under a newer claim. */
  async function claimedElsewhere(blobs: Blobs, sessionId: string): Promise<SessionLog> {
    const other = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    await other.get(sessionId);
    await other.store.imageSlot(0);

    return other;
  }

  /** A write the claimant cannot see: without one the handle's next image is its memo and reads no pointer. */
  function changedHere(log: SessionLog, sessionId: string): Promise<void> {
    return log.updateTitle(sessionId, 'changed here');
  }

  test('a fenced handle refuses to image before it reads the pointer', async () => {
    const inner = new MemoryBlobs();
    const { blobs, calls } = counted(inner);
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    const sessionId = await seedSession(log);
    await log.store.imageSlot(0);
    await claimedElsewhere(inner, sessionId);
    await changedHere(log, sessionId);
    await expect(log.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED' });
    calls.length = 0;

    await expect(log.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED', details: { slot: 0, epoch: 1, claimedBy: 2 } });
    expect(calls).toEqual([]);
  });

  test('a newer claim found at imaging fences the handle: the next save fails with SESSION_FENCED and the claimant\'s image stands', async () => {
    const blobs = new MemoryBlobs();
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    const sessionId = await seedSession(log);
    await log.store.imageSlot(0);
    await claimedElsewhere(blobs, sessionId);
    await changedHere(log, sessionId);
    const session = (await log.get(sessionId))!;

    await expect(log.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED' });
    await expect(saveWith(log, session, [userText('lost')])).rejects.toMatchObject({ code: 'SESSION_FENCED', details: { slot: 0, epoch: 1, claimedBy: 2 } });
    expect(await pointer(blobs, 0)).toMatchObject({ key: 'slots/0/2-2.db', epoch: 2 });
  });

  test('two copies of a slot grown on two disks: the second to image is fenced, and the first copy\'s image stands', async () => {
    const blobs = new MemoryBlobs();
    const first = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    const second = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    const events = observed(second);
    await seedSession(first, 'from the first disk');
    const sessionId = await seedSession(second, 'from the second disk');
    const imaged = await first.store.imageSlot(0);
    const stood = await pointer(blobs, 0);

    await expect(second.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED', details: { slot: 0, epoch: 1, claimedBy: 1 } });
    expect(events.filter((event) => event.kind === 'fenced')).toEqual([{ kind: 'fenced', slot: 0, epoch: 1, claimedBy: 1 }]);
    expect(await pointer(blobs, 0)).toEqual(stood);
    expect(stood?.key).toBe(imaged);

    const session = (await second.get(sessionId))!;
    await expect(saveWith(second, session, [userText('would have replaced the first copy')])).rejects.toMatchObject({ code: 'SESSION_FENCED' });
  });

  test('a fenced handle refuses a delete, a fork, and a title too, and the session is still there', async () => {
    const blobs = new MemoryBlobs();
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    const sessionId = await seedSession(log);
    await log.store.imageSlot(0);
    await claimedElsewhere(blobs, sessionId);
    await changedHere(log, sessionId);
    await expect(log.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED' });

    await expect(log.delete(sessionId)).rejects.toMatchObject({ code: 'SLOT_FENCED' });
    await expect(log.fork(sessionId, 1)).rejects.toMatchObject({ code: 'SLOT_FENCED' });
    await expect(log.updateTitle(sessionId, 'renamed')).rejects.toMatchObject({ code: 'SLOT_FENCED' });
    expect(messagesIn((await log.inspect(sessionId))!.entries)).toEqual([userText('hi')]);
  });

  test.each<[string, (store: SqliteStore, sessionId: string) => Promise<unknown>]>([
    ['a title', (store, id) => store.title(id, 'renamed')],
    ['a delete', (store, id) => store.delete(id)],
    ['an erase', (store) => store.erase('u1')],
    ['a fork', (store, id) => store.fork(id, 1, newSessionId('u1', 1))],
    ['a branch create', (store, id) => store.create({ sessionId: newSessionId('u1', 1), harnessId: 'child', ownerId: 'u1', createdAt: 1, branch: 'delegate', origin: { sessionId: id, seq: 1, actionId: 't1' } })],
  ])('%s against a claim taken after the handle\'s last check but before its transaction is refused with SLOT_FENCED and writes nothing', async (_name, write) => {
    const dir = fresh();
    const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
    const sessionId = await seedSession(log);
    const before = slotContents(dir);
    const claim = claimedAtNextTransaction(dir);

    await expect(write(log.store, sessionId)).rejects.toMatchObject({ code: 'SLOT_FENCED', details: { slot: 0, epoch: 1, claimedBy: 2 } });
    claim.mockRestore();
    expect(slotContents(dir)).toEqual({ ...before, epoch: 2 });
  });

  test('a handle whose slot another log has opened refuses a root create, and the new owner holds no row for it', async () => {
    const dir = fresh();
    const older = sqliteStore({ dir, slots: 1 });
    await older.changes(0, { after: 0 });
    const newer = sqliteStore({ dir, slots: 1 });
    await newer.changes(0, { after: 0 });
    const sessionId = newSessionId('u1', 1);

    await expect(older.create({ sessionId, harnessId: 'agent', ownerId: 'u1', createdAt: 1 })).rejects.toMatchObject({ code: 'SLOT_FENCED', details: { slot: 0, epoch: 1, claimedBy: 2 } });
    expect(await newer.meta(sessionId)).toBeUndefined();
  });

  test('a fenced handle refuses an erase, and the session and every image are still there', async () => {
    const blobs = new MemoryBlobs();
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    const sessionId = await seedSession(log);
    await log.store.imageSlot(0);
    await claimedElsewhere(blobs, sessionId);
    await changedHere(log, sessionId);
    await expect(log.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED' });
    const stored = await keys(blobs, 'slots/0/');

    await expect(log.erase('u1')).rejects.toMatchObject({ code: 'SLOT_FENCED' });
    expect(messagesIn((await log.inspect(sessionId))!.entries)).toEqual([userText('hi')]);
    expect(await keys(blobs, 'slots/0/')).toEqual(stored);
  });

  test('a sink failure at imaging does not fence: the next save commits', async () => {
    const store = new MemoryBlobs();
    let failing = false;
    const blobs: Blobs = {
      async get(key) {
        if (failing) {
          failing = false;
          throw new Error('sink down');
        }

        return store.get(key);
      },
      put: (key, bytes, options) => store.put(key, bytes, options),
      list: (prefix) => store.list(prefix),
      delete: (key) => store.delete(key),
    };
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    const sessionId = await seedSession(log);
    const session = (await log.get(sessionId))!;
    failing = true;

    await expect(log.store.imageSlot(0)).rejects.toThrow('sink down');
    expect((await saveWith(log, session, [userText('kept')])).kinds).toEqual(['entry', 'state']);
  });

  test('each slot fact is reported once, in the order it happened', async () => {
    const blobs = new MemoryBlobs();
    const first = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    const firstEvents = observed(first);
    const sessionId = await seedSession(first);
    await first.store.imageSlot(0);
    await first.store.imageSlot(0);
    const second = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    const secondEvents = observed(second);
    await second.get(sessionId);
    await second.store.imageSlot(0);
    const forkId = (await second.fork(sessionId, 1));
    await second.store.pruneImages(0, { keep: 0 });
    await changedHere(first, sessionId);
    await expect(first.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED' });
    await expect(first.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED' });

    expect(firstEvents).toEqual([
      { kind: 'claimed', slot: 0, epoch: 1 },
      { kind: 'imaged', slot: 0, key: 'slots/0/1-2.db' },
      { kind: 'fenced', slot: 0, epoch: 1, claimedBy: 2 },
    ]);
    expect(secondEvents).toEqual([
      { kind: 'restored', slot: 0, key: 'slots/0/1-2.db', epoch: 1, head: 2 },
      { kind: 'claimed', slot: 0, epoch: 2 },
      { kind: 'imaged', slot: 0, key: 'slots/0/2-2.db' },
      { kind: 'branched', slot: 0, sessionId: forkId, branch: 'fork', origin: { sessionId, seq: 1 } },
      { kind: 'images pruned', slot: 0, keys: ['slots/0/1-2.db'] },
    ]);
  });

  /** A sink whose image puts reject, so every image of a changed slot fails. */
  function refusingImages(): Blobs {
    const store = new MemoryBlobs();

    return {
      async put(key, bytes, options) {
        if (key.endsWith('.db')) {
          throw new Error('sink down');
        }

        return store.put(key, bytes, options);
      },
      get: (key) => store.get(key),
      list: (prefix) => store.list(prefix),
      delete: (key) => store.delete(key),
    };
  }

  test('a failed image is reported as image failed with its code and message, and imageAll still resolves it as failed', async () => {
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs: refusingImages() }));
    const events = observed(log);
    await seedSession(log);

    const results = await log.store.imageAll();

    expect(results).toMatchObject([{ kind: 'failed', slot: 0 }]);
    expect(events.filter((event) => event.kind === 'image failed')).toEqual([{ kind: 'image failed', slot: 0, code: 'UNHANDLED', error: 'sink down' }]);
  });

  test('a listener that throws on image failed does not turn imageAll into a rejection, and a later listener still hears it', async () => {
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs: refusingImages() }));
    log.store.observe((event) => {
      if (event.kind === 'image failed') {
        throw new Error('listener down');
      }
    });
    const events = observed(log);
    await seedSession(log);

    expect(await log.store.imageAll()).toMatchObject([{ kind: 'failed', slot: 0, error: { message: 'sink down' } }]);
    await expect(log.store.imageSlot(0)).rejects.toThrow('sink down');
    expect(events.filter((event) => event.kind === 'image failed')).toHaveLength(2);
    expect(events.filter((event) => event.kind === 'observer dropped')).toEqual([{ kind: 'observer dropped', slot: 0, error: 'listener down' }]);
  });

  test('a listener that throws on claimed, imaged or fenced is dropped with observer dropped, never fails the operation, never emits image failed, and later listeners still hear the event', async () => {
    const blobs = new MemoryBlobs();
    const first = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    let calls = 0;
    first.store.observe((event) => {
      calls += 1;

      if (event.kind === 'claimed') {
        throw new Error('claimed down');
      }
    });
    first.store.observe((event) => {
      if (event.kind === 'imaged') {
        throw new Error('imaged down');
      }
    });
    first.store.observe((event) => {
      if (event.kind === 'fenced') {
        throw new Error('fenced down');
      }
    });
    const events = observed(first);
    await seedSession(first);

    expect(calls).toBe(1);
    expect(events.filter((event) => event.kind === 'claimed')).toHaveLength(1);
    expect(await first.store.imageSlot(0)).toBe('slots/0/1-2.db');
    expect(calls).toBe(1);
    expect(events.filter((event) => event.kind === 'imaged')).toHaveLength(1);
    expect(events.filter((event) => event.kind === 'image failed')).toEqual([]);

    const second = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    await seedSession(second, 'u2');
    await second.store.imageSlot(0);
    second.store.closeHandles();

    await seedSession(first, 'u3');
    await expect(first.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED' });
    expect(events.filter((event) => event.kind === 'fenced')).toHaveLength(1);
    expect(events.filter((event) => event.kind === 'image failed')).toEqual([]);
    expect(events.filter((event) => event.kind === 'observer dropped')).toEqual([
      { kind: 'observer dropped', slot: 0, error: 'claimed down' },
      { kind: 'observer dropped', slot: 0, error: 'imaged down' },
      { kind: 'observer dropped', slot: 0, error: 'fenced down' },
    ]);
    first.store.closeHandles();
  });

  test('an unsubscribed listener hears nothing more', async () => {
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs: new MemoryBlobs() }));
    const events: SlotEvent[] = [];
    const unobserve = log.store.observe((event) => events.push(event));
    await seedSession(log);
    unobserve();
    await log.store.imageSlot(0);

    expect(events.map((event) => event.kind)).toEqual(['claimed']);
  });
});

describe('lease epoch', () => {
  test('a slot opens at the larger of slotEpoch and one past the file\'s epoch', async () => {
    const dir = fresh();
    const leased = new SessionLog(sqliteStore({ dir, slots: 1, slotEpoch: async () => 7 }));
    const leasedEvents = observed(leased);
    await seedSession(leased);
    leased.store.closeHandles();
    leased.evictAll();
    const reopened = new SessionLog(sqliteStore({ dir, slots: 1, slotEpoch: () => 3 }));
    const reopenedEvents = observed(reopened);
    await reopened.store.pendingSessions(0);

    expect(leasedEvents.filter((event) => event.kind === 'claimed')).toEqual([{ kind: 'claimed', slot: 0, epoch: 7 }]);
    expect(reopenedEvents.filter((event) => event.kind === 'claimed')).toEqual([{ kind: 'claimed', slot: 0, epoch: 8 }]);
    reopened.store.closeHandles();
  });

  test('an old owner restarted after the new one restored under its lease epoch and imaged is fenced, and the pointer stands', async () => {
    const blobs = new MemoryBlobs();
    const oldDir = fresh();
    const old = new SessionLog(sqliteStore({ dir: oldDir, slots: 1, blobs }));
    const sessionId = await seedSession(old);
    await old.store.imageSlot(0);
    old.store.closeHandles();
    old.evictAll();
    const owner = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs, slotEpoch: () => 5 }));
    await owner.get(sessionId);
    await owner.store.imageSlot(0);
    const stood = await pointer(blobs, 0);
    const restarted = new SessionLog(sqliteStore({ dir: oldDir, slots: 1, blobs }));
    const events = observed(restarted);
    await restarted.updateTitle(sessionId, 'written by the old owner');

    await expect(restarted.store.imageSlot(0)).rejects.toMatchObject({ code: 'SLOT_FENCED', details: { slot: 0, epoch: 2, claimedBy: 5 } });
    expect(stood).toMatchObject({ epoch: 5 });
    expect(events.filter((event) => event.kind === 'fenced')).toEqual([{ kind: 'fenced', slot: 0, epoch: 2, claimedBy: 5 }]);
    expect(await pointer(blobs, 0)).toEqual(stood);
    restarted.store.closeHandles();
    owner.store.closeHandles();
  });

  test.each([-1, 1.5])('a slotEpoch of %p rejects the first touch with a RangeError and opens nothing', async (floor) => {
    const store = sqliteStore({ dir: fresh(), slots: 1, slotEpoch: () => floor });

    await expect(store.changes(0, { after: 0 })).rejects.toBeInstanceOf(RangeError);
    expect(store.openHandles).toBe(0);
  });
});

describe('closeSlot', () => {
  test('images and closes one slot\'s handle while the other keeps saving, and the next touch reopens it one epoch on', async () => {
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 2, blobs: new MemoryBlobs() }));
    const events = observed(log);
    const { session: leaving } = await log.create('agent', USER_IN_SLOT_ZERO);
    await saveWith(log, leaving, [userText('in slot zero')]);
    const { session: staying } = await log.create('agent', 'u1');

    expect(await log.store.closeSlot(0)).toEqual({ kind: 'imaged', slot: 0, key: 'slots/0/1-2.db' });
    expect(log.store.openHandles).toBe(1);
    expect((await saveWith(log, staying, [userText('in slot one')])).kinds).toEqual(['entry', 'state']);
    expect(await log.store.closeSlot(0)).toBeUndefined();

    log.evict(leaving.sessionId);
    await log.get(leaving.sessionId);

    expect(events.filter((event) => event.kind === 'claimed' && event.slot === 0)).toEqual([{ kind: 'claimed', slot: 0, epoch: 1 }, { kind: 'claimed', slot: 0, epoch: 2 }]);
    log.store.closeHandles();
  });

  test('without blobs it closes the handle and resolves undefined', async () => {
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1 }));
    await seedSession(log);

    expect(await log.store.closeSlot(0)).toBeUndefined();
    expect(log.store.openHandles).toBe(0);
  });

  test('closeSlot isolates the closing handle so concurrent writes wait and reopen cleanly', async () => {
    let releasePut!: () => void;
    let putEntered!: () => void;
    const entered = new Promise<void>((resolve) => { putEntered = resolve; });
    const inner = new MemoryBlobs();
    const blobs: Blobs = {
      get: (key) => inner.get(key),
      delete: (key) => inner.delete(key),
      list: (prefix) => inner.list(prefix),
      async put(key, bytes, options) {
        if (key.endsWith('.db')) {
          putEntered();
          await new Promise<void>((resolve) => { releasePut = resolve; });
        }

        return inner.put(key, bytes, options);
      },
    };
    const log = new SessionLog(sqliteStore({ dir: fresh(), slots: 1, blobs }));
    const { session } = await log.create('agent', 'u1');
    await saveWith(log, session, [userText('first')]);

    const closing = log.store.closeSlot(0);
    await entered;
    expect(log.store.openHandles).toBe(1);

    const writeWhileClosing = log.updateTitle(session.sessionId, 'after close');
    releasePut();

    const closed = await closing;
    await writeWhileClosing;

    expect(closed?.kind).toBe('imaged');
    expect((await log.store.meta(session.sessionId))?.title).toBe('after close');
    log.store.closeHandles();
  });

  test('imaging map prunes settled promises and restoreMisses prunes expired entries', async () => {
    let now = 1_000;
    const blobs = new MemoryBlobs();
    const dir = fresh();
    const store = sqliteStore({ dir, slots: 1, blobs, now: () => now });
    const log = new SessionLog(store);

    // Trigger a restore miss on slot 0 and verify it prunes after expiry.
    expect(await log.get(newSessionId('u1', 1))).toBeUndefined();
    const internal = store as unknown as {
      imaging: Map<number, Promise<string>>;
      restoreMisses: Map<number, number>;
      missedRecently(index: number): boolean;
    };
    expect(internal.restoreMisses.has(0)).toBe(true);

    now += 60_000;
    expect(internal.missedRecently(0)).toBe(false);
    expect(internal.restoreMisses.size).toBe(0);

    // Trigger a successful image and verify imaging map is pruned once settled.
    await seedSession(log);
    await store.imageSlot(0);
    await Promise.resolve();
    expect(internal.imaging.size).toBe(0);

    store.closeHandles();
  });

  test('restore cleans up its unique temp file when startLineage fails on corrupt bytes', async () => {
    const blobs = new MemoryBlobs();
    await blobs.put('slots/0/1-1.db', new TextEncoder().encode('not-a-sqlite-file'));
    await blobs.put('slots/0/current', new TextEncoder().encode(JSON.stringify({ key: 'slots/0/1-1.db', epoch: 1, head: 1, lineage: 'lin-1' })));
    const dir = fresh();
    const store = sqliteStore({ dir, slots: 1, blobs });

    await expect(store.changes(0, { after: 0 })).rejects.toThrow();
    expect(readdirSync(dir).filter((name) => name.includes('.restoring'))).toEqual([]);
    store.closeHandles();
  });

  test('imageSlot bounds takeImage with BlobsBound signal and leaves no temp files', async () => {
    const dir = fresh();
    const inner = new MemoryBlobs();
    const ac = new AbortController();
    const blobs: Blobs = {
      async get(key) {
        const result = await inner.get(key);
        // Abort right after the pointer check so takeImage itself receives the aborted signal.
        ac.abort(new Error('cancel takeImage'));

        return result;
      },
      put: (key, bytes, options) => inner.put(key, bytes, options),
      delete: (key) => inner.delete(key),
      list: (prefix) => inner.list(prefix),
    };
    const store = sqliteStore({ dir, slots: 1, blobs });
    const log = new SessionLog(store);
    await seedSession(log);

    await expect(store.imageSlot(0, { signal: ac.signal })).rejects.toMatchObject({ code: CoreErrors.CANCELLED.code });
    expect(readdirSync(dir).filter((name) => name.startsWith('.image-'))).toEqual([]);
    store.closeHandles();
  });

  test('same-tick closeSlot and imageSlot settle without deadlocking', async () => {
    const store = sqliteStore({ dir: fresh(), slots: 1, blobs: new MemoryBlobs() });
    const log = new SessionLog(store);
    await seedSession(log);

    const closing = store.closeSlot(0);
    const imaging = store.imageSlot(0);
    const [closed, key] = await Promise.all([closing, imaging]);

    expect(closed?.kind).toBe('imaged');
    expect(closed?.kind === 'imaged' ? closed.key : undefined).toBe('slots/0/1-2.db');
    expect(key).toBe('slots/0/2-2.db');
    expect(store.openHandles).toBe(1);
    store.closeHandles();
  });

  test('queued imageSlot behind an in-flight imageSlot settles without deadlocking when closeSlot runs', async () => {
    let releasePut!: () => void;
    let putEntered!: () => void;
    let heldFirst = false;
    const entered = new Promise<void>((resolve) => { putEntered = resolve; });
    const inner = new MemoryBlobs();
    const blobs: Blobs = {
      get: (key) => inner.get(key),
      delete: (key) => inner.delete(key),
      list: (prefix) => inner.list(prefix),
      async put(key, bytes, options) {
        if (key.endsWith('.db') && !heldFirst) {
          heldFirst = true;
          putEntered();
          await new Promise<void>((resolve) => { releasePut = resolve; });
        }

        return inner.put(key, bytes, options);
      },
    };
    const store = sqliteStore({ dir: fresh(), slots: 1, blobs });
    const log = new SessionLog(store);
    await seedSession(log);

    const first = store.imageSlot(0);
    await entered;

    const second = store.imageSlot(0);
    const closing = store.closeSlot(0);
    releasePut();

    const [firstKey, secondKey, closed] = await Promise.all([first, second, closing]);

    expect(closed?.kind).toBe('imaged');
    expect(secondKey).toBe(firstKey);
    expect(closed?.kind === 'imaged' ? closed.key : undefined).toBe(firstKey);
    expect(store.openHandles).toBe(0);
    store.closeHandles();
  });
});
