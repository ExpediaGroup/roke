import { afterAll, describe, expect, it, spyOn, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { StoredRow } from '../core/index.js';
import { SessionErrors } from './errors.js';
import { newSessionId } from './ids.js';
import { recordStoreConformance } from './record-store.conformance.js';
import { Database as SlotDatabase } from './sqlite.js';
import { sqliteStore } from './sqlite-store.js';

const root = mkdtempSync(join(tmpdir(), 'sqlite-store-'));

afterAll(() => rmSync(root, { recursive: true, force: true }));

recordStoreConformance({ describe, it }, 'sqliteStore in memory', () => sqliteStore({ dir: ':memory:' }), { search: true });
recordStoreConformance({ describe, it }, 'sqliteStore over slot files', () => sqliteStore({ dir: mkdtempSync(join(root, 'store-')), slots: 4 }), { search: true });
recordStoreConformance({ describe, it }, 'sqliteStore in memory keeping every record', () => sqliteStore({ dir: ':memory:', retention: 'all' }), { search: true, retention: 'all' });
recordStoreConformance({ describe, it }, 'sqliteStore over slot files keeping every record', () => sqliteStore({ dir: mkdtempSync(join(root, 'store-')), slots: 4, retention: 'all' }), { search: true, retention: 'all' });

test('small searches skip serializing live ids and still fill the limit beyond stale high-ranked rows', async () => {
  const store = sqliteStore({ dir: ':memory:', slots: 1 });
  const sessionId = newSessionId('u1', 1);
  await store.create({ sessionId, ownerId: 'u1', harnessId: 'agent', createdAt: 1 });
  const { epoch } = await store.claim(sessionId);
  const rows = Array.from({ length: 8 }, (_, index): StoredRow => {
    const seq = index + 1;
    const text = 'needle' + ' filler'.repeat(index);

    return { seq, kind: 'entry', stored: JSON.stringify({ seq }), searchable: [{ id: String(seq), kind: 'opening', text }] };
  });
  await store.append(sessionId, { epoch, expectedHead: 0, rows, pending: 0, at: 1 });

  let serialized = 0;
  const live = ['2', '3', '8'];
  Object.defineProperty(live, 'toJSON', { value() {
    ++serialized;

    return [...live];
  } });
  const ranked = await store.search(sessionId, 'needle', live, 2);
  expect(ranked.map((hit) => hit.id)).toEqual(['2', '3']);
  expect(serialized).toBe(0);

  const recent = [...Array.from({ length: 100 }, (_, i) => `old-${i}`), '1'];
  let olderReads = 0;
  Object.defineProperty(recent, 0, { get() {
    ++olderReads;

    return 'old';
  } });
  expect((await store.search(sessionId, 'needle', recent, 1)).map((hit) => hit.id)).toEqual(['1']);
  expect(olderReads).toBe(0);

  expect((await store.search(sessionId, 'needle', ['6', '8'], 2)).map((hit) => hit.id)).toEqual(['6', '8']);
  expect((await store.search(sessionId, 'needle', live, 20)).map((hit) => hit.id)).toEqual(live);
  expect(await store.search(sessionId, 'needle', live, 0)).toEqual([]);
  expect(await store.search(sessionId, 'needle', live, -1)).toEqual([]);
  expect(serialized).toBe(1);
  store.closeHandles();
});

describe('a read creates no slot file', () => {
  test('a boot scan over a fresh directory creates no slot file', async () => {
    const dir = join(mkdtempSync(join(root, 'scan-')), 'store');
    const store = sqliteStore({ dir });

    expect(await store.pendingSessions()).toEqual([]);
    expect(await store.pendingSessions(7)).toEqual([]);
    expect(readdirSync(dir)).toEqual([]);
    expect(store.openHandles).toBe(0);
  });

  test('a boot scan reads the slots that have files and skips the rest', async () => {
    const dir = mkdtempSync(join(root, 'scan-'));
    const writer = sqliteStore({ dir, slots: 8 });
    const sessionId = newSessionId('u1', 1);
    await writer.create({ sessionId, ownerId: 'u1', harnessId: 'agent', createdAt: 1_000 });
    const { epoch } = await writer.claim(sessionId);
    await writer.append(sessionId, { epoch, expectedHead: 0, rows: [{ seq: 1, kind: 'entry', stored: '{}' }], pending: 1, at: 2_000 });
    writer.closeHandles();
    const files = readdirSync(dir).sort();

    const reader = sqliteStore({ dir, slots: 8 });

    expect(await reader.pendingSessions()).toEqual([sessionId]);
    expect(readdirSync(dir).sort()).toEqual(files);
    reader.closeHandles();
  });

  test('meta, read, branches, list and search over a fresh directory create no slot file', async () => {
    const dir = join(mkdtempSync(join(root, 'reads-')), 'store');
    const store = sqliteStore({ dir, slots: 8 });
    const sessionId = newSessionId('u1', 1);

    expect(await store.meta(sessionId)).toBeUndefined();
    expect(await store.read(sessionId)).toBeUndefined();
    expect(await store.branches(sessionId)).toEqual([]);
    expect(await store.list('u1', { before: Number.MAX_SAFE_INTEGER, limit: 10, delegates: false })).toEqual([]);
    expect(await store.search(sessionId, 'hello', [], 10)).toEqual([]);
    expect(readdirSync(dir)).toEqual([]);
    expect(store.openHandles).toBe(0);
  });

  test('a boot scan over a directory laid out with another slot count still refuses it', async () => {
    const dir = mkdtempSync(join(root, 'scan-'));
    const writer = sqliteStore({ dir, slots: 2 });
    await writer.create({ sessionId: newSessionId('u1', 1), ownerId: 'u1', harnessId: 'agent', createdAt: 1_000 });
    writer.closeHandles();

    const error = await sqliteStore({ dir, slots: 4 }).pendingSessions().then(() => undefined, (thrown: unknown) => thrown);

    expect(SessionErrors.SLOT_COUNT_MISMATCH.is(error)).toBe(true);
  });
});

describe('schema', () => {
  test('a conversation\'s owner is the owner_id column, indexed by owner; no user_id is left', async () => {
    const dir = mkdtempSync(join(root, 'schema-'));
    const store = sqliteStore({ dir, slots: 1 });
    await store.changes(0, { after: 0 });
    store.closeHandles();

    const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
    const columns = db.prepare<{ name: string }, []>('SELECT name FROM pragma_table_info(\'sessions\')').all().map((column) => column.name);
    const indexes = db.prepare<{ name: string }, []>('SELECT name FROM sqlite_master WHERE type = \'index\' AND tbl_name = \'sessions\'').all().map((index) => index.name);
    db.close();

    expect(columns).toContain('owner_id');
    expect(columns).not.toContain('user_id');
    expect(indexes).toEqual(expect.arrayContaining(['sessions_by_owner', 'sessions_listed_by_owner']));
  });
});

describe('text rows by entry id', () => {
  function row(seq: number, id: string, text: string): StoredRow {
    return { seq, kind: 'entry', stored: JSON.stringify({ seq }), searchable: [{ id, kind: 'opening', text }] };
  }

  test('a row that retires an entry removes exactly that entry\'s text rows from the slot file', async () => {
    const dir = mkdtempSync(join(root, 'unindex-'));
    const store = sqliteStore({ dir, slots: 1 });
    const sessionId = newSessionId('u1', 1);
    await store.create({ sessionId, ownerId: 'u1', harnessId: 'agent', createdAt: 1_000 });
    const { epoch } = await store.claim(sessionId);
    await store.append(sessionId, { epoch, expectedHead: 0, rows: [row(1, '1', 'lisbon trams'), row(2, '2', 'porto weather')], pending: 0, at: 2_000 });

    await store.append(sessionId, { epoch, expectedHead: 2, rows: [{ seq: 3, kind: 'compaction', stored: '{}', unindex: ['1'] }], pending: 0, at: 2_100 });
    store.closeHandles();

    const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
    const ids = db.prepare<{ id: string }, []>('SELECT id FROM text_rows ORDER BY id').all().map((text) => text.id);
    db.close();

    expect(ids).toEqual(['2']);
  });
});

describe('root create', () => {
  test('a root create holds the write lock across its existence check and insert so another connection cannot slip a row in between', async () => {
    const dir = mkdtempSync(join(root, 'race-'));
    const store = sqliteStore({ dir, slots: 1 });
    const sessionId = newSessionId('u1', 1);
    await store.meta(sessionId);
    const query = SlotDatabase.prototype.query;
    let rivalError: unknown;
    // Mid-transaction, after the existence check and before INSERT, another connection cannot write.
    const spy = spyOn(SlotDatabase.prototype, 'query').mockImplementation(function (this: SlotDatabase, sql: string) {
      if (sql.startsWith('INSERT INTO sessions')) {
        spy.mockRestore();
        const other = new Database(join(dir, 'slot-0000.db'));

        try {
          other.prepare('INSERT INTO sessions (session_id, owner_id, harness_id, created_at, last_activity) VALUES (?, ?, ?, ?, ?)').run(sessionId, 'u1', 'other', 1, 1);
        }
        catch (error) {
          rivalError = error;
        }
        finally {
          other.close();
        }
      }

      return query.call(this, sql);
    } as typeof query);
    const created = await store.create({ sessionId, harnessId: 'agent', ownerId: 'u1', createdAt: 2 });
    spy.mockRestore();

    expect(rivalError).toMatchObject({ code: 'SQLITE_BUSY' });
    expect(created).toMatchObject({ created: true, meta: { harnessId: 'agent' } });
    expect(await store.create({ sessionId, harnessId: 'other', ownerId: 'u1', createdAt: 3 })).toMatchObject({ created: false, meta: { harnessId: 'agent' } });
    store.closeHandles();
  });
});

describe('microtask WAL group-commit', () => {
  test('concurrent appends on one slot share a single SQLite transaction', async () => {
    const dir = mkdtempSync(join(root, 'batch-tx-'));
    const store = sqliteStore({ dir, slots: 1 });
    const ids = Array.from({ length: 8 }, (_, i) => newSessionId(`u${i}`, 1));

    await Promise.all(ids.map((sessionId, i) => store.create({ sessionId, ownerId: `u${i}`, harnessId: 'agent', createdAt: 1 })));
    const claims = await Promise.all(ids.map((sessionId) => store.claim(sessionId)));

    const txSpy = spyOn(SlotDatabase.prototype, 'inTransaction');

    try {
      const row: StoredRow = { seq: 1, kind: 'entry', stored: JSON.stringify({ seq: 1 }) };
      await Promise.all(ids.map((sessionId, i) => store.append(sessionId, { epoch: claims[i]!.epoch, expectedHead: 0, rows: [row], pending: 0, at: 10 })));
      expect(txSpy).toHaveBeenCalledTimes(1);
    }
    finally {
      txSpy.mockRestore();
      store.closeHandles();
    }
  });

  test('a failing append in a concurrent batch does not roll back sibling sessions in the same slot', async () => {
    const dir = mkdtempSync(join(root, 'batch-iso-'));
    const store = sqliteStore({ dir, slots: 1 });
    const goodA = newSessionId('u1', 1);
    const bad = newSessionId('u2', 1);
    const goodB = newSessionId('u3', 1);

    await Promise.all([
      store.create({ sessionId: goodA, ownerId: 'u1', harnessId: 'agent', createdAt: 1 }),
      store.create({ sessionId: bad, ownerId: 'u2', harnessId: 'agent', createdAt: 1 }),
      store.create({ sessionId: goodB, ownerId: 'u3', harnessId: 'agent', createdAt: 1 }),
    ]);

    const [claimA, claimBad, claimB] = await Promise.all([
      store.claim(goodA),
      store.claim(bad),
      store.claim(goodB),
    ]);

    const row = (seq: number): StoredRow => ({ seq, kind: 'entry', stored: JSON.stringify({ seq }) });
    const results = await Promise.allSettled([
      store.append(goodA, { epoch: claimA.epoch, expectedHead: 0, rows: [row(1)], pending: 0, at: 10 }),
      // Wrong epoch triggers SESSION_FENCED in the middle of the shared batch.
      store.append(bad, { epoch: claimBad.epoch + 99, expectedHead: 0, rows: [row(1)], pending: 0, at: 10 }),
      store.append(goodB, { epoch: claimB.epoch, expectedHead: 0, rows: [row(1)], pending: 0, at: 10 }),
    ]);

    expect(results[0]!.status).toBe('fulfilled');
    expect(results[1]!.status).toBe('rejected');
    expect((results[1] as PromiseRejectedResult).reason).toMatchObject({ code: 'SESSION_FENCED' });
    expect(results[2]!.status).toBe('fulfilled');

    expect((await store.read(goodA))?.rows.length).toBe(1);
    expect((await store.read(bad))?.rows.length).toBe(0);
    expect((await store.read(goodB))?.rows.length).toBe(1);

    store.closeHandles();
  });

  test('an unexpected write failure mid-batch rolls back the shared transaction and replays sibling ops individually', async () => {
    const dir = mkdtempSync(join(root, 'batch-replay-'));
    const store = sqliteStore({ dir, slots: 1 });
    const goodA = newSessionId('u1', 1);
    const failing = newSessionId('u2', 1);
    const goodB = newSessionId('u3', 1);

    await Promise.all([
      store.create({ sessionId: goodA, ownerId: 'u1', harnessId: 'agent', createdAt: 1 }),
      store.create({ sessionId: failing, ownerId: 'u2', harnessId: 'agent', createdAt: 1 }),
      store.create({ sessionId: goodB, ownerId: 'u3', harnessId: 'agent', createdAt: 1 }),
    ]);

    const [claimA, claimFail, claimB] = await Promise.all([
      store.claim(goodA),
      store.claim(failing),
      store.claim(goodB),
    ]);

    // Pre-insert seq 1 for `failing` directly in SQLite so the batch's `UPDATE sessions` succeeds
    // (head is still 0) and `INSERT INTO records` throws a UNIQUE/PK constraint mid-batch, forcing
    // rollback and individual replay.
    const raw = new Database(join(dir, 'slot-0000.db'));
    raw.prepare('INSERT INTO records (session_id, seq, kind, stored) VALUES (?, 1, ?, ?)').run(failing, 'entry', '{}');
    raw.close();

    const row: StoredRow = { seq: 1, kind: 'entry', stored: JSON.stringify({ seq: 1 }) };
    const results = await Promise.allSettled([
      store.append(goodA, { epoch: claimA.epoch, expectedHead: 0, rows: [row], pending: 0, at: 10 }),
      store.append(failing, { epoch: claimFail.epoch, expectedHead: 0, rows: [row], pending: 0, at: 10 }),
      store.append(goodB, { epoch: claimB.epoch, expectedHead: 0, rows: [row], pending: 0, at: 10 }),
    ]);

    expect(results[0]!.status).toBe('fulfilled');
    expect(results[1]!.status).toBe('rejected');
    expect((results[1] as PromiseRejectedResult).reason).toMatchObject({ code: 'SESSION_WRITE_CONFLICT' });
    expect(results[2]!.status).toBe('fulfilled');

    expect((await store.read(goodA))?.rows.length).toBe(1);
    expect((await store.read(goodB))?.rows.length).toBe(1);

    store.closeHandles();
  });

  test('a branch create that fails after inserting its session row rolls back completely while siblings commit once', async () => {
    const dir = mkdtempSync(join(root, 'batch-create-fail-'));
    const store = sqliteStore({ dir, slots: 1 });
    const origin = newSessionId('u0', 1);
    const goodA = newSessionId('u1', 1);
    const badBranch = newSessionId('u2', 1);
    const goodB = newSessionId('u3', 1);

    await store.create({ sessionId: origin, ownerId: 'u0', harnessId: 'agent', createdAt: 1 });
    const raw = new Database(join(dir, 'slot-0000.db'));
    // Force `INSERT INTO changes` for `badBranch` to fail after `INSERT INTO sessions` and `bumpHead` already ran.
    raw.exec(`CREATE TRIGGER fail_bad_branch BEFORE INSERT ON changes WHEN NEW.session_id = '${badBranch}' BEGIN SELECT RAISE(ABORT, 'change write failed'); END;`);
    const headBefore = raw.prepare<{ value: number }, []>("SELECT value FROM meta WHERE key = 'head'").get()!.value;
    raw.close();

    const results = await Promise.allSettled([
      store.create({ sessionId: goodA, ownerId: 'u1', harnessId: 'agent', createdAt: 2 }),
      store.create({ sessionId: badBranch, ownerId: 'u2', harnessId: 'agent', createdAt: 2, branch: 'delegate', origin: { sessionId: origin, seq: 0, actionId: 'a1' } }),
      store.create({ sessionId: goodB, ownerId: 'u3', harnessId: 'agent', createdAt: 2 }),
    ]);

    expect(results[0]!.status).toBe('fulfilled');
    expect(results[1]!.status).toBe('rejected');
    expect(results[2]!.status).toBe('fulfilled');

    expect(await store.meta(goodA)).toBeDefined();
    expect(await store.meta(badBranch)).toBeUndefined();
    expect(await store.meta(goodB)).toBeDefined();

    store.closeHandles();
    const after = new Database(join(dir, 'slot-0000.db'), { readonly: true });
    const headAfter = after.prepare<{ value: number }, []>("SELECT value FROM meta WHERE key = 'head'").get()!.value;
    after.close();

    // Only goodA and goodB bumped the head (+2), never the rolled-back badBranch.
    expect(headAfter).toBe(headBefore + 2);
  });

  test('a mid-batch SQLITE_FULL rollback replays individually without double-applying claims or appends', async () => {
    const dir = mkdtempSync(join(root, 'batch-full-'));
    const store = sqliteStore({ dir, slots: 1 });
    const sA = newSessionId('u1', 1);
    const sB = newSessionId('u2', 1);
    const sC = newSessionId('u3', 1);

    await Promise.all([
      store.create({ sessionId: sA, ownerId: 'u1', harnessId: 'agent', createdAt: 1 }),
      store.create({ sessionId: sB, ownerId: 'u2', harnessId: 'agent', createdAt: 1 }),
      store.create({ sessionId: sC, ownerId: 'u3', harnessId: 'agent', createdAt: 1 }),
    ]);

    // Trigger SQLite ROLLBACK on sB's claim inside the shared batch via a BEFORE UPDATE trigger
    // using RAISE(ROLLBACK, ...), simulating an auto-rollback mid-batch.
    const raw = new Database(join(dir, 'slot-0000.db'));
    raw.exec(`CREATE TRIGGER fail_sB_claim BEFORE UPDATE OF owner_epoch ON sessions WHEN NEW.session_id = '${sB}' BEGIN SELECT RAISE(ROLLBACK, 'disk full'); END;`);
    raw.close();

    const results = await Promise.allSettled([
      store.claim(sA),
      store.claim(sB),
      store.claim(sC),
    ]);

    expect(results[0]!.status).toBe('fulfilled');
    expect(results[1]!.status).toBe('rejected');
    expect(results[2]!.status).toBe('fulfilled');

    // Epochs must have advanced by exactly 1 (never double-applied by rollback + replay).
    expect((results[0] as PromiseFulfilledResult<{ epoch: number; head: number }>).value.epoch).toBe(1);
    expect((results[2] as PromiseFulfilledResult<{ epoch: number; head: number }>).value.epoch).toBe(1);

    store.closeHandles();
    const after = new Database(join(dir, 'slot-0000.db'), { readonly: true });
    const epochs = after.prepare<{ session_id: string; owner_epoch: number }, []>('SELECT session_id, owner_epoch FROM sessions ORDER BY session_id').all();
    after.close();

    const byId = new Map(epochs.map((r) => [r.session_id, r.owner_epoch]));
    expect(byId.get(sA)).toBe(1);
    expect(byId.get(sB)).toBe(0);
    expect(byId.get(sC)).toBe(1);
  });

  test('reads and metadata flush pending batched writes synchronously for linearizability', async () => {
    const dir = mkdtempSync(join(root, 'batch-lin-'));
    const store = sqliteStore({ dir, slots: 1 });
    const sessionId = newSessionId('u1', 1);

    await store.create({ sessionId, ownerId: 'u1', harnessId: 'agent', createdAt: 1 });
    const { epoch } = await store.claim(sessionId);

    // Queue an append without awaiting, then immediately read and check meta.
    const appendPromise = store.append(sessionId, {
      epoch,
      expectedHead: 0,
      rows: [{ seq: 1, kind: 'entry', stored: JSON.stringify({ seq: 1 }), searchable: [{ id: '1', kind: 'opening', text: 'linearizable token' }] }],
      pending: 0,
      at: 20,
    });

    const [read, meta, hits] = await Promise.all([
      store.read(sessionId),
      store.meta(sessionId),
      store.search(sessionId, 'linearizable', ['1'], 5),
    ]);
    await appendPromise;

    expect(read?.rows).toHaveLength(1);
    expect(meta?.head).toBe(1);
    expect(hits).toHaveLength(1);

    store.closeHandles();
  });
});

describe('slot transactions and handle cleanup', () => {
  test('changes runs as a deferred read snapshot and succeeds while another connection holds BEGIN IMMEDIATE', async () => {
    const dir = mkdtempSync(join(root, 'changes-deferred-'));
    const store = sqliteStore({ dir, slots: 1 });
    const sessionId = newSessionId('u1', 1);
    await store.create({ sessionId, ownerId: 'u1', harnessId: 'agent', createdAt: 1 });

    const writer = new SlotDatabase(join(dir, 'slot-0000.db'));

    try {
      writer.exec('BEGIN IMMEDIATE');
      const page = await store.changes(0, { after: 0 });
      writer.exec('COMMIT');

      expect(page.kind).toBe('changes');

      if (page.kind === 'changes') {
        expect(page.cursor.after).toBe(1);
      }
    }
    finally {
      writer.close();
      store.closeHandles();
    }
  });

  test('a failed Slot constructor closes its Database handle', async () => {
    const dir = mkdtempSync(join(root, 'ctor-close-'));
    const initial = sqliteStore({ dir, slots: 2 });
    await initial.changes(0, { after: 0 });
    initial.closeHandles();

    const closeSpy = spyOn(SlotDatabase.prototype, 'close');

    try {
      const wrongSlots = sqliteStore({ dir, slots: 1 });
      const error = await wrongSlots.changes(0, { after: 0 }).then(() => undefined, (thrown: unknown) => thrown);

      expect(SessionErrors.SLOT_COUNT_MISMATCH.is(error)).toBe(true);
      expect(closeSpy).toHaveBeenCalledTimes(1);
    }
    finally {
      closeSpy.mockRestore();
    }
  });

  test('nested savepoint rollback preserves the original error when SQLite auto-rolls back the outer transaction', () => {
    const db = new SlotDatabase(':memory:');

    try {
      db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)');
      db.exec('INSERT INTO t (id) VALUES (1)');

      expect(() => {
        db.inTransaction(() => {
          db.inTransaction(() => {
            // ON CONFLICT ROLLBACK aborts the entire outer transaction and destroys the savepoint.
            db.exec('INSERT OR ROLLBACK INTO t (id) VALUES (1)');
          });
        });
      }).toThrow(/UNIQUE constraint failed/);
    }
    finally {
      db.close();
    }
  });

  test('one-shot getOnce and runOnce execute without retaining prepared statements', () => {
    const db = new SlotDatabase(':memory:');

    try {
      db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)');
      expect(db.runOnce('INSERT INTO t (id, v) VALUES (?, ?)', 1, 'a')).toEqual({ changes: 1 });
      expect(db.getOnce<{ v: string }, [number]>('SELECT v FROM t WHERE id = ?', 1)).toEqual({ v: 'a' });
      expect(db.getOnce<{ v: string }, [number]>('SELECT v FROM t WHERE id = ?', 2)).toBeNull();
      const statements = (db as unknown as { statements: Map<string, unknown> }).statements;
      expect(statements.size).toBe(0);
    }
    finally {
      db.close();
    }
  });
});
