import { afterAll, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { SessionData } from '../core/index.js';
import { currentHead } from './change-feed.fixtures.js';
import { branchSessionId } from './ids.js';
import { drain, messagesIn, saveWith, scriptedModel } from '../loop/test-helpers.fixtures.js';
import { openHarness } from '../harness/index.js';
import { memoryStore } from './memory-store.js';
import { assistantText, userText } from '../runtime/session-fold.fixtures.js';
import { SessionLog } from './session-log.js';
import { seeded } from './session-log.fixtures.js';
import { sqliteStore } from './sqlite-store.js';
import { SLOT_SCHEMA_VERSION } from './sqlite-store.js';
import type { SlotEvent, SqliteStore } from './sqlite-store.js';
import type { OpenedBranch } from './session-log.js';

const root = mkdtempSync(join(tmpdir(), 'branches-'));

afterAll(() => rmSync(root, { recursive: true, force: true }));

/** A log whose clock ticks once per read, so creation order is observable. */
function memoryLog(): SessionLog<SqliteStore> {
  let now = 1_700_000_000_000;

  const clock = () => (now += 1);

  return new SessionLog(sqliteStore({ dir: ':memory:', now: clock }), { now: clock });
}

function fileLog(slots = 4): { log: SessionLog<SqliteStore>; dir: string } {
  const dir = mkdtempSync(join(root, 'log-'));

  return { log: new SessionLog(sqliteStore({ dir, slots })), dir };
}

function openDelegate(log: SessionLog<SqliteStore>, parent: SessionData, seq: number, actionId: string): Promise<OpenedBranch> {
  return log.openBranch({ origin: { sessionId: parent.sessionId, seq, actionId }, harnessId: 'child' });
}

async function delegate(log: SessionLog<SqliteStore>, parent: SessionData, seq: number, actionId: string): Promise<SessionData> {
  return (await openDelegate(log, parent, seq, actionId)).branch;
}

describe('branches', () => {
  test('openBranch creates the row once: a second call with the same origin returns the same session, says it did not create it, and writes nothing', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    const opened = await openDelegate(log, parent, 2, 't1');
    const first = opened.branch;
    const head = await currentHead(log.store);
    await saveWith(log, first, [userText('task'), assistantText('done')]);
    const afterSave = await currentHead(log.store);

    const reopened = await openDelegate(log, parent, 2, 't1');
    const second = reopened.branch;

    expect([opened.created, reopened.created]).toEqual([true, false]);
    expect(second.sessionId).toBe(first.sessionId);
    expect(second.sessionId).toBe(branchSessionId({ sessionId: parent.sessionId, seq: 2, actionId: 't1' }, log.store.slots));
    expect(messagesIn(second.spine)).toEqual([userText('task'), assistantText('done')]);
    expect(afterSave).toBe(head + 1);
    expect(await currentHead(log.store)).toBe(afterSave);
  });

  test('a branch carries branch \'agent\' and its origin on get, and its row is in the origin\'s slot file', async () => {
    const { log, dir } = fileLog();
    const parent = await seeded(log);
    const branch = await delegate(log, parent, 2, 't1');
    const origin = { sessionId: parent.sessionId, seq: 2, actionId: 't1' };
    log.store.closeHandles();
    log.evictAll();

    const back = await log.get(branch.sessionId);
    const slot = log.store.slotOf(parent.sessionId);
    log.store.closeHandles();
    log.evictAll();
    const file = new Database(join(dir, `slot-${String(slot).padStart(4, '0')}.db`), { readonly: true });
    const row = file.prepare('SELECT owner_id, harness_id, branch_kind, origin_session_id, origin_seq, origin_action_id FROM sessions WHERE session_id = ?').get(branch.sessionId);
    file.close();

    expect(back).toMatchObject({ sessionId: branch.sessionId, ownerId: 'u1', harnessId: 'child', branch: 'delegate', origin });
    expect(log.store.slotOf(branch.sessionId)).toBe(slot);
    expect(row).toEqual({ owner_id: 'u1', harness_id: 'child', branch_kind: 'delegate', origin_session_id: parent.sessionId, origin_seq: 2, origin_action_id: 't1' });
  });

  test('openBranch refuses an origin the slot does not hold, writing nothing', async () => {
    const log = memoryLog();
    await seeded(log);
    const head = await currentHead(log.store);

    await expect(log.openBranch({ origin: { sessionId: `0.${'0'.repeat(32)}`, seq: 2, actionId: 't1' }, harnessId: 'child' })).rejects.toMatchObject({ code: 'SESSION_NOT_FOUND' });
    expect(await currentHead(log.store)).toBe(head);
  });

  test('openBranch takes no user: the branch is minted under the parent\'s stored owner, and a second call returns it', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    const origin = { sessionId: parent.sessionId, seq: 2, actionId: 't1' };

    // @ts-expect-error openBranch takes no user
    const first = await log.openBranch({ origin, harnessId: 'child', ownerId: 'u2' });
    const second = await log.openBranch({ origin, harnessId: 'child' });

    expect(first).toMatchObject({ created: true, branch: { ownerId: 'u1' } });
    expect(second).toMatchObject({ created: false, branch: { sessionId: first.branch.sessionId, ownerId: 'u1' } });
  });

  test('openBranch refuses a session at the branch id that is not this call\'s branch, and leaves no cursor behind', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    const origin = { sessionId: parent.sessionId, seq: 2, actionId: 't1' };
    await log.store.create({ sessionId: branchSessionId(origin, log.store.slots), harnessId: 'child', ownerId: 'u1', createdAt: 1 });
    log.evictAll();

    await expect(log.openBranch({ origin, harnessId: 'child' })).rejects.toThrow('is not the delegate branch of');
    expect(log.residentCursors).toBe(0);
  });

  test('openBranch refuses an origin seq that is not a positive safe integer and an empty action id', async () => {
    const log = memoryLog();
    const parent = await seeded(log);

    for (const seq of [0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
      await expect(delegate(log, parent, seq, 't1')).rejects.toThrow(RangeError);
    }

    await expect(delegate(log, parent, 2, '')).rejects.toThrow(RangeError);
    expect(await log.branches(parent.sessionId)).toEqual([]);
  });

  // The production path (a pause, a resume queued behind it, a crash before the claim, a fork on the
  // claim, a compaction in the fork) reduces to this: a parent-addressed admission below the fork's
  // first entry, and its attempt above it.
  test('a fork holding a parent-addressed admission below its first entry and its attempt above opens cold, as the resident cursor holds it', async () => {
    const log = new SessionLog(memoryStore());
    const { session: parent } = await log.create('agent', 'u1');
    await log.admit(parent.sessionId, { requestId: 'r', input: { kind: 'input', input: 'go' } });
    await saveWith(log, parent, [userText('go'), assistantText('ok')]);
    await log.attempt(parent.sessionId, 'r');
    const forkId = await log.fork(parent.sessionId, (await log.store.meta(parent.sessionId))!.head);
    const harness = await openHarness({ store: log.store, model: scriptedModel(['done']) });

    expect((await drain(harness.turn({ input: 'again', sessionId: forkId, ownerId: 'u1' }))).outcome).toBe('success');

    const cold = (await new SessionLog(log.store).inspect(forkId))!;
    expect(cold.entries.map((entry) => entry.id)).toEqual((await harness.log.get(forkId))!.spine.map((entry) => entry.id));
    expect((await log.store.meta(forkId))!.floor).toBe(1);
  });

  test('fork carries branch \'fork\' and origin { sessionId, seq: throughSeq } with no action id', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    const forkId = (await log.fork(parent.sessionId, 2));
    log.evictAll();

    const fork = await log.get(forkId);

    expect(fork?.branch).toBe('fork');
    expect(fork?.origin).toEqual({ sessionId: parent.sessionId, seq: 2 });
    expect((await log.get(parent.sessionId))?.origin).toBeUndefined();
  });

  test('branches lists a session\'s forks and sub-agent branches oldest first, and nothing for a session with none', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    const child = await delegate(log, parent, 2, 't1');
    const forkId = (await log.fork(parent.sessionId, 3));
    const grandchild = await delegate(log, child, 1, 't2');

    const listed = await log.branches(parent.sessionId);

    expect(listed.map(({ sessionId, branch, origin, harnessId }) => ({ sessionId, branch, origin, harnessId }))).toEqual([
      { sessionId: child.sessionId, branch: 'delegate', origin: { sessionId: parent.sessionId, seq: 2, actionId: 't1' }, harnessId: 'child' },
      { sessionId: forkId, branch: 'fork', origin: { sessionId: parent.sessionId, seq: 3 }, harnessId: 'agent' },
    ]);
    expect(listed[0]!.createdAt).toBeLessThan(listed[1]!.createdAt);
    expect((await log.branches(child.sessionId)).map((branch) => branch.sessionId)).toEqual([grandchild.sessionId]);
    expect(await log.branches(grandchild.sessionId)).toEqual([]);
    expect(await log.branches(`0.${'0'.repeat(32)}`)).toEqual([]);
  });

  test('listByOwner hides sub-agent branches by default, lists them with delegates true, and always lists forks with their origin', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    const child = await delegate(log, parent, 2, 't1');
    const forkId = (await log.fork(parent.sessionId, 3));

    const shown = (await log.listByOwner('u1')).sessions;
    const all = (await log.listByOwner('u1', { delegates: true })).sessions;

    expect(shown.map((session) => session.sessionId)).toEqual([forkId, parent.sessionId]);
    expect(shown[0]).toMatchObject({ branch: 'fork', origin: { sessionId: parent.sessionId, seq: 3 } });
    expect(shown[1]).not.toHaveProperty('branch');
    expect(all.map((session) => session.sessionId)).toEqual([forkId, child.sessionId, parent.sessionId]);
    expect(all[1]).toMatchObject({ branch: 'delegate', origin: { sessionId: parent.sessionId, seq: 2, actionId: 't1' } });
  });

  test('delete cascades through sub-agent branches and their sub-agent branches, and leaves forks in place with their link', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    const other = await seeded(log);
    const child = await delegate(log, parent, 2, 't1');
    await saveWith(log, child, [userText('task'), assistantText('done')]);
    const grandchild = await delegate(log, child, 1, 't2');
    const forkId = (await log.fork(parent.sessionId, 3));

    await log.delete(parent.sessionId);

    expect(await log.get(parent.sessionId)).toBeUndefined();
    expect(await log.get(child.sessionId)).toBeUndefined();
    expect(await log.get(grandchild.sessionId)).toBeUndefined();
    expect((await log.inspect(child.sessionId))).toBeUndefined();
    expect((await log.get(forkId))?.origin).toEqual({ sessionId: parent.sessionId, seq: 3 });
    expect((await log.get(other.sessionId))?.spine).toHaveLength(2);
    expect(await log.branches(parent.sessionId)).toEqual([]);
  });

  test('delete of a fork leaves its origin; delete of a sub-agent branch cascades through its own and leaves its origin', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    const forkId = (await log.fork(parent.sessionId, 3));
    const child = await delegate(log, parent, 2, 't1');
    const grandchild = await delegate(log, child, 1, 't2');

    await log.delete(forkId);
    await log.delete(child.sessionId);

    expect((await log.get(parent.sessionId))?.spine).toHaveLength(2);
    expect(await log.get(grandchild.sessionId)).toBeUndefined();
    expect(await log.branches(parent.sessionId)).toEqual([]);
  });

  test('branchOf finds the session\'s branch for an action id past the anchor and ignores one from an earlier exchange with the same action id', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    await delegate(log, parent, 2, 't1');
    const later = await delegate(log, parent, 10, 't1');
    await saveWith(log, later, [userText('task'), assistantText('found it')]);
    await delegate(log, parent, 11, 't2');
    (await log.fork(parent.sessionId, 3));
    const writer = (await log.open(parent.sessionId))!.writer();

    const found = (await writer.branchOf({ anchorSeq: 9, actionId: 't1' }));

    expect(found?.branch).toMatchObject({ sessionId: later.sessionId, branch: 'delegate', origin: { sessionId: parent.sessionId, seq: 10, actionId: 't1' } });
    expect(messagesIn(found!.fold.entries)).toEqual([userText('task'), assistantText('found it')]);
    expect((await writer.branchOf({ anchorSeq: 10, actionId: 't1' }))).toBeUndefined();
    expect((await writer.branchOf({ anchorSeq: 9, actionId: 't3' }))).toBeUndefined();
  });

  test('the branched slot event is reported for a fork and for openBranch, and not for a repeated openBranch', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    const events: SlotEvent[] = [];
    log.store.observe((event) => events.push(event));

    const child = await delegate(log, parent, 2, 't1');
    await delegate(log, parent, 2, 't1');
    const forkId = (await log.fork(parent.sessionId, 3));

    expect(events).toEqual([
      { kind: 'branched', slot: 0, sessionId: child.sessionId, branch: 'delegate', origin: { sessionId: parent.sessionId, seq: 2, actionId: 't1' } },
      { kind: 'branched', slot: 0, sessionId: forkId, branch: 'fork', origin: { sessionId: parent.sessionId, seq: 3 } },
    ]);
  });

  test('a slot file at version 7 is refused after the lineage check and the listing index land, with the delete-and-rebuild error', async () => {
    const { log, dir } = fileLog(1);
    const session = await seeded(log);
    log.store.closeHandles();
    log.evictAll();
    const path = join(dir, 'slot-0000.db');
    const file = new Database(path);
    const columns = file.prepare<{ name: string }, []>('SELECT name FROM pragma_table_info(\'sessions\')').all().map((column) => column.name);
    const index = file.prepare<{ sql: string }, []>('SELECT sql FROM sqlite_master WHERE name = \'sessions_by_origin\'').get();
    const listed = file.prepare<{ sql: string }, []>('SELECT sql FROM sqlite_master WHERE name = \'sessions_listed_by_owner\'').get();
    file.exec('PRAGMA user_version = 7');
    file.close();

    expect(SLOT_SCHEMA_VERSION).toBe(1);
    expect(columns.slice(-4)).toEqual(['branch_kind', 'origin_session_id', 'origin_seq', 'origin_action_id']);
    expect(index?.sql).toBe('CREATE INDEX sessions_by_origin ON sessions (origin_session_id)');
    expect(listed?.sql).toBe('CREATE INDEX sessions_listed_by_owner ON sessions (owner_id, last_activity DESC) WHERE branch_kind IS NOT \'delegate\'');
    await expect(log.get(session.sessionId)).rejects.toMatchObject({ code: 'SLOT_SCHEMA_MISMATCH', details: { path, found: 7, expected: SLOT_SCHEMA_VERSION } });
  });

  test('the slot refuses a conversation row whose lineage columns are set apart', async () => {
    const { log, dir } = fileLog(1);
    await seeded(log);
    log.store.closeHandles();
    log.evictAll();
    const file = new Database(join(dir, 'slot-0000.db'));
    const insert = file.prepare<unknown, [string, string | null, string | null, number | null, string | null]>('INSERT INTO sessions (session_id, owner_id, harness_id, created_at, last_activity, branch_kind, origin_session_id, origin_seq, origin_action_id) VALUES (?, \'u1\', \'agent\', 0, 0, ?, ?, ?, ?)');
    const rows: [string | null, string | null, number | null, string | null][] = [['fork', null, 2, null], ['delegate', 'origin', null, 't1'], [null, 'origin', 2, null], [null, null, null, 't1']];

    try {
      for (const [index, row] of rows.entries()) {
        expect(() => insert.run(`bad-${index}`, ...row)).toThrow(expect.objectContaining({ code: 'SQLITE_CONSTRAINT_CHECK' }));
      }

      insert.run('good', 'delegate', 'origin', 2, 't1');
    }
    finally {
      file.close();
    }
  });
});
