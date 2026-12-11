import { afterAll, describe, expect, spyOn, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import type { SessionData, Summary } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { createExecutable } from '../runtime/index.js';
import { openHarness } from '../harness/index.js';
import { bodiesOf, drain, saveWith, scriptedModel } from '../loop/test-helpers.fixtures.js';
import { assistantText, userText } from '../runtime/session-fold.fixtures.js';
import { MemoryBlobs } from './blobs.js';
import { PAGE_RECORDS } from './change-feed.js';
import type { Change, ChangesCursor, ChangesOptions, ChangesPage } from './change-feed.js';
import { currentLineage } from './change-feed.fixtures.js';
import { SessionLog } from './session-log.js';
import { seeded } from './session-log.fixtures.js';
import type { AppendedRecords, SessionWriter } from './session-log.js';
import { Database as SlotDatabase } from './sqlite.js';
import { SLOT_SCHEMA_VERSION, sqliteStore } from './sqlite-store.js';
import type { SlotEvent, SqliteStore } from './sqlite-store.js';

const root = mkdtempSync(join(tmpdir(), 'change-feed-'));
const AT = 1_700_000_000_000;

afterAll(() => rmSync(root, { recursive: true, force: true }));

function toolCall(toolUseId: string): Message {
  return { role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId, input: { topic: 'x' } }] };
}

function toolResult(toolUseId: string): Message {
  return { role: 'user', content: [{ type: 'tool_result', toolUseId, status: 'success', content: [{ type: 'text', text: 'r' }] }] };
}

function memoryLog(): SessionLog<SqliteStore> {
  return new SessionLog(sqliteStore({ dir: ':memory:', now: () => AT }), { now: () => AT });
}

function fileLog(blobs?: MemoryBlobs): { log: SessionLog<SqliteStore>; dir: string } {
  const dir = mkdtempSync(join(root, 'log-'));

  return { log: new SessionLog(sqliteStore({ dir, slots: 1, now: () => AT, blobs }), { now: () => AT }), dir };
}

/** The create moves the head to 1 with no change; seqs 1-3 are at position 2, 4-8 at 3. */
async function twoSaves(log: SessionLog<SqliteStore>, ownerId = 'u1'): Promise<SessionData> {
  const session = await seeded(log, ownerId);
  await saveWith(log, session, [userText('look it up'), toolCall('t1'), toolResult('t1'), assistantText('done')]);

  return session;
}

/** One save of exactly `count` records: `count - 1` messages and the save's state record. */
async function saveRecords(log: SessionLog<SqliteStore>, session: SessionData, count: number): Promise<AppendedRecords> {
  const appended = await saveWith(log, session, Array.from({ length: count - 1 }, (_, i) => userText(`message ${i}`)));

  if (appended.to - appended.from + 1 !== count) {
    throw new Error(`expected a save of ${count} records, got ${appended.to - appended.from + 1}`);
  }

  return appended;
}

/** Seqs 1-3 at position 2 and a save past the page's record budget at 3; `head` is the session's last seq. */
async function forkBeyondBudget(log: SessionLog<SqliteStore>): Promise<{ session: SessionData; head: number }> {
  const session = await seeded(log);
  const { to } = await saveRecords(log, session, PAGE_RECORDS + 5);

  return { session, head: to };
}

/** A compaction that drops everything the session held: its floor moves past every earlier change. */
function appendAll(writer: SessionWriter, messages: readonly Message[]): void {
  for (const message of messages) {
    for (const body of bodiesOf(message)) {
      writer.append(body);
    }
  }
}

async function compact(log: SessionLog<SqliteStore>, session: SessionData): Promise<void> {
  await replaceAll(log, session, [{ body: 'summary of everything' }], []);
}

/**
 * Closes the spine with `wrapUp` and a fresh final decision, which a compaction must keep, then
 * drops every entry before the decision in one compaction that inserts `summaries`, then the save.
 * The floor lands on the decision: inside the save's own change when `wrapUp` is not empty.
 */
async function replaceAll(log: SessionLog<SqliteStore>, session: SessionData, summaries: readonly Summary[], wrapUp: readonly Message[]): Promise<void> {
  const open = (await log.open(session.sessionId))!;

  try {
    const writer = open.writer();
    appendAll(writer, wrapUp);
    const closing = writer.append(bodiesOf(assistantText('done'))[0]!);
    const insert = summaries.length > 0 ? [{ before: closing.id, summaries }] : undefined;
    writer.compaction({ drop: writer.entries.filter((entry) => entry.id !== closing.id).map((entry) => entry.id), insert }, 'test rewrite');
    await open.save(session);
  }
  finally {
    await open.release();
  }
}

/** The create at 1, seqs 1-3 at position 2, 4-8 at position 3, then the compaction's save at position 4 with floor 9: the gap stands at 3. */
async function compacted(log: SessionLog<SqliteStore>): Promise<SessionData> {
  const session = await twoSaves(log);
  await compact(log, session);

  return session;
}

/** Every page from `after` at `limit`, in order. */
async function allPages(log: SessionLog<SqliteStore>, after: number, limit: number): Promise<ChangesPage[]> {
  const lineage = await currentLineage(log.store);
  let page = await log.store.changes(0, { lineage, after, limit });
  const pages = [page];

  while (page.kind === 'changes' && page.more) {
    page = await log.store.changes(0, { ...page.cursor, limit });
    pages.push(page);
  }

  return pages;
}

function changesOf(page: ChangesPage): readonly Change[] {
  if (page.kind !== 'changes') {
    throw new Error(`expected a changes page, got ${page.kind}`);
  }

  return page.changes;
}

function cursorOf(page: ChangesPage): ChangesCursor {
  if (page.kind !== 'changes') {
    throw new Error(`expected a changes page, got ${page.kind}`);
  }

  return page.cursor;
}

/** Each change as position, session, kind, and for records the seqs it carries. */
function summary(changes: readonly Change[]): unknown[] {
  return changes.map((change) => {
    const base = { position: change.position, sessionId: change.sessionId, kind: change.kind };

    if (change.kind === 'records') {
      return { ...base, from: change.from, to: change.to, seqs: change.records.map((record) => record.seq) };
    }

    if (change.kind === 'gap') {
      return { ...base, retainedFromSeq: change.retainedFromSeq };
    }

    if (change.kind === 'branched') {
      return { ...base, branch: change.branch, origin: change.origin };
    }

    return change.kind === 'title' ? { ...base, title: change.title } : base;
  });
}

function headOf(dir: string): number {
  const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
  const { value } = db.prepare<{ value: number }, []>("SELECT value FROM meta WHERE key = 'head'").get()!;
  db.close();

  return value;
}

function purgedThrough(dir: string): number {
  const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
  const { value } = db.prepare<{ value: number }, []>("SELECT value FROM meta WHERE key = 'tombstones_purged_through'").get()!;
  db.close();

  return value;
}

const WINDOW = 1000;

/** A one-slot file log whose store clock the test moves, with a tombstone window of `WINDOW`. */
function clockedLog(options: { tombstoneRetentionMs?: number; blobs?: MemoryBlobs } = { tombstoneRetentionMs: WINDOW }): { log: SessionLog<SqliteStore>; dir: string; clock: { now: number } } {
  const dir = mkdtempSync(join(root, 'log-'));
  const clock = { now: AT };

  return { log: new SessionLog(sqliteStore({ dir, slots: 1, now: () => clock.now, ...options })), dir, clock };
}

/** Positions 2 and 4 are the two sessions' first saves, each after its create; the erased session's tombstone is position 5. */
async function erasedAtFive(log: SessionLog<SqliteStore>): Promise<{ erased: SessionData; kept: SessionData }> {
  const erased = await seeded(log, 'ana');
  const kept = await seeded(log, 'bo');
  await log.delete(erased.sessionId);

  return { erased, kept };
}

async function writeSomewhere(log: SessionLog<SqliteStore>, session: SessionData): Promise<void> {
  await saveWith(log, session, [userText('later')]);
}

describe('change feed', () => {
  test('a save is one records change at the position the save reported, and its records are the committed records in kind order', async () => {
    const log = memoryLog();
    const { session } = await log.create('agent', 'u1');
    const appended = await saveWith(log, session, [userText('hi'), assistantText('hello')]);

    const page = await log.store.changes(0, { after: 0 });
    const [change] = changesOf(page);

    expect(page).toMatchObject({ kind: 'changes', slot: 0, cursor: { after: appended.committed.position }, more: false });
    expect(changesOf(page)).toHaveLength(1);
    expect(change).toMatchObject({ kind: 'records', position: appended.committed.position, sessionId: session.sessionId, at: AT, from: appended.from, to: appended.to });
    expect(change!.kind === 'records' && change!.records.map((record): string => record.kind)).toEqual([...appended.kinds]);
    expect(change!.kind === 'records' && change!.records[0]).toEqual({ v: 1, seq: 1, epoch: 1, at: AT, kind: 'entry', entry: 'opening', input: 'hi' });
  });

  test('a tool turn under the harness is several changes for one session in position order, the last carrying state', async () => {
    const log = memoryLog();
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const probe = createExecutable({ name: 'probe', kind: 'action', description: 'A tool.', schema: z.object({}), execute: async () => 'probed' });
    const harness = await openHarness({
      store: log.store,
      model: scriptedModel([[{ name: 'probe', toolUseId: 'tu-1', input: {} }], 'done'], []),
      executables: [probe],
    });

    await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
    const changes = changesOf(await log.store.changes(0, { after: 0 }));

    expect(changes.map((change) => change.kind === 'records' && change.records.map((record) => record.kind))).toEqual([
      ['entry', 'entry', 'action-intent'],
      ['entry'],
      ['entry', 'state'],
    ]);
    expect(changes.map((change) => change.position)).toEqual([2, 3, 4]);
    expect(new Set(changes.map((change) => change.sessionId))).toEqual(new Set([sessionId]));
  });

  test('two sessions in one slot interleave by position, strictly increasing', async () => {
    const log = memoryLog();
    const a = await seeded(log, 'ana');
    const b = await seeded(log, 'bo');
    await saveWith(log, a, [userText('again')]);

    expect(summary(changesOf(await log.store.changes(0, { after: 0 })))).toMatchObject([
      { position: 2, sessionId: a.sessionId },
      { position: 4, sessionId: b.sessionId },
      { position: 5, sessionId: a.sessionId },
    ]);
  });

  test('limit counts positions: a full page says more, the next page continues from position with no duplicate and no skipped row', async () => {
    const log = memoryLog();
    const session = await seeded(log);

    for (const text of ['two', 'three']) {
      await saveWith(log, session, [userText(text)]);
    }

    const first = await log.store.changes(0, { after: 0, limit: 2 });
    const second = await log.store.changes(0, { ...cursorOf(first), limit: 2 });

    expect(first).toMatchObject({ kind: 'changes', cursor: { after: 3 }, more: true });
    expect(second).toMatchObject({ kind: 'changes', cursor: { after: 4 }, more: false });
    expect([...changesOf(first), ...changesOf(second)]).toEqual([...changesOf(await log.store.changes(0, { after: 0 }))]);
    expect([...changesOf(first), ...changesOf(second)].map((change) => change.position)).toEqual([2, 3, 4]);
  });

  test('a page never splits a position: a save that cuts its own change has its gap and records rows arrive together', async () => {
    const log = memoryLog();
    const session = await seeded(log);
    await replaceAll(log, session, [], [userText('wrap up')]);

    const page = await log.store.changes(0, { after: 0, limit: 1 });

    expect(page).toMatchObject({ kind: 'changes', cursor: { after: 3 }, more: false });
    expect(summary(changesOf(page))).toEqual([
      { position: 3, sessionId: session.sessionId, kind: 'gap', retainedFromSeq: 5 },
      { position: 3, sessionId: session.sessionId, kind: 'records', from: 4, to: 7, seqs: [5, 6, 7] },
    ]);
  });

  test('a page carries at most PAGE_RECORDS records: a fork larger than the budget is split at a seq boundary, each slice\'s [from, to] is the records it carries, and the page\'s cursor, passed back whole, resumes with no duplicate and no skipped record', async () => {
    const log = memoryLog();
    const { session, head } = await forkBeyondBudget(log);
    const forkId = await log.fork(session.sessionId, head);
    // Seqs 1-3 at position 6, below the split's seq: the resume skips seqs only inside the change it resumes.
    const other = await seeded(log, 'bo');
    const lineage = await currentLineage(log.store);

    const first = await log.store.changes(0, { lineage, after: 3 });
    const second = await log.store.changes(0, cursorOf(first));

    expect(first).toMatchObject({ kind: 'changes', cursor: { after: 4, lineage, seq: PAGE_RECORDS }, more: true });
    expect(summary(changesOf(first))).toMatchObject([
      { position: 4, sessionId: forkId, kind: 'branched', branch: 'fork', origin: { sessionId: session.sessionId, seq: head } },
      { position: 4, sessionId: forkId, kind: 'records', from: 1, to: PAGE_RECORDS },
    ]);
    expect(second).toMatchObject({ kind: 'changes', more: false });
    expect(cursorOf(second)).toEqual({ after: 6, lineage });
    expect(summary(changesOf(second))).toMatchObject([
      { position: 4, sessionId: forkId, kind: 'records', from: PAGE_RECORDS + 1, to: head },
      { position: 6, sessionId: other.sessionId, kind: 'records', from: 1, to: 3, seqs: [1, 2, 3] },
    ]);
    const carried = [first, second].map((page) => changesOf(page).flatMap((change) => (change.kind === 'records' && change.sessionId === forkId ? change.records.map((record) => record.seq) : [])));

    expect(carried.map((seqs) => seqs.length)).toEqual([PAGE_RECORDS, head - PAGE_RECORDS]);
    expect(carried.flat()).toEqual(Array.from({ length: head }, (_, i) => i + 1));
  });

  test('a sub-cursor resume at a position whose records change was pruned meanwhile reads the gap now at that position and continues above it', async () => {
    const log = memoryLog();
    const { session, head } = await forkBeyondBudget(log);
    const forkId = await log.fork(session.sessionId, head);
    const lineage = await currentLineage(log.store);
    const first = await log.store.changes(0, { lineage, after: 3 });
    await compact(log, (await log.get(forkId))!);

    const resumed = await log.store.changes(0, cursorOf(first));
    const floor = (await log.store.meta(forkId))!.floor;

    expect(cursorOf(first)).toEqual({ after: 4, lineage, seq: PAGE_RECORDS });
    expect(summary(changesOf(resumed))).toEqual([
      { position: 4, sessionId: forkId, kind: 'gap', retainedFromSeq: floor },
      { position: 5, sessionId: forkId, kind: 'records', from: floor, to: floor + 2, seqs: [floor, floor + 1, floor + 2] },
    ]);
    expect(resumed).toMatchObject({ cursor: { after: 5 }, more: false });
  });

  test('a records change that fits the remaining budget exactly is not split, and a page that ends on a whole position returns no seq', async () => {
    const log = memoryLog();
    const session = await seeded(log);
    // Seqs 1-3 at position 2, so this save fills the budget to the record.
    const filling = await saveRecords(log, session, PAGE_RECORDS - 3);
    const after = await saveWith(log, session, [userText('one more')]);

    const first = await log.store.changes(0, { after: 0 });
    const second = await log.store.changes(0, cursorOf(first));

    expect(first).toMatchObject({ kind: 'changes', more: true });
    expect(cursorOf(first)).toEqual({ after: filling.committed.position, lineage: await currentLineage(log.store) });
    expect(changesOf(first).flatMap((change) => (change.kind === 'records' ? change.records : []))).toHaveLength(PAGE_RECORDS);
    expect(changesOf(first).map((change) => change.kind === 'records' && [change.from, change.to])).toEqual([[1, 3], [4, PAGE_RECORDS]]);
    expect(summary(changesOf(second))).toEqual([{ position: after.committed.position, sessionId: session.sessionId, kind: 'records', from: after.from, to: after.to, seqs: [after.from, after.to] }]);
  });

  test('the last page\'s cursor is the head, so a consumer steps over deleted positions', async () => {
    const { log, dir } = fileLog();
    const session = await seeded(log);
    await log.updateTitle(session.sessionId, 'first');
    await log.updateTitle(session.sessionId, 'second');

    const first = await log.store.changes(0, { after: 0, limit: 1 });
    const last = await log.store.changes(0, { ...cursorOf(first), limit: 1 });

    expect(first).toMatchObject({ cursor: { after: 2 }, more: true });
    expect(last).toMatchObject({ cursor: { after: 4 }, more: false });
    expect(changesOf(last).map((change) => change.position)).toEqual([4]);
    log.store.closeHandles();
    log.evictAll();
    expect(cursorOf(last).after).toBe(headOf(dir));
  });

  test('two reads of the same range are deep-equal', async () => {
    const log = memoryLog();
    await compacted(log);
    await seeded(log, 'bo');

    expect(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 1 })).toEqual(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 1 }));
  });

  test('a cursor past the head is a reset carrying the head', async () => {
    const log = memoryLog();
    await seeded(log);

    expect(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 7 })).toEqual({ kind: 'reset', slot: 0, after: 7, position: 2 });
  });

  test('after a prune, a cursor below through gets a gap with the floor and none of the pruned records changes; a cursor at through gets no gap', async () => {
    const log = memoryLog();
    const session = await compacted(log);
    const gap = { position: 3, sessionId: session.sessionId, kind: 'gap', retainedFromSeq: 9 };
    const records = { position: 4, sessionId: session.sessionId, kind: 'records', from: 9, to: 11, seqs: [9, 10, 11] };

    expect(summary(changesOf(await log.store.changes(0, { after: 0 })))).toEqual([gap, records]);
    expect(summary(changesOf(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 2 })))).toEqual([gap, records]);
    expect(summary(changesOf(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 3 })))).toEqual([records]);
  });

  test('a gap stands at the last position it cut, so a consumer paging past it one position at a time is told once', async () => {
    const log = memoryLog();
    const pruned = await twoSaves(log, 'ana');
    const other = await twoSaves(log, 'bo');
    await compact(log, pruned);

    const pages = await allPages(log, 0, 1);
    const delivered = pages.flatMap(changesOf);

    expect(pages.map((page) => cursorOf(page).after)).toEqual([3, 5, 6, 7]);
    expect(summary(delivered)).toEqual([
      { position: 3, sessionId: pruned.sessionId, kind: 'gap', retainedFromSeq: 9 },
      { position: 5, sessionId: other.sessionId, kind: 'records', from: 1, to: 3, seqs: [1, 2, 3] },
      { position: 6, sessionId: other.sessionId, kind: 'records', from: 4, to: 8, seqs: [4, 5, 6, 7, 8] },
      { position: 7, sessionId: pruned.sessionId, kind: 'records', from: 9, to: 11, seqs: [9, 10, 11] },
    ]);
    expect(summary(changesOf(await log.store.changes(0, { after: 0 })))).toEqual(summary(delivered));
  });

  test('a second prune moves the gap to the new last position cut, and a cursor between the two is told again', async () => {
    const log = memoryLog();
    const session = await compacted(log);
    await saveWith(log, session, [userText('more'), assistantText('ok')]);
    await compact(log, session);

    expect(summary(changesOf(await log.store.changes(0, { after: 0 })))).toEqual([
      { position: 5, sessionId: session.sessionId, kind: 'gap', retainedFromSeq: 15 },
      { position: 6, sessionId: session.sessionId, kind: 'records', from: 15, to: 17, seqs: [15, 16, 17] },
    ]);
    expect(changesOf(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 3 })).map((change) => change.kind)).toEqual(['gap', 'records']);
    expect(changesOf(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 5 })).map((change) => change.kind)).toEqual(['records']);
  });

  test('a partially pruned change returns only the records the log retains', async () => {
    const log = memoryLog();
    const session = await seeded(log);
    await replaceAll(log, session, [], [userText('wrap up')]);

    expect(summary(changesOf(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 2 })))).toEqual([
      { position: 3, sessionId: session.sessionId, kind: 'gap', retainedFromSeq: 5 },
      { position: 3, sessionId: session.sessionId, kind: 'records', from: 4, to: 7, seqs: [5, 6, 7] },
    ]);
  });

  test('delete leaves one deleted change and removes the session\'s earlier changes', async () => {
    const log = memoryLog();
    const erased = await seeded(log, 'ana');
    const kept = await seeded(log, 'bo');
    await log.updateTitle(erased.sessionId, 'gone soon');
    await log.delete(erased.sessionId);

    expect(summary(changesOf(await log.store.changes(0, { after: 0 })))).toEqual([
      { position: 4, sessionId: kept.sessionId, kind: 'records', from: 1, to: 3, seqs: [1, 2, 3] },
      { position: 6, sessionId: erased.sessionId, kind: 'deleted' },
    ]);
  });

  test('a repeated delete keeps the first tombstone, and deleting an id the slot never held writes none', async () => {
    const log = memoryLog();
    const erased = await seeded(log);
    await log.delete(erased.sessionId);
    await log.delete(erased.sessionId);
    await log.delete(`${log.store.slotOf(erased.sessionId)}.0000.never`);

    expect(summary(changesOf(await log.store.changes(0, { after: 0 })))).toEqual([{ position: 3, sessionId: erased.sessionId, kind: 'deleted' }]);
  });

  test('updateTitle is a title change carrying the current title; a second title replaces the first', async () => {
    const log = memoryLog();
    const session = await seeded(log);
    await log.updateTitle(session.sessionId, 'Lisbon');

    expect(summary(changesOf(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 2 })))).toEqual([{ position: 3, sessionId: session.sessionId, kind: 'title', title: 'Lisbon' }]);

    await log.updateTitle(session.sessionId, 'Porto');

    expect(summary(changesOf(await log.store.changes(0, { after: 0 })))).toEqual([
      { position: 2, sessionId: session.sessionId, kind: 'records', from: 1, to: 3, seqs: [1, 2, 3] },
      { position: 4, sessionId: session.sessionId, kind: 'title', title: 'Porto' },
    ]);
  });

  test('updateTitle on an id the slot never held, or on a deleted session, writes no title change and leaves the feed readable', async () => {
    const log = memoryLog();
    const erased = await seeded(log);
    await log.delete(erased.sessionId);
    await log.updateTitle(erased.sessionId, 'too late');
    await log.updateTitle(`${log.store.slotOf(erased.sessionId)}.0000.never`, 'never there');

    expect(summary(changesOf(await log.store.changes(0, { after: 0 })))).toEqual([{ position: 3, sessionId: erased.sessionId, kind: 'deleted' }]);
  });

  test('a fork is a branched change and then its records change at one position, in that order, the records from the source floor through the fork point', async () => {
    const log = memoryLog();
    const session = await seeded(log);
    await saveWith(log, session, [userText('more')]);

    const forkId = (await log.fork(session.sessionId, 3));

    expect(summary(changesOf(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 3 })))).toEqual([
      { position: 4, sessionId: forkId, kind: 'branched', branch: 'fork', origin: { sessionId: session.sessionId, seq: 3 } },
      { position: 4, sessionId: forkId, kind: 'records', from: 1, to: 3, seqs: [1, 2, 3] },
    ]);
  });

  test('openBranch is one branched change at the branch\'s position carrying its origin, and opening it again writes none', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    const origin = { sessionId: parent.sessionId, seq: 2, actionId: 't1' };
    const { branch } = await log.openBranch({ origin, harnessId: 'child' });
    await log.openBranch({ origin, harnessId: 'child' });

    const page = await log.store.changes(0, { lineage: await currentLineage(log.store), after: 2 });

    expect(summary(changesOf(page))).toEqual([{ position: 3, sessionId: branch.sessionId, kind: 'branched', branch: 'delegate', origin }]);
    expect(cursorOf(page).after).toBe(3);
  });

  test('a root create moves the head and writes no change, so a reader sees only the position; a branch create after it is one branched change', async () => {
    const log = memoryLog();
    const { session: parent } = await log.create('agent', 'u1');

    expect(await log.store.changes(0, { after: 0 })).toEqual({ kind: 'changes', slot: 0, changes: [], cursor: { after: 1, lineage: await currentLineage(log.store) }, more: false });

    const origin = { sessionId: parent.sessionId, seq: 1, actionId: 't1' };
    const { branch } = await log.openBranch({ origin, harnessId: 'child' });
    const page = await log.store.changes(0, { after: 0 });

    expect(summary(changesOf(page))).toEqual([{ position: 2, sessionId: branch.sessionId, kind: 'branched', branch: 'delegate', origin }]);
    expect(cursorOf(page).after).toBe(2);
  });

  test('a cascading delete is one deleted change per session at one position, and the forks\' changes stay', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    const { branch: child } = await log.openBranch({ origin: { sessionId: parent.sessionId, seq: 2, actionId: 't1' }, harnessId: 'child' });
    const { branch: grandchild } = await log.openBranch({ origin: { sessionId: child.sessionId, seq: 1, actionId: 't2' }, harnessId: 'child' });
    const forkId = (await log.fork(parent.sessionId, 3));
    await log.delete(parent.sessionId);

    expect(summary(changesOf(await log.store.changes(0, { after: 0 })))).toEqual([
      { position: 5, sessionId: forkId, kind: 'branched', branch: 'fork', origin: { sessionId: parent.sessionId, seq: 3 } },
      { position: 5, sessionId: forkId, kind: 'records', from: 1, to: 3, seqs: [1, 2, 3] },
      { position: 6, sessionId: parent.sessionId, kind: 'deleted' },
      { position: 6, sessionId: child.sessionId, kind: 'deleted' },
      { position: 6, sessionId: grandchild.sessionId, kind: 'deleted' },
    ]);
  });

  test('a branched change survives a prune of the branch\'s records', async () => {
    const log = memoryLog();
    const parent = await seeded(log);
    const origin = { sessionId: parent.sessionId, seq: 2, actionId: 't1' };
    const { branch } = await log.openBranch({ origin, harnessId: 'child' });
    await saveWith(log, branch, [userText('hi'), assistantText('hello')]);
    await replaceAll(log, branch, [], [userText('wrap up')]);

    expect(summary(changesOf(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 2 })))).toEqual([
      { position: 3, sessionId: branch.sessionId, kind: 'branched', branch: 'delegate', origin },
      { position: 5, sessionId: branch.sessionId, kind: 'gap', retainedFromSeq: 5 },
      { position: 5, sessionId: branch.sessionId, kind: 'records', from: 4, to: 7, seqs: [5, 6, 7] },
    ]);
  });

  test('claimResume\'s state flush is a records change', async () => {
    const log = memoryLog();
    const session = await seeded(log);
    session.pauseMetadata = { reason: 'immediate', timestamp: 1, calls: [{ actionId: 't1', actionName: 'lookup', actionInput: { topic: 'x' } }], terminationMessage: 'approve?' };
    await saveWith(log, session, [userText('look it up'), toolCall('t1')]);

    expect(await log.claimResume(session.sessionId)).toBe(true);
    const changes = changesOf(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 3 }));

    expect(changes.map((change) => change.kind === 'records' && change.records.map((record) => record.kind))).toEqual([['state']]);
    expect(changes[0]!.position).toBe(4);
  });

  test('AppendedRecords.committed.position equals meta.head, and the image key names the same head', async () => {
    const blobs = new MemoryBlobs();
    const { log, dir } = fileLog(blobs);
    const session = await seeded(log);
    const { committed } = await saveWith(log, session, [userText('more')]);

    expect(committed).toEqual({ slot: 0, position: 3, lineage: await currentLineage(log.store) });
    expect(await log.store.imageSlot(0)).toBe(`slots/0/1-${committed.position}.db`);
    log.store.closeHandles();
    log.evictAll();
    expect(headOf(dir)).toBe(committed.position);
  });

  test('an in-memory log has one slot and a working feed', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    await seeded(log);

    expect(log.store.slots).toBe(1);
    expect(changesOf(await log.store.changes(0, { after: 0 }))).toHaveLength(1);
  });

  test('slot, after, lineage, limit and seq are validated at the boundary with a RangeError naming the field', async () => {
    const log = new SessionLog(sqliteStore({ dir: mkdtempSync(join(root, 'log-')), slots: 4 }));
    // Typed loosely on purpose: these are the untyped callers the runtime check exists for.
    const refusals: [number, { after: number; limit?: number; lineage?: number; seq?: number }, string][] = [
      [-1, { after: 0 }, 'slot'],
      [4, { after: 0 }, 'slot'],
      [0.5, { after: 0 }, 'slot'],
      [0, { after: -1 }, 'after'],
      [0, { after: 1.5 }, 'after'],
      [0, { after: Number.NaN }, 'after'],
      [0, { after: 0, limit: 0 }, 'limit'],
      [0, { after: 0, limit: 1001 }, 'limit'],
      [0, { after: 3 }, 'lineage'],
      [0, { after: 3, lineage: 1.5 }, 'lineage'],
      [0, { after: 3, lineage: Number.NaN }, 'lineage'],
      [0, { after: 0, seq: 1 }, 'seq'],
      [0, { after: 3, lineage: 1, seq: -1 }, 'seq'],
      [0, { after: 3, lineage: 1, seq: 1.5 }, 'seq'],
    ];

    for (const [slot, options, field] of refusals) {
      const refused = await log.store.changes(slot, options as unknown as ChangesOptions).then(() => undefined, (error: unknown) => error);

      expect(refused).toBeInstanceOf(RangeError);
      expect((refused as RangeError).message.startsWith(`${field} `)).toBe(true);
    }

    expect(log.store.openHandles).toBe(0);
  });

  test('a slot restored from an older image, with the consumer\'s cursor past the image\'s head, is a reset carrying the image\'s head', async () => {
    const blobs = new MemoryBlobs();
    const { log, dir } = fileLog(blobs);
    const session = await seeded(log);
    await log.store.imageSlot(0);
    const { committed } = await saveWith(log, session, [userText('after the image')]);
    log.store.closeHandles();
    log.evictAll();
    rmSync(dir, { recursive: true, force: true });

    const restored = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));

    expect(await restored.store.changes(0, { lineage: committed.lineage, after: committed.position })).toEqual({ kind: 'reset', slot: 0, after: 3, position: 2 });
  });

  test('a tombstone older than the window is purged by the slot\'s next write, and one exactly at the edge stays', async () => {
    const { log, dir, clock } = clockedLog();
    const { erased, kept } = await erasedAtFive(log);

    clock.now = AT + WINDOW;
    await writeSomewhere(log, kept);

    expect(purgedThrough(dir)).toBe(0);
    expect(changesOf(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 4 })).filter((change) => change.kind === 'deleted').map((change) => change.sessionId)).toEqual([erased.sessionId]);

    clock.now = AT + WINDOW + 1;
    await writeSomewhere(log, kept);

    expect(purgedThrough(dir)).toBe(5);
    expect(changesOf(await log.store.changes(0, { after: 0 })).some((change) => change.kind === 'deleted')).toBe(false);
  });

  test('after a purge at position P, a cursor below P is a reset, a cursor at P or at 0 reads on, and 0 never resets', async () => {
    const { log, clock } = clockedLog();
    const { kept } = await erasedAtFive(log);
    clock.now = AT + WINDOW + 1;
    await writeSomewhere(log, kept);

    expect(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 2 })).toEqual({ kind: 'reset', slot: 0, after: 2, position: 6 });
    expect(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 4 })).toEqual({ kind: 'reset', slot: 0, after: 4, position: 6 });
    expect(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 5 })).toMatchObject({ kind: 'changes', cursor: { after: 6 } });
    const fromZero = await log.store.changes(0, { after: 0 });

    expect(fromZero).toMatchObject({ kind: 'changes', cursor: { after: 6 } });
    expect(changesOf(fromZero).some((change) => change.kind === 'deleted')).toBe(false);
  });

  test('a cursor below a tombstone still inside the window reads the deleted change', async () => {
    const { log, clock } = clockedLog();
    const { erased, kept } = await erasedAtFive(log);
    clock.now = AT + WINDOW;
    await writeSomewhere(log, kept);

    const page = await log.store.changes(0, { lineage: await currentLineage(log.store), after: 2 });

    expect(summary(changesOf(page).filter((change) => change.kind === 'deleted'))).toEqual([{ position: 5, sessionId: erased.sessionId, kind: 'deleted' }]);
  });

  test('a tombstone is purged at the next write even when the window is zero, never in the transaction that wrote it', async () => {
    const { log, dir, clock } = clockedLog({ tombstoneRetentionMs: 0 });
    const { kept } = await erasedAtFive(log);

    expect(purgedThrough(dir)).toBe(0);

    clock.now = AT + 1;
    await writeSomewhere(log, kept);

    expect(purgedThrough(dir)).toBe(5);
  });

  test('a commit with no tombstone, or none expired, runs no purge statement', async () => {
    const queries = spyOn(SlotDatabase.prototype, 'query');
    const { log, clock } = clockedLog();
    const { kept } = await erasedAtFive(log);
    clock.now = AT + WINDOW;
    queries.mockClear();

    await writeSomewhere(log, kept);
    await writeSomewhere(log, kept);

    expect(queries.mock.calls.filter(function ([sql]) { return sql.startsWith('DELETE FROM changes'); })).toHaveLength(0);
    queries.mockRestore();
  });

  test('an append checks its claim and head in its own write: it reads no conversation row', async () => {
    const queries = spyOn(SlotDatabase.prototype, 'query');
    const { log } = clockedLog();
    const session = await seeded(log, 'ana');
    queries.mockClear();

    await writeSomewhere(log, session);

    expect(queries.mock.calls.filter(function ([sql]) { return sql.startsWith('SELECT * FROM sessions'); })).toHaveLength(0);
    queries.mockRestore();
  });

  test('a read is one snapshot: a tombstone purged through a second connection between the watermark read and the rows read is still on the page', async () => {
    const { log, dir } = clockedLog();
    const { erased } = await erasedAtFive(log);
    const lineage = await currentLineage(log.store);
    const query = SlotDatabase.prototype.query;
    // After the watermark read and before the rows read, as another process's purge would land.
    const spy = spyOn(SlotDatabase.prototype, 'query').mockImplementation(function (this: SlotDatabase, sql: string) {
      if (sql.includes('FROM changes c LEFT JOIN sessions')) {
        spy.mockRestore();
        const other = new Database(join(dir, 'slot-0000.db'));
        other.prepare("DELETE FROM changes WHERE kind = 'deleted' AND pos = 5").run();
        other.prepare("UPDATE meta SET value = 5 WHERE key = 'tombstones_purged_through'").run();
        other.close();
      }

      return query.call(this, sql);
    } as typeof query);
    const page = await log.store.changes(0, { lineage, after: 2 });
    spy.mockRestore();

    expect(page).toMatchObject({ kind: 'changes', cursor: { after: 5 }, more: false });
    expect(summary(changesOf(page).filter((change) => change.kind === 'deleted'))).toEqual([{ position: 5, sessionId: erased.sessionId, kind: 'deleted' }]);
    expect(purgedThrough(dir)).toBe(5);
    expect(await log.store.changes(0, { lineage, after: 2 })).toEqual({ kind: 'reset', slot: 0, after: 2, position: 5 });
  });

  test('a row the read cannot parse is a gap for its session at its position carrying the session\'s floor, the rest of the page reads on, and the slot reports change unreadable with the cause on every read', async () => {
    const { log, dir } = fileLog();
    const pruned = await compacted(log);
    const other = await seeded(log, 'bo');
    const stranger = `${log.store.slotOf(pruned.sessionId)}.0000.never`;
    const file = new Database(join(dir, 'slot-0000.db'));
    file.prepare('UPDATE changes SET from_seq = NULL WHERE pos = 4').run();
    // Position 5 is the second session's create, which wrote no row.
    file.prepare("INSERT INTO changes (pos, session_id, kind, at) VALUES (5, ?, 'bogus', ?)").run(stranger, AT);
    file.close();
    const events: SlotEvent[] = [];
    const unobserve = log.store.observe((event) => events.push(event));

    const pages = [await log.store.changes(0, { after: 0 }), await log.store.changes(0, { after: 0 })];
    unobserve();

    expect((await log.store.meta(pruned.sessionId))!.floor).toBe(9);
    expect(summary(changesOf(pages[0]!))).toEqual([
      { position: 3, sessionId: pruned.sessionId, kind: 'gap', retainedFromSeq: 9 },
      { position: 4, sessionId: pruned.sessionId, kind: 'gap', retainedFromSeq: 9 },
      { position: 5, sessionId: stranger, kind: 'gap', retainedFromSeq: 1 },
      { position: 6, sessionId: other.sessionId, kind: 'records', from: 1, to: 3, seqs: [1, 2, 3] },
    ]);
    expect(pages[1]).toEqual(pages[0]!);
    const unreadable: SlotEvent[] = [
      { kind: 'change unreadable', slot: 0, position: 4, sessionId: pruned.sessionId, rowKind: 'records', cause: 'no seq range' },
      { kind: 'change unreadable', slot: 0, position: 5, sessionId: stranger, rowKind: 'bogus', cause: 'unknown kind' },
    ];
    expect(events).toEqual([...unreadable, ...unreadable]);
  });

  test('a file reopened after its tombstone expired still purges it at the next write', async () => {
    const { log, dir, clock } = clockedLog();
    const { kept } = await erasedAtFive(log);
    await log.store.close();
    const reopened = new SessionLog(sqliteStore({ dir, slots: 1, now: () => clock.now, tombstoneRetentionMs: WINDOW }));
    clock.now = AT + WINDOW + 1;

    await writeSomewhere(reopened, (await reopened.get(kept.sessionId))!);

    expect(purgedThrough(dir)).toBe(5);
  });

  test('the default window is seven days', async () => {
    const { log, dir, clock } = clockedLog({});
    const { kept } = await erasedAtFive(log);
    const week = 7 * 24 * 60 * 60 * 1000;

    clock.now = AT + week;
    await writeSomewhere(log, kept);

    expect(purgedThrough(dir)).toBe(0);

    clock.now = AT + week + 1;
    await writeSomewhere(log, kept);

    expect(purgedThrough(dir)).toBe(5);
  });

  test('tombstoneRetentionMs that is negative, fractional or not finite is a RangeError naming the field', () => {
    for (const tombstoneRetentionMs of [-1, 0.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => sqliteStore({ dir: ':memory:', tombstoneRetentionMs })).toThrow(new RangeError(`tombstoneRetentionMs must be a non-negative safe integer, got ${tombstoneRetentionMs}`));
    }
  });

  test('a new slot file is at schema 12 with nothing purged', async () => {
    const { log, dir } = clockedLog();
    await seeded(log);
    log.store.closeHandles();
    const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
    const { user_version: version } = db.prepare<{ user_version: number }, []>('PRAGMA user_version').get()!;
    db.close();

    expect(version).toBe(1);
    expect(SLOT_SCHEMA_VERSION).toBe(1);
    expect(purgedThrough(dir)).toBe(0);
  });

  test('the purge watermark never goes down, even when a lower position expires after a higher one', async () => {
    const { log, dir, clock } = clockedLog();
    const first = await seeded(log, 'ana');
    const second = await seeded(log, 'bo');
    const kept = await seeded(log, 'cy');

    clock.now = AT + 5 * WINDOW;
    await log.delete(first.sessionId);
    clock.now = AT;
    await log.delete(second.sessionId);
    clock.now = AT + WINDOW + 1;
    await writeSomewhere(log, kept);
    const higher = purgedThrough(dir);

    clock.now = AT + 5 * WINDOW + WINDOW + 1;
    await writeSomewhere(log, kept);

    expect(higher).toBe(8);
    expect(purgedThrough(dir)).toBe(8);
  });

  test('the watermark travels through an image and a restore, and a cursor below it still gets reset', async () => {
    const blobs = new MemoryBlobs();
    const { log, dir, clock } = clockedLog({ tombstoneRetentionMs: WINDOW, blobs });
    const { kept } = await erasedAtFive(log);
    clock.now = AT + WINDOW + 1;
    await writeSomewhere(log, kept);
    await log.store.imageSlot(0);
    const lineage = await currentLineage(log.store);
    log.store.closeHandles();
    rmSync(dir, { recursive: true, force: true });

    const restored = new SessionLog(sqliteStore({ dir, slots: 1, blobs, now: () => clock.now, tombstoneRetentionMs: WINDOW }));

    expect(await restored.store.changes(0, { lineage, after: 2 })).toEqual({ kind: 'reset', slot: 0, after: 2, position: 6 });
    expect(await restored.store.changes(0, { lineage: lineage + 1, after: 5 })).toEqual({ kind: 'reset', slot: 0, after: 5, position: 6 });
    expect(await restored.store.changes(0, { lineage, after: 5 })).toMatchObject({ kind: 'changes', cursor: { after: 6 } });
    expect(purgedThrough(dir)).toBe(5);
  });

  test('an erase at P purges every tombstone with its own sessions\' changes: a cursor in (0, P) is a reset, one at P reads on, and 0 never sees a deleted change', async () => {
    const { log, dir } = clockedLog();
    const { erased: deletedElsewhere, kept } = await erasedAtFive(log);
    const gone = await seeded(log, 'cy');

    expect(await log.erase('cy')).toEqual({ sessions: [gone.sessionId], images: [] });
    const lineage = await currentLineage(log.store);

    expect(headOf(dir)).toBe(8);
    expect(purgedThrough(dir)).toBe(8);

    for (const after of [1, 2, 3, 4, 5, 6, 7]) {
      expect(await log.store.changes(0, { lineage, after })).toEqual({ kind: 'reset', slot: 0, after, position: 8 });
    }

    expect(await log.store.changes(0, { lineage, after: 8 })).toEqual({ kind: 'changes', slot: 0, changes: [], cursor: { after: 8, lineage }, more: false });
    const fromZero = changesOf(await log.store.changes(0, { after: 0 }));

    expect(fromZero.some((change) => change.kind === 'deleted')).toBe(false);
    expect(fromZero.map((change) => change.sessionId)).toEqual([kept.sessionId]);
    expect(fromZero.some((change) => change.sessionId === deletedElsewhere.sessionId)).toBe(false);
  });
});

/** Pins the union: a positive `after` needs a lineage, and a page's cursor goes back whole. Never called; `tsc -p tsconfig.test.json` is what checks it. */
export function pinsTheChangesOptions(store: SqliteStore, page: ChangesPage): void {
  // @ts-expect-error a position past 0 names a history only with its lineage
  void store.changes(0, { after: 3 });
  void store.changes(0, { after: 0 });
  void store.changes(0, { after: 3, lineage: 1 });
  // @ts-expect-error a seq resumes inside a position, and position 0 holds none
  void store.changes(0, { after: 0, seq: 1 });
  void store.changes(0, { after: 3, lineage: 1, seq: 2 });

  if (page.kind === 'changes') {
    void store.changes(0, page.cursor);
    // @ts-expect-error a changes page has no bare position; its cursor is the position
    void page.position;
  }
}

describe('a restore starts a new lineage', () => {
  /** Two commits, an image at the second, a third after it; the file is then lost. Returns the source's cursor at the third. */
  async function lostAfterThirdCommit(blobs: MemoryBlobs): Promise<{ dir: string; sessionId: string; cursor: { lineage: number; after: number }; atImage: { lineage: number; after: number } }> {
    const { log, dir } = fileLog(blobs);
    const session = await twoSaves(log);
    await log.store.imageSlot(0);
    const lineage = await currentLineage(log.store);
    const { committed } = await saveWith(log, session, [userText('after the image')]);
    log.store.closeHandles();
    rmSync(dir, { recursive: true, force: true });

    return { dir, sessionId: session.sessionId, cursor: { lineage, after: committed.position }, atImage: { lineage, after: committed.position - 1 } };
  }

  async function commitTwice(log: SessionLog<SqliteStore>, sessionId: string): Promise<void> {
    const session = (await log.get(sessionId))!;
    await saveWith(log, session, [userText('on the restored copy')]);
    await saveWith(log, session, [userText('and again')]);
  }

  test('a cursor from before a restore is a reset once the restored slot has passed it', async () => {
    const blobs = new MemoryBlobs();
    const { dir, sessionId, cursor } = await lostAfterThirdCommit(blobs);
    const restored = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));
    await commitTwice(restored, sessionId);

    const page = await restored.store.changes(0, cursor);

    expect(page).toMatchObject({ kind: 'reset', slot: 0, after: cursor.after });
    expect(await restored.store.changes(0, { after: 0 })).toMatchObject({ kind: 'changes', cursor: { after: 5 } });
  });

  test('a cursor at or below the image from the source lineage reads on in the restored lineage, with the changes a read from 0 returns', async () => {
    const blobs = new MemoryBlobs();
    const { dir, sessionId, atImage } = await lostAfterThirdCommit(blobs);
    const restored = new SessionLog(sqliteStore({ dir, slots: 1, blobs }));
    await commitTwice(restored, sessionId);

    const page = await restored.store.changes(0, atImage);
    const fromZero = changesOf(await restored.store.changes(0, { after: 0 }));

    expect(atImage.after).toBe(3);
    expect(page.kind).toBe('changes');
    expect(cursorOf(page).lineage).toBe(await currentLineage(restored.store));
    expect(cursorOf(page).lineage).not.toBe(atImage.lineage);
    expect(changesOf(page)).toEqual(fromZero.filter((change) => change.position > atImage.after));
    expect(fromZero.map((change) => change.position)).toEqual([2, 3, 4, 5]);
  });

  test('a cursor in the slot\'s own lineage pages across a reopen and new commits, every change once', async () => {
    const { log } = fileLog();
    const session = await twoSaves(log);
    const first = await log.store.changes(0, { after: 0, limit: 1 });

    if (first.kind !== 'changes') {
      throw new Error('a read from 0 is never a reset');
    }

    log.store.closeHandles();
    await saveWith(log, session, [userText('after the reopen')]);
    const second = await log.store.changes(0, { ...first.cursor, limit: 100 });

    expect(cursorOf(second).lineage).toBe(first.cursor.lineage);
    expect([...changesOf(first), ...changesOf(second)]).toEqual([...changesOf(await log.store.changes(0, { after: 0 }))]);
  });

  test('a cursor from a lineage the slot has no tie to is a reset, at a position the slot has', async () => {
    const { log } = fileLog();
    await twoSaves(log);
    const lineage = await currentLineage(log.store);

    expect(await log.store.changes(0, { lineage: lineage + 1, after: 1 })).toEqual({ kind: 'reset', slot: 0, after: 1, position: 3 });
    expect(await log.store.changes(0, { lineage: lineage + 1, after: 0 })).toMatchObject({ kind: 'changes' });
  });
});
