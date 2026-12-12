import { describe, expect, spyOn, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { z } from 'zod';
import { Database as SlotDatabase } from './sqlite.js';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { CoreErrors, isRokeError, parseSessionRecord, REMEMBERED_SETTLEMENTS, SESSION_RECORD_VERSION, toRuntimeError } from '../core/index.js';
import type { TurnResult, Answer, CompactionOp, Decision, JsonValue, RecordStore, SessionData, SpineEntry, Summary } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { asModel, createExecutable, createSpine, foldSessionRecords, refusedResult, stateless } from '../runtime/index.js';
import type { RequestInbox, Spine } from '../runtime/index.js';
import { SessionLog } from './session-log.js';
import { saveIndexed, seeded, stringWords } from './session-log.fixtures.js';
import { SLOT_PAGE_SIZE, SLOT_SCHEMA_VERSION, sqliteStore } from './sqlite-store.js';
import { currentHead, currentLineage } from './change-feed.fixtures.js';
import type { SlotEvent, SqliteStore } from './sqlite-store.js';
import { memoryStore } from './memory-store.js';
import type { AppendedRecords, OpenOptions, OpenSession, RequestAdmission, SavedSession, SessionWriter } from './session-log.js';
import { bodiesOf, drain, messagesIn, saveWith, scriptedModel } from '../loop/test-helpers.fixtures.js';
import { openHarness } from '../harness/index.js';
import { assistantText, messagesBuiltDuring, userText } from '../runtime/session-fold.fixtures.js';
import { namedSessionId, slotForOwner, slotOf } from './ids.js';

function toolCall(toolUseId: string): Message {
  return { role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId, input: { topic: 'x' } }] };
}

function resultBlock(actionId: string): Answer {
  return { actionId, status: 'success', output: 'r' };
}

function toolResult(toolUseId: string): Message {
  return { role: 'user', content: [{ type: 'tool_result', toolUseId, status: 'success', content: [{ type: 'text', text: 'r' }] }] };
}

function appendAll(spine: Spine, messages: readonly Message[]): void {
  for (const message of messages) {
    for (const body of bodiesOf(message)) {
      spine.append(body);
    }
  }
}

/** Each entry's text rows in the slot file at `path`, by entry id. */
function textRowCounts(path: string, sessionId: string): Record<string, number> {
  const db = new Database(path, { readonly: true });
  const rows = db.prepare<{ id: string; n: number }, [string]>('SELECT id, count(*) AS n FROM text_rows WHERE session_id = ? GROUP BY id').all(sessionId);
  db.close();

  return Object.fromEntries(rows.map((row) => [row.id, row.n]));
}

function withoutSearch(store: RecordStore): RecordStore {
  return new Proxy(store, {
    get(target, key) {
      if (key === 'search') {
        return undefined;
      }

      const value: unknown = Reflect.get(target, key);

      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

function summaryOf(body: JsonValue): Summary {
  return { body };
}

/** Drops every live entry a compaction may drop and inserts `summaries` ahead of what it must keep, then saves `session`. */
async function compactOn(open: OpenSession, session: SavedSession, summaries: readonly Summary[]): Promise<AppendedRecords> {
  const writer = open.writer();
  const pinned = writer.pinned();
  const outcome = writer.compaction({
    drop: writer.entries.filter((entry) => !pinned.has(entry.id)).map((entry) => entry.id),
    insert: [{ before: writer.entries.find((entry) => pinned.has(entry.id))?.id ?? 'end', summaries }],
  }, 'compaction (test)');

  expect(outcome.kind).toBe('staged');

  return open.save(session);
}

async function compactTo(log: SessionLog, session: SavedSession, summaries: readonly Summary[]): Promise<AppendedRecords> {
  const open = (await log.open(session.sessionId, { index: stringWords }))!;

  try {
    return await compactOn(open, session, summaries);
  }
  finally {
    await open.release();
  }
}

/**
 * A compaction keeps the final decision, so the floor rises only past what came before it: this
 * writes a later turn first, which leaves every record written so far below the kept decision.
 */
async function compactPast(log: SessionLog, session: SavedSession, summaries: readonly Summary[]): Promise<AppendedRecords> {
  await saveWith(log, session, [userText('a later turn'), assistantText('a later answer')]);

  return compactTo(log, session, summaries);
}

/** What a slot file declares about its layout: the version stamp and every table and index. */
function schemaOf(path: string): { version: number; tables: string[]; indexes: string[] } {
  const db = new Database(path, { readonly: true });
  const version = db.prepare<{ user_version: number }, []>('PRAGMA user_version').get()!.user_version;
  const names = db.prepare<{ type: string; name: string }, []>("SELECT type, name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' AND name NOT LIKE 'entry_text_%' ORDER BY name").all();
  db.close();

  return {
    version,
    tables: names.filter((row) => row.type === 'table').map((row) => row.name),
    indexes: names.filter((row) => row.type === 'index').map((row) => row.name),
  };
}

/** Everything a refusal must leave as it was: the version stamp and the full schema text. */
function fileShape(path: string): { version: number; master: { type: string; name: string; sql: string | null }[] } {
  const db = new Database(path, { readonly: true });
  const version = db.prepare<{ user_version: number }, []>('PRAGMA user_version').get()!.user_version;
  const master = db.prepare<{ type: string; name: string; sql: string | null }, []>('SELECT type, name, sql FROM sqlite_master ORDER BY name').all();
  db.close();

  return { version, master };
}

/** Whether this SQLite build has the `dbstat` table, which reports how a table's pages are used. */
function hasDbstat(): boolean {
  const db = new Database(':memory:');
  const found = db.prepare<{ found: number }, []>('SELECT count(*) AS found FROM pragma_compile_options WHERE compile_options = \'ENABLE_DBSTAT_VTAB\'').get()!.found;
  db.close();

  return found > 0;
}

describe('SessionLog', () => {
  test('a saved session hydrates to the same transcript and control state', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);
    session.sessionState = { plan: 'a' };
    session.lastTokenUsage = { inputTokens: 1, outputTokens: 2, totalTokens: 3, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };
    await log.save(session);
    log.evictAll();

    const back = await log.get(session.sessionId);

    expect(back?.spine).toEqual(session.spine);
    expect(back?.sessionState).toEqual({ plan: 'a' });
    expect(back?.lastTokenUsage?.totalTokens).toBe(3);
  });

  test('messages appended after a save land at the next seq, past the save\'s state record', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);
    await saveWith(log, session, [userText('more')]);

    const fold = (await log.inspect(session.sessionId))!;

    expect(fold.entries).toHaveLength(3);
    expect(fold.entries.map((entry) => entry.id)).toEqual(['1', '2', '4']);
  });

  test('a compaction persists the compacted spine and hydrates to it', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);
    await saveWith(log, session, [userText('look it up'), toolCall('t1'), toolResult('t1'), assistantText('done')]);

    await compactTo(log, session, [summaryOf('summary of everything')]);
    log.evictAll();

    expect(messagesIn((await log.get(session.sessionId))!.spine)).toEqual([userText('summary of everything'), assistantText('done')]);
  });

  test('openNew creates a session under a minted id and holds it: a concurrent open is SESSION_BUSY until release', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:', slots: 1 }));
    const opened = await log.openNew('agent', 'u1');
    const { sessionId } = opened.session;

    expect(sessionId).toMatch(/^0\.[0-9a-f]{32}$/);
    expect(await log.ownerOf(sessionId)).toBe('u1');
    await expect(log.open(sessionId)).rejects.toMatchObject({ code: CoreErrors.SESSION_BUSY.code });

    await opened.release();
    const reopened = await log.open(sessionId);

    expect(reopened?.session.sessionId).toBe(sessionId);
    await reopened?.release();
  });

  test('ownerOf reads the owner off the conversation row without hydrating the session', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);
    log.evictAll();

    expect(await log.ownerOf(session.sessionId)).toBe('u1');
    expect(await log.ownerOf(`0.${'0'.repeat(32)}`)).toBeUndefined();
    expect(log.residentCursors).toBe(0);
  });

  // Each call is given a user it once compared with the owner; the log takes none and rules on none.
  test('the log takes no user: open, get, fork, claimResume and delete serve the session whoever calls', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);

    // @ts-expect-error open takes no user
    const open = (await log.open(session.sessionId, 'u2'))!;
    expect(open.session.ownerId).toBe('u1');
    await open.release();
    // @ts-expect-error get takes no user
    expect((await log.get(session.sessionId, 'u2'))?.ownerId).toBe('u1');
    // @ts-expect-error fork takes no user
    expect(await log.ownerOf(await log.fork(session.sessionId, 2, 'u2'))).toBe('u1');
    // @ts-expect-error claimResume takes no user
    expect(await log.claimResume(session.sessionId, { ownerId: 'u2' })).toBe(false);
    // @ts-expect-error delete takes no user
    await log.delete(session.sessionId, 'u2');
    expect(await log.get(session.sessionId)).toBeUndefined();
  });

  test('a read, a write and a fork of a session the log does not hold are refused with SESSION_NOT_FOUND', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const missing = `0.${'0'.repeat(32)}`;

    await expect(log.requests(missing)).rejects.toMatchObject({ code: CoreErrors.SESSION_NOT_FOUND.code });
    await expect(log.halt(missing, { action: 'cancel' })).rejects.toMatchObject({ code: CoreErrors.SESSION_NOT_FOUND.code });
    await expect(log.fork(missing, 1)).rejects.toMatchObject({ code: CoreErrors.SESSION_NOT_FOUND.code });
  });

  test('claimResume wins once: the pause is cleared in the log and a second claim is refused', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);
    session.pauseMetadata = { reason: 'immediate', timestamp: 1, calls: [{ actionId: 't1', actionName: 'lookup', actionInput: { topic: 'x' } }], terminationMessage: 'approve?' };
    await saveWith(log, session, [userText('look it up'), toolCall('t1')]);

    const [first, second] = await Promise.all([log.claimResume(session.sessionId), log.claimResume(session.sessionId)]);

    expect([first, second].sort()).toEqual([false, true]);
    expect((await log.get(session.sessionId))?.pauseMetadata).toBeUndefined();
  });

  describe('the resume claim', () => {
    const pause = { reason: 'immediate', timestamp: 1, calls: [{ actionId: 't1', actionName: 'lookup', actionInput: { topic: 'x' } }], terminationMessage: 'approve?' } as const;

    async function pausedSession(log: SessionLog<SqliteStore>): Promise<SessionData> {
      const session = await seeded(log);
      session.pauseMetadata = pause;
      await saveWith(log, session, [userText('look it up'), toolCall('t1')]);

      return session;
    }

    async function claimedRecords(log: SessionLog<SqliteStore>, sessionId: string): Promise<unknown[]> {
      const page = await log.store.changes(log.store.slotOf(sessionId), { after: 0 });

      return page.kind === 'changes' ? page.changes.flatMap((change) => (change.kind === 'records' ? change.records.filter((record) => record.kind === 'state') : [])) : [];
    }

    test('claimResume with a requestId writes resume, and the open and inspect report it with the claim record\'s seq, across saves and eviction', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await pausedSession(log);

      expect(await log.claimResume(session.sessionId, { requestId: 'req-r' })).toBe(true);

      const claimSeq = (await log.inspect(session.sessionId))!.resumed!.seq;
      const open = (await log.open(session.sessionId))!;

      expect(open.resumed()).toEqual({ requestId: 'req-r', seq: claimSeq, decisions: [] });
      expect(await claimedRecords(log, session.sessionId)).toContainEqual(expect.objectContaining({ seq: claimSeq, state: expect.objectContaining({ resume: { requestId: 'req-r' } }) }));

      const resumed = (await log.get(session.sessionId))!;
      appendAll(open.writer(), [toolResult('t1'), assistantText('done')]);
      await open.save(resumed);

      expect(open.resumed()).toEqual({ requestId: 'req-r', seq: claimSeq, decisions: [] });

      appendAll(open.writer(), [userText('again'), toolCall('t2')]);
      resumed.pauseMetadata = { ...pause, calls: [{ ...pause.calls[0], actionId: 't2' }] };
      await open.save(resumed);

      expect(open.resumed()).toEqual({ requestId: 'req-r', seq: claimSeq, decisions: [] });
      await open.release();
      log.evict(session.sessionId);

      expect((await log.inspect(session.sessionId))!.resumed).toEqual({ requestId: 'req-r', seq: claimSeq, decisions: [] });
      expect((await log.open(session.sessionId))!.resumed()).toEqual({ requestId: 'req-r', seq: claimSeq, decisions: [] });
    });

    test('claimResume without a requestId still records the claim, with no request id', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await pausedSession(log);

      expect(await log.claimResume(session.sessionId)).toBe(true);

      const states = await claimedRecords(log, session.sessionId);
      const claimSeq = (await log.inspect(session.sessionId))!.resumed!.seq;

      expect(states.at(-1)).toMatchObject({ state: { resume: {} } });
      expect((await log.open(session.sessionId))!.resumed()).toEqual({ seq: claimSeq, decisions: [] });
      expect((await log.inspect(session.sessionId))!.resumed).toEqual({ seq: claimSeq, decisions: [] });
    });

    test('claimResume writes the decisions it is given, in order, and the open and inspect read them back', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await pausedSession(log);
      const decisions = [{ actionId: 't1', kind: 'edit' as const, input: { to: 'alice' } }];

      expect(await log.claimResume(session.sessionId, { requestId: 'req-r', decisions })).toBe(true);

      expect((await log.open(session.sessionId))!.resumed()).toMatchObject({ requestId: 'req-r', decisions });
      expect((await log.inspect(session.sessionId))!.resumed).toMatchObject({ requestId: 'req-r', decisions });
    });

    test('a floor that rises above the claim drops it from the open, as a fresh fold of the pruned log has it', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await pausedSession(log);
      await log.claimResume(session.sessionId, { requestId: 'req-r' });
      const open = (await log.open(session.sessionId))!;

      expect(open.resumed()).toBeDefined();

      const resumed = (await log.get(session.sessionId))!;
      appendAll(open.writer(), [toolResult('t1'), assistantText('done')]);
      await open.save(resumed);
      await compactOn(open, resumed, [summaryOf('summary')]);

      expect(open.resumed()).toBeUndefined();
      await open.release();
      log.evict(session.sessionId);

      expect((await log.inspect(session.sessionId))!.resumed).toBeUndefined();
      expect((await log.open(session.sessionId))!.resumed()).toBeUndefined();
    });
  });

  test('a session this log never created can be saved under its own id (a restored branch), and the save writes no entries', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const foreign: SavedSession = { sessionId: 'branch-7', harnessId: 'agent', ownerId: 'u1', createdAt: 1, lastActivity: 1 };
    await log.save(foreign);

    expect(await log.get('branch-7')).toMatchObject({ sessionId: 'branch-7', harnessId: 'agent', ownerId: 'u1', spine: [] });
  });

  test('a save carries control state only: entries on the session it is handed are never written', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);
    session.sessionState = { plan: 'b' };

    const handed: SessionData = { ...session, spine: [createSpine().append(bodiesOf(userText('ignored'))[0]!)] };

    await log.save(handed);
    log.evictAll();

    expect(messagesIn((await log.get(session.sessionId))!.spine)).toEqual([userText('hi'), assistantText('hello')]);
    expect((await log.get(session.sessionId))?.sessionState).toEqual({ plan: 'b' });
  });

  test('listByOwner returns a user\'s conversations newest first with a cursor past the page', async () => {
    let now = 1_000;
    const clock = () => (now += 1);
    const log = new SessionLog(sqliteStore({ dir: ':memory:', now: clock }), { now: clock });
    const a = await seeded(log, 'u1');
    const b = await seeded(log, 'u1');
    await seeded(log, 'u2');

    const page = await log.listByOwner('u1', { limit: 1 });

    expect(page.sessions.map((s) => s.sessionId)).toEqual([b.sessionId]);
    expect(page.cursor).toBeDefined();
    expect((await log.listByOwner('u1', { limit: 1, cursor: page.cursor })).sessions.map((s) => s.sessionId)).toEqual([a.sessionId]);
  });

  test('fork copies the log through a seq and the fork continues on its own', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);
    await saveWith(log, session, [userText('third')]);

    const forkId = (await log.fork(session.sessionId, 2));
    const fork = (await log.get(forkId))!;

    expect(fork.spine).toHaveLength(2);
    await saveWith(log, fork, [userText('a different third')]);

    expect(messagesIn((await log.get(session.sessionId))!.spine)[2]).toEqual(userText('third'));
    expect(messagesIn((await log.get(forkId))!.spine)[2]).toEqual(userText('a different third'));
  });

  test('the writer stages new messages and a flush commits them as one range', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session } = await log.create('agent', 'u1');
    const writer = (await log.open(session.sessionId))!.writer();
    const messages = [userText('hi'), assistantText('hello')];

    appendAll(writer, messages);

    expect((await log.inspect(session.sessionId))?.entries).toEqual([]);
    expect((await writer.flush('commit'))).toEqual({ from: 1, to: 2, kinds: ['entry', 'entry'], committed: { slot: 0, position: 2, lineage: expect.any(Number) } });
    expect(messagesIn((await log.inspect(session.sessionId))!.entries)).toEqual(messages);
    expect((await writer.flush('commit'))).toBeUndefined();
  });

  test('staged records of different kinds flush together, in the order they were staged', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session } = await log.create('agent', 'u1');
    const writer = (await log.open(session.sessionId))!.writer();
    appendAll(writer, [userText('look it up')]);
    const call = writer.append(bodiesOf(toolCall('t1'))[0]!);
    writer.actionIntent(call.id, ['t1']);
    writer.answer(resultBlock('t1'));

    expect((await writer.flush('commit'))).toEqual({ from: 1, to: 4, kinds: ['entry', 'entry', 'action-intent', 'entry'], committed: { slot: 0, position: 2, lineage: expect.any(Number) } });
    expect((await log.inspect(session.sessionId))?.actionExecution).toEqual({ kind: 'idle' });
  });

  test('a flush the file refuses drops the cursor, and the next read hydrates what the file holds', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);
    const writer = (await log.open(session.sessionId))!.writer();
    appendAll(writer, [userText('more')]);
    const before = log.residentCursors;
    const refuse = spyOn(SlotDatabase.prototype, 'inTransaction').mockImplementation(function () {
      throw new Error('disk full');
    });

    try {
      await expect(writer.flush('commit')).rejects.toThrow('disk full');
    }
    finally {
      refuse.mockRestore();
    }

    expect(log.residentCursors).toBe(before - 1);
    expect((await log.get(session.sessionId))?.spine).toHaveLength(2);
  });

  test('a read during a turn serves the staged records and leaves the stage for the next flush', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);
    const writer = (await log.open(session.sessionId))!.writer();
    appendAll(writer, [userText('new turn')]);
    const live = messagesIn(writer.entries);

    expect(messagesIn((await log.get(session.sessionId))!.spine)).toEqual(live);
    expect(writer.entries).toHaveLength(3);
    expect((await writer.flush('commit'))).toEqual({ from: 4, to: 4, kinds: ['entry'], committed: { slot: 0, position: 3, lineage: expect.any(Number) } });
    expect(messagesIn((await log.inspect(session.sessionId))!.entries)).toEqual(live);
  });

  test('a resident read is the cold read: the same spine, decision body included, with no fold', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);
    await saveWith(log, session, [userText('look it up'), toolCall('t1'), toolResult('t1'), { role: 'assistant', content: [{ type: 'thinking', text: 'checked' }, { type: 'text', text: 'done' }] }]);

    const folds = spyOn(SlotDatabase.prototype, 'inTransaction');
    const resident = (await log.get(session.sessionId))!;
    const prepared = folds.mock.calls.length;
    folds.mockRestore();
    log.evictAll();
    const cold = (await log.get(session.sessionId))!;

    expect(prepared).toBe(0);
    expect(resident.spine).toEqual(cold.spine);
    expect(resident.spine[5]!.body).toEqual({ kind: 'chat.layout', blocks: [{ type: 'thinking', text: 'checked' }, { type: 'text_ref' }] });
    expect(resident.sessionState).toEqual(cold.sessionState);
  });

  test('a save after the calls are answered leaves them idle on the next read without an eviction', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session } = await log.create('agent', 'u1');
    const first = (await log.open(session.sessionId))!;
    appendAll(first.writer(), [userText('look it up'), toolCall('t1')]);
    (await first.writer().flush('commit'));
    await first.release();
    log.evictAll();

    const back = (await log.get(session.sessionId))!;
    const before = (await log.open(back.sessionId))!;
    expect(before.actionExecution()).toEqual({ kind: 'outstanding', neverStarted: ['t1'], outcomeUnknown: [] });
    await before.release();

    await saveWith(log, back, [toolResult('t1')]);
    await log.get(back.sessionId);

    expect((await log.open(back.sessionId))!.actionExecution()).toEqual({ kind: 'idle' });
  });

  test('a tool result is its own entry and an intent marks the call outcome-unknown', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session } = await log.create('agent', 'u1');
    const writer = (await log.open(session.sessionId))!.writer();
    const messages = [userText('look it up'), toolCall('t1')];
    appendAll(writer, messages);
    const callId = writer.final()!.id;
    (await writer.flush('commit'));

    expect((await log.inspect(session.sessionId))?.actionExecution).toEqual({ kind: 'outstanding', neverStarted: ['t1'], outcomeUnknown: [] });

    writer.actionIntent(callId, ['t1']);
    (await writer.flush('commit'));

    expect((await log.inspect(session.sessionId))?.actionExecution).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['t1'] });

    messages.push(toolResult('t1'));
    writer.answer(resultBlock('t1'));

    expect((await writer.flush('commit'))?.kinds).toEqual(['entry']);
    expect((await log.inspect(session.sessionId))?.actionExecution).toEqual({ kind: 'idle' });
    expect(messagesIn((await log.inspect(session.sessionId))!.entries).map((m) => m.content)).toEqual(messages.map((m) => m.content));
  });

  test('each result of a decision with two calls is its own entry and its own record', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session } = await log.create('agent', 'u1');
    const writer = (await log.open(session.sessionId))!.writer();
    appendAll(writer, [userText('look both up'), { role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId: 't1', input: {} }, { type: 'tool_use', name: 'lookup', toolUseId: 't2', input: {} }] }]);
    writer.answer(resultBlock('t1'));
    writer.answer(resultBlock('t2'));

    expect((await writer.flush('commit'))?.kinds).toEqual(['entry', 'entry', 'entry', 'entry']);
    expect((await log.inspect(session.sessionId))!.entries.map((entry) => [entry.kind, entry.actionId])).toEqual([['opening', undefined], ['decision', undefined], ['answer', 't1'], ['answer', 't2']]);
  });

  test('claimResume keeps the cursor, so the resumed turn appends to the spine it hydrated', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);
    session.pauseMetadata = { reason: 'immediate', timestamp: 1, calls: [{ actionId: 't1', actionName: 'lookup', actionInput: { topic: 'x' } }], terminationMessage: 'approve?' };
    await saveWith(log, session, [userText('look it up'), toolCall('t1')]);
    log.evictAll();

    const back = (await log.get(session.sessionId))!;
    expect(await log.claimResume(back.sessionId)).toBe(true);

    const writer = (await log.open(back.sessionId))!.writer();
    appendAll(writer, [toolResult('t1')]);

    expect((await writer.flush('commit'))?.kinds).toEqual(['entry']);
    expect((await log.inspect(back.sessionId))?.entries.map((entry) => entry.id)).toEqual(['1', '2', '4', '5', '8']);
  });

  test('a state record carries the fold\'s floor; after compaction drops a span the floor advances and the records below it are pruned', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
    const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
    const session = await seeded(log);

    expect(await saveWith(log, session, [userText('look it up'), toolCall('t1'), toolResult('t1'), assistantText('done')])).not.toHaveProperty('pruned');
    expect((await log.inspect(session.sessionId))!.state!.retainedFromSeq).toBe(1);

    expect(await compactTo(log, session, [summaryOf('summary of everything')])).toEqual({ from: 9, to: 10, kinds: ['compaction', 'state'], committed: { slot: 0, position: 4, lineage: expect.any(Number) }, pruned: { below: 7, records: 6 } });
    log.store.closeHandles();
    log.evictAll();

    const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
    const seqs = db.prepare<{ seq: number; kind: string }, [string]>('SELECT seq, kind FROM records WHERE session_id = ? ORDER BY seq').all(session.sessionId);
    const floor = db.prepare<{ floor: number }, [string]>('SELECT floor FROM sessions WHERE session_id = ?').get(session.sessionId);
    db.close();

    expect(seqs).toEqual([{ seq: 7, kind: 'entry' }, { seq: 8, kind: 'state' }, { seq: 9, kind: 'compaction' }, { seq: 10, kind: 'state' }]);
    expect(floor).toEqual({ floor: 7 });
    expect(messagesIn((await log.get(session.sessionId))!.spine)).toEqual([userText('summary of everything'), assistantText('done')]);
    expect((await log.inspect(session.sessionId))!.state!.retainedFromSeq).toBe(7);

    log.store.closeHandles();

    log.evictAll();
    rmSync(dir, { recursive: true, force: true });
  });

  test('a fork below the retention floor is refused with SESSION_NOT_FOUND, since the records it would copy are gone', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const session = await seeded(log);
    await compactTo(log, session, [summaryOf('summary')]);

    await expect(log.fork(session.sessionId, 1)).rejects.toMatchObject({ code: CoreErrors.SESSION_NOT_FOUND.code, details: { sessionId: session.sessionId, throughSeq: 1, floor: 2 } });
    expect(messagesIn((await log.get((await log.fork(session.sessionId, 5))))!.spine)).toEqual([userText('summary'), assistantText('hello')]);
  });

  describe('retention all', () => {
    async function pastTheFirstTurn<S extends RecordStore>(store: S): Promise<{ log: SessionLog<S>; session: SessionData; first: NonNullable<Awaited<ReturnType<SessionLog<S>['inspect']>>>; firstHead: number }> {
      const log = new SessionLog(store);
      const { session } = await log.create('agent', 'u1');
      await saveWith(log, session, [userText('hi'), assistantText('hello')]);
      const first = (await log.inspect(session.sessionId))!;
      const firstHead = (await store.read(session.sessionId))!.head;
      await compactPast(log, session, [summaryOf('summary')]);

      return { log, session, first, firstHead };
    }

    for (const [name, open] of [
      ['sqliteStore', () => sqliteStore({ dir: ':memory:', retention: 'all' })],
      ['memoryStore', () => memoryStore({ retention: 'all' })],
    ] as const) {
      test(`${name}: a fork at a seq below the floor folds to the spine the source had there`, async () => {
        const store = open();
        const { log, session, first, firstHead } = await pastTheFirstTurn(store);

        expect((await store.read(session.sessionId))!.floor).toBeGreaterThan(firstHead);

        const forkId = await log.fork(session.sessionId, firstHead);
        const forked = (await log.inspect(forkId))!;

        expect((await store.read(forkId))!.head).toBe(firstHead);
        expect(forked.entries).toEqual(first.entries);
        expect(forked.state!.sessionState).toEqual(first.state!.sessionState);
        expect(forked.actionExecution.kind).toBe('idle');
        expect(messagesIn((await log.get(forkId))!.spine)).toEqual([userText('hi'), assistantText('hello')]);
      });
    }

    test('the slot keeps every record, read starts at the floor, and no gap row stands', async () => {
      const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
      const store = sqliteStore({ dir, slots: 1, retention: 'all' });
      const { log, session } = await pastTheFirstTurn(store);
      const read = (await store.read(session.sessionId))!;
      const { head, floor } = read;
      const page = await store.changes(0, { after: 0 });
      store.closeHandles();
      log.evictAll();

      const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
      const seqs = db.prepare<{ seq: number }, [string]>('SELECT seq FROM records WHERE session_id = ? ORDER BY seq').all(session.sessionId).map((row) => row.seq);
      db.close();
      rmSync(dir, { recursive: true, force: true });

      expect(floor).toBeGreaterThan(1);
      expect(seqs).toEqual(Array.from({ length: head }, (_, i) => i + 1));
      expect(read.rows[0]!.seq).toBe(floor);
      expect(page.kind === 'changes' ? page.changes.filter((change) => change.kind === 'gap') : undefined).toEqual([]);
    });

    test('erase leaves nothing of the user\'s sessions behind, kept records included', async () => {
      const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
      const store = sqliteStore({ dir, slots: 1, retention: 'all' });
      const { log, session } = await pastTheFirstTurn(store);
      const forkId = await log.fork(session.sessionId, 2);

      await log.erase('u1');
      store.closeHandles();
      log.evictAll();

      const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
      const left = ['sessions', 'records', 'text_rows', 'entry_text', 'changes'].map((table) => db.prepare<{ n: number }, [string, string]>(`SELECT count(*) AS n FROM ${table} WHERE session_id IN (?, ?)`).get(session.sessionId, forkId)!.n);
      db.close();
      rmSync(dir, { recursive: true, force: true });

      expect(left).toEqual([0, 0, 0, 0, 0]);
    });
  });

  test('retention outside the closed set is refused naming the value', () => {
    expect(() => sqliteStore({ dir: ':memory:', retention: 'window' as never })).toThrow(new RangeError('retention must be \'floor\' or \'all\', got window'));
    expect(() => memoryStore({ retention: 'window' as never })).toThrow(new RangeError('retention must be \'floor\' or \'all\', got window'));
  });

  test('a directory laid out under one slot count refuses to open under another', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'slots-'));
    const sixteen = new SessionLog(sqliteStore({ dir, slots: 16 }));
    const session = await seeded(sixteen);
    sixteen.store.closeHandles();
    sixteen.evictAll();

    const reopened = new SessionLog(sqliteStore({ dir, slots: 128 }));

    await expect(reopened.get(session.sessionId)).rejects.toMatchObject({ code: 'SLOT_COUNT_MISMATCH', details: { stored: 16, configured: 128 } });
    expect((await new SessionLog(sqliteStore({ dir, slots: 16 })).get(session.sessionId))?.spine).toHaveLength(2);
    rmSync(dir, { recursive: true, force: true });
  });

  test('a new slot file gets the one schema and SLOT_SCHEMA_VERSION in one transaction, and reopens', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
    const path = join(dir, 'slot-0000.db');
    new Database(path, { create: true }).close();
    const inTransaction = SlotDatabase.prototype.inTransaction;
    const crash = spyOn(SlotDatabase.prototype, 'inTransaction').mockImplementation(function <T>(this: SlotDatabase, work: () => T, options?: { deferred?: boolean }): T {
      return inTransaction.call(this, () => {
        work();
        throw new Error('crash before commit');
      }, options) as T;
    });

    try {
      await expect(new SessionLog(sqliteStore({ dir, slots: 1 })).openNew('agent', 'u1')).rejects.toThrow('crash before commit');
    }
    finally {
      crash.mockRestore();
    }

    expect(schemaOf(path)).toEqual({ version: 0, tables: [], indexes: [] });

    const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
    const session = await seeded(log);
    log.store.closeHandles();
    log.evictAll();

    expect(schemaOf(path)).toEqual({
      version: SLOT_SCHEMA_VERSION,
      tables: ['changes', 'entry_text', 'meta', 'records', 'sessions', 'text_rows'],
      indexes: ['changes_by_pos', 'changes_by_session', 'changes_tombstones', 'sessions_by_origin', 'sessions_by_owner', 'sessions_listed_by_owner', 'text_rows_by_id'],
    });
    expect((await log.get(session.sessionId))?.spine).toHaveLength(2);
    log.store.closeHandles();
    log.evictAll();
    rmSync(dir, { recursive: true, force: true });
  });

  test('a slot file at another schema version, newer or written before the reset to 1, is refused with an error naming both versions and telling the operator to delete the file, and the file is unchanged', async () => {
    for (const version of [SLOT_SCHEMA_VERSION + 1, 12]) {
      const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
      const path = join(dir, 'slot-0000.db');
      const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
      const session = await seeded(log);
      log.store.closeHandles();
      log.evictAll();
      const old = new Database(path);
      old.exec(`PRAGMA user_version = ${version}`);
      old.close();
      const before = fileShape(path);

      const refused = log.get(session.sessionId);

      await expect(refused).rejects.toMatchObject({ code: 'SLOT_SCHEMA_MISMATCH', details: { path, found: version, expected: SLOT_SCHEMA_VERSION } });
      await expect(refused).rejects.toThrow('Delete the file');
      expect(fileShape(path)).toEqual(before);
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('a file at user_version 0 that holds tables is refused, not re-created', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
    const path = join(dir, 'slot-0000.db');
    const foreign = new Database(path, { create: true });
    foreign.exec('CREATE TABLE sessions (session_id TEXT PRIMARY KEY)');
    foreign.close();
    const before = fileShape(path);

    await expect(new SessionLog(sqliteStore({ dir, slots: 1 })).openNew('agent', 'u1')).rejects.toMatchObject({ code: 'SLOT_SCHEMA_MISMATCH', details: { found: 0, expected: SLOT_SCHEMA_VERSION } });
    expect(fileShape(path)).toEqual(before);
    rmSync(dir, { recursive: true, force: true });
  });

  test('a new slot file is laid out in 16 KB pages, and its connection caches 1 MB', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
    const opened: SlotDatabase[] = [];
    const exec = SlotDatabase.prototype.exec;
    const watch = spyOn(SlotDatabase.prototype, 'exec').mockImplementation(function (this: SlotDatabase, sql: string) {
      opened.push(this);
      exec.call(this, sql);
    });
    const log = new SessionLog(sqliteStore({ dir, slots: 1 }));

    try {
      await seeded(log);
    }
    finally {
      watch.mockRestore();
    }

    expect(opened[0]!.query<{ cache_size: number }, []>('PRAGMA cache_size').get()).toEqual({ cache_size: -1024 });
    log.store.closeHandles();
    log.evictAll();
    const file = new Database(join(dir, 'slot-0000.db'), { readonly: true });
    expect(file.prepare<{ page_size: number }, []>('PRAGMA page_size').get()).toEqual({ page_size: SLOT_PAGE_SIZE });
    expect(SLOT_PAGE_SIZE).toBe(16_384);
    file.close();
    rmSync(dir, { recursive: true, force: true });
  });

  test.skipIf(!hasDbstat())('a record of a tool result\'s size stays on its leaf page: records has no overflow pages', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
    const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
    const { session } = await log.create('agent', 'u1');
    await saveWith(log, session, Array.from({ length: 12 }, () => userText('x'.repeat(2_150))));
    log.store.closeHandles();
    log.evictAll();
    const file = new Database(join(dir, 'slot-0000.db'), { readonly: true });
    const large = file.prepare<{ count: number }, []>('SELECT count(*) AS count FROM records WHERE length(stored) > 2200').get()!.count;
    const overflow = file.prepare<{ count: number }, []>('SELECT count(*) AS count FROM dbstat WHERE name = \'records\' AND pagetype = \'overflow\'').get()!.count;
    file.close();

    expect(large).toBe(12);
    expect(overflow).toBe(0);
    rmSync(dir, { recursive: true, force: true });
  });

  test('a version-1 slot file in 4 KB pages is refused with an error naming both page sizes, and the file is unchanged', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
    const path = join(dir, 'slot-0000.db');
    const old = new Database(path, { create: true });
    old.exec('PRAGMA page_size = 4096');
    old.exec('CREATE TABLE sessions (session_id TEXT PRIMARY KEY)');
    old.exec(`PRAGMA user_version = ${SLOT_SCHEMA_VERSION}`);
    old.close();
    const before = fileShape(path);

    const refused = new SessionLog(sqliteStore({ dir, slots: 1 })).openNew('agent', 'u1');

    await expect(refused).rejects.toMatchObject({ code: 'SLOT_SCHEMA_MISMATCH', details: { path, foundPageSize: 4096, expectedPageSize: SLOT_PAGE_SIZE } });
    await expect(refused).rejects.toThrow('Delete the file');
    expect(fileShape(path)).toEqual(before);
    rmSync(dir, { recursive: true, force: true });
  });

  test('a stored record is the validated body behind its envelope, and the floor is a column of the session, never parsed out of a record', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
    const log = new SessionLog(sqliteStore({ dir, slots: 1, now: () => 1_700_000_000_000 }), { now: () => 1_700_000_000_000 });
    const session = await seeded(log);
    log.store.closeHandles();
    log.evictAll();

    const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
    const rows = db.prepare<{ seq: number; stored: string }, [string]>('SELECT seq, stored FROM records WHERE session_id = ? ORDER BY seq').all(session.sessionId);
    const floor = db.prepare<{ floor: number }, [string]>('SELECT floor FROM sessions WHERE session_id = ?').get(session.sessionId);
    db.close();

    expect(JSON.parse(rows[0]!.stored)).toEqual({ v: SESSION_RECORD_VERSION, seq: 1, epoch: 1, at: 1_700_000_000_000, kind: 'entry', entry: 'opening', input: 'hi' });
    expect(Object.keys(JSON.parse(rows[2]!.stored))).toEqual(['v', 'seq', 'epoch', 'at', 'kind', 'state', 'pin']);
    expect(floor).toEqual({ floor: 1 });
    rmSync(dir, { recursive: true, force: true });
  });

  test('a record written at a newer record version fails hydrate loudly', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
    const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
    const session = await seeded(log);
    log.store.closeHandles();
    log.evictAll();

    const db = new Database(join(dir, 'slot-0000.db'));
    const row = db.prepare<{ stored: string }, [string]>('SELECT stored FROM records WHERE session_id = ? AND seq = 1').get(session.sessionId)!;
    db.prepare('UPDATE records SET stored = ? WHERE session_id = ? AND seq = 1').run(JSON.stringify({ ...JSON.parse(row.stored), v: SESSION_RECORD_VERSION + 1 }), session.sessionId);
    db.close();

    await expect(new SessionLog(sqliteStore({ dir, slots: 1 })).get(session.sessionId)).rejects.toMatchObject({ code: 'RECORD_VERSION_UNSUPPORTED' });

    rmSync(dir, { recursive: true, force: true });
  });

  test('on disk, a session survives closing every handle and lands in its user\'s slot', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
    const log = new SessionLog(sqliteStore({ dir, slots: 8 }));
    const session = await seeded(log);
    log.store.closeHandles();
    log.evictAll();

    expect((await log.get(session.sessionId))?.spine).toHaveLength(2);
    expect(slotOf(session.sessionId, 8)).toBe(slotOf((await seeded(log)).sessionId, 8));

    log.store.closeHandles();

    log.evictAll();
    rmSync(dir, { recursive: true, force: true });
  });

  test('two logs on one file: the later open holds the slot, and the earlier is fenced at its next write with nothing landed', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
    const first = new SessionLog(sqliteStore({ dir, slots: 1 }));
    const fenced: SlotEvent[] = [];
    first.store.observe((event) => {
      if (event.kind === 'fenced') {
        fenced.push(event);
      }
    });
    const session = await seeded(first);
    const held = (await first.open(session.sessionId))!;
    const second = new SessionLog(sqliteStore({ dir, slots: 1 }));
    const later = (await second.get(session.sessionId))!;
    appendAll(held.writer(), [userText('from first')]);

    await expect(held.save(session)).rejects.toMatchObject({ code: 'SESSION_FENCED', details: { slot: 0, epoch: 1, claimedBy: 2, scope: 'slot' } });
    await expect(held.save(session)).rejects.toMatchObject({ code: 'SESSION_FENCED' });
    expect(fenced).toEqual([{ kind: 'fenced', slot: 0, epoch: 1, claimedBy: 2 }]);

    await saveWith(second, later, [userText('from second')]);
    second.evict(session.sessionId);
    const folded = messagesIn((await second.get(session.sessionId))!.spine);
    expect(folded.at(-1)).toEqual(userText('from second'));
    expect(folded).not.toContainEqual(userText('from first'));

    first.store.closeHandles();

    first.evictAll();
    second.store.closeHandles();
    second.evictAll();
    rmSync(dir, { recursive: true, force: true });
  });

  describe('search', () => {
    /** Sixty alternating text messages; message 12 carries the phrase under test. */
    async function sixty(log: SessionLog): Promise<SessionData> {
      const { session } = await log.create('agent', 'u1');
      const messages: Message[] = [];

      for (let i = 1; i <= 60; i += 1) {
        const text = i === 12 ? 'the quick brown fox jumps over the lazy dog' : `message number ${i} about topic ${i}`;
        messages.push(i % 2 === 1 ? userText(text) : assistantText(text));
      }

      await saveIndexed(log, session, messages);

      return session;
    }

    test('a nonpositive search limit returns no hits in either store', async () => {
      for (const store of [memoryStore(), sqliteStore({ dir: ':memory:' })]) {
        const log = new SessionLog(store);
        const session = await sixty(log);

        for (const limit of [0, -1]) {
          expect(await log.search(session.sessionId, 'message', { limit })).toEqual([]);
        }
      }
    });

    test('a phrase in message 12 of a 60-message session returns entry "12" first', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await sixty(log);

      const hits = (await log.search(session.sessionId, 'quick brown fox'));

      expect(hits[0]).toMatchObject({ id: '12', seq: 12, kind: 'decision' });
      expect(hits[0]!.snippet).toContain('brown fox');
    });

    test('an entry compaction dropped is not returned while its record is still in the file', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await sixty(log);
      const open = (await log.open(session.sessionId))!;
      open.writer().compaction({ drop: ['11', '12'] }, 'compaction (test)');
      await open.save(session);
      await open.release();

      expect((await log.inspect(session.sessionId))!.retainedFromSeq).toBe(1);
      expect((await log.search(session.sessionId, 'quick brown fox'))).toEqual([]);
    });

    test('each string output is indexed under its own entry', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      const writer = (await log.open(session.sessionId, { index: stringWords }))!.writer();
      appendAll(writer, [userText('look both up'), { role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId: 't1', input: {} }, { type: 'tool_use', name: 'lookup', toolUseId: 't2', input: {} }] }]);
      writer.answer({ actionId: 't1', status: 'success', output: 'first part' });
      writer.answer({ actionId: 't2', status: 'success', output: 'the lighthouse keeper' });
      (await writer.flush('commit'));

      expect((await log.search(session.sessionId, 'lighthouse keeper'))).toEqual([{ seq: 7, id: '7', kind: 'answer', snippet: 'the lighthouse keeper' }]);
      expect((await log.search(session.sessionId, 'first part'))).toEqual([{ seq: 6, id: '6', kind: 'answer', snippet: 'first part' }]);
    });

    test('an open with no index indexes nothing', async () => {
      const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
      const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
      const { session } = await log.create('agent', 'u1');
      const writer = (await log.open(session.sessionId))!.writer();
      writer.append({ kind: 'entry', entry: 'opening', input: 'the lighthouse keeper' });
      writer.append({ kind: 'entry', entry: 'decision', op: 'act', actions: [{ id: 't1', name: 'lookup', input: {} }] });
      writer.answer({ actionId: 't1', status: 'success', output: 'the ferry pilot' });
      writer.append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'the harbour master' });
      (await writer.flush('commit'));

      expect(await log.search(session.sessionId, 'lighthouse harbour ferry')).toEqual([]);
      log.store.closeHandles();
      expect(textRowCounts(join(dir, 'slot-0000.db'), session.sessionId)).toEqual({});
      log.evictAll();
      rmSync(dir, { recursive: true, force: true });
    });

    test('an index decides what is found, under the entry\'s kind, and undefined or empty writes no text row', async () => {
      const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
      const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
      const { session } = await log.create('agent', 'u1');
      function noteOnly(entry: SpineEntry): string | undefined {
        if (entry.kind === 'opening') {
          return '';
        }

        const output = entry.output as { readonly note?: string } | undefined;

        return output?.note;
      }
      const writer = (await log.open(session.sessionId, { index: noteOnly }))!.writer();
      writer.append({ kind: 'entry', entry: 'opening', input: 'the lighthouse keeper' });
      writer.append({ kind: 'entry', entry: 'decision', op: 'act', actions: [{ id: 't1', name: 'lookup', input: {} }] });
      const answer = writer.answer({ actionId: 't1', status: 'success', output: { note: 'the ferry pilot', id: 42 } });
      writer.append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'the harbour master' });
      (await writer.flush('commit'));

      expect(await log.search(session.sessionId, 'lighthouse harbour')).toEqual([]);
      expect(await log.search(session.sessionId, 'ferry')).toEqual([{ seq: answer.seq, id: answer.id, kind: 'answer', snippet: 'the ferry pilot' }]);
      log.store.closeHandles();
      expect(textRowCounts(join(dir, 'slot-0000.db'), session.sessionId)).toEqual({ [answer.id]: 1 });
      log.evictAll();
      rmSync(dir, { recursive: true, force: true });
    });

    test('the index is asked once per staged entry, with the folded entry', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const { session } = await log.create('agent', 'u1');
      const asked: SpineEntry[] = [];
      const writer = (await log.open(session.sessionId, { index: (entry) => { asked.push(entry); return undefined; } }))!.writer();
      const opening = writer.append({ kind: 'entry', entry: 'opening', input: 'go' });
      const decision = writer.append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'done' });
      (await writer.flush('commit'));

      expect(asked).toHaveLength(2);
      expect(asked[0]).toBe(opening);
      expect(asked[1]).toBe(decision);
    });

    test('an index returning a non-string is refused with a TypeError, and the entry stays recorded', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const { session } = await log.create('agent', 'u1');
      const writer = (await log.open(session.sessionId, { index: () => 42 as unknown as string }))!.writer();

      expect(() => writer.append({ kind: 'entry', entry: 'opening', input: 'go' })).toThrow(TypeError);
      expect(writer.entries.map((entry) => entry.input)).toEqual(['go']);
      expect((await writer.flush('commit'))?.kinds).toEqual(['entry']);
    });

    test('an index that throws: the append throws, the entry is recorded, and the next flush commits it with no text', async () => {
      const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
      const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
      const { session } = await log.create('agent', 'u1');
      const boom = new Error('index failed');
      const writer = (await log.open(session.sessionId, { index: () => { throw boom; } }))!.writer();

      expect(() => writer.append({ kind: 'entry', entry: 'opening', input: 'the lighthouse keeper' })).toThrow(boom);
      expect(writer.entries).toHaveLength(1);
      expect((await writer.flush('commit'))?.kinds).toEqual(['entry']);
      expect((await log.inspect(session.sessionId))!.entries.map((entry) => entry.input)).toEqual(['the lighthouse keeper']);
      log.store.closeHandles();
      expect(textRowCounts(join(dir, 'slot-0000.db'), session.sessionId)).toEqual({});
      log.evictAll();
      rmSync(dir, { recursive: true, force: true });
    });

    test('over a store without search, the index is never asked', async () => {
      const log = new SessionLog(withoutSearch(memoryStore()));
      const { session } = await log.create('agent', 'u1');
      let asked = 0;
      const writer = (await log.open(session.sessionId, { index: () => { asked += 1; return 'words'; } }))!.writer();
      writer.append({ kind: 'entry', entry: 'opening', input: 'go' });
      writer.compaction({ insert: [{ before: writer.entries[0]!.id, summaries: [summaryOf('earlier')] }] }, 'compaction (test)');
      (await writer.flush('commit'));

      expect(asked).toBe(0);
    });

    test('punctuation and operators in the query are text, not syntax, and a one-letter word is not a term', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await sixty(log);

      expect((await log.search(session.sessionId, 'Plan: a "quick" (brown) fox?'))[0]?.id).toBe('12');
      expect((await log.search(session.sessionId, 'a ... ???'))).toEqual([]);
    });

    test('pruning below the retention floor removes the index rows with the records', async () => {
      const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
      const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
      const session = await sixty(log);
      await compactTo(log, session, [summaryOf('a summary')]);
      log.store.closeHandles();
      log.evictAll();

      const db = new Database(join(dir, 'slot-0000.db'));
      const rows = db.prepare<{ id: string }, [string]>('SELECT id FROM entry_text WHERE session_id = ? ORDER BY seq, id').all(session.sessionId);
      db.close();

      expect(rows.map((row) => row.id)).toEqual(['60', '62.0']);
      rmSync(dir, { recursive: true, force: true });
    });

    test('every text row is found through its rowid map, and commit, prune, fork and delete keep the two in step', async () => {
      const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
      const path = join(dir, 'slot-0000.db');
      const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
      const pruned = await sixty(log);
      const kept = await sixty(log);

      /** Each session's text rowids as the full-text table holds them and as the map holds them. */
      function textRows(): { indexed: Record<string, number[]>; mapped: Record<string, number[]> } {
        log.store.closeHandles();
        log.evictAll();
        const db = new Database(path, { readonly: true });
        function group(sql: string): Record<string, number[]> {
          const groups: Record<string, number[]> = {};

          for (const row of db.prepare<{ session_id: string; id: number }, []>(sql).all()) {
            (groups[row.session_id] ??= []).push(row.id);
          }

          return groups;
        }
        const indexed = group('SELECT session_id, rowid AS id FROM entry_text ORDER BY session_id, rowid');
        const mapped = group('SELECT session_id, text_rowid AS id FROM text_rows ORDER BY session_id, text_rowid');
        db.close();

        return { indexed, mapped };
      }

      const committed = textRows();
      expect(committed.mapped).toEqual(committed.indexed);
      expect(committed.indexed[pruned.sessionId]).toHaveLength(60);

      const session = (await log.get(pruned.sessionId))!;
      await compactTo(log, session, [summaryOf('a summary')]);
      const afterPrune = textRows();
      expect(afterPrune.mapped).toEqual(afterPrune.indexed);
      expect(afterPrune.indexed[pruned.sessionId]).toHaveLength(2);
      expect(afterPrune.indexed[kept.sessionId]).toEqual(committed.indexed[kept.sessionId]);

      await log.get(kept.sessionId);
      const forkId = (await log.fork(kept.sessionId, 20));
      const afterFork = textRows();
      expect(afterFork.mapped).toEqual(afterFork.indexed);
      expect(afterFork.indexed[forkId]).toHaveLength(20);
      log.store.closeHandles();
      const forkDb = new Database(path, { readonly: true });
      const idsOf = forkDb.prepare<{ id: string }, [string]>('SELECT m.id FROM text_rows m JOIN entry_text t ON t.rowid = m.text_rowid WHERE m.session_id = ? AND m.seq <= 20 AND m.id = t.id ORDER BY m.seq');
      const forkIds = idsOf.all(forkId).map((text) => text.id);
      const sourceIds = idsOf.all(kept.sessionId).map((text) => text.id);
      forkDb.close();
      expect(forkIds).toHaveLength(20);
      expect(forkIds).toEqual(sourceIds);

      await log.delete(forkId);
      const afterDelete = textRows();
      expect(afterDelete.mapped).toEqual(afterDelete.indexed);
      expect(afterDelete.indexed[forkId]).toBeUndefined();
      expect((await log.search(kept.sessionId, 'quick brown fox'))[0]?.id).toBe('12');
      log.store.closeHandles();
      log.evictAll();
      rmSync(dir, { recursive: true, force: true });
    });

    test('a fork carries the index of the records it copied', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await sixty(log);
      const forkId = (await log.fork(session.sessionId, 20));

      expect((await log.search(forkId, 'quick brown fox'))[0]?.id).toBe('12');
    });
  });

  describe('requests', () => {
    function admission(requestId: string): RequestAdmission {
      return { requestId, input: { kind: 'input', input: requestId } };
    }

    function result(sessionId: string, text: string): TurnResult {
      return { sessionId, text, stopReason: 'finished', outcome: 'success', metadata: { iterations: 1, elapsedMs: 4, actionLog: [] } };
    }

    function fileLog(): { log: SessionLog<SqliteStore>; dir: string } {
      const dir = mkdtempSync(join(tmpdir(), 'session-log-requests-'));

      return { log: new SessionLog(sqliteStore({ dir, slots: 1, now: () => 1_700_000_000_000 }), { now: () => 1_700_000_000_000 }), dir };
    }

    function stored(dir: string, sessionId: string): Array<Record<string, unknown>> {
      const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
      const rows = db.prepare<{ stored: string }, [string]>('SELECT stored FROM records WHERE session_id = ? ORDER BY seq').all(sessionId);
      db.close();

      return rows.map((row) => JSON.parse(row.stored) as Record<string, unknown>);
    }

    function pendingColumn(dir: string): Record<string, number> {
      const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
      const rows = db.prepare<{ session_id: string; pending: number }, []>('SELECT session_id, pending FROM sessions').all();
      db.close();

      return Object.fromEntries(rows.map((row) => [row.session_id, row.pending]));
    }

    /** Folds the session cold, from the file, as a new process would. */
    async function cold(log: SessionLog<SqliteStore>, sessionId: string): Promise<RequestInbox> {
      log.evict(sessionId);

      return log.requests(sessionId);
    }

    test('admit writes one admitted record in its own transaction and returns its seq and position', async () => {
      const { log, dir } = fileLog();
      const session = await seeded(log);
      const admitted = await log.admit(session.sessionId, { ...admission('req-1'), delegation: { scopes: ['pay'] }, ephemeral: ['metadata'] });

      expect(admitted).toEqual({
        kind: 'admitted',
        request: { requestId: 'req-1', seq: 4, attempts: 1, input: { kind: 'input', input: 'req-1' }, delegation: { scopes: ['pay'] }, ephemeral: ['metadata'] },
        committed: { slot: 0, position: 3, lineage: expect.any(Number) },
      });
      expect(stored(dir, session.sessionId).at(-1)).toEqual({
        v: 1, seq: 4, epoch: 1, at: 1_700_000_000_000, kind: 'request', op: 'admitted', requestId: 'req-1', sessionId: session.sessionId,
        input: { kind: 'input', input: 'req-1' }, delegation: { scopes: ['pay'] }, ephemeral: ['metadata'],
      });
      expect(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 2 })).toMatchObject({ kind: 'changes', changes: [{ kind: 'records', position: 3, from: 4, to: 4 }] });
      log.store.closeHandles();
      log.evictAll();
      rmSync(dir, { recursive: true, force: true });
    });

    test('admit of a pending id writes nothing and returns pending; of a settled id returns settled with the result', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('owed'));
      await log.settle(session.sessionId, { requestId: 'done', attempt: 1, result: result(session.sessionId, 'paid') });

      expect(await log.admit(session.sessionId, admission('owed'))).toMatchObject({ kind: 'pending', request: { requestId: 'owed', seq: 4, attempts: 1 } });
      expect(await log.admit(session.sessionId, admission('done'))).toEqual({ kind: 'settled', request: { requestId: 'done', seq: 5, attempt: 1, result: result(session.sessionId, 'paid') } });
      expect(await log.store.changes(0, { lineage: await currentLineage(log.store), after: 4 })).toMatchObject({ kind: 'changes', changes: [], cursor: { after: 4 } });
    });

    test('admit during a turn flushes the turn\'s staged rows with it, and the next hydrate folds a contiguous range', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      const writer = (await log.open(session.sessionId))!.writer();
      appendAll(writer, [userText('the opening of a running turn')]);
      const messages = messagesIn(writer.entries);

      const admitted = await log.admit(session.sessionId, admission('next'));
      const page = await log.store.changes(0, { lineage: await currentLineage(log.store), after: 2 });

      expect(admitted).toMatchObject({ kind: 'admitted', request: { seq: 5 } });
      expect(page.kind === 'changes' && page.changes.map((change) => change.kind === 'records' && change.records.map((record) => record.kind))).toEqual([['entry', 'request']]);
      expect((await writer.flush('commit'))).toBeUndefined();
      log.evictAll();
      expect(messagesIn((await log.get(session.sessionId))!.spine)).toEqual(messages);
      expect((await log.requests(session.sessionId)).pending.map((request) => request.requestId)).toEqual(['next']);
    });

    test('attempt writes attempt n+1 and reports attempts; on an id that is not pending it throws', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));

      expect(await log.attempt(session.sessionId, 'req-1')).toEqual({ attempts: 2, committed: { slot: 0, position: 4, lineage: expect.any(Number) } });
      expect(await log.attempt(session.sessionId, 'req-1')).toEqual({ attempts: 3, committed: { slot: 0, position: 5, lineage: expect.any(Number) } });
      expect((await cold(log, session.sessionId)).pending.map((request) => request.attempts)).toEqual([3]);
      await expect(log.attempt(session.sessionId, 'unknown')).rejects.toThrow('not pending');
    });

    test('settle writes one settled record in its own transaction', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));
      const appended = await log.settle(session.sessionId, { requestId: 'req-1', attempt: 1, result: result(session.sessionId, 'failed early') });

      expect(appended).toEqual({ from: 5, to: 5, kinds: ['request'], committed: { slot: 0, position: 4, lineage: expect.any(Number) } });
      expect((await cold(log, session.sessionId))).toEqual({ pending: [], settled: new Map([['req-1', { requestId: 'req-1', seq: 5, attempt: 1, result: result(session.sessionId, 'failed early') }]]) });
      await expect(log.settle(session.sessionId, { requestId: 'req-1', attempt: 1, result: result(session.sessionId, 'again') })).rejects.toThrow('already settled');
    });

    test('halt writes one record that flags every pending request with its seq and reason, settles nothing, and the cursor\'s inbox equals a cold fold', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));
      await log.admit(session.sessionId, admission('req-2'));

      const halted = await log.halt(session.sessionId, { action: 'cancel', reason: 'operator' });
      await log.admit(session.sessionId, admission('req-3'));
      const warm = await log.requests(session.sessionId);
      const flag = { action: 'cancel' as const, seq: 6, reason: 'operator' };

      expect(halted).toEqual({ kind: 'written', claimed: true, seq: 6, committed: { slot: 0, position: 5, lineage: expect.any(Number) } });
      expect(halted).not.toHaveProperty('settled');
      expect(warm.pending.map((request) => [request.requestId, request.halt])).toEqual([['req-1', flag], ['req-2', flag], ['req-3', undefined]]);
      expect(warm.settled.size).toBe(0);
      expect(await cold(log, session.sessionId)).toEqual(warm);
    });

    test('halt during a turn flushes the turn\'s staged rows with it, as admit does', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));
      const writer = (await log.open(session.sessionId))!.writer();
      appendAll(writer, [userText('the opening of a running turn')]);

      await log.halt(session.sessionId, { action: 'cancel' });
      const page = await log.store.changes(0, { lineage: await currentLineage(log.store), after: 3 });

      expect(page.kind === 'changes' && page.changes.map((change) => change.kind === 'records' && change.records.map((record) => record.kind))).toEqual([['entry', 'request']]);
      expect((await writer.flush('commit'))).toBeUndefined();
    });

    test('a halt naming a request the log does not know settles it CANCELLED with the result a turn cancelled before it ran ends with, in one record, and a cold fold agrees', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);

      const halted = await log.halt(session.sessionId, { action: 'cancel', reason: 'operator', requestId: 'r' });
      const page = await log.store.changes(0, { lineage: await currentLineage(log.store), after: 2 });
      const warm = await log.requests(session.sessionId);

      expect(halted).toEqual({ kind: 'written', claimed: true, seq: 4, committed: { slot: 0, position: 3, lineage: expect.any(Number) }, settled: 'r' });
      expect(page.kind === 'changes' && page.changes.map((change) => change.kind === 'records' && change.records.map((record) => record.kind))).toEqual([['request']]);
      expect(warm.settled.get('r')).toEqual({ requestId: 'r', seq: 4, attempt: 1, result: refusedResult(session.sessionId, toRuntimeError(CoreErrors.CANCELLED.create('Turn cancelled: operator'))) });
      expect(warm.pending).toEqual([]);
      expect(await cold(log, session.sessionId)).toEqual(warm);
    });

    test('a halt naming an unknown request over pending ones flags them and settles it in the same append, the halt\'s seq the cut', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));

      const halted = await log.halt(session.sessionId, { action: 'cancel', requestId: 'r' });
      const warm = await log.requests(session.sessionId);

      expect(halted).toEqual({ kind: 'written', claimed: true, seq: 5, committed: { slot: 0, position: 4, lineage: expect.any(Number) }, settled: 'r' });
      expect(warm.pending.map((request) => [request.requestId, request.halt])).toEqual([['req-1', { action: 'cancel', seq: 5 }]]);
      expect(warm.settled.get('r')).toMatchObject({ seq: 6, result: { terminationReason: 'Turn cancelled', error: { code: CoreErrors.CANCELLED.code } } });
      expect(await cold(log, session.sessionId)).toEqual(warm);
    });

    test('a halt naming a settled request with nothing pending is idle and writes nothing', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.settle(session.sessionId, { requestId: 'r', attempt: 1, result: result(session.sessionId, 'done') });
      const head = (await log.store.meta(session.sessionId))!.head;

      expect(await log.halt(session.sessionId, { action: 'cancel', reason: 'operator', requestId: 'r' })).toEqual({ kind: 'idle' });
      expect((await log.store.meta(session.sessionId))!.head).toBe(head);
      expect((await log.settlementOf(session.sessionId, 'r'))?.result).toEqual(result(session.sessionId, 'done'));
    });

    test('after a floor passes a halt\'s settlement, the ledger keeps the id and a turn for it is still refused DUPLICATE_REQUEST', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.halt(session.sessionId, { action: 'cancel', reason: 'operator', requestId: 'r' });

      const appended = await compactPast(log, session, [summaryOf('summary')]);
      const harness = await openHarness({ store: log.store, model: scriptedModel(['never']) });
      const turn = await drain(harness.turn({ input: 'again', sessionId: session.sessionId, ownerId: 'u1', requestId: 'r' }));

      expect(appended.pruned?.below).toBeGreaterThan(4);
      expect((await log.inspect(session.sessionId))!.state!.settledRequests).toEqual(['r']);
      expect(turn).toMatchObject({ outcome: 'failure', error: { code: CoreErrors.DUPLICATE_REQUEST.code } });
    });

    test('save with settle commits the settlement and the state at one position, settlement first', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));

      const appended = await saveWith(log, session, [userText('req-1'), assistantText('done')], { settle: { requestId: 'req-1', attempt: 1, result: result(session.sessionId, 'done') } });

      expect(appended).toEqual({ from: 5, to: 8, kinds: ['entry', 'entry', 'request', 'state'], committed: { slot: 0, position: 4, lineage: expect.any(Number) } });
      expect((await log.requests(session.sessionId)).settled.get('req-1')).toEqual({ requestId: 'req-1', seq: 7, attempt: 1, result: result(session.sessionId, 'done') });
      expect((await cold(log, session.sessionId)).pending).toEqual([]);
    });

    test('after a save whose floor prunes a settlement, requests() still reports the id settled with no result, and the state record carries it in settledRequests', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));
      await saveWith(log, session, [userText('req-1'), assistantText('done')], { settle: { requestId: 'req-1', attempt: 1, result: result(session.sessionId, 'done') } });

      const appended = await compactPast(log, session, [summaryOf('summary')]);

      expect(appended.pruned).toEqual({ below: 10, records: 9 });
      expect((await log.requests(session.sessionId)).settled.get('req-1')).toEqual({ requestId: 'req-1' });
      expect((await log.inspect(session.sessionId))!.state!.settledRequests).toEqual(['req-1']);
      expect((await cold(log, session.sessionId)).settled.get('req-1')).toEqual({ requestId: 'req-1' });
    });

    test('a settlement over the record cap stores the largest copy that fits and names what it left out, and the save commits', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));
      const answer = JSON.stringify({ items: 'x'.repeat(140 * 1024) });
      const whole: TurnResult = { ...result(session.sessionId, answer), structured: JSON.parse(answer) as unknown };

      const appended = await saveWith(log, session, [userText('req-1'), assistantText(answer)], { settle: { requestId: 'req-1', attempt: 1, result: whole } });

      expect(appended).toMatchObject({ kinds: ['entry', 'entry', 'request', 'state'], trimmed: ['structured'] });
      expect((await cold(log, session.sessionId)).settled.get('req-1')).toEqual({ requestId: 'req-1', seq: 7, attempt: 1, result: result(session.sessionId, answer), trimmed: ['structured'] });
    });

    test('a settlement whose text alone is over the cap keeps the head of the text, and stores no action log', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));
      const long: TurnResult = {
        ...result(session.sessionId, 'y'.repeat(300 * 1024)),
        terminationReason: 'cut',
        metadata: { iterations: 1, elapsedMs: 4, actionLog: [{ type: 'model_call', timestamp: 1 }] },
      };

      const appended = await log.settle(session.sessionId, { requestId: 'req-1', attempt: 1, result: long });
      const stored = (await cold(log, session.sessionId)).settled.get('req-1');

      expect(appended.trimmed).toEqual(['text']);
      expect(stored?.result).toEqual({ ...long, text: 'y'.repeat(150 * 1024), metadata: { ...long.metadata, actionLog: [] } });
    });

    test('a structured result the record boundary refuses is left out of the stored copy and named', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));

      const appended = await log.settle(session.sessionId, { requestId: 'req-1', attempt: 1, result: { ...result(session.sessionId, 'done'), structured: new Map([['a', 1]]) } });

      expect(appended.trimmed).toEqual(['structured']);
      expect((await cold(log, session.sessionId)).settled.get('req-1')).toEqual({ requestId: 'req-1', seq: 5, attempt: 1, result: result(session.sessionId, 'done'), trimmed: ['structured'] });
    });

    test('a failed result\'s error is stored with its settlement and read back whole', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));
      const failed: TurnResult = {
        ...result(session.sessionId, ''),
        outcome: 'failure',
        error: { code: 'CANCELLED', message: 'stopped', kind: 'interrupted', reason: 'CANCELLED', scope: 'all', details: { by: 'operator' }, suppressed: [] },
      };

      await log.settle(session.sessionId, { requestId: 'req-1', attempt: 1, result: failed });

      expect((await cold(log, session.sessionId)).settled.get('req-1')?.result).toEqual(failed);
    });

    test('an error whose details the record boundary refuses is stored without them, and named', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));
      const failed: TurnResult = { ...result(session.sessionId, ''), outcome: 'failure', error: { code: 'UNHANDLED', message: 'boom', kind: 'defect', details: { at: new Map() } } };

      const appended = await log.settle(session.sessionId, { requestId: 'req-1', attempt: 1, result: failed });

      expect(appended.trimmed).toEqual(['error']);
      expect((await cold(log, session.sessionId)).settled.get('req-1')?.result?.error).toEqual({ code: 'UNHANDLED', message: 'boom', kind: 'defect' });
    });

    test('a save refused part way stages nothing: the next flush commits only its own rows, and the file folds', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));
      session.sessionState = { blob: 'x'.repeat(300 * 1024) };

      await expect(saveWith(log, session, [userText('req-1'), assistantText('done')], { settle: { requestId: 'req-1', attempt: 1, result: result(session.sessionId, 'done') } })).rejects.toMatchObject({ code: 'RECORD_TOO_LARGE' });
      const settled = await log.settle(session.sessionId, { requestId: 'req-1', attempt: 1, result: result(session.sessionId, 'failed') });
      log.evictAll();

      expect(settled).toMatchObject({ from: 5, to: 5, kinds: ['request'] });
      expect(messagesIn((await log.get(session.sessionId))!.spine)).toEqual([userText('hi'), assistantText('hello')]);
      expect((await log.requests(session.sessionId)).settled.get('req-1')?.result?.text).toBe('failed');
    });

    test('an append refused over the record cap stages nothing', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      const writer = (await log.open(session.sessionId))!.writer();

      expect(() => appendAll(writer, [userText('x'.repeat(300 * 1024))])).toThrow();
      expect(messagesIn(writer.entries)).toEqual([userText('hi'), assistantText('hello')]);
      expect(await log.admit(session.sessionId, admission('next'))).toMatchObject({ kind: 'admitted', request: { seq: 4 } });
      log.evictAll();
      expect(messagesIn((await log.get(session.sessionId))!.spine)).toEqual([userText('hi'), assistantText('hello')]);
    });

    test('the ledger keeps the most recent 64 ids in seq order and forgets the oldest', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);

      for (let i = 0; i < REMEMBERED_SETTLEMENTS + 6; ++i) {
        await log.settle(session.sessionId, { requestId: `req-${i}`, attempt: 1, result: result(session.sessionId, `r${i}`) });
      }

      await compactPast(log, session, [summaryOf('summary')]);
      const ledger = (await log.inspect(session.sessionId))!.state!.settledRequests!;

      expect(ledger).toHaveLength(REMEMBERED_SETTLEMENTS);
      expect(ledger[0]).toBe('req-6');
      expect(ledger.at(-1)).toBe(`req-${REMEMBERED_SETTLEMENTS + 5}`);
      expect((await cold(log, session.sessionId)).settled.has('req-5')).toBe(false);
      expect((await cold(log, session.sessionId)).settled.has('req-6')).toBe(true);
    });

    test('a settlement leaves the resident cursor when the ledger forgets it', async () => {
      const store = sqliteStore({ dir: ':memory:' });
      const log = new SessionLog(store);
      const session = await seeded(log);

      for (let i = 0; i < REMEMBERED_SETTLEMENTS + 6; ++i) {
        await log.settle(session.sessionId, { requestId: `req-${i}`, attempt: 1, result: result(session.sessionId, `r${i}`) });
      }

      await compactPast(log, session, [summaryOf('summary')]);
      const settled = (await log.requests(session.sessionId)).settled;

      expect(settled.has('req-5')).toBe(false);
      expect(settled.get('req-6')).toEqual({ requestId: 'req-6' });
      expect(settled.size).toBe(REMEMBERED_SETTLEMENTS);
      expect(settled).toEqual((await new SessionLog(store).requests(session.sessionId)).settled);
    });

    test('the resident inbox equals a refold after every compacting save', async () => {
      const store = sqliteStore({ dir: ':memory:' });
      const log = new SessionLog(store);
      const session = await seeded(log);

      for (let round = 0; round < 4; ++round) {
        for (let i = 0; i < 50; ++i) {
          await log.settle(session.sessionId, { requestId: `r${round}-${i}`, attempt: 1, result: result(session.sessionId, `r${i}`) });
        }

        await compactPast(log, session, [summaryOf(`summary ${round}`)]);
        const resident = await log.requests(session.sessionId);

        expect(resident).toEqual(await new SessionLog(store).requests(session.sessionId));
        expect(resident).toEqual((await new SessionLog(store).inspect(session.sessionId))!.requests);
      }
    });

    /**
     * `X` falls off the latest ledger while an older `state` record that still names it stays in
     * range: `P`'s admission pins the first compacting save's floor below 70 later settlements.
     */
    async function forgottenByTheLatestLedger(log: SessionLog<SqliteStore>): Promise<SessionData> {
      const session = await seeded(log);
      await log.settle(session.sessionId, { requestId: 'X', attempt: 1, result: result(session.sessionId, 'x') });
      await log.admit(session.sessionId, admission('P'));

      for (let i = 0; i < REMEMBERED_SETTLEMENTS + 6; ++i) {
        await log.settle(session.sessionId, { requestId: `req-${i}`, attempt: 1, result: result(session.sessionId, `r${i}`) });
      }

      await compactPast(log, session, [summaryOf('summary')]);
      await log.settle(session.sessionId, { requestId: 'P', attempt: 1, result: result(session.sessionId, 'p') });
      await saveWith(log, session, [userText('more'), assistantText('ok')]);

      return session;
    }

    test('an id an older in-range state record remembered and the latest forgot is forgotten, resident and cold', async () => {
      const store = sqliteStore({ dir: ':memory:' });
      const log = new SessionLog(store);
      const { sessionId } = await forgottenByTheLatestLedger(log);

      for (const settled of [(await log.requests(sessionId)).settled, (await new SessionLog(store).requests(sessionId)).settled]) {
        expect(settled.has('X')).toBe(false);
        expect(settled.get('P')?.result).toEqual(result(sessionId, 'p'));
        expect(settled.size).toBe(REMEMBERED_SETTLEMENTS + 1);
      }

      expect((await log.inspect(sessionId))!.state!.settledRequests![0]).toBe('req-6');
    });

    test('a retry of an id the latest ledger forgot is admitted, settles and folds clean', async () => {
      const store = sqliteStore({ dir: ':memory:' });
      const log = new SessionLog(store);
      const { sessionId } = await forgottenByTheLatestLedger(log);

      expect(await log.admit(sessionId, admission('X'))).toMatchObject({ kind: 'admitted', request: { requestId: 'X' } });
      expect((await new SessionLog(store).requests(sessionId)).pending.map((request) => request.requestId)).toEqual(['X']);

      const { from } = await log.settle(sessionId, { requestId: 'X', attempt: 1, result: result(sessionId, 'again') });
      const settled = { requestId: 'X', seq: from, attempt: 1, result: result(sessionId, 'again') };

      expect((await log.requests(sessionId)).settled.get('X')).toEqual(settled);
      expect((await new SessionLog(store).requests(sessionId)).settled.get('X')).toEqual(settled);
      expect((await new SessionLog(store).inspect(sessionId))!.requests.settled.get('X')).toEqual(settled);
    });

    test('sessions.pending is right after every admission, attempt and settlement, and pendingSessions lists exactly the sessions with pending work', async () => {
      const { log, dir } = fileLog();
      const [busy, idle, done] = [await seeded(log, 'a'), await seeded(log, 'b'), await seeded(log, 'c')];
      const transactions: Array<[() => Promise<unknown>, number, number]> = [
        [function () { return log.admit(busy.sessionId, admission('one')); }, 1, 0],
        [function () { return log.admit(busy.sessionId, admission('two')); }, 2, 0],
        [function () { return log.attempt(busy.sessionId, 'two'); }, 2, 0],
        [function () { return log.admit(done.sessionId, admission('three')); }, 2, 1],
        [function () { return log.settle(done.sessionId, { requestId: 'three', attempt: 1, result: result(done.sessionId, 'x') }); }, 2, 0],
        [function () { return log.save(busy, { settle: { requestId: 'two', attempt: 2, result: result(busy.sessionId, 'y') } }); }, 1, 0],
        [function () { return log.settle(busy.sessionId, { requestId: 'one', attempt: 1, result: result(busy.sessionId, 'x') }); }, 0, 0],
        [function () { return log.admit(busy.sessionId, admission('four')); }, 1, 0],
      ];

      for (const [write, busyPending, donePending] of transactions) {
        await write();

        expect(pendingColumn(dir)).toEqual({ [busy.sessionId]: busyPending, [idle.sessionId]: 0, [done.sessionId]: donePending });
      }

      expect(await log.store.pendingSessions(0)).toEqual([busy.sessionId]);
      await expect(log.store.pendingSessions(1)).rejects.toThrow('Invalid slot');
      log.store.closeHandles();
      log.evictAll();
      rmSync(dir, { recursive: true, force: true });
    });

    test('a retry in a fork of a request its parent settled answers as the fork, with no action log', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));
      const answered: TurnResult = { ...result(session.sessionId, 'paid'), metadata: { iterations: 1, elapsedMs: 4, actionLog: [{ type: 'model_call', timestamp: 1 }] } };
      const appended = await log.settle(session.sessionId, { requestId: 'req-1', attempt: 1, result: answered });
      const forkId = await log.fork(session.sessionId, appended.to);

      const retried = await log.admit(forkId, admission('req-1'));

      expect(retried.kind).toBe('settled');
      expect(retried.kind === 'settled' && retried.request.result).toEqual({ ...answered, sessionId: forkId, metadata: { ...answered.metadata, actionLog: [] } });
    });

    test('a fork of a session with a pending request has an empty inbox and pending 0', async () => {
      const { log, dir } = fileLog();
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('owed'));
      await log.attempt(session.sessionId, 'owed');
      const forkId = (await log.fork(session.sessionId, 5));

      expect((await cold(log, forkId))).toEqual({ pending: [], settled: new Map() });
      expect((await cold(log, session.sessionId)).pending.map((request) => request.requestId)).toEqual(['owed']);
      expect(pendingColumn(dir)).toEqual({ [session.sessionId]: 1, [forkId]: 0 });
      log.store.closeHandles();
      log.evictAll();
      rmSync(dir, { recursive: true, force: true });
    });

    test('every record written by this kernel carries v 1', async () => {
      const { log, dir } = fileLog();
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('req-1'));
      await log.attempt(session.sessionId, 'req-1');
      await saveWith(log, session, [userText('req-1'), assistantText('done')], { settle: { requestId: 'req-1', attempt: 2, result: result(session.sessionId, 'done') } });

      expect(new Set(stored(dir, session.sessionId).map((record) => record.v))).toEqual(new Set([SESSION_RECORD_VERSION]));
      expect(SESSION_RECORD_VERSION).toBe(1);
      log.store.closeHandles();
      log.evictAll();
      rmSync(dir, { recursive: true, force: true });
    });

    test('requests() on a cold session is the fold\'s projection; on a resident one it follows staged rows', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.admit(session.sessionId, admission('a'));
      await log.admit(session.sessionId, admission('b'));
      await log.settle(session.sessionId, { requestId: 'a', attempt: 1, result: result(session.sessionId, 'x') });
      const resident = (await log.requests(session.sessionId));

      expect(resident.pending.map((request) => request.requestId)).toEqual(['b']);
      expect(resident).toEqual((await log.inspect(session.sessionId))!.requests);
      expect((await cold(log, session.sessionId))).toEqual(resident);
    });

    test('a request record is read from the change feed as a record of its change', async () => {
      const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
      const session = await seeded(log);
      await log.settle(session.sessionId, { requestId: 'req-1', attempt: 1, result: result(session.sessionId, 'paid') });
      const page = await log.store.changes(0, { lineage: await currentLineage(log.store), after: 2 });

      expect(page.kind === 'changes' && page.changes).toEqual([{
        kind: 'records', position: 3, sessionId: session.sessionId, at: expect.any(Number), from: 4, to: 4,
        records: [{ v: 1, seq: 4, epoch: 1, at: expect.any(Number), kind: 'request', op: 'settled', requestId: 'req-1', attempt: 1, result: { text: 'paid', stopReason: 'finished', outcome: 'success', metadata: { iterations: 1, elapsedMs: 4 } } }],
      }]);
    });
  });
});

describe('SessionLog over a store it does not know', () => {
  async function opened(log: SessionLog, ownerId = 'u1'): Promise<SessionData> {
    const { session } = await log.create('agent', ownerId);
    await saveWith(log, session, [userText('hi'), assistantText('hello')]);

    return session;
  }

  test('save commits the turn and reads nothing back: the cursor is trusted', async () => {
    const store = memoryStore();
    const log = new SessionLog(store);
    const { session } = await log.create('agent', 'u1');
    const read = spyOn(store, 'read');
    await saveWith(log, session, [userText('hi'), assistantText('hello')]);

    expect(read).not.toHaveBeenCalled();
    expect((await store.meta(session.sessionId))?.head).toBe(3);
  });

  test('saving a live cursor computes retention without walking old entries', async () => {
    const log = new SessionLog(memoryStore());
    const session = await opened(log);
    const open = (await log.open(session.sessionId))!;
    const entries = open.writer().entries;
    const first = entries[0]!;
    let reads = 0;
    Object.defineProperty(entries, 0, { configurable: true, get() {
      ++reads;

      return first;
    } });

    await open.save(open.session);
    await open.release();

    expect(reads).toBe(0);
  });

  test('the resident cursors never pass maxResidentSessions, and the least recently used session is the one dropped', async () => {
    const log = new SessionLog(memoryStore(), { maxResidentSessions: 2 });
    const a = await opened(log);
    const b = await opened(log);
    await log.get(a.sessionId);
    const c = await opened(log);

    expect(log.residentCursors).toBe(2);
    expect((await log.get(a.sessionId))?.spine).toEqual(a.spine);
    expect(log.residentCursors).toBe(2);
    expect((await log.get(b.sessionId))?.spine).toEqual(b.spine);
    expect((await log.get(c.sessionId))?.spine).toEqual(c.spine);
    expect(log.residentCursors).toBe(2);
  });

  test('a session a turn holds open stays resident while others come and go, and is evictable again once released', async () => {
    const log = new SessionLog(memoryStore(), { maxResidentSessions: 1 });
    const held = await opened(log);
    const open = (await log.open(held.sessionId))!;
    await opened(log);
    await opened(log);

    expect(log.residentCursors).toBe(2);
    expect(open.actionExecution()).toEqual({ kind: 'idle' });

    open.release();
    open.release();
    log.evict(held.sessionId);

    expect(log.residentCursors).toBe(1);
  });

  test('more sessions open at once than maxResidentSessions all stay open: the bound counts idle cursors only', async () => {
    const log = new SessionLog(memoryStore(), { maxResidentSessions: 1 });
    const sessions = await Promise.all([1, 2, 3].map(function () { return opened(log); }));
    const opens = await Promise.all(sessions.map(function (session) { return log.open(session.sessionId); }));

    expect(log.residentCursors).toBe(3);

    for (const open of opens) {
      appendAll(open!.writer(), [userText('more')]);
      await log.save(open!.session);
    }

    expect(opens.map(function (open) { return open!.actionExecution(); })).toEqual([{ kind: 'idle' }, { kind: 'idle' }, { kind: 'idle' }]);

    for (const open of opens) {
      open!.release();
    }

    expect(log.residentCursors).toBe(1);
  });

  test('a release costs the same however many sessions are held: trim counts idle cursors, it does not walk them', async () => {
    async function perRelease(held: number): Promise<number> {
      const log = new SessionLog(memoryStore());
      const sessions = await Promise.all(Array.from({ length: held }, function (_, i) { return log.create('agent', `u${i}`).then(function (created) { return created.session; }); }));
      const opens = await Promise.all(sessions.map(function (session) { return log.open(session.sessionId); }));
      const released = opens.slice(0, 1_000);
      // A release is ~0.1 µs, so one collection of the setup's garbage would outweigh the loop it lands in.
      Bun.gc(true);
      const started = performance.now();

      for (const open of released) {
        open!.release();
      }

      return (performance.now() - started) / released.length;
    }

    const small = Math.min(await perRelease(2_000), await perRelease(2_000), await perRelease(2_000));
    const large = Math.min(await perRelease(16_000), await perRelease(16_000), await perRelease(16_000));

    // A walk of the map makes the ratio about 8.
    expect(large / small).toBeLessThan(3);
  });

  test('a session deleted while a turn holds it leaves the held count true: the bound still evicts idle cursors', async () => {
    const log = new SessionLog(memoryStore(), { maxResidentSessions: 1 });
    const doomed = await opened(log);
    const open = (await log.open(doomed.sessionId))!;
    await log.delete(doomed.sessionId);
    open.release();
    await opened(log);
    await opened(log);

    expect(log.residentCursors).toBe(1);
  });

  test('a turn with a tool call over a session that already holds entries builds no chat message for a model that reads none', async () => {
    const store = memoryStore();
    const probe = createExecutable({ name: 'probe', kind: 'action', description: 'Probes.', schema: z.object({}), execute: () => 'probed' });
    const model = asModel({ ...stateless, decide: async function* (ask): AsyncGenerator<never, Decision> {
      return ask.iteration === 1 ? { kind: 'act', actions: [{ name: 'probe', input: {} }] } : { kind: 'finish', text: 'done' };
    } }, { id: 'rules:probe', name: 'probe' });
    const first = await drain((await openHarness({ store, model, executables: [probe] })).turn({ input: 'go', ownerId: 'u1' }));
    const cold = await openHarness({ store, model, executables: [probe] });
    let again: TurnResult | undefined;

    expect(await messagesBuiltDuring(async () => {
      again = await drain(cold.turn({ input: 'again', sessionId: first.sessionId, ownerId: 'u1' }));
    })).toBe(0);
    expect(again?.outcome).toBe('success');
  });

  test('a resident session is read without the store: its title and last activity stay current', async () => {
    const store = memoryStore();
    const log = new SessionLog(store);
    const session = await opened(log);
    await log.get(session.sessionId);
    const metas = spyOn(store, 'meta');

    await log.updateTitle(session.sessionId, 'renamed');
    await saveWith(log, session, [userText('again')]);
    const read = await log.get(session.sessionId);
    const open = (await log.open(session.sessionId))!;
    open.release();

    expect(metas).not.toHaveBeenCalled();
    expect(read?.title).toBe('renamed');
    expect(read?.lastActivity).toBe((await store.meta(session.sessionId))!.lastActivity);
  });

  test('evict and evictAll pass over a session a turn holds open', async () => {
    const log = new SessionLog(memoryStore());
    const held = await opened(log);
    const idle = await opened(log);
    const open = (await log.open(held.sessionId))!;

    log.evict(held.sessionId);
    log.evictAll();

    expect(log.residentCursors).toBe(1);

    open.release();
    log.evict(held.sessionId);

    expect(log.residentCursors).toBe(0);
    expect((await log.get(idle.sessionId))?.spine).toEqual(idle.spine);
  });

  test('maxResidentSessions must be a positive integer', () => {
    expect(() => new SessionLog(memoryStore(), { maxResidentSessions: 0 })).toThrow('maxResidentSessions');
  });

  test('a writer that lost the race is refused with SESSION_WRITE_CONFLICT, drops its cursor, and the next read folds what won', async () => {
    const store = memoryStore();
    const first = new SessionLog(store);
    const second = new SessionLog(store);
    const { session } = await first.create('agent', 'u1');
    // Both hold the same epoch, so ownership does not tell them apart and the head has to.
    const shared = await store.claim(session.sessionId);
    spyOn(store, 'claim').mockResolvedValue(shared);
    const loser = (await first.open(session.sessionId))!;
    appendAll(loser.writer(), [userText('hi'), assistantText('hello')]);
    await loser.save(session);
    const rival = (await second.get(session.sessionId))!;
    await saveWith(second, rival, [userText('from the rival')]);

    appendAll(loser.writer(), [userText('from the loser')]);
    await expect(loser.save(session)).rejects.toMatchObject({ code: CoreErrors.SESSION_WRITE_CONFLICT.code });

    expect(first.residentCursors).toBe(0);
    expect(messagesIn((await first.get(session.sessionId))!.spine)).toEqual([userText('hi'), assistantText('hello'), userText('from the rival')]);
  });

  test('the unanswered calls are classified from the resident spine, with the intents the log has staged', async () => {
    const log = new SessionLog(memoryStore());
    const { session } = await log.create('agent', 'u1');
    const held = (await log.open(session.sessionId))!;
    const writer = held.writer();
    appendAll(writer, [userText('go'), toolCall('t1')]);
    const callId = writer.final()!.id;

    expect(held.actionExecution()).toEqual({ kind: 'outstanding', neverStarted: ['t1'], outcomeUnknown: [] });

    writer.actionIntent(callId, ['t1']);

    expect(held.actionExecution()).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['t1'] });
    await writer.flush('commit');
    await held.release();
    log.evict(session.sessionId);
    await log.get(session.sessionId);

    expect((await log.open(session.sessionId))!.actionExecution()).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['t1'] });
  });
});

/** The code and `details.reason` together, so a writer's refusal and a fold's compare as one string. */
function refusalOf(run: () => unknown): string {
  try {
    run();
  }
  catch (error) {
    return isRokeError(error) ? `${error.code}/${String(error.details.reason)}` : `not-an-RokeError: ${String(error)}`;
  }

  return 'no-throw';
}

/** What a fold of the store refuses once `body` is recorded past its head. */
async function foldRefusal(log: SessionLog, sessionId: string, body: object): Promise<string> {
  const read = (await log.store.read(sessionId))!;
  const seq = read.head + 1;
  const records = [...read.rows.map((row) => parseSessionRecord(JSON.parse(row.stored))), parseSessionRecord({ v: SESSION_RECORD_VERSION, seq, epoch: 1, at: 0, ...body })];

  return refusalOf(() => foldSessionRecords({ records, head: seq, retainedFromSeq: read.floor, sessionId }));
}

describe('compaction', () => {
  const REASON = 'compaction (test)';
  const spine = [userText('a'), assistantText('b'), userText('c'), assistantText('d')];

  /** A writer over a flushed spine of `messages`: entry `i + 1` is `messages[i]`. */
  async function appended<S extends RecordStore>(store: S, messages: readonly Message[] = spine, index: OpenOptions['index'] = stringWords): Promise<{ log: SessionLog<S>; sessionId: string; writer: SessionWriter }> {
    const log = new SessionLog(store);
    const { session } = await log.create('agent', 'u1');
    const writer = (await log.open(session.sessionId, { index }))!.writer();

    appendAll(writer, messages);
    await writer.flush('commit');

    return { log, sessionId: session.sessionId, writer };
  }

  /** Entries as ids and seqs, which is how the writer's spine and the store's fold are compared. */
  function refsOf(entries: readonly SpineEntry[]): Array<{ id: string; seq: number }> {
    return entries.map((entry) => ({ id: entry.id, seq: entry.seq }));
  }

  /** The fold of the store, spelled as the writer's spine is. */
  async function folded(log: SessionLog, sessionId: string): Promise<Array<{ id: string; seq: number }>> {
    return refsOf((await log.inspect(sessionId))!.entries);
  }

  /** About a kilobyte. */
  function kilobyte(i: number): Summary {
    return summaryOf(`${i} ${'k'.repeat(1_024)}`);
  }

  /** Whether `ids` run `<from>.0, <from>.1, …` and restart at `.0` each time the seq moves on by one, ending at `to`. */
  function mintedInOrder(ids: readonly string[], from: number, to: number): boolean {
    let seq = from;
    let index = 0;

    for (const id of ids) {
      if (id === `${seq + 1}.0`) {
        seq += 1;
        index = 0;
      }

      if (id !== `${seq}.${index}`) {
        return false;
      }

      index += 1;
    }

    return seq === to;
  }

  test('a drop stages one compaction and the survivors keep their ids and seqs', async () => {
    const { log, sessionId, writer } = await appended(sqliteStore({ dir: ':memory:' }));

    expect(writer.compaction({ drop: ['1', '2'] }, REASON)).toEqual({ kind: 'staged', records: 1 });
    expect((await writer.flush('commit'))?.kinds).toEqual(['compaction']);
    expect(refsOf(writer.entries)).toEqual([{ id: '3', seq: 3 }, { id: '4', seq: 4 }]);
    expect(await folded(log, sessionId)).toEqual(refsOf(writer.entries));
    expect(messagesIn((await log.inspect(sessionId))!.entries)).toEqual(spine.slice(2));
  });

  test('an insert before an entry mints <seq>.<i>, and two groups share one counter', async () => {
    const { log, sessionId, writer } = await appended(sqliteStore({ dir: ':memory:' }));

    writer.compaction({ insert: [{ before: '3', summaries: [summaryOf('s'), summaryOf('t')] }] }, REASON);
    await writer.flush('commit');

    expect(writer.entries.map((entry) => entry.id)).toEqual(['1', '2', '5.0', '5.1', '3', '4']);
    expect(refsOf(writer.entries)[2]).toEqual({ id: '5.0', seq: 5 });

    writer.compaction({ insert: [{ before: '2', summaries: [summaryOf('w'), summaryOf('x')] }, { before: '4', summaries: [summaryOf('y'), summaryOf('z')] }] }, REASON);
    await writer.flush('commit');

    expect(writer.entries.map((entry) => entry.id)).toEqual(['1', '6.0', '6.1', '2', '5.0', '5.1', '3', '6.2', '6.3', '4']);
    expect(await folded(log, sessionId)).toEqual(refsOf(writer.entries));
    expect(messagesIn((await log.inspect(sessionId))!.entries).map((message) => message.content[0])).toEqual(['a', 'w', 'x', 'b', 's', 't', 'c', 'y', 'z', 'd'].map((text) => ({ type: 'text', text })));
  });

  test('an operation over the record cap is split into records, in order, each minting its own ids', async () => {
    const { log, sessionId, writer } = await appended(sqliteStore({ dir: ':memory:' }));
    const inserted = Array.from({ length: 600 }, (_, i) => kilobyte(i));

    const outcome = writer.compaction({ drop: ['1', '2'], insert: [{ before: '3', summaries: inserted }] }, REASON);
    const flushed = (await writer.flush('commit'))!;

    expect(outcome.kind === 'staged' ? outcome.records : 0).toBeGreaterThan(1);
    expect(flushed.kinds).toEqual(Array.from({ length: flushed.to - flushed.from + 1 }, () => 'compaction'));
    expect(mintedInOrder(writer.entries.slice(0, -2).map((entry) => entry.id), flushed.from, flushed.to)).toBe(true);
    expect(await folded(log, sessionId)).toEqual(refsOf(writer.entries));
    const entries = (await log.inspect(sessionId))!.entries;

    expect(entries.slice(0, -2).map((entry) => entry.body)).toEqual(inserted.map((summary) => summary.body));
    expect(messagesIn(entries.slice(-2))).toEqual([spine[2]!, spine[3]!]);
  });

  test('a summary no split can hold is refused with the boundary\'s error and stages nothing', async () => {
    const { log, sessionId, writer } = await appended(sqliteStore({ dir: ':memory:' }));
    const before = refsOf(writer.entries);

    const outcome = writer.compaction({ drop: ['1'], insert: [{ before: '3', summaries: [summaryOf('x'.repeat(300 * 1024))] }] }, REASON);

    expect(outcome).toMatchObject({ kind: 'refused', error: { code: 'RECORD_TOO_LARGE' } });
    expect(refsOf(writer.entries)).toEqual(before);
    expect(await writer.flush('commit')).toBeUndefined();
    expect(await log.admit(sessionId, { requestId: 'next', input: { kind: 'input', input: 'next' } })).toMatchObject({ kind: 'admitted', request: { seq: 5 } });
    expect((await log.store.read(sessionId))!.rows.map((row) => row.kind)).toEqual(['entry', 'entry', 'entry', 'entry', 'request']);
  });

  test('an op naming no live entry is refused with the code and reason a fold of it gives, and stages nothing', async () => {
    const { log, sessionId, writer } = await appended(sqliteStore({ dir: ':memory:' }));
    const ops: CompactionOp[] = [
      { drop: ['2', '2'] },
      { drop: ['9'] },
      { insert: [{ before: '9', summaries: [summaryOf('x')] }] },
      { drop: ['2'], insert: [{ before: '2', summaries: [summaryOf('x')] }] },
      { insert: [{ before: 'end', summaries: [summaryOf('x')] }] },
    ];

    for (const op of ops) {
      expect(refusalOf(() => writer.compaction(op, REASON))).toBe('SESSION_LOG_CORRUPT/unknown-entry-id');
      expect(await foldRefusal(log, sessionId, { kind: 'compaction', reason: REASON, ...op })).toBe('SESSION_LOG_CORRUPT/unknown-entry-id');
    }

    // Worded as the refusal it is, so nobody reads it as a corrupt store.
    expect(() => writer.compaction(ops[1]!, REASON)).toThrow('refused: the record would leave the log unfoldable (unknown-entry-id)');
    expect(writer.entries.map((entry) => entry.id)).toEqual(['1', '2', '3', '4']);
    expect(await writer.flush('commit')).toBeUndefined();
  });

  test('an end insert is legal once the drops empty the spine', async () => {
    const { log, sessionId, writer } = await appended(sqliteStore({ dir: ':memory:' }), [userText('a')]);

    expect(writer.compaction({ drop: ['1'], insert: [{ before: 'end', summaries: [summaryOf('x')] }] }, REASON)).toEqual({ kind: 'staged', records: 1 });
    await writer.flush('commit');

    expect(writer.entries.map((entry) => entry.id)).toEqual(['2.0']);
    expect(await folded(log, sessionId)).toEqual(refsOf(writer.entries));
  });

  test('an op naming a pinned entry is refused at stage and by a fold of it, and stages nothing', async () => {
    const { log, sessionId, writer } = await appended(sqliteStore({ dir: ':memory:' }));
    const op: CompactionOp = { drop: ['4'] };

    expect(refusalOf(() => writer.compaction(op, REASON))).toBe('SESSION_LOG_CORRUPT/compaction-names-pinned');
    expect(await foldRefusal(log, sessionId, { kind: 'compaction', reason: REASON, ...op })).toBe('SESSION_LOG_CORRUPT/compaction-names-pinned');
    expect(writer.entries.map((entry) => entry.id)).toEqual(['1', '2', '3', '4']);
    expect(await writer.flush('commit')).toBeUndefined();
  });

  test('the commit retires a dropped entry\'s text and indexes an inserted summary under its id, leaving survivors indexed once', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
    const path = join(dir, 'slot-0000.db');
    const { log, sessionId, writer } = await appended(sqliteStore({ dir, slots: 1 }), [userText('lisbon trams'), assistantText('porto weather'), userText('faro beaches'), assistantText('braga churches')]);
    log.store.closeHandles();

    expect(textRowCounts(path, sessionId)).toEqual({ 1: 1, 2: 1, 3: 1, 4: 1 });

    writer.compaction({ drop: ['1', '2'], insert: [{ before: '3', summaries: [summaryOf('coimbra library')] }] }, REASON);
    await writer.flush('commit');
    log.store.closeHandles();

    expect(textRowCounts(path, sessionId)).toEqual({ 3: 1, 4: 1, '5.0': 1 });
    expect(await log.search(sessionId, 'lisbon')).toEqual([]);
    expect(await log.search(sessionId, 'porto')).toEqual([]);
    expect((await log.search(sessionId, 'faro')).map((hit) => hit.id)).toEqual(['3']);
    expect((await log.search(sessionId, 'coimbra')).map((hit) => hit.id)).toEqual(['5.0']);
    expect((await log.search(sessionId, 'braga')).map((hit) => hit.id)).toEqual(['4']);
    log.store.closeHandles();
    rmSync(dir, { recursive: true, force: true });
  });

  test('an inserted summary is indexed from its folded entry, and a kept entry is not asked again', async () => {
    const asked: SpineEntry[] = [];
    function noted(entry: SpineEntry): string | undefined {
      asked.push(entry);

      return entry.kind === 'summary' ? (entry.body as { readonly note: string }).note : stringWords(entry);
    }
    const { log, sessionId, writer } = await appended(sqliteStore({ dir: ':memory:' }), [userText('lisbon trams'), assistantText('porto weather'), userText('faro beaches'), assistantText('braga churches')], noted);
    asked.length = 0;

    writer.compaction({ drop: ['1', '2'], insert: [{ before: '3', summaries: [summaryOf({ note: 'coimbra library' }), summaryOf({ note: 'evora temple' })] }] }, REASON);
    await writer.flush('commit');

    expect(asked).toEqual([writer.entries[0]!, writer.entries[1]!]);
    expect(asked.map((entry) => ({ id: entry.id, kind: entry.kind }))).toEqual([{ id: '5.0', kind: 'summary' }, { id: '5.1', kind: 'summary' }]);
    expect(await log.search(sessionId, 'coimbra')).toEqual([{ seq: 5, id: '5.0', kind: 'summary', snippet: 'coimbra library' }]);
    expect((await log.search(sessionId, 'evora')).map((hit) => hit.id)).toEqual(['5.1']);
    expect((await log.search(sessionId, 'faro')).map((hit) => hit.id)).toEqual(['3']);
  });

  test('over memoryStore: drop, insert and a refusal each fold as the writer says', async () => {
    const { log, sessionId, writer } = await appended(memoryStore());

    writer.compaction({ drop: ['1', '2'] }, REASON);
    writer.compaction({ insert: [{ before: '4', summaries: [summaryOf('s'), summaryOf('t')] }] }, REASON);

    expect(writer.compaction({ insert: [{ before: '4', summaries: [summaryOf('x'.repeat(300 * 1024))] }] }, REASON)).toMatchObject({ kind: 'refused', error: { code: 'RECORD_TOO_LARGE' } });
    expect((await writer.flush('commit'))?.kinds).toEqual(['compaction', 'compaction']);
    expect(refsOf(writer.entries)).toEqual([{ id: '3', seq: 3 }, { id: '6.0', seq: 6 }, { id: '6.1', seq: 6 }, { id: '4', seq: 4 }]);
    expect(await folded(log, sessionId)).toEqual(refsOf(writer.entries));
    expect(messagesIn((await log.inspect(sessionId))!.entries)).toEqual([spine[2]!, userText('s'), userText('t'), spine[3]!]);
  });
});

describe('actionIntent', () => {
  test('naming an entry the spine does not hold throws and stages nothing', async () => {
    const log = new SessionLog(memoryStore());
    const { session } = await log.create('agent', 'u1');
    const open = (await log.open(session.sessionId))!;
    const writer = open.writer();
    appendAll(writer, [userText('go')]);
    await writer.flush('commit');

    expect(() => writer.actionIntent('9', ['t1'])).toThrow('"9"');
    expect(await writer.flush('commit')).toBeUndefined();
    await open.release();
  });

  test('an anchor that is not the calls\' decision is refused with the code and reason a fold of it gives, and stages nothing', async () => {
    const log = new SessionLog(memoryStore());
    const { session } = await log.create('agent', 'u1');
    const open = (await log.open(session.sessionId))!;
    const writer = open.writer();
    appendAll(writer, [userText('go'), toolCall('t1')]);
    const calls = writer.final()!;
    const answer = writer.answer(resultBlock('t1'));
    await writer.flush('commit');
    const intents = [{ anchor: answer.id, actionIds: ['t1'] }, { anchor: calls.id, actionIds: ['t2'] }];

    for (const { anchor, actionIds } of intents) {
      expect(refusalOf(() => writer.actionIntent(anchor, actionIds))).toBe('SESSION_LOG_CORRUPT/intent-anchor-invalid');
      expect(await foldRefusal(log, session.sessionId, { kind: 'action-intent', anchor, actionIds })).toBe('SESSION_LOG_CORRUPT/intent-anchor-invalid');
    }

    expect(await writer.flush('commit')).toBeUndefined();
    await open.release();
  });
});

describe('create with a handle', () => {
  function namedLog(): SessionLog<SqliteStore> {
    return new SessionLog(sqliteStore({ dir: ':memory:' }));
  }

  async function idsOf(log: SessionLog<SqliteStore>, ownerId: string): Promise<string[]> {
    return (await log.listByOwner(ownerId)).sessions.map((session) => session.sessionId);
  }

  test('without a handle every create mints a new id and reports created', async () => {
    const log = namedLog();
    const first = await log.create('agent', 'ada');
    const second = await log.create('agent', 'ada');

    expect([first.created, second.created]).toEqual([true, true]);
    expect(second.session.sessionId).not.toBe(first.session.sessionId);
  });

  test('the same owner and handle reach one session: the second create writes nothing and returns the held spine', async () => {
    const log = namedLog();
    const first = await log.create('agent', 'ada', { handle: 'thread-1' });
    await saveWith(log, first.session, [userText('hi'), assistantText('hello')]);
    const again = await log.create('agent', 'ada', { handle: 'thread-1' });

    expect(first.created).toBe(true);
    expect(first.session.sessionId).toBe(namedSessionId('ada', 'thread-1', 1));
    expect(again.created).toBe(false);
    expect(again.session.sessionId).toBe(first.session.sessionId);
    expect(messagesIn(again.session.spine)).toEqual([userText('hi'), assistantText('hello')]);
    expect(await idsOf(log, 'ada')).toEqual([first.session.sessionId]);
  });

  test('two concurrent creates with the same owner and handle resolve to one id, and one of them wrote it', async () => {
    const log = namedLog();
    const results = await Promise.all([log.create('agent', 'ada', { handle: 'thread-1' }), log.create('agent', 'ada', { handle: 'thread-1' })]);

    expect(results[0].session.sessionId).toBe(results[1].session.sessionId);
    expect(results.map((result) => result.created).sort()).toEqual([false, true]);
    expect(await idsOf(log, 'ada')).toEqual([results[0].session.sessionId]);
  });

  test('a create that finds the session returns its held agent, not the one asked for', async () => {
    const log = namedLog();
    await log.create('a1', 'ada', { handle: 'thread-1' });
    const again = await log.create('a2', 'ada', { handle: 'thread-1' });

    expect(again.created).toBe(false);
    expect(again.session.harnessId).toBe('a1');
  });

  test('the same handle under two owners is two sessions, each on its owner\'s slot', async () => {
    const slots = 16;
    const dir = mkdtempSync(join(tmpdir(), 'session-log-'));
    const log = new SessionLog(sqliteStore({ dir, slots }));
    const ada = await log.create('agent', 'ada', { handle: 'thread-1' });
    const grace = await log.create('agent', 'grace', { handle: 'thread-1' });

    expect([ada.created, grace.created]).toEqual([true, true]);
    expect(grace.session.sessionId).not.toBe(ada.session.sessionId);
    expect(slotOf(ada.session.sessionId, slots)).toBe(slotForOwner('ada', slots));
    expect(slotOf(grace.session.sessionId, slots)).toBe(slotForOwner('grace', slots));
    expect(grace.session.ownerId).toBe('grace');
    log.store.closeHandles();
    rmSync(dir, { recursive: true, force: true });
  });

  test('erase reaches a session the owner named, with the owner\'s other sessions', async () => {
    const log = namedLog();
    const named = await log.create('agent', 'ada', { handle: 'thread-1' });
    const plain = await log.create('agent', 'ada');
    const other = await log.create('agent', 'grace', { handle: 'thread-1' });
    const erased = await log.erase('ada');

    expect([...erased.sessions].sort()).toEqual([named.session.sessionId, plain.session.sessionId].sort());
    expect(await log.get(named.session.sessionId)).toBeUndefined();
    expect(await log.get(other.session.sessionId)).toBeDefined();
  });

  test('after a delete the same handle creates an empty session under the same id, and the feed shows the delete, then the new session', async () => {
    const log = namedLog();
    const first = await log.create('agent', 'ada', { handle: 'thread-1' });
    await saveWith(log, first.session, [userText('hi'), assistantText('hello')]);
    const lineage = await currentLineage(log.store);
    const before = await currentHead(log.store);
    await log.delete(first.session.sessionId);
    const reborn = await log.create('agent', 'ada', { handle: 'thread-1' });
    await saveWith(log, reborn.session, [userText('again')]);
    const page = await log.store.changes(0, { lineage, after: before });

    expect(reborn.created).toBe(true);
    expect(reborn.session.sessionId).toBe(first.session.sessionId);
    expect(reborn.session.spine).toEqual([]);
    expect(page.kind === 'changes' ? page.changes.map((change) => [change.sessionId, change.kind]) : page.kind).toEqual([
      [first.session.sessionId, 'deleted'],
      [first.session.sessionId, 'records'],
    ]);
  });

  test('recreating a named session after another log deleted it installs a fresh cursor instead of reviving the stale resident spine', async () => {
    const store = memoryStore();
    const logA = new SessionLog(store);
    const logB = new SessionLog(store);

    const first = await logA.create('agent', 'ada', { handle: 'thread-1' });
    await saveWith(logA, first.session, [userText('old'), assistantText('stale')]);

    // Another log deletes the session while logA still holds its resident cursor.
    await logB.delete(first.session.sessionId);

    const reborn = await logA.create('agent', 'ada', { handle: 'thread-1' });

    expect(reborn.created).toBe(true);
    expect(reborn.session.sessionId).toBe(first.session.sessionId);
    expect(reborn.session.spine).toEqual([]);

    // Next append commits cleanly at seq 1 instead of failing with SESSION_WRITE_CONFLICT.
    await saveWith(logA, reborn.session, [userText('fresh')]);
    const loaded = await logB.get(first.session.sessionId);

    expect(loaded?.spine).toHaveLength(1);
    expect(loaded?.spine[0]?.input).toBe('fresh');
  });

  test('an empty or non-string handle is refused VALIDATION_FAILED and writes nothing', async () => {
    const log = namedLog();

    for (const handle of ['', 42 as unknown as string]) {
      await expect(log.create('agent', 'ada', { handle })).rejects.toMatchObject({ code: CoreErrors.VALIDATION_FAILED.code });
    }

    expect(await idsOf(log, 'ada')).toEqual([]);
  });
});

describe('an answer\'s value', () => {
  test('a tool\'s object output folds back cold deep-equal to the live entry\'s', async () => {
    const store = memoryStore();
    const tool = createExecutable({ name: 'lookup', kind: 'action', description: 'Returns rows.', schema: z.object({}), execute: () => ({ rows: [{ id: 1, at: new Date(0) }], more: false }) });
    const seen: SpineEntry[] = [];
    const harness = await openHarness({ store, model: scriptedModel([[{ name: 'lookup', toolUseId: 't1', input: {} }], 'done'], []), executables: [tool], on: { afterActionExecution: (context) => { seen.push(context.spine.at(-1)!); } } });
    let sessionId = '';

    for await (const event of harness.turn({ input: 'go', ownerId: 'u1' }).events) {
      sessionId = (event as { sessionId: string }).sessionId;
    }

    const cold = (await new SessionLog(store).inspect(sessionId))!.entries.find((entry) => entry.kind === 'answer')!;

    expect(seen[0]!.output).toEqual({ rows: [{ id: 1, at: '1970-01-01T00:00:00.000Z' }], more: false });
    expect(cold.output).toEqual(seen[0]!.output);
  });
});

describe('session-log eviction and timestamps', () => {
  test('save assigns session.lastActivity from the same timestamp flush committed', async () => {
    let clock = 1_000;
    const log = new SessionLog(memoryStore(), { now: () => ++clock });
    const { session } = await log.create('agent', 'u1');

    await saveWith(log, session, [userText('hello')]);
    const meta = await log.store.meta(session.sessionId);

    expect(session.lastActivity).toBe(meta!.lastActivity);
  });

  test('evict does not drop a cursor while a flush is in flight', async () => {
    const store = memoryStore();
    let releaseAppend!: () => void;
    let appendEntered!: () => void;
    const entered = new Promise<void>((resolve) => { appendEntered = resolve; });
    const originalAppend = store.append.bind(store);
    store.append = async (sessionId, request) => {
      appendEntered();
      await new Promise<void>((resolve) => { releaseAppend = resolve; });

      return originalAppend(sessionId, request);
    };
    const log = new SessionLog(store);
    const { session } = await log.create('agent', 'u1');
    const saving = saveWith(log, session, [userText('in-flight')]);

    await entered;
    log.evict(session.sessionId);
    expect(log.residentCursors).toBe(1);

    releaseAppend();
    await saving;

    log.evict(session.sessionId);
    expect(log.residentCursors).toBe(0);
  });

  test('completing an in-flight flush trims resident cursors back to maxResidentSessions', async () => {
    const store = memoryStore();
    let releaseAppend!: () => void;
    let appendEntered!: () => void;
    const entered = new Promise<void>((resolve) => { appendEntered = resolve; });
    const originalAppend = store.append.bind(store);
    store.append = async (sessionId, request) => {
      appendEntered();
      await new Promise<void>((resolve) => { releaseAppend = resolve; });

      return originalAppend(sessionId, request);
    };
    const log = new SessionLog(store, { maxResidentSessions: 1 });
    const { session: first } = await log.create('agent', 'u1');
    const admitting = log.admit(first.sessionId, { requestId: 'r1', input: { kind: 'input', input: 'in-flight' } });

    await entered;
    await log.create('agent', 'u2');
    expect(log.residentCursors).toBe(2);

    releaseAppend();
    await admitting;

    expect(log.residentCursors).toBe(1);
  });
});
