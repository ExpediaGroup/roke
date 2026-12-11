import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MemoryBlobs, messagesOf, openHarness, sqliteStore } from '@expediagroup/roke';
import type { Harness, SqliteStore } from '@expediagroup/roke';
import { createHost } from '@expediagroup/roke/host';
import { catchUp, catchUpAll, createMemoryModel, createMemoryStore, longTermMemory } from './memory.js';
import type { MemoryStore } from './memory.js';

async function setup(options: { hooks: boolean } = { hooks: true }) {
  const store = createMemoryStore();
  const harness: Harness<SqliteStore> = await openHarness({
    store: sqliteStore({ dir: ':memory:' }),
    model: createMemoryModel(),
    on: options.hooks ? longTermMemory(store, () => harness.log) : undefined,
  });
  const { log } = harness;
  const host = createHost({ harness });

  async function ask(ownerId: string, message: string, sessionId?: string): Promise<{ sessionId: string; text: string }> {
    const id = sessionId ?? await host.create({ ownerId });
    const turn = host.send(id, { input: message });

    // The events run on through afterTurn, so draining them waits for the store to catch up.
    for await (const event of turn.events) {
      void event;
    }

    const result = await turn.result;

    return { sessionId: id, text: result.text };
  }

  return { host, log, store, ask };
}

test('a memory written in one session is recalled in a new session for the same user, and not for another', async () => {
  const { host, ask } = await setup();

  await ask('ana', 'Remember that I prefer aisle seats.');
  const sameUser = await ask('ana', 'What do you know?');
  const otherUser = await ask('bo', 'What do you know?');

  expect(sameUser.text).toBe('I prefer aisle seats');
  expect(otherUser.text).toBe('no memories');
  await host.close();
});

test('a memory keeps its provenance, and the spine holds only the user\'s own messages', async () => {
  const { host, log, store, ask } = await setup();

  const { sessionId } = await ask('ana', 'Remember that I prefer aisle seats.');
  await ask('ana', 'What do you know?', sessionId);
  const [memory] = store.recall('ana');
  const source = (await log.inspect(sessionId))!.entries.find((entry) => entry.id === memory!.source.messageId)!;

  expect(memory!.source).toMatchObject({ sessionId, seq: source.seq });
  const userMessages = messagesOf((await log.inspect(sessionId))!.entries).filter((message) => message.role === 'user');
  expect(userMessages.flatMap((message) => message.content).map((block) => (block.type === 'text' ? block.text : block.type))).toEqual(['Remember that I prefer aisle seats.', 'What do you know?']);
  await host.close();
});

function contents(store: MemoryStore, users: readonly string[]): unknown {
  return { memories: users.map((ownerId) => store.recall(ownerId)), cursor: store.cursor(0) };
}

test('a consumer with no afterTurn catches up from the feed and recalls the memory in a new session', async () => {
  const { host, log, ask } = await setup({ hooks: false });
  await ask('ana', 'Remember that I prefer aisle seats.');
  const store = createMemoryStore();

  await catchUpAll(log, store);

  expect(store.recall('ana').map((memory) => memory.text)).toEqual(['I prefer aisle seats']);
  expect(store.recall('bo')).toEqual([]);
  await host.close();
});

test('replaying from zero twice yields an identical store', async () => {
  const { host, log, ask } = await setup({ hooks: false });
  await ask('ana', 'Remember that I prefer aisle seats.');
  await ask('bo', 'Remember that I like trains.');
  await ask('ana', 'Remember that I am vegetarian.');
  const store = createMemoryStore();

  await catchUp(log, store, 0);
  const once = structuredClone(contents(store, ['ana', 'bo']));
  store.resetSlot(0, () => false);
  await catchUp(log, store, 0);

  expect(contents(store, ['ana', 'bo'])).toEqual(once);
  expect(store.recall('ana').map((memory) => memory.text)).toEqual(['I prefer aisle seats', 'I am vegetarian']);
  await host.close();
});

test('a deleted session\'s memories are forgotten on the next catch-up', async () => {
  const { host, log, store, ask } = await setup();
  const { sessionId } = await ask('ana', 'Remember that I prefer aisle seats.');
  await ask('ana', 'Remember that I like trains.');

  await log.delete(sessionId);
  await catchUpAll(log, store);

  expect(store.recall('ana').map((memory) => memory.text)).toEqual(['I like trains']);
  await host.close();
});

test('a fork larger than one feed page is caught up whole: a claim past the page\'s record budget is filed for the fork', async () => {
  const { host, log, ask } = await setup({ hooks: false });
  const { sessionId } = await ask('ana', 'Remember that I prefer aisle seats.');
  const open = (await log.open(sessionId))!;

  // The feed carries at most 1000 records a page, so the fork's one change is read in two.
  for (let i = 0; i < 1_000; ++i) {
    open.writer().append({ kind: 'entry', entry: 'opening', input: `note ${i}` });
  }

  open.writer().append({ kind: 'entry', entry: 'opening', input: 'Remember that I like trains.' });
  const { to } = await open.save((await log.get(sessionId))!);
  await open.release();
  const forkId = await log.fork(sessionId, to);
  const store = createMemoryStore();

  await catchUpAll(log, store);

  expect(store.recall('ana').map((memory) => [memory.text, memory.source.sessionId])).toEqual([['I prefer aisle seats', forkId], ['I like trains', forkId]]);
  const { lineage, after, seq } = store.cursor(0)!;

  expect(seq).toBeUndefined();
  expect(await log.store.changes(0, { lineage, after })).toMatchObject({ kind: 'changes', changes: [], more: false });
  await host.close();
});

test('advance never moves a cursor back within a lineage, a new lineage replaces it, and resetSlot clears it and drops the memories it is told are in the slot', () => {
  const store = createMemoryStore();
  store.remember('ana', { text: 'in', source: { sessionId: 'a', messageId: 'm1', seq: 1 } });
  store.remember('ana', { text: 'out', source: { sessionId: 'b', messageId: 'm1', seq: 1 } });
  store.advance(0, { after: 5, lineage: 7 });
  store.advance(0, { after: 3, lineage: 7 });

  expect(store.cursor(0)).toEqual({ after: 5, lineage: 7 });

  store.advance(0, { after: 2, lineage: 8 });

  expect(store.cursor(0)).toEqual({ after: 2, lineage: 8 });

  store.resetSlot(0, (sessionId) => sessionId === 'a');

  expect(store.cursor(0)).toBeUndefined();
  expect(store.recall('ana').map((memory) => memory.text)).toEqual(['out']);
});

test('a reset drops the memories of a session deleted while the cursor was behind, and refiles the slot\'s other sessions', async () => {
  const clock = { now: 1_000 };
  const harness = await openHarness({
    store: sqliteStore({ dir: ':memory:', now: () => clock.now, tombstoneRetentionMs: 500 }),
    model: createMemoryModel(),
  });
  const { log } = harness;
  const host = createHost({ harness });
  const store = createMemoryStore();
  const erasedId = await host.create({ ownerId: 'ana' });
  const keptId = await host.create({ ownerId: 'ana' });

  const sends: [string, string][] = [[erasedId, 'Remember that I prefer aisle seats.'], [keptId, 'Remember that I like trains.']];

  for (const [sessionId, message] of sends) {
    const turn = host.send(sessionId, { input: message });

    for await (const event of turn.events) {
      void event;
    }
  }

  await catchUpAll(log, store);
  expect(store.recall('ana')).toHaveLength(2);

  await log.delete(erasedId);
  clock.now = 2_000;
  const { session: other } = await log.create('agent', 'ana');
  const opened = (await log.open(other.sessionId))!;
  opened.writer().append({ kind: 'entry', entry: 'opening', input: 'hi' });
  await opened.save(other);
  await opened.release();
  await catchUpAll(log, store);

  expect(store.recall('ana').map((memory) => memory.text)).toEqual(['I like trains']);
  await host.close();
});

test('after a restore and enough new commits to pass the old cursor, the ghost memory is gone, a new one is present, and the cursor holds the restored lineage', async () => {
  const root = mkdtempSync(join(tmpdir(), 'memory-restore-'));
  const blobs = new MemoryBlobs();
  const config = { model: createMemoryModel() };
  const store = createMemoryStore();

  async function say(host: ReturnType<typeof createHost>, sessionId: string, message: string): Promise<void> {
    const turn = host.send(sessionId, { input: message });

    for await (const event of turn.events) {
      void event;
    }
  }

  const originalHarness = await openHarness({ store: sqliteStore({ dir: join(root, 'original'), slots: 1, blobs }), ...config });
  const original = originalHarness.log;
  const originalHost = createHost({ harness: originalHarness });
  const sessionId = await originalHost.create({ ownerId: 'ana' });
  await say(originalHost, sessionId, 'Remember that I prefer aisle seats.');
  await original.store.imageSlot(0);
  const lost = await originalHost.create({ ownerId: 'ana' });
  await say(originalHost, lost, 'Remember that I like trains.');
  await catchUpAll(original, store);
  const stale = store.cursor(0)!;
  // The node is lost, not shut down: a host close would image the commit this test needs lost.
  original.store.closeHandles();

  expect(store.recall('ana').map((memory) => memory.text)).toEqual(['I prefer aisle seats', 'I like trains']);

  const restoredHarness = await openHarness({ store: sqliteStore({ dir: join(root, 'restored'), slots: 1, blobs }), ...config });
  const restored = restoredHarness.log;
  const restoredHost = createHost({ harness: restoredHarness });

  for (let turn = 0; turn <= stale.after; ++turn) {
    await say(restoredHost, sessionId, turn === stale.after ? 'Remember that I am vegetarian.' : 'Just chatting.');
  }

  await catchUp(restored, store, 0);

  expect(store.recall('ana').map((memory) => memory.text)).toEqual(['I prefer aisle seats', 'I am vegetarian']);
  expect(store.cursor(0)!.lineage).not.toBe(stale.lineage);
  expect(store.cursor(0)!.after).toBeGreaterThan(stale.after);
  await restoredHost.close();
  rmSync(root, { recursive: true, force: true });
});
