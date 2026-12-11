/**
 * Copyright 2026 Expedia, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// The factory returns a fresh, empty store each time it is called.
import assert from 'node:assert/strict';
import { z } from 'zod';
import { CoreErrors } from '../core/index.js';
import type { TurnResult, AppendRequest, JsonObject, JsonValue, Model, NewSession, RecordStore, RuntimeEvent, SessionClaim, SessionData, SpineEntry, StoredRow, Summary } from '../core/index.js';
import { asModel, createExecutable } from '../runtime/index.js';
import type { EntryBody } from '../runtime/index.js';
import type { StreamingTurn } from '../loop/index.js';
import { openHarness } from '../harness/index.js';
import { slotForOwner } from './ids.js';
import { SessionLog } from './session-log.js';

/** The registration a test runner offers: Bun's and Node's test runners' `describe` and `it` both fit. */
export interface ConformanceRunner {
  describe(name: string, body: () => void): void;
  it(name: string, body: () => Promise<void>): void;
}

export type StoreFactory = () => RecordStore | Promise<RecordStore>;

export interface ConformanceOptions {
  /** The suite checks the store agrees. */
  readonly search?: boolean;
  /** `'all'` for a store opened to keep every record; default `'floor'`. */
  readonly retention?: 'floor' | 'all';
}

const USER = 'u1';
const HARNESS = 'harness';
const CONFLICT = CoreErrors.SESSION_WRITE_CONFLICT.code;
const FENCED = CoreErrors.SESSION_FENCED.code;
const NOT_FOUND = CoreErrors.SESSION_NOT_FOUND.code;
const BUSY = CoreErrors.SESSION_BUSY.code;

// A store that partitions finds the session by an id minted the way Roke mints them.
function placed(store: RecordStore, label: string, ownerId = USER): string {
  return `${slotForOwner(ownerId, store.slots)}.${label}`;
}

function newSession(sessionId: string, overrides: Partial<NewSession> = {}): NewSession {
  return { sessionId, ownerId: USER, harnessId: HARNESS, createdAt: 1_000, ...overrides };
}

// Facts are opaque to a store, so a row is any string under its seq.
function row(seq: number, searchable?: StoredRow['searchable']): StoredRow {
  return { seq, kind: 'entry', stored: JSON.stringify({ seq }), ...(searchable ? { searchable } : {}) };
}

function rows(from: number, to: number): StoredRow[] {
  return Array.from({ length: to - from + 1 }, (_, i) => row(from + i));
}

function seqsOf(read: { rows: readonly StoredRow[] } | undefined): number[] {
  return read?.rows.map((stored) => stored.seq) ?? [];
}

async function created(store: RecordStore, sessionId: string, overrides: Partial<NewSession> = {}): Promise<string> {
  await store.create(newSession(sessionId, overrides));

  return sessionId;
}

// Freed at once, earlier than the log would free it, which the fence allows, so a lease that outlives it refuses no later claim; the fence is the epoch, not the lease, so appends under it still commit.
async function claimed(store: RecordStore, sessionId: string): Promise<SessionClaim> {
  const claim = await store.claim(sessionId);
  await store.release?.(sessionId, claim.epoch);

  return claim;
}

// Each call claims the session, unless the test brings an epoch.
async function appended(store: RecordStore, sessionId: string, from: number, to: number, overrides: Partial<AppendRequest> = {}): Promise<void> {
  const epoch = overrides.epoch ?? (await claimed(store, sessionId)).epoch;

  await store.append(sessionId, { expectedHead: from - 1, rows: rows(from, to), pending: 0, at: 2_000 + from, ...overrides, epoch });
}

function summary(body: JsonValue): Summary {
  return { body };
}

function opening(input: JsonValue): EntryBody {
  return { kind: 'entry', entry: 'opening', input };
}

function finish(text: string): EntryBody {
  return { kind: 'entry', entry: 'decision', op: 'finish', text };
}

function act(calls: readonly Call[]): EntryBody {
  return { kind: 'entry', entry: 'decision', op: 'act', actions: calls.map((call) => ({ id: call.id, name: call.name, input: call.input })) };
}

async function refused(promise: Promise<unknown>, expected: { code: string; details?: JsonObject }): Promise<void> {
  await assert.rejects(promise, (error: { code?: unknown; details?: unknown }) => {
    assert.strictEqual(error.code, expected.code);

    if (expected.details) {
      assert.partialDeepStrictEqual(error.details, expected.details);
    }

    return true;
  });
}

// A store whose claim is `claim`; every other member is the store's own.
function withClaim(store: RecordStore, claim: RecordStore['claim']): RecordStore {
  return new Proxy(store, {
    get(target, key) {
      if (key === 'claim') {
        return claim;
      }

      const value: unknown = Reflect.get(target, key);

      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

interface Call {
  name: string;
  id: string;
  input: JsonObject;
}

const PROBE_CALL: Call = { name: 'probe', id: 'tu-1', input: {} };

// The suite ships, so it carries its own copies of the loop's test helpers, written over public exports: fixtures never ship.
function scriptedModel(turns: Array<string | Call[]>, seen: SpineEntry[][]): Model<JsonObject, SpineEntry[]> {
  let calls = 0;

  return asModel<JsonObject, SpineEntry[]>({
    init: () => [],
    evolve(state, entry) {
      state.push(entry);

      return state;
    },
    async *decide(ask) {
      seen.push([...ask.state]);
      const turn = turns[calls++] ?? 'done';

      if (typeof turn === 'string') {
        yield { type: 'execution.partial', value: turn };

        return { kind: 'finish', text: turn };
      }

      return { kind: 'act', actions: turn.map((call) => ({ name: call.name, id: call.id, input: call.input })) };
    },
  }, { id: 'model:model', name: 'model' });
}

async function drainTurn(turn: StreamingTurn): Promise<TurnResult> {
  for await (const event of turn.events) {
    void event;
  }

  return turn.result;
}

// What each entry holds: an opening its input, a summary its body, a decision its own fields.
function contentOf(entry: SpineEntry): JsonValue | object | undefined {
  if (entry.kind === 'opening') {
    return entry.input;
  }

  if (entry.kind === 'summary') {
    return entry.body;
  }

  return { text: entry.text, actions: entry.actions, body: entry.body };
}

function contentsIn(entries: readonly SpineEntry[]): ReturnType<typeof contentOf>[] {
  return entries.map(contentOf);
}

// The log a turn leaves when the process dies mid-action: the user's message, the assistant's calls, and an intent for the ones that may have run.
async function writeInterruptedTurn(log: SessionLog, sessionId: string, calls: Call[], intent: string[] = []): Promise<void> {
  const open = (await log.open(sessionId))!;
  const writer = open.writer();

  writer.append(opening('go'));
  const decision = writer.append(act(calls));

  if (intent.length > 0) {
    writer.actionIntent(decision.id, intent);
  }

  await writer.flush('commit');
  await open.release();
  log.evict(sessionId);
}

function probe(ran: string[]) {
  return createExecutable({
    name: 'probe',
    kind: 'action',
    description: 'Records that it ran.',
    schema: z.object({}),
    execute: (_input, ctx) => {
      ran.push(ctx.actionId ?? '?');

      return 'probe ran';
    },
  });
}

function harnessOver(store: RecordStore, turns: Array<string | Call[]>, ran: string[], seen: SpineEntry[][] = []) {
  return openHarness({
    store,
    model: scriptedModel(turns, seen),
    executables: [probe(ran)],
  });
}

async function drain(events: AsyncIterable<RuntimeEvent>): Promise<RuntimeEvent[]> {
  const out: RuntimeEvent[] = [];

  for await (const event of events) {
    out.push(event);
  }

  return out;
}

export function recordStoreConformance(runner: ConformanceRunner, name: string, open: StoreFactory, options: ConformanceOptions = {}): void {
  const { describe, it } = runner;

  describe(`RecordStore conformance: ${name}`, () => {
    describe('sessions', () => {
      it('create writes a session once and says whether it did', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        const first = await store.create(newSession(p('s1'), { harnessId: 'a1' }));
        const again = await store.create(newSession(p('s1'), { harnessId: 'other' }));

        assert.strictEqual(first.created, true);
        assert.partialDeepStrictEqual(first.meta, { sessionId: p('s1'), ownerId: USER, harnessId: 'a1', createdAt: 1_000, head: 0, floor: 1, pending: 0 });
        assert.strictEqual(again.created, false);
        assert.strictEqual(again.meta.harnessId, 'a1');
        assert.deepStrictEqual(await store.meta(p('s1')), first.meta);
      });

      it('holds nothing for a session it was never given', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);

        assert.strictEqual(await store.meta(p('missing')), undefined);
        assert.strictEqual(await store.read(p('missing')), undefined);
        assert.deepStrictEqual(await store.branches(p('missing')), []);
        assert.deepStrictEqual(await store.delete(p('missing')), []);
      });

      it('title replaces the title', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        await store.title(p('s1'), 'draft');
        await store.title(p('s1'), 'final');

        assert.strictEqual((await store.meta(p('s1')))?.title, 'final');
      });

      it('list returns the user\'s sessions, most recently active first, within before and limit', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);

        for (const [id, createdAt] of [[p('old'), 100], [p('mid'), 200], [p('new'), 300]] as const) {
          await created(store, id, { createdAt });
        }

        await created(store, placed(store, 'other', 'u2'), { ownerId: 'u2', createdAt: 400 });

        const all = await store.list(USER, { before: Number.MAX_SAFE_INTEGER, limit: 10, delegates: false });
        const page = await store.list(USER, { before: 300, limit: 1, delegates: false });

        assert.deepStrictEqual(all.map((meta) => meta.sessionId), [p('new'), p('mid'), p('old')]);
        assert.deepStrictEqual(page.map((meta) => meta.sessionId), [p('mid')]);
      });

      it('list shows forks always and delegate branches only when asked', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('parent'), { createdAt: 100 });
        await appended(store, p('parent'), 1, 3);
        await created(store, p('delegate-branch'), { createdAt: 200, branch: 'delegate', origin: { sessionId: p('parent'), seq: 2, actionId: 't1' } });
        await store.fork(p('parent'), 3, p('forked'));

        const hidden = await store.list(USER, { before: Number.MAX_SAFE_INTEGER, limit: 10, delegates: false });
        const shown = await store.list(USER, { before: Number.MAX_SAFE_INTEGER, limit: 10, delegates: true });

        assert.deepStrictEqual(hidden.map((meta) => meta.sessionId).sort(), [p('forked'), p('parent')]);
        assert.deepStrictEqual(shown.map((meta) => meta.sessionId).sort(), [p('delegate-branch'), p('forked'), p('parent')]);
      });

      it('delete removes the session and the delegate branches under it, transitively, and leaves a fork', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('parent'));
        await appended(store, p('parent'), 1, 3);
        await created(store, p('child'), { branch: 'delegate', origin: { sessionId: p('parent'), seq: 2, actionId: 't1' } });
        await created(store, p('grandchild'), { branch: 'delegate', origin: { sessionId: p('child'), seq: 1, actionId: 't2' } });
        await store.fork(p('parent'), 3, p('forked'));

        const deleted = await store.delete(p('parent'));

        assert.deepStrictEqual(deleted.sort(), [p('child'), p('grandchild'), p('parent')]);
        assert.strictEqual(await store.meta(p('parent')), undefined);
        assert.strictEqual(await store.read(p('child')), undefined);
        assert.notStrictEqual(await store.meta(p('forked')), undefined);
        assert.deepStrictEqual(seqsOf(await store.read(p('forked'))), [1, 2, 3]);
      });
    });

    describe('facts', () => {
      it('append commits its rows in order and moves the head, and read returns them from the floor', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        await appended(store, p('s1'), 1, 3);
        await appended(store, p('s1'), 4, 5);

        const read = await store.read(p('s1'));

        assert.deepStrictEqual(seqsOf(read), [1, 2, 3, 4, 5]);
        assert.partialDeepStrictEqual(read, { head: 5, floor: 1 });
        assert.strictEqual((await store.meta(p('s1')))?.head, 5);
      });

      it('append reports where each commit landed, later commits after earlier ones', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        const { epoch } = await claimed(store, p('s1'));
        const first = await store.append(p('s1'), { epoch, expectedHead: 0, rows: rows(1, 2), pending: 0, at: 2_000 });
        const second = await store.append(p('s1'), { epoch, expectedHead: 2, rows: rows(3, 3), pending: 0, at: 2_001 });

        assert.strictEqual(second.committed.slot, first.committed.slot);
        assert.ok(second.committed.position > first.committed.position);
      });

      it('append reports one lineage across the commits of one instance', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        const { epoch } = await claimed(store, p('s1'));
        const first = await store.append(p('s1'), { epoch, expectedHead: 0, rows: rows(1, 2), pending: 0, at: 2_000 });
        const second = await store.append(p('s1'), { epoch, expectedHead: 2, rows: rows(3, 3), pending: 0, at: 2_001 });

        assert.strictEqual(Number.isSafeInteger(first.committed.lineage), true);
        assert.strictEqual(second.committed.lineage, first.committed.lineage);
      });

      it('a batch that fails part way writes none of it', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        await appended(store, p('s1'), 1, 2);

        const { epoch } = await claimed(store, p('s1'));
        await assert.rejects(store.append(p('s1'), { epoch, expectedHead: 2, rows: [], pending: 0, at: 2_100 }), RangeError);
        await assert.rejects(store.append(p('s1'), { epoch, expectedHead: 2, rows: [row(3), row(5)], pending: 0, at: 2_100 }));
        await assert.rejects(store.append(p('s1'), { epoch, expectedHead: 2, rows: [row(3), row(3)], pending: 0, at: 2_100 }));

        assert.deepStrictEqual(seqsOf(await store.read(p('s1'))), [1, 2]);
        assert.strictEqual((await store.meta(p('s1')))?.head, 2);
        await appended(store, p('s1'), 3, 3);
        assert.deepStrictEqual(seqsOf(await store.read(p('s1'))), [1, 2, 3]);
      });

      it('a stale expectedHead is refused with SESSION_WRITE_CONFLICT and writes nothing', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        await appended(store, p('s1'), 1, 3);

        const { epoch } = await claimed(store, p('s1'));
        await refused(store.append(p('s1'), { epoch, expectedHead: 1, rows: rows(2, 2), pending: 0, at: 2_100 }), { code: CONFLICT });

        assert.deepStrictEqual(seqsOf(await store.read(p('s1'))), [1, 2, 3]);
      });

      it('two writers racing on one head: one commits and the other is refused', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        await appended(store, p('s1'), 1, 2);

        const { epoch } = await claimed(store, p('s1'));
        const outcomes = await Promise.allSettled([
          store.append(p('s1'), { epoch, expectedHead: 2, rows: [row(3)], pending: 0, at: 2_100 }),
          store.append(p('s1'), { epoch, expectedHead: 2, rows: [row(3)], pending: 0, at: 2_100 }),
        ]);

        assert.strictEqual(outcomes.filter((outcome) => outcome.status === 'fulfilled').length, 1);
        assert.strictEqual(outcomes.filter((outcome) => outcome.status === 'rejected' && (outcome.reason as { code?: string }).code === CONFLICT).length, 1);
        assert.deepStrictEqual(seqsOf(await store.read(p('s1'))), [1, 2, 3]);
      });

      it('a floor in an append moves the session\'s floor; read starts there and later appends continue from the head', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        await appended(store, p('s1'), 1, 4);
        await appended(store, p('s1'), 5, 6, { floor: 5 });

        const moved = await store.read(p('s1'));

        assert.partialDeepStrictEqual(moved, { head: 6, floor: 5 });
        assert.deepStrictEqual(seqsOf(moved), [5, 6]);
        assert.strictEqual((await store.meta(p('s1')))?.floor, 5);

        await appended(store, p('s1'), 7, 8);

        assert.deepStrictEqual(seqsOf(await store.read(p('s1'))), [5, 6, 7, 8]);
      });

      it(options.retention === 'all' ? 'a floor under retention all moves the floor and reports nothing pruned' : 'a floor that prunes reports what it deleted; one that deletes nothing reports nothing', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        await appended(store, p('s1'), 1, 4);
        const { epoch } = await claimed(store, p('s1'));
        const none = await store.append(p('s1'), { epoch, expectedHead: 4, rows: rows(5, 5), floor: 1, pending: 0, at: 2_100 });
        const some = await store.append(p('s1'), { epoch, expectedHead: 5, rows: rows(6, 6), floor: 4, pending: 0, at: 2_101 });

        assert.strictEqual(none.pruned, undefined);
        assert.deepStrictEqual(some.pruned, options.retention === 'all' ? undefined : { below: 4, records: 3 });
        assert.partialDeepStrictEqual(await store.read(p('s1')), { head: 6, floor: 4 });
        assert.deepStrictEqual(seqsOf(await store.read(p('s1'))), [4, 5, 6]);
      });

      it('append keeps the count of requests the session owes, and pendingSessions lists the sessions that owe one, least recently active first', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);

        for (const id of [p('a'), p('b'), p('c')]) {
          await created(store, id);
        }

        await appended(store, p('b'), 1, 1, { pending: 1, at: 3_000 });
        await appended(store, p('a'), 1, 1, { pending: 2, at: 4_000 });
        await appended(store, p('c'), 1, 1, { pending: 0, at: 5_000 });

        assert.deepStrictEqual(await store.pendingSessions(), [p('b'), p('a')]);
        assert.strictEqual((await store.meta(p('a')))?.pending, 2);

        await appended(store, p('b'), 2, 2, { pending: 0, at: 6_000 });

        assert.deepStrictEqual(await store.pendingSessions(), [p('a')]);
      });

      it('an append stamps the session\'s last activity', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        await appended(store, p('s1'), 1, 1, { at: 9_000 });

        assert.strictEqual((await store.meta(p('s1')))?.lastActivity, 9_000);
      });
    });

    describe('ownership', () => {
      it('claim gives a strictly increasing epoch, and refuses a session the store does not hold', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        await created(store, p('s2'));

        const [first, second, third] = [(await claimed(store, p('s1'))).epoch, (await claimed(store, p('s1'))).epoch, (await claimed(store, p('s1'))).epoch];

        assert.ok(first > 0);
        assert.ok(second > first);
        assert.ok(third > second);
        assert.ok((await claimed(store, p('s2'))).epoch > 0);
        await refused(store.claim(p('missing')), { code: NOT_FOUND });
      });

      it('an append to a session the store does not hold is refused with SESSION_NOT_FOUND and writes nothing', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);

        await refused(store.append(p('missing'), { epoch: 1, expectedHead: 0, rows: rows(1, 2), pending: 0, at: 2_000 }), { code: NOT_FOUND });

        assert.strictEqual(await store.meta(p('missing')), undefined);
        assert.strictEqual(await store.read(p('missing')), undefined);
      });

      it('claim returns the session\'s committed head with the epoch', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));

        assert.strictEqual((await claimed(store, p('s1'))).head, 0);

        await appended(store, p('s1'), 1, 3);

        assert.strictEqual((await claimed(store, p('s1'))).head, 3);
        assert.strictEqual((await claimed(store, p('s1'))).head, (await store.meta(p('s1')))!.head);
      });

      it('an append under an epoch a newer claim superseded is refused with SESSION_FENCED and writes nothing', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        const stale = (await claimed(store, p('s1'))).epoch;
        await claimed(store, p('s1'));

        await refused(store.append(p('s1'), { epoch: stale, expectedHead: 0, rows: rows(1, 2), pending: 0, at: 2_000 }), { code: FENCED, details: { scope: 'session' } });

        assert.deepStrictEqual(seqsOf(await store.read(p('s1'))), []);
        assert.strictEqual((await store.meta(p('s1')))?.head, 0);
      });

      it('a takeover fences the old owner even when its expectedHead still matches, and every later append of its own', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        const old = (await claimed(store, p('s1'))).epoch;
        await store.append(p('s1'), { epoch: old, expectedHead: 0, rows: rows(1, 2), pending: 0, at: 2_000 });
        const taker = (await claimed(store, p('s1'))).epoch;

        await refused(store.append(p('s1'), { epoch: old, expectedHead: 2, rows: rows(3, 3), pending: 0, at: 2_001 }), { code: FENCED });
        await refused(store.append(p('s1'), { epoch: old, expectedHead: 2, rows: rows(3, 3), pending: 0, at: 2_002 }), { code: FENCED });
        await store.append(p('s1'), { epoch: taker, expectedHead: 2, rows: rows(3, 3), pending: 0, at: 2_003 });

        assert.deepStrictEqual(seqsOf(await store.read(p('s1'))), [1, 2, 3]);
      });

      it('the fence is checked before the head: a stale owner with a stale head is fenced, not in conflict', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        const old = (await claimed(store, p('s1'))).epoch;
        await store.append(p('s1'), { epoch: old, expectedHead: 0, rows: rows(1, 3), pending: 0, at: 2_000 });
        const taker = (await claimed(store, p('s1'))).epoch;

        await refused(store.append(p('s1'), { epoch: old, expectedHead: 1, rows: rows(2, 2), pending: 0, at: 2_001 }), { code: FENCED });
        await refused(store.append(p('s1'), { epoch: taker, expectedHead: 1, rows: rows(2, 2), pending: 0, at: 2_001 }), { code: CONFLICT });
      });

      it('a store commits an append under its latest epoch after releasing it: the fence is the epoch, not the lease (stores with release; others return early)', async () => {
        const store = await open();

        if (!store.release) {
          return;
        }

        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        const { epoch } = await store.claim(p('s1'));
        await store.release(p('s1'), epoch);

        await store.append(p('s1'), { epoch, expectedHead: 0, rows: rows(1, 1), pending: 0, at: 2_000 });

        assert.deepStrictEqual(seqsOf(await store.read(p('s1'))), [1]);
      });

      it('one session\'s claim leaves another session\'s owner alone', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        await created(store, p('s2'));
        const mine = (await claimed(store, p('s1'))).epoch;
        await claimed(store, p('s2'));

        await store.append(p('s1'), { epoch: mine, expectedHead: 0, rows: rows(1, 1), pending: 0, at: 2_000 });

        assert.deepStrictEqual(seqsOf(await store.read(p('s1'))), [1]);
      });
    });

    describe('forks and branches', () => {
      it('fork copies the facts through throughSeq into a new session whose origin names the source', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('source'), { harnessId: 'a1', ownerId: 'owner' });
        await appended(store, p('source'), 1, 5, { pending: 1 });

        const forked = await store.fork(p('source'), 3, p('forked'));

        assert.partialDeepStrictEqual(forked, { sessionId: p('forked'), ownerId: 'owner', harnessId: 'a1', head: 3, pending: 0, branch: 'fork', origin: { sessionId: p('source'), seq: 3 } });
        assert.deepStrictEqual(seqsOf(await store.read(p('forked'))), [1, 2, 3]);
        assert.deepStrictEqual(seqsOf(await store.read(p('source'))), [1, 2, 3, 4, 5]);
        assert.deepStrictEqual(await store.pendingSessions(), [p('source')]);

        await appended(store, p('forked'), 4, 4);

        assert.deepStrictEqual(seqsOf(await store.read(p('forked'))), [1, 2, 3, 4]);
        assert.deepStrictEqual(seqsOf(await store.read(p('source'))), [1, 2, 3, 4, 5]);
      });

      if (options.retention === 'all') {
        it('fork before the commit that moved the floor copies the kept records and starts from floor 1', async () => {
          const store = await open();
          const p = (label: string): string => placed(store, label);
          await created(store, p('source'));
          await appended(store, p('source'), 1, 4);
          await appended(store, p('source'), 5, 6, { floor: 4 });

          const early = await store.fork(p('source'), 3, p('early'));
          const late = await store.fork(p('source'), 6, p('late'));

          assert.partialDeepStrictEqual(early, { head: 3, floor: 1 });
          assert.deepStrictEqual(seqsOf(await store.read(p('early'))), [1, 2, 3]);
          assert.strictEqual(late.floor, 4);
          assert.deepStrictEqual(seqsOf(await store.read(p('late'))), [4, 5, 6]);
        });
      }
      else {
        it('fork before the commit that moved the floor is refused with SESSION_NOT_FOUND, and at or after it is not', async () => {
          const store = await open();
          const p = (label: string): string => placed(store, label);
          await created(store, p('source'));
          await appended(store, p('source'), 1, 4);
          await appended(store, p('source'), 5, 6, { floor: 4 });

          await refused(store.fork(p('source'), 3, p('too-early')), { code: NOT_FOUND, details: { sessionId: p('source'), throughSeq: 3, floor: 4 } });
          assert.strictEqual(await store.meta(p('too-early')), undefined);

          const forked = await store.fork(p('source'), 6, p('late-enough'));

          assert.strictEqual(forked.floor, 4);
          assert.deepStrictEqual(seqsOf(await store.read(p('late-enough'))), [4, 5, 6]);
        });
      }

      it('fork through a seq that is not an integer from 0 through the head is refused with RangeError and creates nothing', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('source'));
        await appended(store, p('source'), 1, 4);

        for (const throughSeq of [5, -1, 1.5, Number.NaN]) {
          await assert.rejects(store.fork(p('source'), throughSeq, p('bad')), RangeError);
        }

        assert.strictEqual(await store.meta(p('bad')), undefined);
        assert.partialDeepStrictEqual(await store.fork(p('source'), 4, p('ok')), { head: 4 });
      });

      it('fork of a session the store does not hold is refused with SESSION_NOT_FOUND and creates nothing', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);

        await refused(store.fork(p('missing'), 1, p('forked')), { code: NOT_FOUND });
        assert.strictEqual(await store.meta(p('forked')), undefined);
      });

      it('branches lists a session\'s direct branches, forks and delegate branches alike, oldest first', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('parent'), { createdAt: 100 });
        await appended(store, p('parent'), 1, 3);
        await created(store, p('second'), { createdAt: 300, branch: 'delegate', origin: { sessionId: p('parent'), seq: 2, actionId: 't1' } });
        await created(store, p('first'), { createdAt: 200, branch: 'delegate', origin: { sessionId: p('parent'), seq: 2, actionId: 't2' } });
        await created(store, p('unrelated'), { createdAt: 250 });
        await store.fork(p('parent'), 3, p('forked'));

        const branches = await store.branches(p('parent'));

        assert.deepStrictEqual(branches.map((meta) => meta.sessionId).slice(0, 2), [p('first'), p('second')]);
        assert.deepStrictEqual(branches.map((meta) => meta.sessionId).sort(), [p('first'), p('forked'), p('second')]);
        assert.partialDeepStrictEqual(branches.find((meta) => meta.sessionId === p('first')), { branch: 'delegate', origin: { sessionId: p('parent'), seq: 2, actionId: 't2' } });
        assert.deepStrictEqual(await store.branches(p('unrelated')), []);
      });

      it('creating a branch that exists leaves it as it was', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('parent'));
        const origin = { sessionId: p('parent'), seq: 2, actionId: 't1' };
        const first = await store.create(newSession(p('child'), { harnessId: 'child-harness', branch: 'delegate', origin }));
        await appended(store, p('child'), 1, 2);
        const again = await store.create(newSession(p('child'), { harnessId: 'someone else', branch: 'delegate', origin }));

        assert.strictEqual(first.created, true);
        assert.strictEqual(again.created, false);
        assert.partialDeepStrictEqual(again.meta, { harnessId: 'child-harness', head: 2 });
      });
    });

    describe('search', () => {
      it(options.search ? 'offers search, as declared' : 'offers no search, as declared', async () => {
        const store = await open();

        assert.strictEqual(typeof store.search, options.search ? 'function' : 'undefined');
      });

      if (!options.search) {
        it('accepts a row that retires indexed text, and ignores what it names', async () => {
          const store = await open();
          const sessionId = await created(store, placed(store, 's1'));
          await appended(store, sessionId, 1, 2);
          const { epoch } = await claimed(store, sessionId);

          await store.append(sessionId, { epoch, expectedHead: 2, rows: [{ ...row(3), unindex: ['1'] }], pending: 0, at: 2_100 });

          assert.deepStrictEqual((await store.read(sessionId))?.rows.map((stored) => stored.stored), [1, 2, 3].map((seq) => JSON.stringify({ seq })));
        });

        return;
      }

      async function indexed(): Promise<RecordStore> {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        const { epoch } = await claimed(store, p('s1'));
        await store.append(p('s1'), {
          epoch,
          expectedHead: 0,
          pending: 0,
          at: 2_000,
          rows: [
            row(1, [{ id: '1', kind: 'opening', text: 'tell me about lisbon trams' }]),
            row(2, [{ id: '2', kind: 'decision', text: 'the trams of lisbon climb the hills of alfama' }]),
            row(3, [{ id: '3', kind: 'opening', text: 'and the weather in porto' }]),
          ],
        });

        return store;
      }

      it('finds the live entries whose text matches, best first, each hit naming its record, entry and kind', async () => {
        const store = await indexed();
        const p = (label: string): string => placed(store, label);
        const hits = await store.search!(p('s1'), 'lisbon trams', ['1', '2', '3'], 10);

        assert.deepStrictEqual(hits.map((hit) => hit.id).sort(), ['1', '2']);
        assert.strictEqual(hits.every((hit) => hit.snippet.length > 0), true);
        assert.partialDeepStrictEqual(hits.find((hit) => hit.id === '2'), { seq: 2, kind: 'decision' });
        assert.partialDeepStrictEqual(hits.find((hit) => hit.id === '1'), { seq: 1, kind: 'opening' });
      });

      it('returns each hit under the kind its row was indexed with', async () => {
        const store = await open();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s1'));
        const { epoch } = await claimed(store, p('s1'));
        const kinds = ['opening', 'decision', 'answer', 'summary'] as const;
        await store.append(p('s1'), {
          epoch,
          expectedHead: 0,
          pending: 0,
          at: 2_000,
          rows: [row(1, kinds.map((kind, i) => ({ id: `1.${i}`, kind, text: `the ${kind} names azulejo` })))],
        });

        const hits = await store.search!(p('s1'), 'azulejo', kinds.map((_kind, i) => `1.${i}`), 10);

        assert.deepStrictEqual(hits.map((hit) => ({ id: hit.id, kind: hit.kind })).sort((a, b) => a.id.localeCompare(b.id)), kinds.map((kind, i) => ({ id: `1.${i}`, kind })));
      });

      it('a fork\'s hits carry the kinds the source indexed', async () => {
        const store = await indexed();
        const p = (label: string): string => placed(store, label);
        await store.fork(p('s1'), 3, p('forked'));

        const hits = await store.search!(p('forked'), 'lisbon porto', ['1', '2', '3'], 10);

        assert.deepStrictEqual(hits.map((hit) => ({ id: hit.id, seq: hit.seq, kind: hit.kind })).sort((a, b) => a.id.localeCompare(b.id)), [
          { id: '1', seq: 1, kind: 'opening' },
          { id: '2', seq: 2, kind: 'decision' },
          { id: '3', seq: 3, kind: 'opening' },
        ]);
      });

      it('sees the live spine only: an entry the caller does not name is never returned', async () => {
        const store = await indexed();
        const p = (label: string): string => placed(store, label);

        assert.deepStrictEqual((await store.search!(p('s1'), 'lisbon', ['2'], 10)).map((hit) => hit.id), ['2']);
        assert.deepStrictEqual(await store.search!(p('s1'), 'lisbon', [], 10), []);
      });

      it('returns at most limit hits, and nothing for a query with nothing to match or for another session', async () => {
        const store = await indexed();
        const p = (label: string): string => placed(store, label);
        await created(store, p('s2'));

        assert.strictEqual((await store.search!(p('s1'), 'lisbon', ['1', '2', '3'], 1)).length, 1);
        assert.deepStrictEqual(await store.search!(p('s1'), '  ', ['1', '2', '3'], 10), []);
        assert.deepStrictEqual(await store.search!(p('s2'), 'lisbon', ['1', '2', '3'], 10), []);
      });

      if (options.retention === 'all') {
        it('keeps the text of records below a floor, which search never offers once the entry is not live', async () => {
          const store = await indexed();
          const p = (label: string): string => placed(store, label);
          const { epoch } = await claimed(store, p('s1'));
          await store.append(p('s1'), { epoch, expectedHead: 3, rows: [row(4)], floor: 3, pending: 0, at: 2_100 });

          assert.deepStrictEqual(await store.search!(p('s1'), 'lisbon', ['3'], 10), []);
          assert.deepStrictEqual((await store.search!(p('s1'), 'lisbon', ['1', '2'], 10)).map((hit) => hit.id).sort(), ['1', '2']);
        });
      }
      else {
        it('forgets the text of records a floor pruned', async () => {
          const store = await indexed();
          const p = (label: string): string => placed(store, label);
          const { epoch } = await claimed(store, p('s1'));
          await store.append(p('s1'), { epoch, expectedHead: 3, rows: [row(4)], floor: 3, pending: 0, at: 2_100 });

          assert.deepStrictEqual(await store.search!(p('s1'), 'lisbon', ['1', '2', '3'], 10), []);
          assert.deepStrictEqual((await store.search!(p('s1'), 'porto', ['1', '2', '3'], 10)).map((hit) => hit.id), ['3']);
        });
      }

      it('retires the text of the entries a row names in the commit that writes it, and keeps the records', async () => {
        const store = await indexed();
        const p = (label: string): string => placed(store, label);
        const before = (await store.read(p('s1')))!.rows.map((stored) => stored.stored);
        const { epoch } = await claimed(store, p('s1'));

        await store.append(p('s1'), { epoch, expectedHead: 3, rows: [{ ...row(4), unindex: ['1'] }], pending: 0, at: 2_100 });

        assert.deepStrictEqual(await store.search!(p('s1'), 'tell', ['1', '2', '3'], 10), []);
        assert.deepStrictEqual((await store.search!(p('s1'), 'alfama', ['1', '2', '3'], 10)).map((hit) => hit.id), ['2']);
        assert.deepStrictEqual((await store.read(p('s1')))!.rows.slice(0, 3).map((stored) => stored.stored), before);
      });

      it('in one append, a row retires the text rows before it wrote, and keeps the text it writes itself', async () => {
        const store = await indexed();
        const p = (label: string): string => placed(store, label);
        const { epoch } = await claimed(store, p('s1'));

        await store.append(p('s1'), {
          epoch,
          expectedHead: 3,
          pending: 0,
          at: 2_100,
          rows: [
            { ...row(4, [{ id: '1', kind: 'opening', text: 'tell me about sintra palaces' }]), unindex: ['1'] },
            row(5, [{ id: '5.0', kind: 'summary', text: 'the beach at cascais' }]),
            { ...row(6), unindex: ['5.0'] },
          ],
        });

        assert.deepStrictEqual((await store.search!(p('s1'), 'tell', ['1', '2', '3', '5.0'], 10)).map((hit) => ({ id: hit.id, seq: hit.seq })), [{ id: '1', seq: 4 }]);
        assert.deepStrictEqual(await store.search!(p('s1'), 'cascais', ['1', '2', '3', '5.0'], 10), []);
      });
    });

    describe('through SessionLog', () => {
      async function opened(store: RecordStore): Promise<{ log: SessionLog; session: SessionData }> {
        const log = new SessionLog(store);

        return { log, session: (await log.create(HARNESS, USER)).session };
      }

      /** As a turn writes them: appended through an open, then its save, which carries control state and never entries. */
      async function appendSaved(log: SessionLog, session: SessionData, entries: readonly EntryBody[]): Promise<void> {
        const held = (await log.open(session.sessionId))!;

        for (const body of entries) {
          held.writer().append(body);
        }

        await held.save(session);
        await held.release();
      }

      it('action intent written mid-turn is there for a log that starts over the same facts', async () => {
        const store = await open();
        const { log, session } = await opened(store);
        await writeInterruptedTurn(log, session.sessionId, [PROBE_CALL], ['tu-1']);

        const restarted = await new SessionLog(store).inspect(session.sessionId);

        assert.deepStrictEqual(restarted?.actionExecution, { kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-1'] });
      });

      it('recovery answers a call an intent covers as interrupted and does not run it again', async () => {
        const store = await open();
        const { log, session } = await opened(store);
        await writeInterruptedTurn(log, session.sessionId, [PROBE_CALL], ['tu-1']);
        const ran: string[] = [];
        const seen: SpineEntry[][] = [];

        const result = await drainTurn((await harnessOver(store, ['done'], ran, seen)).turn({ input: 'again', sessionId: session.sessionId, ownerId: USER }));

        assert.strictEqual(result.outcome, 'success');
        assert.deepStrictEqual(ran, []);
        assert.strictEqual(seen[0]!.some((entry) => entry.kind === 'answer' && entry.actionId === 'tu-1' && entry.status === 'error'), true);
        assert.deepStrictEqual((await new SessionLog(store).inspect(session.sessionId))?.actionExecution, { kind: 'idle' });
      });

      it('recovery runs a call no intent covers, once', async () => {
        const store = await open();
        const { log, session } = await opened(store);
        await writeInterruptedTurn(log, session.sessionId, [PROBE_CALL]);
        const ran: string[] = [];

        const result = await drainTurn((await harnessOver(store, ['done'], ran)).turn({ input: 'again', sessionId: session.sessionId, ownerId: USER }));

        assert.strictEqual(result.outcome, 'success');
        assert.deepStrictEqual(ran, ['tu-1']);
      });

      it('a resume claim is taken once, by one of two logs racing for it; the other is refused or told the session is no longer paused', async () => {
        const store = await open();
        const { log, session } = await opened(store);
        session.pauseMetadata = { reason: 'immediate', timestamp: 1, calls: [{ actionId: 'tu-1', actionName: 'probe', actionInput: {} }], terminationMessage: 'awaits approval' };
        await appendSaved(log, session, [opening('go'), act([PROBE_CALL])]);
        const first = new SessionLog(store);
        const second = new SessionLog(store);
        await first.get(session.sessionId);
        await second.get(session.sessionId);

        const claims = await Promise.allSettled([first.claimResume(session.sessionId), second.claimResume(session.sessionId)]);

        assert.strictEqual(claims.filter((claim) => claim.status === 'fulfilled' && claim.value).length, 1);
        assert.strictEqual(claims.filter((claim) => claim.status === 'fulfilled' && !claim.value || claim.status === 'rejected' && [CONFLICT, FENCED, BUSY].includes((claim.reason as { code?: string }).code ?? '')).length, 1);
        assert.strictEqual((await new SessionLog(store).get(session.sessionId))?.pauseMetadata, undefined);
        assert.strictEqual(await first.claimResume(session.sessionId) || await second.claimResume(session.sessionId), false);
      });

      it('the terminal event of a turn follows its commit: the store holds the turn\'s state when the terminal arrives', async () => {
        const store = await open();
        const { session } = await opened(store);
        const ran: string[] = [];
        let headAtTerminal = -1;
        let lastKindAtTerminal = '';

        for await (const event of (await harnessOver(store, [[PROBE_CALL], 'done'], ran)).turn({ input: 'go', sessionId: session.sessionId, ownerId: USER }).events) {
          if (event.producer.kind === 'turn' && event.type === 'execution.completed') {
            const read = await store.read(session.sessionId);
            headAtTerminal = read?.head ?? -1;
            lastKindAtTerminal = read?.rows.at(-1)?.kind ?? '';
          }
        }

        assert.deepStrictEqual(ran, ['tu-1']);
        assert.strictEqual(lastKindAtTerminal, 'state');
        assert.strictEqual(headAtTerminal, (await store.meta(session.sessionId))!.head);
      });

      it('an action\'s intent is in the store before its executable runs', async () => {
        const store = await open();
        const { session } = await opened(store);
        let storedWhileRunning: string[] = [];
        const watching = createExecutable({
          name: 'probe',
          kind: 'action',
          description: 'Reads the store while it runs.',
          schema: z.object({}),
          execute: async () => {
            storedWhileRunning = ((await store.read(session.sessionId))?.rows ?? []).map((stored) => stored.kind);

            return 'seen';
          },
        });
        const harness = await openHarness({
          store,
          model: scriptedModel([[PROBE_CALL], 'done'], []),
          executables: [watching],
        });

        await drain(harness.turn({ input: 'go', sessionId: session.sessionId, ownerId: USER }).events);

        assert.deepStrictEqual(storedWhileRunning, ['entry', 'entry', 'action-intent']);
      });

      it('a halt from another log naming a request nothing admitted settles it: the running turn is fenced, and a redelivery is refused DUPLICATE_REQUEST and runs nothing', async () => {
        const store = await open();
        const { session } = await opened(store);
        const ran: string[] = [];
        const seen: SpineEntry[][] = [];
        let reach!: () => void;
        let letGo!: () => void;
        const reached = new Promise<void>((resolve) => {
          reach = resolve;
        });
        const held = new Promise<void>((resolve) => {
          letGo = resolve;
        });
        const holding = createExecutable({
          name: 'probe',
          kind: 'action',
          description: 'Records that it ran, then waits.',
          schema: z.object({}),
          idempotent: false,
          execute: async (_input, ctx) => {
            ran.push(ctx.actionId ?? '?');
            reach();
            await held;

            return 'probe ran';
          },
        });
        const turnEpochs: number[] = [];
        const watched = withClaim(store, async (sessionId) => {
          const claim = await store.claim(sessionId);
          turnEpochs.push(claim.epoch);

          return claim;
        });
        const harness = await openHarness({ store: watched, model: scriptedModel([[PROBE_CALL], 'done'], seen), executables: [holding] });
        const running = drainTurn(harness.turn({ input: 'go', sessionId: session.sessionId, ownerId: USER, requestId: 'req-1' }));
        await reached;
        // Over a lease a halt from elsewhere is refused SESSION_BUSY until the turn's lease lapses; releasing its epoch stands in for the TTL.
        await store.release?.(session.sessionId, turnEpochs.at(-1)!);

        const halted = await new SessionLog(store).halt(session.sessionId, { action: 'cancel', reason: 'operator', requestId: 'req-1' });
        const atHalt = await store.read(session.sessionId);
        letGo();

        assert.partialDeepStrictEqual(halted, { kind: 'written', claimed: true, settled: 'req-1' });
        assert.strictEqual((await running).error?.code, FENCED);
        assert.deepStrictEqual(await store.read(session.sessionId), atHalt);

        const calls = seen.length;
        const redelivered = await drainTurn(harness.turn({ input: 'go', sessionId: session.sessionId, ownerId: USER, requestId: 'req-1' }));
        const settled = await new SessionLog(store).settlementOf(session.sessionId, 'req-1');
        const settlements = (await store.read(session.sessionId))!.rows.filter((stored) => {
          const record = JSON.parse(stored.stored) as { kind?: string; op?: string; requestId?: string };

          return record.kind === 'request' && record.op === 'settled' && record.requestId === 'req-1';
        });

        assert.strictEqual(redelivered.error?.code, CoreErrors.DUPLICATE_REQUEST.code);
        assert.strictEqual(seen.length, calls);
        assert.deepStrictEqual(ran, ['tu-1']);
        assert.partialDeepStrictEqual(settled, { attempt: 1, result: { outcome: 'failure', terminationReason: 'Turn cancelled: operator', error: { code: CoreErrors.CANCELLED.code } } });
        assert.strictEqual(settlements.length, 1);
      });

      it('after a turn the resident cursor and a fold of the store agree', async () => {
        const store = await open();
        const { session } = await opened(store);
        const ran: string[] = [];

        const harness = await harnessOver(store, [[PROBE_CALL], 'done'], ran);
        await drainTurn(harness.turn({ input: 'go', sessionId: session.sessionId, ownerId: USER, requestId: 'req-1' }));

        const folded = (await new SessionLog(store).inspect(session.sessionId))!;

        assert.deepStrictEqual((await harness.log.get(session.sessionId))?.spine, [...folded.entries]);
        const held = (await harness.log.open(session.sessionId))!;
        assert.deepStrictEqual(held.actionExecution(), folded.actionExecution);
        await held.release();
        assert.deepStrictEqual(await harness.log.requests(session.sessionId), folded.requests);
      });

      it('after a floor move the resident cursor and a fold of the store agree', async () => {
        const store = await open();
        const { log, session } = await opened(store);
        const answer: TurnResult = { sessionId: session.sessionId, text: 'done', stopReason: 'finished', outcome: 'success', metadata: { iterations: 1, elapsedMs: 1, actionLog: [] } };

        for (let i = 0; i < 70; ++i) {
          await log.settle(session.sessionId, { requestId: `req-${i}`, attempt: 1, result: answer });
        }

        await appendSaved(log, session, [opening('hi'), finish('hello'), opening('more'), finish('sure')]);
        const compacting = (await log.open(session.sessionId))!;
        compacting.writer().compaction({ drop: ['71', '72'], insert: [{ before: '73', summaries: [summary('summary'), summary('ok')] }] }, 'compaction (conformance)');
        await compacting.save(session);
        await compacting.release();
        const folded = (await new SessionLog(store).inspect(session.sessionId))!;

        assert.deepStrictEqual(await log.requests(session.sessionId), folded.requests);
        const held = (await log.open(session.sessionId))!;
        assert.deepStrictEqual(held.actionExecution(), folded.actionExecution);
        await held.release();
      });

      it('after a turn, a compaction that moves the floor and another turn, the resident cursor answers what a fold of the store answers', async () => {
        const store = await open();
        const { session } = await opened(store);
        const harness = await harnessOver(store, [[PROBE_CALL], 'done', 'again', 'third'], []);
        await drainTurn(harness.turn({ input: 'go', sessionId: session.sessionId, ownerId: USER, requestId: 'req-1' }));
        await drainTurn(harness.turn({ input: 'and', sessionId: session.sessionId, ownerId: USER, requestId: 'req-2' }));

        // Drops the whole first exchange, so the floor passes req-1's settlement and the intent's anchor.
        const compacting = (await harness.log.open(session.sessionId))!;
        const writer = compacting.writer();
        const second = writer.openings.get('req-2')!;
        writer.compaction({ drop: writer.entries.filter((entry) => entry.seq < Number(second)).map((entry) => entry.id), insert: [{ before: second, summaries: [summary('summary'), summary('noted')] }] }, 'compaction (conformance)');
        await compacting.save(compacting.session);
        await compacting.release();
        await drainTurn(harness.turn({ input: 'next', sessionId: session.sessionId, ownerId: USER, requestId: 'req-3' }));
        const folded = (await new SessionLog(store).inspect(session.sessionId))!;
        const held = (await harness.log.open(session.sessionId))!;

        assert.deepStrictEqual(folded.requests.settled.get('req-1'), { requestId: 'req-1' });
        assert.deepStrictEqual([...held.writer().entries], [...folded.entries]);
        assert.deepStrictEqual(held.actionExecution(), folded.actionExecution);
        assert.deepStrictEqual(held.resumed(), folded.resumed);
        assert.deepStrictEqual([held.session.sessionState, held.session.pauseMetadata, held.session.lastTokenUsage], [folded.state?.sessionState, folded.state?.pause, folded.state?.tokenUsage]);
        await held.release();
        assert.deepStrictEqual(await harness.log.requests(session.sessionId), folded.requests);
      });

      it('after a compaction drops entries, the resident cursor\'s call verdict is a fold\'s, and one naming the open decision stages nothing', async () => {
        const store = await open();
        const { log, session } = await opened(store);
        const held = (await log.open(session.sessionId))!;
        const writer = held.writer();
        const calls = ['tu-1', 'tu-2', 'tu-3'].map((id): Call => ({ name: 'probe', id, input: {} }));

        for (const body of [opening('a'), finish('b'), opening('c')]) {
          writer.append(body);
        }

        writer.actionIntent(writer.append(act(calls)).id, ['tu-1', 'tu-2']);
        // An object output, so the cursor and the fold also agree that a store returns a value whole.
        writer.answer({ actionId: 'tu-1', status: 'success', output: { ran: true, rows: [1, { nested: 'kept' }] } });
        await writer.flush('commit');

        writer.compaction({ drop: ['1', '2'] }, 'compaction (conformance)');
        await writer.flush('commit');

        assert.throws(() => writer.compaction({ drop: ['4'] }, 'compaction (conformance)'), (error: { code?: unknown; details?: unknown }) => {
          assert.strictEqual(error.code, CoreErrors.SESSION_LOG_CORRUPT.code);
          assert.partialDeepStrictEqual(error.details, { reason: 'compaction-names-pinned' });

          return true;
        });

        await writer.flush('commit');
        const folded = (await new SessionLog(store).inspect(session.sessionId))!;

        assert.deepStrictEqual(folded.entries.map((entry) => entry.id), ['3', '4', '6']);
        assert.deepStrictEqual([...writer.entries], [...folded.entries]);
        assert.deepStrictEqual(folded.actionExecution, { kind: 'outstanding', neverStarted: ['tu-3'], outcomeUnknown: ['tu-2'] });
        assert.deepStrictEqual(held.actionExecution(), folded.actionExecution);
        await held.release();
      });

      it('after a compaction split across records, a fold of the store agrees with the writer\'s spine', async () => {
        const store = await open();
        const { log, session } = await opened(store);
        const writer = (await log.open(session.sessionId))!.writer();

        for (const body of [opening('a'), finish('b'), opening('c'), finish('d')]) {
          writer.append(body);
        }

        await writer.flush('commit');
        // A string and an object body in turn: a store carries any JSON a model summarizes into.
        const inserted = Array.from({ length: 300 }, (_, i) => summary(i % 2 === 0 ? `${i} ${'k'.repeat(1_024)}` : { note: `${i} ${'k'.repeat(1_024)}` }));

        const outcome = writer.compaction({ drop: ['1', '2'], insert: [{ before: '4', summaries: inserted }] }, 'compaction (conformance)');
        await writer.flush('commit');
        const folded = (await new SessionLog(store).inspect(session.sessionId))!;

        assert.ok(outcome.kind === 'staged' ? outcome.records : 0 > 1);
        assert.deepStrictEqual(folded.entries, [...writer.entries]);
        assert.deepStrictEqual(contentsIn(folded.entries.slice(0, 3)), ['c', inserted[0]!.body, inserted[1]!.body]);
        assert.strictEqual(folded.entries.length, 302);
      });

      it('after a takeover the old owner\'s save fails SESSION_FENCED, writes nothing, and drops its cursor', async () => {
        const store = await open();
        const { log, session } = await opened(store);
        await appendSaved(log, session, [opening('mine')]);
        await claimed(store, session.sessionId);

        await refused(log.save(session), { code: FENCED });

        assert.strictEqual(log.residentCursors, 0);
        assert.deepStrictEqual(seqsOf(await store.read(session.sessionId)), [1, 2]);
        assert.deepStrictEqual(contentsIn((await log.get(session.sessionId))!.spine), ['mine']);
      });

      it('after SESSION_WRITE_CONFLICT the loser drops its cursor and its next read is what won', async () => {
        const store = await open();
        let shared: SessionClaim | undefined;
        let sharedClaims = 0;
        const sharing = withClaim(store, async (sessionId) => {
          if (!shared) {
            return store.claim(sessionId);
          }

          sharedClaims += 1;

          return shared;
        });
        const { log, session } = await opened(sharing);
        const rival = new SessionLog(sharing);
        // Both hold the epoch they share, so only the head can tell them apart.
        shared = await claimed(store, session.sessionId);
        await appendSaved(rival, session, [opening('the rival got there first')]);

        await refused(log.save(session), { code: CONFLICT });

        shared = undefined;

        assert.ok(sharedClaims > 0);
        assert.strictEqual(log.residentCursors, 0);
        assert.deepStrictEqual(contentsIn((await log.get(session.sessionId))!.spine), ['the rival got there first']);
      });
    });
  });
}
