import { describe, test, expect } from 'bun:test';
import type { RuntimeEvent, SearchHit, SpineEntry } from '../core/index.js';
import { createSpine } from '../runtime/index.js';
import type { ExecutableContext } from '../runtime/index.js';
import type { SessionWriter } from '../session/index.js';
import { actionsOf, noteRecords, spineSearch, stageBatchIntent } from './loop-utils.js';

describe('noteRecords', () => {
  const ctx: ExecutableContext = {
    executionId: 'loop',
    producer: { id: 'loop:loop', kind: 'turn', name: 'loop' },
    child() { return this; },
    progress(message: string, details?: Record<string, unknown>): RuntimeEvent {
      return { type: 'execution.progress', executionId: this.executionId, timestamp: 0, producer: this.producer, message, details: details ?? {} } as RuntimeEvent;
    },
    partial(value: unknown): RuntimeEvent {
      return { type: 'execution.partial', executionId: this.executionId, timestamp: 0, producer: this.producer, value } as RuntimeEvent;
    },
  };
  const committed = { slot: 0, position: 1, lineage: 1 };

  test('a flush that appended records says so on one progress event carrying its range, kinds and commit position', () => {
    const events = [...noteRecords(ctx, { from: 3, to: 4, kinds: ['entry', 'compaction'], committed })];

    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({ message: 'session records appended', details: { from: 3, to: 4, kinds: ['entry', 'compaction'], slot: 0, position: 1 } });
    expect((events[0] as { details?: Record<string, unknown> }).details).not.toHaveProperty('rebuilt');
  });

  test('a flush that appended nothing says nothing', () => {
    expect([...noteRecords(ctx, undefined)]).toEqual([]);
  });
});

describe('actionsOf', () => {
  const spine = createSpine();

  spine.append({ kind: 'entry', entry: 'decision', op: 'act', actions: [{ id: 't1', name: 'lookup', input: { q: 'a' } }, { id: 't2', name: 'fetch', input: {} }] });

  const entry = spine.entries[0]!;

  test('a folded act\'s recorded actions, all or those named, in a fresh array, without mapping or filtering its actions array', () => {
    const map = Array.prototype.map;
    const filter = Array.prototype.filter;
    let onActions = 0;

    function countingMap<T, U>(this: T[], callback: (value: T, index: number, array: T[]) => U): U[] {
      onActions += this === entry.actions ? 1 : 0;

      return map.call(this, callback) as U[];
    }

    function countingFilter<T>(this: T[], predicate: (value: T, index: number, array: T[]) => unknown): T[] {
      onActions += this === entry.actions ? 1 : 0;

      return filter.call(this, predicate) as T[];
    }

    Array.prototype.map = countingMap as typeof map;
    Array.prototype.filter = countingFilter as typeof filter;

    let all: unknown[] = [];
    let named: unknown[] = [];

    try {
      all = actionsOf(entry);
      named = actionsOf(entry, ['t2']);
    }
    finally {
      Array.prototype.map = map;
      Array.prototype.filter = filter;
    }

    expect(onActions).toBe(0);
    expect(all).not.toBe(entry.actions);
    expect(all).toHaveLength(2);
    expect(all[0]).toBe(entry.actions![0]);
    expect(all[1]).toBe(entry.actions![1]);
    expect(named).toHaveLength(1);
    expect(named[0]).toBe(entry.actions![1]);
  });
});

describe('stageBatchIntent', () => {
  test('returns empty intent when anchor, records, items, or non-idempotent actions are absent', () => {
    let calls = 0;
    const records = {
      actionIntent() {
        calls += 1;

        return 1;
      },
    } as unknown as SessionWriter;

    expect(stageBatchIntent(undefined, [{ id: 'a', idem: false }], (i) => i.id, (i) => i.idem, records)).toEqual({ intentSeq: undefined, covered: new Set() });
    expect(stageBatchIntent('1', [{ id: 'a', idem: false }], (i) => i.id, (i) => i.idem, undefined)).toEqual({ intentSeq: undefined, covered: new Set() });
    expect(stageBatchIntent('1', [], (i: { id: string; idem: boolean }) => i.id, (i) => i.idem, records)).toEqual({ intentSeq: undefined, covered: new Set() });
    expect(stageBatchIntent('1', [{ id: 'a', idem: true }], (i) => i.id, (i) => i.idem, records)).toEqual({ intentSeq: undefined, covered: new Set() });
    expect(calls).toBe(0);
  });

  test('stages one intent covering only non-idempotent action ids in order', () => {
    const recorded: { anchor: string; ids: readonly string[] }[] = [];
    const records = {
      actionIntent(anchor: string, ids: readonly string[]) {
        recorded.push({ anchor, ids });

        return 7;
      },
    } as unknown as SessionWriter;

    const staged = stageBatchIntent(
      '4',
      [{ id: 'a', idem: true }, { id: 'b', idem: false }, { id: 'c', idem: false }],
      (i) => i.id,
      (i) => i.idem,
      records,
    );

    expect(staged.intentSeq).toBe(7);
    expect([...staged.covered]).toEqual(['b', 'c']);
    expect(recorded).toEqual([{ anchor: '4', ids: ['b', 'c'] }]);
  });
});

describe('spineSearch', () => {
  test('returns undefined when records or search capability is absent', () => {
    expect(spineSearch(undefined)).toBeUndefined();
    expect(spineSearch({ entries: [] } as unknown as SessionWriter)).toBeUndefined();
  });

  test('a ranked search for recent entries stops before reading the older prefix', async () => {
    const spine = createSpine();
    spine.append({ kind: 'entry', entry: 'opening', input: 'old' });
    const second = spine.append({ kind: 'entry', entry: 'opening', input: 'one' });
    const third = spine.append({ kind: 'entry', entry: 'opening', input: 'two' });
    const entries = [...spine.entries];
    let reads = 0;
    Object.defineProperty(entries, 0, { get() {
      ++reads;

      return spine.entries[0];
    } });
    const records = { entries, search: async () => [second, third].map(({ id }) => ({ id })) } as unknown as SessionWriter;

    expect(await spineSearch(records)!('recent')).toEqual([second, third]);
    expect(reads).toBe(0);
  });

  test('short-circuits on zero hits and filters out hits no longer on the live spine', async () => {
    const spine = createSpine();
    const first = spine.append({ kind: 'entry', entry: 'opening', input: 'hello' });
    let entriesRead = 0;
    let nextHits: SearchHit[] = [];

    const records = {
      get entries(): readonly SpineEntry[] {
        entriesRead += 1;

        return spine.entries;
      },
      async search() {
        return nextHits;
      },
    } as unknown as SessionWriter;

    const search = spineSearch(records)!;

    expect(await search('missing')).toEqual([]);
    expect(entriesRead).toBe(0);

    nextHits = [
      { id: '999', kind: 'opening', seq: 999, snippet: 'gone' },
      { id: first.id, kind: 'opening', seq: first.seq, snippet: 'hello' },
    ];

    const matched = await search('hello');

    expect(matched).toEqual([first]);
    expect(entriesRead).toBe(1);
  });
});
