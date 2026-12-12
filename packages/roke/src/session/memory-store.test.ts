import { describe, expect, it, test } from 'bun:test';
import type { RecordStore, StoredRow } from '../core/index.js';
import { recordStoreConformance } from './record-store.conformance.js';
import { leasingStore } from './leasing-store.fixtures.js';
import { memoryStore } from './memory-store.js';
import { putThenCasStore } from './put-then-cas-store.fixtures.js';
import { SessionLog } from './session-log.js';

/** The reference store with its search hidden: the suite's no-search promises need a store that offers none. */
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

recordStoreConformance({ describe, it }, 'memoryStore', () => memoryStore(), { search: true });
recordStoreConformance({ describe, it }, 'memoryStore keeping every record', () => memoryStore({ retention: 'all' }), { search: true, retention: 'all' });
recordStoreConformance({ describe, it }, 'memoryStore without search', () => withoutSearch(memoryStore()), { search: false });

recordStoreConformance({ describe, it }, 'a put-then-CAS store over memory', () => putThenCasStore(), { search: false });
// A lease that outlives every case: the suite frees each claim it takes with `release`, earlier than the log would, which the fence allows.
recordStoreConformance({ describe, it }, 'memoryStore behind a lease that holds', () => leasingStore(memoryStore()), { search: true });

test('an unchanged retention floor leaves the previously stored rows alone', async () => {
  const store = memoryStore();
  const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
  const { epoch } = await store.claim(sessionId);
  let reads = 0;
  const first: StoredRow = {
    get seq() {
      ++reads;

      return 1;
    },
    kind: 'entry',
    stored: '{"seq":1}',
  };
  await store.append(sessionId, { epoch, expectedHead: 0, rows: [first], pending: 0, at: 1, floor: 1 });
  reads = 0;
  await store.append(sessionId, { epoch, expectedHead: 1, rows: [{ seq: 2, kind: 'entry', stored: '{"seq":2}' }], pending: 0, at: 2, floor: 1 });

  expect(reads).toBe(0);
});

describe('a store that puts rows and then moves its head', () => {
  function row(seq: number, stored: string): StoredRow {
    return { seq, kind: 'entry', stored };
  }

  test('rows put before a head CAS that failed are past the head, and a read does not serve them', async () => {
    let crash = false;
    const store = putThenCasStore({ failBeforeCas: () => crash });
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
    const { epoch } = await store.claim(sessionId);
    await store.append(sessionId, { epoch, expectedHead: 0, rows: [row(1, '{"seq":1}'), row(2, '{"seq":2}')], pending: 0, at: 1 });
    crash = true;

    await expect(store.append(sessionId, { epoch, expectedHead: 2, rows: [row(3, 'orphan 3'), row(4, 'orphan 4')], pending: 0, at: 2 })).rejects.toThrow('crashed between the row puts and the head CAS');

    expect(store.rowItems(sessionId)).toBe(4);
    expect(await store.read(sessionId)).toEqual({ head: 2, floor: 1, rows: [row(1, '{"seq":1}'), row(2, '{"seq":2}')] });
    expect((await store.meta(sessionId))?.head).toBe(2);
  });

  test('a later writer commits the seqs an orphan holds, and a read serves the committed rows, never the orphan', async () => {
    let crash = true;
    const store = putThenCasStore({ failBeforeCas: () => crash });
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
    const orphaned = (await store.claim(sessionId)).epoch;
    await expect(store.append(sessionId, { epoch: orphaned, expectedHead: 0, rows: [row(1, 'orphan 1'), row(2, 'orphan 2')], pending: 0, at: 1 })).rejects.toThrow();
    crash = false;

    const { epoch, head } = await store.claim(sessionId);
    await store.append(sessionId, { epoch, expectedHead: head, rows: [row(1, 'committed 1')], pending: 0, at: 2 });

    expect(store.rowItems(sessionId)).toBe(3);
    expect(await store.read(sessionId)).toEqual({ head: 1, floor: 1, rows: [row(1, 'committed 1')] });
  });

  test('a newer writer that puts rows at seqs already committed fails its CAS, and a read serves the committed rows, never the newer orphans', async () => {
    const store = putThenCasStore();
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
    const first = (await store.claim(sessionId)).epoch;
    await store.append(sessionId, { epoch: first, expectedHead: 0, rows: [row(1, 'committed 1'), row(2, 'committed 2')], pending: 0, at: 1 });

    // A claim that does not look at the head it returned, then an append from a stale cursor.
    const stale = (await store.claim(sessionId)).epoch;
    await expect(store.append(sessionId, { epoch: stale, expectedHead: 0, rows: [row(1, 'orphan 1'), row(2, 'orphan 2')], pending: 0, at: 2 })).rejects.toThrow('another writer committed seq 1');

    expect(store.rowItems(sessionId)).toBe(4);
    expect(await store.read(sessionId)).toEqual({ head: 2, floor: 1, rows: [row(1, 'committed 1'), row(2, 'committed 2')] });
  });

  test('a floor move drops the committed ranges wholly below it, so the head item does not grow with the turns', async () => {
    const store = putThenCasStore();
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');

    for (let seq = 1; seq <= 3; ++seq) {
      const { epoch, head } = await store.claim(sessionId);
      await store.append(sessionId, { epoch, expectedHead: head, rows: [row(seq, `committed ${seq}`)], pending: 0, at: seq });
    }

    expect(store.runItems(sessionId)).toBe(4);

    const { epoch, head } = await store.claim(sessionId);
    await store.append(sessionId, { epoch, expectedHead: head, rows: [row(4, 'committed 4')], floor: 3, pending: 0, at: 4 });

    expect(store.runItems(sessionId)).toBe(2);
    expect(await store.read(sessionId)).toEqual({ head: 4, floor: 3, rows: [row(3, 'committed 3'), row(4, 'committed 4')] });
  });
});
