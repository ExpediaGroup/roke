import { describe, expect, spyOn, test } from 'bun:test';
import type { RecordStore } from '../core/index.js';
import { CoreErrors, toRuntimeError } from '../core/index.js';
import { bodiesOf, drain, gate, scriptedModel } from '../loop/test-helpers.fixtures.js';
import { openHarness } from '../harness/index.js';
import { createExecutable, refusedResult } from '../runtime/index.js';
import { z } from 'zod';
import { countingStore } from './counting-store.fixtures.js';
import type { CountingStore } from './counting-store.fixtures.js';
import { memoryStore } from './memory-store.js';
import { putThenCasStore } from './put-then-cas-store.fixtures.js';
import { SessionLog } from './session-log.js';
import type { RequestAdmission } from './session-log.js';

const SHARED_STORES: [string, () => RecordStore][] = [['memoryStore', () => memoryStore()], ['putThenCasStore', () => putThenCasStore()]];
const STALE_SHAPES: ['no epoch' | 'superseded epoch'][] = [['no epoch'], ['superseded epoch']];

function message(requestId: string): RequestAdmission {
  return { requestId, input: { kind: 'input', input: requestId } };
}

function outcome(sessionId: string): ReturnType<typeof refusedResult> {
  return refusedResult(sessionId, toRuntimeError(CoreErrors.CANCELLED.create('done elsewhere')));
}

async function codeOf(work: Promise<unknown>): Promise<string> {
  return work.then((value) => (value as { kind?: string }).kind ?? 'ok', (error: { code?: string }) => error.code ?? String(error));
}

/** Log `a` holds a cursor the other writer is about to move past: created here (no epoch) or opened and released (a superseded epoch once `b` writes). */
async function staleLog(store: RecordStore, shape: 'no epoch' | 'superseded epoch'): Promise<{ a: SessionLog; b: SessionLog; sessionId: string }> {
  const a = new SessionLog(store);
  const b = new SessionLog(store);
  const { session: { sessionId } } = await a.create('agent', 'u1');

  if (shape === 'superseded epoch') {
    await (await a.open(sessionId))!.release();
  }

  return { a, b, sessionId };
}

async function pendingIds(store: RecordStore, sessionId: string): Promise<string[]> {
  return (await new SessionLog(store).requests(sessionId)).pending.map((request) => request.requestId);
}

describe('an admission from a cursor another writer moved past', () => {
  test('with no epoch lands on its first call, claiming once', async () => {
    const store = countingStore();
    const { a, b, sessionId } = await staleLog(store, 'no epoch');
    await b.admit(sessionId, message('req-0'));
    const claims = store.calls('claim');

    expect((await a.admit(sessionId, message('req-1'))).kind).toBe('admitted');
    expect(store.calls('claim')).toBe(claims + 1);
    expect(await pendingIds(store, sessionId)).toEqual(['req-0', 'req-1']);
  });

  test('with a superseded epoch lands on its first call: one refused append, then one cold read, claim and append', async () => {
    const store = countingStore();
    const { a, b, sessionId } = await staleLog(store, 'superseded epoch');
    await b.admit(sessionId, message('req-0'));
    const append = spyOn(store, 'append');
    const before = { meta: store.calls('meta'), read: store.calls('read'), claim: store.calls('claim'), append: store.calls('append') };

    expect((await a.admit(sessionId, message('req-1'))).kind).toBe('admitted');
    expect(append.mock.calls).toHaveLength(2);
    expect([store.calls('meta') - before.meta, store.calls('read') - before.read, store.calls('claim') - before.claim, store.calls('append') - before.append]).toEqual([1, 1, 1, 1]);
    expect(await pendingIds(store, sessionId)).toEqual(['req-0', 'req-1']);
  });

  test('a repeated id another writer settled is answered settled from the fresh view, not refused', async () => {
    const store = countingStore();
    const { a, b, sessionId } = await staleLog(store, 'superseded epoch');
    await b.admit(sessionId, message('req-1'));
    await b.settle(sessionId, { requestId: 'req-1', attempt: 1, result: outcome(sessionId) });

    expect((await a.admit(sessionId, message('req-1'))).kind).toBe('settled');
  });

  test('a repeated id the view holds pending, settled since by another writer, is answered settled after one claim and no append', async () => {
    const store = countingStore();
    const a = new SessionLog(store);
    const b = new SessionLog(store);
    const { session: { sessionId } } = await a.create('agent', 'u1');
    await a.admit(sessionId, message('req-1'));
    await b.settle(sessionId, { requestId: 'req-1', attempt: 1, result: outcome(sessionId) });
    const claims = store.calls('claim');
    const appends = store.calls('append');

    expect((await a.admit(sessionId, message('req-1'))).kind).toBe('settled');
    expect([store.calls('claim') - claims, store.calls('append') - appends]).toEqual([1, 0]);
  });
});

describe('an attempt and a settlement from a stale cursor', () => {
  test('an attempt the view lacks lands after a fresh read', async () => {
    const store = countingStore();
    const { a, b, sessionId } = await staleLog(store, 'no epoch');
    await b.admit(sessionId, message('req-1'));

    expect(await a.attempt(sessionId, 'req-1')).toMatchObject({ attempts: 2 });
    expect((await new SessionLog(store).requests(sessionId)).pending.find((request) => request.requestId === 'req-1')!.attempts).toBe(2);
  });

  test('an attempt still missing after the fresh read throws, after one claim', async () => {
    const store = countingStore();
    const { a, sessionId } = await staleLog(store, 'no epoch');
    const claims = store.calls('claim');

    await expect(a.attempt(sessionId, 'req-none')).rejects.toThrow('is not pending');
    expect(store.calls('claim')).toBe(claims + 1);
  });

  test('a settlement from a cursor with no epoch lands on its first call after one claim', async () => {
    const store = countingStore();
    const { a, b, sessionId } = await staleLog(store, 'no epoch');
    await b.admit(sessionId, message('req-3'));
    const claims = store.calls('claim');

    await a.settle(sessionId, { requestId: 'req-3', attempt: 1, result: outcome(sessionId) });

    expect(store.calls('claim')).toBe(claims + 1);
    expect((await new SessionLog(store).requests(sessionId)).settled.has('req-3')).toBe(true);
  });

  test('guard: a settlement on a superseded epoch is refused SESSION_FENCED with no claim, and the request stays pending', async () => {
    const store = countingStore();
    const { a, b, sessionId } = await staleLog(store, 'superseded epoch');
    await b.admit(sessionId, message('req-2'));
    const claims = store.calls('claim');

    await expect(a.settle(sessionId, { requestId: 'req-2', attempt: 1, result: outcome(sessionId) })).rejects.toMatchObject({ code: CoreErrors.SESSION_FENCED.code });
    expect(store.calls('claim')).toBe(claims);
    expect(await pendingIds(store, sessionId)).toEqual(['req-2']);
  });
});

describe('a write while an open holds the cursor', () => {
  test('lands from a superseded epoch while the other node\'s turn runs, and fences that turn at its next commit', async () => {
    const store = countingStore();
    const { a, b, sessionId } = await staleLog(store, 'superseded epoch');
    const turn = (await b.open(sessionId))!;
    turn.writer().append(bodiesOf({ role: 'user', content: [{ type: 'text', text: 'hi' }] })[0]!);

    expect((await a.admit(sessionId, message('req-a'))).kind).toBe('admitted');
    await expect(turn.writer().flush('commit')).rejects.toMatchObject({ code: CoreErrors.SESSION_FENCED.code });
    await turn.release();
  });

  test('guard: a fenced held cursor refuses the admission with no claim, and the open saves nothing more', async () => {
    const store = countingStore();
    const a = new SessionLog(store);
    const { session: { sessionId } } = await a.create('agent', 'u1');
    const held = (await a.open(sessionId))!;
    await store.claim(sessionId);
    const claims = store.calls('claim');

    await expect(a.admit(sessionId, message('req-h'))).rejects.toMatchObject({ code: CoreErrors.SESSION_FENCED.code });
    expect(store.calls('claim')).toBe(claims);
    const calls = store.trace.length;
    await expect(held.save(held.session)).rejects.toMatchObject({ code: CoreErrors.SESSION_FENCED.code });
    expect(store.trace).toHaveLength(calls);
  });
});

describe('a halt\'s claimed path', () => {
  test('retries no SESSION_WRITE_CONFLICT: the conflict is the caller\'s after one append', async () => {
    const store = countingStore();
    const { a, b, sessionId } = await staleLog(store, 'no epoch');
    await b.admit(sessionId, message('req-0'));
    const append = spyOn(store, 'append').mockImplementationOnce(async () => {
      throw CoreErrors.SESSION_WRITE_CONFLICT.create('conflict');
    });

    await expect(a.halt(sessionId, { action: 'cancel' })).rejects.toMatchObject({ code: CoreErrors.SESSION_WRITE_CONFLICT.code });
    expect(append.mock.calls).toHaveLength(1);
  });
});

// Pinned from the turn before halts could name a request: a session that never halts pays nothing for it.
const TURN_APPENDS = [['entry', 'entry', 'action-intent'], ['entry'], ['entry', 'request', 'state']];

function unsafeProbe() {
  return createExecutable({ name: 'probe', kind: 'action', description: 'Runs once.', schema: z.object({}), idempotent: false, execute: () => 'probe ran' });
}

function costOf(store: CountingStore): () => Record<'meta' | 'read' | 'claim' | 'append', number> {
  const start = { meta: store.calls('meta'), read: store.calls('read'), claim: store.calls('claim'), append: store.calls('append') };

  return () => ({ meta: store.calls('meta') - start.meta, read: store.calls('read') - start.read, claim: store.calls('claim') - start.claim, append: store.calls('append') - start.append });
}

describe('what a fresh write costs a session that is not stale', () => {
  test('an admission to a session whose last turn ran on this log is one append', async () => {
    const store = countingStore();
    const log = new SessionLog(store);
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await (await log.open(sessionId))!.release();
    const cost = costOf(store);

    await log.admit(sessionId, message('req-1'));

    expect(cost()).toEqual({ meta: 0, read: 0, claim: 0, append: 1 });
  });

  test('an admission during a turn on this log is one append, no claim', async () => {
    const store = countingStore();
    const log = new SessionLog(store);
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const open = (await log.open(sessionId))!;
    const cost = costOf(store);

    await log.admit(sessionId, message('req-1'));

    expect(cost()).toEqual({ meta: 0, read: 0, claim: 0, append: 1 });
    await open.release();
  });

  test('an admission to a session this log created and has not run is one meta, one claim, one append', async () => {
    const store = countingStore();
    const log = new SessionLog(store);
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const cost = costOf(store);

    await log.admit(sessionId, message('req-1'));

    expect(cost()).toEqual({ meta: 1, read: 0, claim: 1, append: 1 });
  });

  test('a cold admission is one meta, one read, one claim, one append', async () => {
    const store = countingStore();
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
    const cost = costOf(store);

    await new SessionLog(store).admit(sessionId, message('req-1'));

    expect(cost()).toEqual({ meta: 1, read: 1, claim: 1, append: 1 });
  });

  test('a settlement on a cold log is one meta, one read, one claim, one append', async () => {
    const store = countingStore();
    const writer = new SessionLog(store);
    const { session: { sessionId } } = await writer.create('agent', 'u1');
    await writer.admit(sessionId, message('req-1'));
    const cost = costOf(store);

    await new SessionLog(store).settle(sessionId, { requestId: 'req-1', attempt: 1, result: outcome(sessionId) });

    expect(cost()).toEqual({ meta: 1, read: 1, claim: 1, append: 1 });
  });

  test('a bare-harness turn for a request no halt named appends what it always has: the intent before the body, the answer, then the turn\'s end with its settlement', async () => {
    const store = countingStore();
    const harness = await openHarness({ store, model: scriptedModel([[{ name: 'probe', toolUseId: 'tu-1', input: {} }], 'done']), executables: [unsafeProbe()] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    const cost = costOf(store);

    await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' }));

    expect(store.appended).toEqual(TURN_APPENDS);
    expect(cost()).toMatchObject({ append: TURN_APPENDS.length });
  });

  test('two admissions at once to a session whose last turn ran on this log are two appends and no claim', async () => {
    const store = countingStore();
    const log = new SessionLog(store);
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await (await log.open(sessionId))!.release();
    const cost = costOf(store);

    await Promise.all([log.admit(sessionId, message('req-1')), log.admit(sessionId, message('req-2'))]);

    expect(cost()).toEqual({ meta: 0, read: 0, claim: 0, append: 2 });
  });

  test('two cold admissions at once on one log are two claims and both land, in countingStore\'s microtask order', async () => {
    const store = countingStore();
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
    const log = new SessionLog(store);
    const cost = costOf(store);

    const results = await Promise.all([log.admit(sessionId, message('req-1')), log.admit(sessionId, message('req-2'))]);

    expect(results.map((result) => result.kind)).toEqual(['admitted', 'admitted']);
    expect(cost()).toEqual({ meta: 2, read: 2, claim: 2, append: 2 });
  });

  test('two admissions at once from a cursor with no epoch another log moved past are three metas, one read, two claims and two appends', async () => {
    const store = countingStore();
    const { a, b, sessionId } = await staleLog(store, 'no epoch');
    await b.admit(sessionId, message('req-0'));
    const cost = costOf(store);

    const results = await Promise.all([a.admit(sessionId, message('req-1')), a.admit(sessionId, message('req-2'))]);

    expect(results.map((result) => result.kind)).toEqual(['admitted', 'admitted']);
    expect(cost()).toEqual({ meta: 3, read: 1, claim: 2, append: 2 });
  });

  test('two admissions at once from a superseded epoch another log moved past are one meta, one read, two claims, two landed appends and two refused', async () => {
    const store = countingStore();
    const { a, b, sessionId } = await staleLog(store, 'superseded epoch');
    await b.admit(sessionId, message('req-0'));
    const cost = costOf(store);
    const append = spyOn(store, 'append');

    const results = await Promise.all([a.admit(sessionId, message('req-1')), a.admit(sessionId, message('req-2'))]);

    expect(results.map((result) => result.kind)).toEqual(['admitted', 'admitted']);
    expect(cost()).toEqual({ meta: 1, read: 1, claim: 2, append: 2 });
    expect(append.mock.calls).toHaveLength(4);
  });
});

describe('two writes at once from a log whose cursor another writer moved past', () => {
  test('two halts are both written, with two claims and two appends', async () => {
    const store = countingStore();
    const { a, b, sessionId } = await staleLog(store, 'no epoch');
    await b.admit(sessionId, message('req-1'));
    await b.admit(sessionId, message('req-2'));
    const cost = costOf(store);

    const halts = await Promise.all([a.halt(sessionId, { action: 'cancel' }), a.halt(sessionId, { action: 'cancel' })]);

    expect(halts.map((halted) => halted.kind)).toEqual(['written', 'written']);
    expect(halts.map((halted) => halted.kind === 'written' && halted.claimed)).toEqual([true, true]);
    expect(new Set(halts.map((halted) => halted.kind === 'written' ? halted.seq : 0)).size).toBe(2);
    expect(cost()).toMatchObject({ claim: 2, append: 2 });
    expect((await new SessionLog(store).requests(sessionId)).pending.every((request) => request.halt)).toBe(true);
  });

  describe.each(SHARED_STORES)('two admissions over %s', (_name, makeStore) => {
    test.each(STALE_SHAPES)('from a cursor with %s both land in order', async (shape) => {
      const store = makeStore();
      const { a, b, sessionId } = await staleLog(store, shape);
      await b.admit(sessionId, message('req-0'));

      const results = await Promise.all([a.admit(sessionId, message('req-1')), a.admit(sessionId, message('req-2'))]);

      expect(results.map((result) => result.kind)).toEqual(['admitted', 'admitted']);
      expect(await pendingIds(store, sessionId)).toEqual(['req-0', 'req-1', 'req-2']);
    });
  });

  test('an admission and a halt both land', async () => {
    const store = memoryStore();
    const { a, b, sessionId } = await staleLog(store, 'no epoch');
    await b.admit(sessionId, message('req-0'));

    const [admitted, halted] = await Promise.all([a.admit(sessionId, message('req-1')), a.halt(sessionId, { action: 'cancel' })]);
    const pending = (await new SessionLog(store).requests(sessionId)).pending;

    expect(admitted.kind).toBe('admitted');
    expect(halted.kind).toBe('written');
    expect(pending.map((request) => request.requestId)).toEqual(['req-0', 'req-1']);
    expect(pending.map((request) => halted.kind === 'written' && request.halt?.seq === halted.seq)).toEqual(pending.map((request) => halted.kind === 'written' && halted.seq > request.seq));
    expect(pending[0]!.halt).toMatchObject({ action: 'cancel' });
  });

  test('an open racing an admission on a stale superseded cursor does not turn the admission into a conflict', async () => {
    const store = memoryStore();
    const { a, b, sessionId } = await staleLog(store, 'superseded epoch');
    await b.admit(sessionId, message('req-0'));

    const [open, admitted] = await Promise.all([a.open(sessionId), a.admit(sessionId, message('req-1'))]);

    expect(admitted.kind).toBe('admitted');
    open!.writer().append(bodiesOf({ role: 'user', content: [{ type: 'text', text: 'hi' }] })[0]!);
    await open!.writer().flush('commit');
    await open!.release();
    expect(await pendingIds(store, sessionId)).toEqual(['req-0', 'req-1']);
  });
});

function macrotask(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, 0));
}

function entryNames(store: CountingStore, from: number): string[] {
  return store.trace.slice(from).map((entry) => entry.split(' ')[0]!).filter((name) => name === 'claim' || name === 'read' || name === 'append');
}

/** A reread that loops would never leave the microtask queue, so a test's own timeout could not fire: the store throws instead. */
const READ_CAP = 5;

describe('a claim-and-reread racing other reads and writes on one session', () => {
  test('a read racing the reread installs a cursor behind the claim\'s head: the reread reads again and the admission lands', async () => {
    const store = countingStore();
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
    const b = new SessionLog(store);
    const a = new SessionLog(store);
    const readHeld = gate();
    const claimHeld = gate();
    let rereading = false;
    let reads = 0;
    let claims = 0;
    const read = store.read.bind(store);
    const meta = store.meta.bind(store);
    const claim = store.claim.bind(store);
    spyOn(store, 'read').mockImplementation(async (id) => {
      reads += 1;
      const call = reads;
      const result = await read(id);

      if (call === 1) {
        await readHeld.opened;
      }

      return result;
    });
    spyOn(store, 'meta').mockImplementation(async (id) => {
      const result = await meta(id);

      if (rereading) {
        readHeld.open();
        // The stale read installs its cursor before the reread looks.
        await macrotask();
      }

      return result;
    });
    spyOn(store, 'claim').mockImplementation(async (id) => {
      claims += 1;

      if (claims === 1) {
        await claimHeld.opened;
      }

      return claim(id);
    });

    const requests = a.requests(sessionId);
    const admitted = a.admit(sessionId, message('req-1'));
    await macrotask();
    await b.admit(sessionId, message('req-0'));
    rereading = true;
    claimHeld.open();

    expect((await admitted).kind).toBe('admitted');
    await requests;
    // The held read, the claim's first reread (which reuses what the held read installed), then the reread's second read.
    expect(reads).toBe(4);
    expect(await pendingIds(store, sessionId)).toEqual(['req-0', 'req-1']);
  });

  test('two claim-and-rereads on one session are ordered: both writes land, in countingStore\'s microtask order', async () => {
    const store = countingStore();
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
    const a = new SessionLog(store);
    await a.requests(sessionId);
    await new SessionLog(store).admit(sessionId, message('req-0'));
    const start = store.trace.length;
    const meta = store.meta.bind(store);
    const read = store.read.bind(store);
    const append = store.append.bind(store);
    const readHeld = gate();
    const appended = gate();
    let metas = 0;
    let reads = 0;
    spyOn(store, 'read').mockImplementation(async (id) => {
      reads += 1;
      const call = reads;
      const result = await read(id);

      if (call === 1) {
        await Promise.race([readHeld.opened, macrotask()]);
      }

      return result;
    });
    spyOn(store, 'meta').mockImplementation(async (id) => {
      metas += 1;
      const result = await meta(id);

      if (metas === 4) {
        readHeld.open();
        await Promise.race([appended.opened, macrotask()]);
      }

      return result;
    });
    spyOn(store, 'append').mockImplementation(async (id, request) => {
      appended.open();

      return append(id, request);
    });

    const results = await Promise.all([codeOf(a.admit(sessionId, message('req-1'))), codeOf(a.admit(sessionId, message('req-2')))]);

    expect(results).toEqual(['admitted', 'admitted']);
    const trace = entryNames(store, start);

    expect(trace).toEqual(['claim', 'read', 'append', 'claim', 'append']);
    expect(await pendingIds(store, sessionId)).toEqual(['req-0', 'req-1', 'req-2']);
  });

  test('a later claim between the claim and the reread ends in SESSION_FENCED after a bounded number of reads', async () => {
    const store = countingStore();
    const a = new SessionLog(store);
    const b = new SessionLog(store);
    const { session: { sessionId } } = await a.create('agent', 'u1');
    await b.admit(sessionId, message('req-0'));
    const claimHeld = gate();
    const claimed = gate();
    const claim = store.claim.bind(store);
    const read = store.read.bind(store);
    let claims = 0;
    let reads = 0;
    let counting = false;
    spyOn(store, 'claim').mockImplementation(async (id) => {
      claims += 1;
      const result = await claim(id);

      if (claims === 1) {
        claimed.open();
        await claimHeld.opened;
      }

      return result;
    });
    spyOn(store, 'read').mockImplementation(async (id) => {
      reads += counting ? 1 : 0;

      if (reads > READ_CAP) {
        throw new Error('the reread keeps reading: it never settles on the claim\'s head');
      }

      return read(id);
    });

    const admitted = codeOf(a.admit(sessionId, message('req-1')));
    await claimed.opened;
    await b.admit(sessionId, message('req-x'));
    counting = true;
    claimHeld.open();

    expect(await admitted).toBe(CoreErrors.SESSION_FENCED.code);
    expect(reads).toBeLessThanOrEqual(2);
    expect(await pendingIds(store, sessionId)).toEqual(['req-0', 'req-x']);
  });
});

describe('a claim made with no open', () => {
  function leaseTrace(store: CountingStore, from: number): string[] {
    return store.trace.slice(from).filter((entry) => /^(claim|release|append) /.test(entry));
  }

  test('a cold admission is released once its append commits, before the turn\'s open claims', async () => {
    const store = countingStore({ release: true });
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
    const log = new SessionLog(store);
    const start = store.trace.length;

    expect((await log.admit(sessionId, message('req-1'))).kind).toBe('admitted');
    expect(store.trace.slice(start)).toEqual(['meta', 'read', 'claim 1', 'append request', 'release 1']);

    await (await log.open(sessionId))!.release();

    expect(leaseTrace(store, start)).toEqual(['claim 1', 'append request', 'release 1', 'claim 2', 'release 2']);
  });

  test('a claimed halt over nothing pending writes nothing and releases its claim', async () => {
    const store = countingStore({ release: true });
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
    const start = store.trace.length;

    expect(await new SessionLog(store).halt(sessionId, { action: 'cancel', reason: 'operator' })).toEqual({ kind: 'idle' });
    expect(leaseTrace(store, start)).toEqual(['claim 1', 'release 1']);
  });

  test('a claimed halt naming a request nothing admitted is one append of its settlement, then the release', async () => {
    const store = countingStore({ release: true });
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
    const start = store.trace.length;

    expect(await new SessionLog(store).halt(sessionId, { action: 'cancel', reason: 'operator', requestId: 'r' })).toMatchObject({ kind: 'written', settled: 'r' });
    expect(leaseTrace(store, start)).toEqual(['claim 1', 'append request', 'release 1']);
  });

  test('an admission that finds its id pending after the fresh read writes nothing and releases its claim', async () => {
    const store = countingStore({ release: true });
    const { a, b, sessionId } = await staleLog(store, 'no epoch');
    await b.admit(sessionId, message('req-0'));
    const start = store.trace.length;

    expect((await a.admit(sessionId, message('req-0'))).kind).toBe('pending');
    expect(leaseTrace(store, start)).toEqual(['claim 2', 'release 2']);
  });

  test('an attempt that finds its id missing after the fresh read releases its claim', async () => {
    const store = countingStore({ release: true });
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
    const start = store.trace.length;

    await expect(new SessionLog(store).attempt(sessionId, 'req-missing')).rejects.toThrow('not pending');
    expect(leaseTrace(store, start)).toEqual(['claim 1', 'release 1']);
  });

  test('a write fenced after its claim still releases the superseded claim', async () => {
    const store = countingStore({ release: true });
    const a = new SessionLog(store);
    const b = new SessionLog(store);
    const { session: { sessionId } } = await a.create('agent', 'u1');
    await b.admit(sessionId, message('req-0'));
    const claimHeld = gate();
    const claimed = gate();
    const claim = store.claim.bind(store);
    let claims = 0;
    spyOn(store, 'claim').mockImplementation(async (id) => {
      claims += 1;
      const result = await claim(id);

      if (claims === 1) {
        claimed.open();
        await claimHeld.opened;
      }

      return result;
    });
    const start = store.trace.length;

    const admitted = codeOf(a.admit(sessionId, message('req-1')));
    await claimed.opened;
    await b.admit(sessionId, message('req-x'));
    claimHeld.open();

    expect(await admitted).toBe(CoreErrors.SESSION_FENCED.code);
    expect(leaseTrace(store, start).filter((entry) => entry.startsWith('release '))).toEqual(['release 3', 'release 2']);
  });

  test('a write under the kept epoch, already released, is one append: no claim and no release', async () => {
    const store = countingStore({ release: true });
    const { session: { sessionId } } = await new SessionLog(store).create('agent', 'u1');
    const log = new SessionLog(store);
    await log.admit(sessionId, message('req-1'));
    const start = store.trace.length;

    expect((await log.admit(sessionId, message('req-2'))).kind).toBe('admitted');
    expect(store.trace.slice(start)).toEqual(['append request']);
  });
});

describe('a claim whose reread finds nothing to open', () => {
  function releases(store: CountingStore, from: number): string[] {
    return store.trace.slice(from).filter((entry) => entry.startsWith('release '));
  }

  /** `a`'s open claims behind `b`'s admission, so its cursor is reread; `afterClaim` runs once that claim returns. */
  function rereadAfterClaim(store: CountingStore, afterClaim: () => Promise<void>): void {
    const claim = store.claim.bind(store);
    spyOn(store, 'claim').mockImplementation(async (id) => {
      const result = await claim(id);
      await afterClaim();

      return result;
    });
  }

  test('a reread whose read throws still releases the claim', async () => {
    const store = countingStore({ release: true });
    const { a, b, sessionId } = await staleLog(store, 'no epoch');
    await b.admit(sessionId, message('req-0'));
    const read = store.read.bind(store);
    let failing = false;
    spyOn(store, 'read').mockImplementation(async (id) => {
      if (failing) {
        throw new Error('read failed');
      }

      return read(id);
    });
    rereadAfterClaim(store, async () => {
      failing = true;
    });
    const start = store.trace.length;

    await expect(a.open(sessionId)).rejects.toThrow('read failed');
    expect(releases(store, start)).toEqual(['release 2']);
  });

  test('a reread of a deleted session releases the claim, and a release that fails does not refuse the open', async () => {
    const store = countingStore({
      release: async () => {
        throw new Error('release failed');
      },
    });
    const { a, b, sessionId } = await staleLog(store, 'no epoch');
    await b.admit(sessionId, message('req-0'));
    rereadAfterClaim(store, async () => {
      await store.delete(sessionId);
    });
    const start = store.trace.length;
    const release = spyOn(store, 'release');

    expect(await a.open(sessionId)).toBeUndefined();
    expect(release.mock.calls).toEqual([[sessionId, 2]]);
    expect(releases(store, start)).toEqual([]);
  });
});
