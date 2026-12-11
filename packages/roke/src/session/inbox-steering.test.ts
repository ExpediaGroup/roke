import { describe, expect, spyOn, test } from 'bun:test';
import { CoreErrors } from '../core/index.js';
import type { TurnResult } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { saveWith } from '../loop/test-helpers.fixtures.js';
import { userText } from '../runtime/session-fold.fixtures.js';
import { foldSessionRecords } from '../runtime/index.js';
import { memoryStore } from './memory-store.js';
import { SessionLog } from './session-log.js';
import type { OpenSession, RequestAdmission } from './session-log.js';

// The steering source a turn reads its session's inbox through. `pending()` is a comparison of two
// integers and must agree with `take()` exactly: a true with nothing to take would skip every later
// batch of the turn.

const NONE: ReadonlySet<string> = new Set();

function queued(requestId: string): RequestAdmission {
  return { requestId, input: { kind: 'input', input: requestId } };
}

function steer(requestId: string): RequestAdmission {
  return { ...queued(requestId), deliver: 'steer' };
}

function result(sessionId: string, outcome: TurnResult['outcome'] = 'success'): TurnResult {
  return { sessionId, text: 'carried', outcome, metadata: { iterations: 1, elapsedMs: 1, actionLog: [] } };
}

async function sessionWith(log: SessionLog, admissions: readonly RequestAdmission[]): Promise<string> {
  const { session: { sessionId } } = await log.create('agent', 'u1');

  for (const admission of admissions) {
    await log.admit(sessionId, admission);
  }

  return sessionId;
}

async function openOn(log: SessionLog, sessionId: string): Promise<OpenSession> {
  return (await log.open(sessionId))!;
}

describe('the inbox as a steering source', () => {
  test('a steer admitted after the turn\'s own request is offered once, with its text, and then pending reads false', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [queued('own')]);
    const source = (await openOn(log, sessionId)).steering('own', () => NONE);

    expect(source.pending()).toBe(false);
    await log.admit(sessionId, steer('s1'));
    await log.admit(sessionId, queued('later'));
    await log.admit(sessionId, steer('s2'));

    expect(source.pending()).toBe(true);
    expect(source.take()).toEqual([{ requestId: 's1', input: 's1' }, { requestId: 's2', input: 's2' }]);
    expect(source.pending()).toBe(false);
    expect(source.take()).toEqual([]);
  });

  test('the turn\'s own steer and every older one are never offered, and pending reads false for them', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [steer('older'), steer('own')]);
    const source = (await openOn(log, sessionId)).steering('own', () => NONE);

    expect(source.pending()).toBe(false);
    expect(source.take()).toEqual([]);
  });

  test('a turn with no request of its own is offered every steer pending', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [steer('s1')]);
    const source = (await openOn(log, sessionId)).steering(undefined, () => NONE);

    expect(source.pending()).toBe(true);
    expect(source.take().map((offered) => offered.requestId)).toEqual(['s1']);
  });

  test('a steer whose message the exchange already holds is not offered, and its tags are asked only when such a steer is pending', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [steer('own')]);
    let asked = 0;
    const open = await openOn(log, sessionId);

    function tagged(): ReadonlySet<string> {
      asked += 1;

      return new Set(['absorbed']);
    }

    expect(open.steering('own', tagged).pending()).toBe(false);
    expect(asked).toBe(0);

    await log.admit(sessionId, steer('absorbed'));
    const source = open.steering('own', tagged);

    expect(asked).toBe(1);
    expect(source.pending()).toBe(false);
    expect(source.take()).toEqual([]);
  });

  test('a halt withdraws every pending steer from the offer', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [queued('own')]);
    const source = (await openOn(log, sessionId)).steering('own', () => NONE);
    await log.admit(sessionId, steer('s1'));
    await log.halt(sessionId, { action: 'cancel' });

    expect(source.pending()).toBe(false);
    expect(source.take()).toEqual([]);
  });

  test('a steer is not offered while its admission\'s append is in flight, and is once it lands', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [queued('own')]);
    const source = (await openOn(log, sessionId)).steering('own', () => NONE);
    const gate = Promise.withResolvers<void>();
    const append = log.store.append.bind(log.store);
    const held = spyOn(log.store, 'append').mockImplementation(async function (id, request) {
      await gate.promise;

      return append(id, request);
    });

    const admitted = log.admit(sessionId, steer('s1'));
    await Promise.resolve();

    expect(source.pending()).toBe(false);
    expect(source.take()).toEqual([]);

    gate.resolve();
    await admitted;
    held.mockRestore();

    expect(source.pending()).toBe(true);
  });

  test('a steer whose admission did not commit is never offered: the caller was refused', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [queued('own')]);
    const source = (await openOn(log, sessionId)).steering('own', () => NONE);
    const refused = spyOn(log.store, 'append').mockImplementation(async function () {
      throw new Error('disk full');
    });

    await expect(log.admit(sessionId, steer('s1'))).rejects.toThrow('disk full');
    refused.mockRestore();

    expect(source.pending()).toBe(false);
    expect(source.take()).toEqual([]);
  });

  test('a halt that lands while a steer\'s append is in flight drops the steer from the count', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [queued('own')]);
    const source = (await openOn(log, sessionId)).steering('own', () => NONE);
    const gate = Promise.withResolvers<void>();
    const append = log.store.append.bind(log.store);
    let calls = 0;
    const held = spyOn(log.store, 'append').mockImplementation(async function (id, request) {
      calls += 1;

      if (calls === 1) {
        await gate.promise;
      }

      return append(id, request);
    });

    const admitted = log.admit(sessionId, steer('s1'));
    const halted = log.halt(sessionId, { action: 'cancel' });
    gate.resolve();
    await Promise.all([admitted, halted]);
    held.mockRestore();
    await log.admit(sessionId, steer('s2'));

    expect(source.take().map((offered) => offered.requestId)).toEqual(['s2']);
    expect(source.pending()).toBe(false);
  });

  test('a fold rebuilds the count, so a source over a cursor read back from the store offers what the warm one did', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [queued('own'), steer('s1'), steer('s2')]);
    await log.halt(sessionId, { action: 'cancel' });
    await log.admit(sessionId, steer('s3'));
    log.evictAll();
    const source = (await openOn(log, sessionId)).steering('own', () => NONE);

    expect(source.pending()).toBe(true);
    expect(source.take().map((offered) => offered.requestId)).toEqual(['s3']);
    expect(source.pending()).toBe(false);
  });

  test('settling a counted steer uncounts it, so the next turn\'s source owes nothing', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [queued('own'), steer('s1')]);
    await log.settle(sessionId, { requestId: 's1', attempt: 1, result: result(sessionId) });
    const source = (await openOn(log, sessionId)).steering(undefined, () => NONE);

    expect(source.pending()).toBe(false);
    expect(source.absorbed()).toEqual([]);
  });

  test('absorbed names what the turn handed out and what its exchange holds, in admission order, never its own', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [steer('own'), steer('replayed')]);
    const source = (await openOn(log, sessionId)).steering('own', () => new Set(['own', 'replayed']));
    await log.admit(sessionId, steer('taken'));
    source.take();
    await log.attempt(sessionId, 'taken');

    expect(source.absorbed()).toEqual([{ requestId: 'replayed', attempt: 1 }, { requestId: 'taken', attempt: 2 }]);
  });

  test('a steer that runs as its own turn owes nothing, and its commit walks no exchange', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [steer('own')]);
    let asked = 0;
    const source = (await openOn(log, sessionId)).steering('own', () => {
      asked += 1;

      return NONE;
    });

    expect(source.absorbed()).toEqual([]);
    expect(asked).toBe(0);
  });
});

describe('admitting a steer', () => {
  test('an ordinary admission\'s record carries no deliver key; a steer\'s carries deliver: steer', async () => {
    const log = new SessionLog(memoryStore({ now: () => 1_700_000_000_000 }), { now: () => 1_700_000_000_000 });
    const sessionId = await sessionWith(log, [queued('plain'), { ...queued('explicit'), deliver: 'queue' }, steer('s1')]);
    const read = (await log.store.read(sessionId))!;

    expect(read.rows.map((row) => row.stored)).toEqual([
      `{"v":1,"seq":1,"epoch":1,"at":1700000000000,"kind":"request","op":"admitted","requestId":"plain","sessionId":"${sessionId}","input":{"kind":"input","input":"plain"}}`,
      `{"v":1,"seq":2,"epoch":1,"at":1700000000000,"kind":"request","op":"admitted","requestId":"explicit","sessionId":"${sessionId}","input":{"kind":"input","input":"explicit"}}`,
      `{"v":1,"seq":3,"epoch":1,"at":1700000000000,"kind":"request","op":"admitted","requestId":"s1","sessionId":"${sessionId}","input":{"kind":"input","input":"s1"},"deliver":"steer"}`,
    ]);
    expect((await log.requests(sessionId)).pending.map((request) => request.deliver)).toEqual([undefined, undefined, 'steer']);
  });

  test('a resume cannot steer: the admission is refused and writes nothing', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, []);

    await expect(log.admit(sessionId, { requestId: 'r', input: { kind: 'resume', payload: 'yes' }, deliver: 'steer' })).rejects.toMatchObject({ code: CoreErrors.VALIDATION_FAILED.code });
    expect((await log.requests(sessionId)).pending).toEqual([]);
  });

  test('settlementOf answers a settled id and nothing for a pending one', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [steer('pending'), steer('done')]);
    await log.settle(sessionId, { requestId: 'done', attempt: 1, result: result(sessionId) });

    expect(await log.settlementOf(sessionId, 'pending')).toBeUndefined();
    expect(await log.settlementOf(sessionId, 'done')).toMatchObject({ requestId: 'done', attempt: 1, result: { outcome: 'success', text: 'carried' } });
  });
});

describe('a commit that settles steers', () => {
  const PAUSE = { reason: 'immediate', timestamp: 1, calls: [{ actionId: 'tu-1', actionName: 'gate', actionInput: {} }], terminationMessage: 'awaits' } as const;

  function pausedTurn(sessionId: string) {
    return {
      sessionId,
      harnessId: 'agent',
      ownerId: 'u1',
      createdAt: 0,
      lastActivity: 0,
      pauseMetadata: PAUSE,
    };
  }

  const PAUSED_SPINE: Message[] = [
    userText('go'),
    { role: 'assistant', content: [{ type: 'tool_use', toolUseId: 'tu-1', name: 'gate', input: {} }] },
  ];

  async function foldOf(log: SessionLog, sessionId: string) {
    const read = (await log.store.read(sessionId))!;

    return foldSessionRecords({ records: read.rows.map((row) => JSON.parse(row.stored)), head: read.head, retainedFromSeq: read.floor, sessionId });
  }

  test('stages the steers\' settlements before the turn\'s own, so a pause attaches to the own one, in the cursor and in the fold', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [queued('own'), steer('s1')]);
    const suspended = result(sessionId, 'suspended');

    await saveWith(log, pausedTurn(sessionId), PAUSED_SPINE, { settle: { requestId: 'own', attempt: 1, result: suspended }, steers: [{ requestId: 's1', attempt: 1, result: suspended }] });
    const read = (await log.store.read(sessionId))!;
    const tail = read.rows.slice(-3).map((row) => JSON.parse(row.stored) as { kind: string; requestId?: string });

    expect(tail.map((record) => record.requestId ?? record.kind)).toEqual(['s1', 'own', 'state']);

    for (const settled of [(await log.requests(sessionId)).settled, (await foldOf(log, sessionId)).requests.settled]) {
      expect(settled.get('own')?.pause).toEqual(PAUSE);
      expect(settled.get('s1')?.pause).toBeUndefined();
      expect(settled.get('s1')?.result?.outcome).toBe('suspended');
    }
  });

  test('with no own settlement, stages the state first, so a pause attaches to no settlement, in the cursor and in the fold', async () => {
    const log = new SessionLog(memoryStore());
    const sessionId = await sessionWith(log, [steer('s1')]);
    const suspended = result(sessionId, 'suspended');

    await saveWith(log, pausedTurn(sessionId), PAUSED_SPINE, { steers: [{ requestId: 's1', attempt: 1, result: suspended }] });
    const read = (await log.store.read(sessionId))!;
    const tail = read.rows.slice(-2).map((row) => JSON.parse(row.stored) as { kind: string; requestId?: string });

    expect(tail.map((record) => record.requestId ?? record.kind)).toEqual(['state', 's1']);

    for (const settled of [(await log.requests(sessionId)).settled, (await foldOf(log, sessionId)).requests.settled]) {
      expect(settled.get('s1')?.pause).toBeUndefined();
      expect(settled.get('s1')?.result?.outcome).toBe('suspended');
    }
  });
});
