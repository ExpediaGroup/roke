import { describe, expect, spyOn, test } from 'bun:test';
import { CoreErrors, parseSessionRecord } from '../core/index.js';
import type { JsonObject, Model, ModelIdentity, ModelPin, RecordStore } from '../core/index.js';
import type { Transcript } from '../chat/index.js';
import { openHarness } from '../harness/index.js';
import { chatModel } from '../chat/index.js';
import { SYSTEM, scriptedProvider } from '../chat/chat.fixtures.js';
import { bodiesOf, drain, scriptedModel } from '../loop/test-helpers.fixtures.js';
import { memoryStore } from './memory-store.js';
import { SessionLog } from './session-log.js';

const A: ModelPin = { id: 'model-a', version: 1 };
const B: ModelPin = { id: 'model-b', version: 1 };
const A_NEXT: ModelPin = { id: 'model-a', version: 2 };

function hi(): ReturnType<typeof bodiesOf> {
  return bodiesOf({ role: 'user', content: [{ type: 'text', text: 'hi' }] });
}

/** A session written once under `pin`, through a log of its own, so nothing about it is resident afterwards. */
async function writtenUnder(store: RecordStore, pin: ModelPin): Promise<string> {
  const log = new SessionLog(store);
  const open = await log.openNew('agent', 'u1', { pin });

  for (const body of hi()) {
    open.writer().append(body);
  }

  await open.save(open.session);
  await open.release();

  return open.session.sessionId;
}

/** The pin of every `state` record the store holds for the session, oldest first. */
async function pinsOf(store: RecordStore, sessionId: string): Promise<ModelPin[]> {
  const read = (await store.read(sessionId))!;

  return read.rows.flatMap((row) => {
    const record = parseSessionRecord(JSON.parse(row.stored));

    return record.kind === 'state' ? [record.pin] : [];
  });
}

function identified(identity: ModelIdentity | undefined): Model<JsonObject, Transcript> {
  return { ...scriptedModel(['done'], []), identity };
}

describe.each([['none' as const], [A], [A_NEXT]])('a session written under %j', (written) => {
  const others = [A, B, A_NEXT, 'none' as const].filter((pin) => JSON.stringify(pin) !== JSON.stringify(written));

  test.each(others.map((pin) => [pin]))('is refused under %j with MODEL_MISMATCH before anything is claimed or staged', async (running) => {
    const store = memoryStore();
    const sessionId = await writtenUnder(store, written);
    const head = (await store.read(sessionId))!.head;
    const claim = spyOn(store, 'claim');
    const append = spyOn(store, 'append');
    const log = new SessionLog(store);

    await expect(log.open(sessionId, { pin: running })).rejects.toMatchObject({ code: CoreErrors.MODEL_MISMATCH.code });

    expect(claim).not.toHaveBeenCalled();
    expect(append).not.toHaveBeenCalled();
    expect((await store.read(sessionId))!.head).toBe(head);
    log.evict(sessionId);

    expect(log.residentCursors).toBe(0);
  });

  test('opens under the same pin and keeps it on every state record it writes', async () => {
    const store = memoryStore();
    const sessionId = await writtenUnder(store, written);
    const log = new SessionLog(store);
    const open = (await log.open(sessionId, { pin: written }))!;

    for (const body of hi()) {
      open.writer().append(body);
    }

    await open.save(open.session);
    await open.release();

    expect(await pinsOf(store, sessionId)).toEqual([written, written]);
  });
});

describe('the pin a session carries forward', () => {
  test('an open with no pin option checks nothing and never writes none over a pinned session', async () => {
    const store = memoryStore();
    const sessionId = await writtenUnder(store, A);
    const bare = new SessionLog(store);
    const open = (await bare.open(sessionId))!;

    for (const body of hi()) {
      open.writer().append(body);
    }

    await open.save(open.session);
    await open.release();

    expect(await pinsOf(store, sessionId)).toEqual([A, A]);
    await expect(new SessionLog(store).open(sessionId, { pin: B })).rejects.toMatchObject({ code: CoreErrors.MODEL_MISMATCH.code });
  });

  test('a fresh session opened with a pin writes it on its first state record', async () => {
    const store = memoryStore();
    const sessionId = await writtenUnder(store, B);

    expect(await pinsOf(store, sessionId)).toEqual([B]);
  });

  test('a fresh session opened with no pin option writes none', async () => {
    const store = memoryStore();
    const log = new SessionLog(store);
    const open = await log.openNew('agent', 'u1');
    await open.save(open.session);
    await open.release();

    expect(await pinsOf(store, open.session.sessionId)).toEqual(['none']);
  });
});

describe('the pin a harness runs under', () => {
  test('a model with no identity pins none, and a session it wrote opens again for it', async () => {
    const store = memoryStore();
    const harness = await openHarness({ store, model: identified(undefined) });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');

    await drain(harness.turn({ input: 'one', sessionId, ownerId: 'u1' }));
    const second = await drain(harness.turn({ input: 'two', sessionId, ownerId: 'u1' }));

    expect(second.outcome).toBe('success');
    expect(await pinsOf(store, sessionId)).toEqual(['none', 'none']);
  });

  test('a session written under an identity is refused by a harness whose model has another, and by one with none', async () => {
    const store = memoryStore();
    const first = await openHarness({ store, model: identified(A) });
    const { session: { sessionId } } = await first.log.create('agent', 'u1');
    await drain(first.turn({ input: 'one', sessionId, ownerId: 'u1' }));
    const head = (await store.read(sessionId))!.head;

    for (const model of [identified(B), identified(undefined)]) {
      const other = await openHarness({ store, model });
      const refused = await drain(other.turn({ input: 'two', sessionId, ownerId: 'u1' }));

      expect(refused.outcome).toBe('failure');
      expect(refused.error?.code).toBe(CoreErrors.MODEL_MISMATCH.code);
    }

    expect((await store.read(sessionId))!.head).toBe(head);
    expect(await pinsOf(store, sessionId)).toEqual([A]);
  });

  test('a session written with no identity is refused by a model that has one', async () => {
    const store = memoryStore();
    const first = await openHarness({ store, model: identified(undefined) });
    const { session: { sessionId } } = await first.log.create('agent', 'u1');
    await drain(first.turn({ input: 'one', sessionId, ownerId: 'u1' }));
    const other = await openHarness({ store, model: identified(A) });

    const refused = await drain(other.turn({ input: 'two', sessionId, ownerId: 'u1' }));

    expect(refused.error?.code).toBe(CoreErrors.MODEL_MISMATCH.code);
  });

  test('a chatModel session pins roke.chat at version 1', async () => {
    const store = memoryStore();
    const harness = await openHarness({ store, model: chatModel({ provider: scriptedProvider(['hello', 'again'], []), system: SYSTEM }) });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');

    await drain(harness.turn({ input: 'hi', sessionId, ownerId: 'u1' }));
    await drain(harness.turn({ input: 'more', sessionId, ownerId: 'u1' }));

    expect(await pinsOf(store, sessionId)).toEqual([{ id: 'roke.chat', version: 1 }, { id: 'roke.chat', version: 1 }]);
  });
});
