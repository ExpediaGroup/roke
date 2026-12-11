import { describe, expect, test } from 'bun:test';
import { branchSessionId, hashOwner, namedSessionId, newSessionId, slotForOwner, slotOf } from './ids.js';

describe('slotOf', () => {
  test('a minted id names its slot; a slot segment that is negative, non-decimal, or past the count hashes into range', () => {
    const slots = 128;
    const minted = newSessionId('u1', slots);

    expect(slotOf(minted, slots)).toBe(Number(minted.split('.')[0]));

    for (const foreign of ['-1.x', '0x10.x', '1e1.x', '01.x', '128.x', '0.x.y', 'plain']) {
      expect(slotOf(foreign, slots)).toBe(hashOwner(foreign) % slots);
    }
  });
});

describe('newSessionId', () => {
  test('an id names its slot and nothing of its user: two users in one slot mint ids that share only the slot', () => {
    const slots = 4;
    const ada = 'ada';
    const grace = Array.from({ length: 64 }, (_, i) => `user-${i}`).find((ownerId) => slotForOwner(ownerId, slots) === slotForOwner(ada, slots))!;
    const [adaSlot, adaRandom, ...adaRest] = newSessionId(ada, slots).split('.');
    const [graceSlot, graceRandom] = newSessionId(grace, slots).split('.');

    expect(adaRest).toEqual([]);
    expect(adaSlot).toBe(graceSlot);
    expect(adaRandom).toMatch(/^[0-9a-f]{32}$/);
    expect(adaRandom).not.toContain(hashOwner(ada).toString(36));
    expect(graceRandom).not.toBe(adaRandom);
  });
});

describe('branchSessionId', () => {
  test('branchSessionId is the same for the same origin, differs when the intent seq or action id differs, and names the origin\'s slot', () => {
    const slots = 128;
    const parent = newSessionId('u1', slots);
    const origin = { sessionId: parent, seq: 7, actionId: 't1' };
    const id = branchSessionId(origin, slots);

    expect(branchSessionId({ ...origin }, slots)).toBe(id);
    expect(branchSessionId({ ...origin, seq: 8 }, slots)).not.toBe(id);
    expect(branchSessionId({ ...origin, actionId: 't2' }, slots)).not.toBe(id);
    expect(id.split('.')[0]).toBe(parent.split('.')[0]);
    expect(slotOf(id, slots)).toBe(slotOf(parent, slots));
  });

  test('a branch of a foreign origin id lands in the slot slotOf gives that id', () => {
    const slots = 128;
    const foreign = 'imported-conversation';
    const id = branchSessionId({ sessionId: foreign, seq: 1, actionId: 't1' }, slots);

    expect(slotOf(id, slots)).toBe(hashOwner(foreign) % slots);
  });
});

describe('namedSessionId', () => {
  test('the same owner and handle name the same id; another owner or handle names another; the id is on the owner\'s slot', () => {
    const slots = 128;
    const id = namedSessionId('ada', 'thread-1', slots);
    const [slot, digest, ...rest] = id.split('.');

    expect(namedSessionId('ada', 'thread-1', slots)).toBe(id);
    expect(namedSessionId('ada', 'thread-2', slots)).not.toBe(id);
    expect(namedSessionId('grace', 'thread-1', slots)).not.toBe(id);
    expect(rest).toEqual([]);
    expect(Number(slot)).toBe(slotForOwner('ada', slots));
    expect(slotOf(id, slots)).toBe(slotForOwner('ada', slots));
    expect(digest).toMatch(/^[0-9a-f]{32}$/);
  });

  test('the owner and the handle are separated in the digest, so moving characters between them names another id', () => {
    expect(namedSessionId('ab', 'c', 1)).not.toBe(namedSessionId('a', 'bc', 1));
    expect(namedSessionId('a\0b', 'c', 1)).not.toBe(namedSessionId('a', 'b\0c', 1));
  });
});
