import { describe, expect, test } from 'bun:test';
import { newSessionId } from '@expediagroup/roke';
import { ownerOfSession, ownerOfSlot, ownerOfUser } from './placement.js';

const placement = { replicas: 3, slots: 32 };

describe('static placement', () => {
  test('every slot has exactly one owner, and the owners split the slots evenly', () => {
    const owned = [0, 0, 0];

    for (let slot = 0; slot < placement.slots; ++slot) {
      owned[ownerOfSlot(slot, placement)]! += 1;
    }

    expect(owned).toEqual([11, 11, 10]);
  });

  test('a session is owned by the pod that owns its user, so creating and sending land on one pod', () => {
    for (let i = 0; i < 100; ++i) {
      const ownerId = `user-${i}`;

      expect(ownerOfSession(newSessionId(ownerId, placement.slots), placement)).toBe(ownerOfUser(ownerId, placement));
    }
  });
});
