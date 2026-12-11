import { describe, expect, test } from 'bun:test';
import { leaseRoutes, leaseTable } from './lease.js';

function twoNodes() {
  return leaseTable({ slots: 4, ownerOf: (slot) => (slot % 2 === 0 ? 'roke-0' : 'roke-1') });
}

describe('the lease table', () => {
  test('a transfer grants the slot under an epoch above both its lease\'s and the one its old owner claimed, and moves the version', () => {
    const leases = twoNodes();

    expect(leases.transfer({ slot: 2, from: 'roke-0', to: 'roke-1', claimed: 1 })).toEqual({ kind: 'granted', lease: { slot: 2, owner: 'roke-1', epoch: 2 }, version: 2 });
    // A rolling restart carried the file's epoch past the lease's.
    expect(leases.transfer({ slot: 2, from: 'roke-1', to: 'roke-0', claimed: 5 })).toEqual({ kind: 'granted', lease: { slot: 2, owner: 'roke-0', epoch: 6 }, version: 3 });
    expect(leases.table().leases.map((lease) => lease.epoch)).toEqual([1, 1, 6, 1]);
  });

  test('a transfer from a node that does not hold the slot is refused and changes nothing', () => {
    const leases = twoNodes();
    const before = leases.table();

    expect(leases.transfer({ slot: 1, from: 'roke-0', to: 'roke-2', claimed: 9 })).toEqual({ kind: 'refused', lease: { slot: 1, owner: 'roke-1', epoch: 1 } });
    expect(leases.table()).toBe(before);
  });

  test('over HTTP a refused transfer is 409 and a malformed one 400', async () => {
    const route = leaseRoutes(twoNodes());

    const refused = await route(new Request('http://lease/transfer', { method: 'POST', body: JSON.stringify({ slot: 1, from: 'roke-0', to: 'roke-1', claimed: 1 }) }));
    const malformed = await route(new Request('http://lease/transfer', { method: 'POST', body: JSON.stringify({ slot: 9, from: 'roke-0', to: 'roke-1', claimed: 1 }) }));
    const table = await route(new Request('http://lease/table'));

    expect([refused.status, malformed.status, table.status]).toEqual([409, 400, 200]);
    expect(await table.json()).toMatchObject({ version: 1 });
  });
});
