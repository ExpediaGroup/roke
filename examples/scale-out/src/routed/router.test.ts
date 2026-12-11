import { describe, expect, test } from 'bun:test';
import { leaseTable } from './lease.js';
import type { LeaseTable, TableSource } from './lease.js';
import { createRouter } from './router.js';
import type { Answer, Hop, Router, Served } from './router.js';

const SLOT = 0;

// Each node's view lags the service until it refreshes, as a node's does between lease changes.
function viewOf(leases: LeaseTable): TableSource & { refreshes: number } {
  let current = leases.table();

  return {
    refreshes: 0,
    current: () => current,
    async refresh() {
      this.refreshes += 1;
      current = leases.table();

      return current;
    },
  };
}

interface Node {
  readonly router: Router<string, string>;
  readonly view: ReturnType<typeof viewOf>;
  readonly served: string[];
  readonly forwards: { owner: string; hop: Hop }[];
}

/** Nodes over one lease table that forward to each other in process. `fenced` names the nodes whose host refuses the slot. */
function cluster(leases: LeaseTable, names: readonly string[], fenced: ReadonlySet<string> = new Set()): Map<string, Node> {
  const nodes = new Map<string, Node>();

  for (const name of names) {
    const view = viewOf(leases);
    const served: string[] = [];
    const forwards: { owner: string; hop: Hop }[] = [];

    async function serve(request: string): Promise<Served<string>> {
      if (fenced.has(name)) {
        return { kind: 'fenced' };
      }

      served.push(request);

      return { kind: 'served', value: `${request} on ${name}` };
    }

    function forward(owner: string, request: string, hop: Hop): Promise<Answer<string>> {
      forwards.push({ owner, hop });

      return nodes.get(owner)!.router.handle(SLOT, request, hop);
    }

    nodes.set(name, { router: createRouter({ self: name, tables: view, serve, forward }), view, served, forwards });
  }

  return nodes;
}

function moveTo(leases: LeaseTable, to: string): void {
  leases.transfer({ slot: SLOT, from: leases.table().leases[SLOT]!.owner, to, claimed: 1 });
}

describe('the router', () => {
  test('a request for another node\'s slot is forwarded once to its owner, carrying the table version', async () => {
    const nodes = cluster(leaseTable({ slots: 1, ownerOf: () => 'roke-1' }), ['roke-0', 'roke-1']);

    expect(await nodes.get('roke-0')!.router.handle(SLOT, 'turn')).toEqual({ kind: 'served', value: 'turn on roke-1' });
    expect(nodes.get('roke-0')!.forwards).toEqual([{ owner: 'roke-1', hop: { version: 1 } }]);
    expect(nodes.get('roke-1')!.forwards).toEqual([]);
  });

  test('a forwarded request its receiver does not own is answered with the receiver\'s view, not forwarded again, and the sender learns the newer table', async () => {
    const leases = leaseTable({ slots: 1, ownerOf: () => 'roke-1' });
    const nodes = cluster(leases, ['roke-0', 'roke-1', 'roke-2']);
    moveTo(leases, 'roke-2');
    await nodes.get('roke-1')!.view.refresh();

    expect(await nodes.get('roke-0')!.router.handle(SLOT, 'turn')).toEqual({ kind: 'misrouted', owner: 'roke-2', version: 2 });
    expect(nodes.get('roke-0')!.forwards).toEqual([{ owner: 'roke-1', hop: { version: 1 } }]);
    expect(nodes.get('roke-1')!.forwards).toEqual([]);
    expect(nodes.get('roke-0')!.view.current().version).toBe(2);
  });

  test('a hop carrying a newer table version makes the receiver refresh before it decides', async () => {
    const leases = leaseTable({ slots: 1, ownerOf: () => 'roke-0' });
    const nodes = cluster(leases, ['roke-0', 'roke-1']);
    moveTo(leases, 'roke-1');
    await nodes.get('roke-0')!.view.refresh();

    expect(await nodes.get('roke-0')!.router.handle(SLOT, 'turn')).toEqual({ kind: 'served', value: 'turn on roke-1' });
    expect(nodes.get('roke-0')!.forwards).toEqual([{ owner: 'roke-1', hop: { version: 2 } }]);
    expect(nodes.get('roke-1')!.view.refreshes).toBe(1);
  });

  test('a stale route lands on the fence: the old owner refreshes and forwards to the new one', async () => {
    const leases = leaseTable({ slots: 1, ownerOf: () => 'roke-0' });
    const nodes = cluster(leases, ['roke-0', 'roke-1'], new Set(['roke-0']));
    moveTo(leases, 'roke-1');

    expect(await nodes.get('roke-0')!.router.handle(SLOT, 'turn')).toEqual({ kind: 'served', value: 'turn on roke-1' });
    expect(nodes.get('roke-0')!.forwards).toEqual([{ owner: 'roke-1', hop: { version: 2 } }]);
    expect(nodes.get('roke-0')!.served).toEqual([]);
  });

  test('a fenced slot whose lease has not moved yet answers moving', async () => {
    const nodes = cluster(leaseTable({ slots: 1, ownerOf: () => 'roke-0' }), ['roke-0'], new Set(['roke-0']));

    expect(await nodes.get('roke-0')!.router.handle(SLOT, 'turn')).toEqual({ kind: 'moving', slot: SLOT });
  });
});
