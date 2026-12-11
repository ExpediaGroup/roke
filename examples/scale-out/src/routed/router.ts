// Routing is a hint and the storage fence is the truth: a node serves what its table says it owns,
// and a fence on a slot it thought it owned only means its table was stale. A request is forwarded
// at most once and carries the sender's table version, so two nodes that disagree during a move
// answer with their own view instead of passing a request back and forth.
import type { PlacementTable, TableSource } from './lease.js';

/** What a forwarded request carries. */
export interface Hop {
  readonly version: number;
}

export type Answer<R> =
  | { readonly kind: 'served'; readonly value: R }
  /** The answering node's view, when it does not own the slot and the request was already forwarded. */
  | { readonly kind: 'misrouted'; readonly owner: string; readonly version: number }
  /** The slot is released here and its lease not yet transferred. */
  | { readonly kind: 'moving'; readonly slot: number }
  | { readonly kind: 'unavailable'; readonly reason: string };

export type Served<R> = { readonly kind: 'served'; readonly value: R } | { readonly kind: 'fenced' };

export interface RouterOptions<Q, R> {
  readonly self: string;
  readonly tables: TableSource;
  /** `fenced` when the store or the host refused the slot: this node no longer owns it. */
  readonly serve: (request: Q) => Promise<Served<R>>;
  readonly forward: (owner: string, request: Q, hop: Hop) => Promise<Answer<R>>;
}

export interface Router<Q, R> {
  handle(slot: number, request: Q, hop?: Hop): Promise<Answer<R>>;
}

export function ownerOf(table: PlacementTable, slot: number): string {
  const lease = table.leases[slot];

  if (!lease) {
    throw new RangeError(`no slot ${slot} in a table of ${table.leases.length}`);
  }

  return lease.owner;
}

export function createRouter<Q, R>(options: RouterOptions<Q, R>): Router<Q, R> {
  const { self, tables, serve, forward } = options;

  function elsewhere(table: PlacementTable, slot: number, request: Q, hop: Hop | undefined): Promise<Answer<R>> | Answer<R> {
    const owner = ownerOf(table, slot);

    if (hop) {
      return { kind: 'misrouted', owner, version: table.version };
    }

    return forward(owner, request, { version: table.version });
  }

  async function decide(slot: number, request: Q, hop: Hop | undefined): Promise<Answer<R>> {
    if (ownerOf(tables.current(), slot) !== self) {
      return elsewhere(tables.current(), slot, request, hop);
    }

    const served = await serve(request);

    if (served.kind === 'served') {
      return served;
    }

    const table = await tables.refresh();

    if (ownerOf(table, slot) === self) {
      return { kind: 'moving', slot };
    }

    return elsewhere(table, slot, request, hop);
  }

  async function handle(slot: number, request: Q, hop?: Hop): Promise<Answer<R>> {
    if (hop && hop.version > tables.current().version) {
      await tables.refresh();
    }

    const answer = await decide(slot, request, hop);

    // The receiver knew a newer table than the one this node forwarded on.
    if (answer.kind === 'misrouted' && answer.version > tables.current().version) {
      await tables.refresh();
    }

    return answer;
  }

  return { handle };
}
