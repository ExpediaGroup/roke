// Leases own ownership: the table every router reads is this service's, and its version moves with
// every grant. A stand-in for a consistent lease table (DynamoDB, etcd, Postgres) with conditional
// writes; it is consulted when a slot moves, never on a turn.

export interface Lease {
  readonly slot: number;
  readonly owner: string;
  /** Grows with every grant of the slot, and is the epoch its owner opens the slot under. */
  readonly epoch: number;
}

export interface PlacementTable {
  /** Moves with every grant, so a router can tell which of two views is newer. */
  readonly version: number;
  /** Indexed by slot. */
  readonly leases: readonly Lease[];
}

/** A router's view of the table. */
export interface TableSource {
  current(): PlacementTable;
  /** Never goes back to an older version than `current`. */
  refresh(): Promise<PlacementTable>;
}

export interface Transfer {
  readonly slot: number;
  readonly from: string;
  readonly to: string;
  /** The epoch the old owner last claimed the slot's file under, which a rolling restart can carry past its lease's. */
  readonly claimed: number;
}

export type Transferred =
  | { readonly kind: 'granted'; readonly lease: Lease; readonly version: number }
  | { readonly kind: 'refused'; readonly lease: Lease };

export interface LeaseTable {
  table(): PlacementTable;
  /** Granted only when `from` holds the slot; the new epoch is above both the lease's and the claimed one. */
  transfer(request: Transfer): Transferred;
}

const FIRST_EPOCH = 1;

export interface LeaseTableOptions {
  readonly slots: number;
  /** Who holds each slot at the start: a static placement, before any slot moves. */
  readonly ownerOf: (slot: number) => string;
}

export function leaseTable(options: LeaseTableOptions): LeaseTable {
  let current: PlacementTable = {
    version: 1,
    leases: Array.from({ length: options.slots }, (_, slot) => ({ slot, owner: options.ownerOf(slot), epoch: FIRST_EPOCH })),
  };

  function transfer(request: Transfer): Transferred {
    const held = current.leases[request.slot];

    if (!held) {
      throw new RangeError(`no slot ${request.slot} in a table of ${current.leases.length}`);
    }

    if (held.owner !== request.from) {
      return { kind: 'refused', lease: held };
    }

    const lease = { slot: request.slot, owner: request.to, epoch: Math.max(held.epoch, request.claimed) + 1 };
    current = { version: current.version + 1, leases: current.leases.map((each) => (each.slot === request.slot ? lease : each)) };

    return { kind: 'granted', lease, version: current.version };
  }

  return {
    table: () => current,
    transfer,
  };
}

function isTransfer(value: unknown): value is Transfer {
  if (typeof value !== 'object' || value === null) {
    return false;
  }

  const { slot, from, to, claimed } = value as Record<string, unknown>;

  return Number.isSafeInteger(slot) && typeof from === 'string' && typeof to === 'string' && Number.isSafeInteger(claimed);
}

/** `GET /table` and `POST /transfer`; the service's entry point serves it. */
export function leaseRoutes(leases: LeaseTable): (request: Request) => Promise<Response> {
  return async function route(request) {
    const path = new URL(request.url).pathname;

    if (request.method === 'GET' && path === '/table') {
      return Response.json(leases.table());
    }

    if (request.method !== 'POST' || path !== '/transfer') {
      return new Response('not found', { status: 404 });
    }

    const body: unknown = await request.json();

    if (!isTransfer(body) || !leases.table().leases[body.slot]) {
      return Response.json({ error: 'a transfer is { slot, from, to, claimed } for a slot the table has' }, { status: 400 });
    }

    const transferred = leases.transfer(body);

    return Response.json(transferred, { status: transferred.kind === 'granted' ? 200 : 409 });
  };
}

async function fetchTable(leaseUrl: string): Promise<PlacementTable> {
  const response = await fetch(`${leaseUrl}/table`);

  if (!response.ok) {
    throw new Error(`the lease service answered ${response.status}`);
  }

  return await response.json() as PlacementTable;
}

/** A router's view of the lease table: concurrent refreshes share one fetch, and an older answer never replaces a newer view. */
export async function leaseTables(leaseUrl: string): Promise<TableSource> {
  let current = await fetchTable(leaseUrl);
  let refreshing: Promise<PlacementTable> | undefined;

  async function refreshNow(): Promise<PlacementTable> {
    const fetched = await fetchTable(leaseUrl);

    if (fetched.version > current.version) {
      current = fetched;
    }

    return current;
  }

  return {
    current: () => current,
    refresh() {
      refreshing ??= refreshNow().finally(() => {
        refreshing = undefined;
      });

      return refreshing;
    },
  };
}

export async function requestTransfer(leaseUrl: string, transfer: Transfer): Promise<Transferred> {
  const response = await fetch(`${leaseUrl}/transfer`, { method: 'POST', body: JSON.stringify(transfer) });

  if (response.status !== 200 && response.status !== 409) {
    throw new Error(`the lease service answered ${response.status}: ${await response.text()}`);
  }

  return await response.json() as Transferred;
}
