// A store that leases sessions as a network store with a TTL would: a claim is refused
// SESSION_BUSY while another claim is in flight or its lease unexpired, and only a release of that
// lease's own epoch frees it sooner. The fence is still the inner store's epoch: an append under
// the latest epoch commits whether or not its lease is held.
import { CoreErrors } from '../core/index.js';
import type { RecordStore, SessionClaim } from '../core/index.js';

/** Long enough that a test which waits for it would time out first. */
const DEFAULT_TTL_MS = 60_000;

export interface LeasingOptions {
  readonly ttlMs?: number;
  readonly now?: () => number;
}

export interface Leasing {
  release(sessionId: string, epoch: number): Promise<void>;
  /** The epoch whose lease is held and unexpired, if any. */
  holding(sessionId: string): number | undefined;
}

interface Lease {
  readonly epoch: number;
  readonly expiresAt: number;
}

/** Leases on `inner` itself, so a `SqliteStore` stays one and a host can serve it. */
export function leasingStore<S extends RecordStore>(inner: S, options: LeasingOptions = {}): S & Leasing {
  const ttlMs = options.ttlMs ?? DEFAULT_TTL_MS;
  const now = options.now ?? Date.now;
  const leases = new Map<string, Lease>();
  const claiming = new Set<string>();
  const claimInner = inner.claim.bind(inner);

  function holding(sessionId: string): number | undefined {
    const lease = leases.get(sessionId);

    return lease && now() < lease.expiresAt ? lease.epoch : undefined;
  }

  async function claim(sessionId: string): Promise<SessionClaim> {
    if (claiming.has(sessionId)) {
      throw CoreErrors.SESSION_BUSY.create(`Session ${sessionId} is being claimed`, { sessionId });
    }

    const held = holding(sessionId);

    if (held !== undefined) {
      throw CoreErrors.SESSION_BUSY.create(`Session ${sessionId} is leased to epoch ${held}`, { sessionId });
    }

    // Taken before the inner claim resolves, as a store that checks and takes a lease in one statement takes it.
    claiming.add(sessionId);

    try {
      const claimed = await claimInner(sessionId);
      leases.set(sessionId, { epoch: claimed.epoch, expiresAt: now() + ttlMs });

      return claimed;
    }
    finally {
      claiming.delete(sessionId);
    }
  }

  async function release(sessionId: string, epoch: number): Promise<void> {
    if (leases.get(sessionId)?.epoch === epoch) {
      leases.delete(sessionId);
    }
  }

  return Object.assign(inner, { claim, release, holding });
}
