// A mocked payment service, kept in a JSON file so it outlives the process the scenario kills,
// as a real one outlives the worker that called it. It does not deduplicate: a charge submitted
// twice is two charges, which is what the tool's lookup-first body is there to prevent.
import { existsSync, readFileSync, writeFileSync } from 'node:fs';

export type ChargeState = 'pending' | 'settled';

export interface Charge {
  readonly reference: string;
  readonly amountCents: number;
  readonly state: ChargeState;
}

/** `authoritative` is a primary that has every charge; `lagging` is a replica whose miss proves nothing. */
export type ReadMode = 'authoritative' | 'lagging';

export type Lookup =
  | { readonly kind: 'found'; readonly charge: Charge }
  | { readonly kind: 'absent' }
  | { readonly kind: 'inconclusive' };

interface Ledger {
  readonly charges: readonly Charge[];
  readonly lookups: number;
  readonly readMode: ReadMode;
  /** The state a new charge lands in: a processor that settles later accepts it as `pending`. */
  readonly settles: ChargeState;
}

export interface PaymentService {
  lookup(reference: string): Lookup;
  charge(reference: string, amountCents: number): Charge;
  settle(reference: string): void;
  configure(options: { readonly readMode?: ReadMode; readonly settles?: ChargeState }): void;
  counts(): { readonly charges: number; readonly lookups: number };
}

const EMPTY: Ledger = { charges: [], lookups: 0, readMode: 'authoritative', settles: 'settled' };

export function paymentService(path: string): PaymentService {
  function read(): Ledger {
    return existsSync(path) ? JSON.parse(readFileSync(path, 'utf8')) as Ledger : EMPTY;
  }

  function write(ledger: Ledger): void {
    writeFileSync(path, JSON.stringify(ledger));
  }

  return {
    lookup(reference) {
      const ledger = read();
      write({ ...ledger, lookups: ledger.lookups + 1 });
      const charge = ledger.charges.find((candidate) => candidate.reference === reference);

      if (charge) {
        return { kind: 'found', charge };
      }

      return ledger.readMode === 'authoritative' ? { kind: 'absent' } : { kind: 'inconclusive' };
    },
    charge(reference, amountCents) {
      const ledger = read();
      const charge: Charge = { reference, amountCents, state: ledger.settles };
      write({ ...ledger, charges: [...ledger.charges, charge] });

      return charge;
    },
    settle(reference) {
      const ledger = read();
      write({ ...ledger, charges: ledger.charges.map((charge) => (charge.reference === reference ? { ...charge, state: 'settled' } : charge)) });
    },
    configure(options) {
      write({ ...read(), ...options });
    },
    counts() {
      const ledger = read();

      return { charges: ledger.charges.length, lookups: ledger.lookups };
    },
  };
}
