// Three window policies, plain functions a consumer passes as `window`. Each returns entries in any
// order; the kernel adds what validity requires, so none reasons about pairing or the tail.
import { extractText, inputBlocks } from '@expediagroup/roke';
import type { SpineEntry, WindowPolicy } from '@expediagroup/roke';

function requireCount(value: number, name: string): void {
  if (!Number.isInteger(value) || value < 0) {
    throw new Error(`${name} must be a non-negative integer, got ${value}`);
  }
}

function opensExchange(entry: SpineEntry): entry is SpineEntry & { readonly actions: NonNullable<SpineEntry['actions']> } {
  return entry.actions !== undefined && entry.actions.length > 0;
}

/** A tool exchange whole (the decision and its answers), or one entry outside any. */
interface Unit {
  readonly kind: 'exchange' | 'entry';
  readonly entries: SpineEntry[];
}

/** The spine as units in spine order. */
function unitsOf(entries: readonly SpineEntry[]): Unit[] {
  const units: Unit[] = [];
  const exchangeOfCall = new Map<string, Unit>();

  for (const entry of entries) {
    if (opensExchange(entry)) {
      const exchange: Unit = { kind: 'exchange', entries: [entry] };
      units.push(exchange);

      for (const action of entry.actions) {
        exchangeOfCall.set(action.id, exchange);
      }

      continue;
    }

    const exchange = entry.actionId === undefined ? undefined : exchangeOfCall.get(entry.actionId);

    if (exchange) {
      exchange.entries.push(entry);
      continue;
    }

    units.push({ kind: 'entry', entries: [entry] });
  }

  return units;
}

/** Every entry outside a tool exchange, plus the last `n` tool exchanges whole. */
function selectRecent(entries: readonly SpineEntry[], n: number): SpineEntry[] {
  const units = unitsOf(entries);
  let exchanges = 0;

  for (const unit of units) {
    exchanges += unit.kind === 'exchange' ? 1 : 0;
  }

  let seen = 0;

  return units.flatMap((unit) => {
    if (unit.kind === 'entry') {
      return unit.entries;
    }

    seen += 1;

    return seen > exchanges - n ? unit.entries : [];
  });
}

/**
 * The last `n` tool exchanges and every entry that is not part of one: roughly what a sliding
 * compaction keeps, except nothing is dropped from the log.
 */
export function recentExchanges(n: number): WindowPolicy {
  requireCount(n, 'recentExchanges(n)');

  return (ask) => selectRecent(ask.spine(), n);
}

export interface RelevantToOptions {
  /** Tool exchanges kept from the tail, as `recentExchanges`. */
  recent: number;
  /** Full-text hits for the current request pulled in from anywhere in the spine. */
  matches: number;
}

/**
 * `recentExchanges(recent)` plus the top `matches` full-text hits for the turn's request. An old
 * tool result that matches what the user just asked comes back into the call, and the kernel
 * brings its call along with it.
 */
export function relevantTo(options: RelevantToOptions): WindowPolicy {
  requireCount(options.recent, 'relevantTo({ recent })');
  requireCount(options.matches, 'relevantTo({ matches })');

  return async (ask) => {
    const chosen = new Set(selectRecent(ask.spine(), options.recent));
    const { request } = ask.state;

    // A store without search offers none, and a resume opens on a payload, not a query: the window
    // is then the recent exchanges alone.
    if (options.matches > 0 && ask.search && request.kind === 'request') {
      for (const hit of await ask.search(extractText(inputBlocks(request.input)), { limit: options.matches })) {
        chosen.add(hit);
      }
    }

    return chosen;
  };
}

/**
 * Newest first, as much as fits: each entry outside a tool exchange and each whole exchange is one
 * unit, added while it fits `budget.remaining`. The composition's pins and gap rule keep the result
 * valid, so a unit skipped in the middle costs nothing but its absence.
 */
export function recentWithinBudget(): WindowPolicy {
  return (ask, _ctx, budget) => {
    if (!budget) {
      throw new Error('recentWithinBudget() needs chatModel({ capacity })');
    }

    const units = unitsOf(ask.spine());
    const chosen: SpineEntry[] = [];
    let remaining = budget.remaining;

    // A unit over the remainder is skipped, not a stop: a large old exchange leaves room for a small
    // older message. Units never overlap, so nothing is chosen twice.
    for (let i = units.length - 1; i >= 0 && remaining > 0; --i) {
      const unit = units[i]!;
      const cost = budget.estimate(unit.entries);

      if (cost > remaining) {
        continue;
      }

      chosen.push(...unit.entries);
      remaining -= cost;
    }

    return chosen;
  };
}
