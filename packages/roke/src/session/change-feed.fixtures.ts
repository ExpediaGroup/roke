import type { SqliteStore } from './sqlite-store.js';

/** The slot's current lineage, read the way a consumer starting from position 0 would. */
export async function currentLineage(store: SqliteStore, slot = 0): Promise<number> {
  const page = await store.changes(slot, { after: 0, limit: 1 });

  if (page.kind !== 'changes') {
    throw new Error('a read from position 0 is never a reset');
  }

  return page.cursor.lineage;
}

/** Where a feed read from `0` stands; unchanged means nothing committed. */
export async function currentHead(store: SqliteStore, slot = 0): Promise<number> {
  const page = await store.changes(slot, { after: 0 });

  if (page.kind !== 'changes') {
    throw new Error('a read from position 0 is never a reset');
  }

  return page.cursor.after;
}
