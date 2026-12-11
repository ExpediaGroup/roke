// The store reads claims off the change feed from a cursor it keeps itself, so a turn whose
// afterTurn never ran is filed by the next catch-up: afterTurn is only the prompt to catch up.
import { renameSync, writeFileSync, existsSync, readFileSync } from 'node:fs';
import { z } from 'zod';
import { asModel, entryId, inputBlocks, stateless } from '@expediagroup/roke';
import type { Change, ChangesCursor, ContentBlock, Model, OnConfig, SessionLog, SqliteStore } from '@expediagroup/roke';

export interface Memory {
  text: string;
  /** The user message the memory was read from, so it can be audited, deduplicated, or dropped. */
  source: { sessionId: string; messageId: string; seq: number };
}

export interface MemoryStore {
  /** Idempotent by source: filing the same `(sessionId, seq)` twice keeps one memory. */
  remember(ownerId: string, memory: Memory): void;
  recall(ownerId: string): readonly Memory[];
  forget(sessionId: string): void;
  cursor(slot: number): ChangesCursor | undefined;
  /** Forward only within one lineage, so racing catch-ups cannot move it back; another lineage replaces it. */
  advance(slot: number, cursor: ChangesCursor): void;
  /** Drops the slot's memories too: a delete the consumer missed leaves no change to read, so keeping them would keep that user's data. */
  resetSlot(slot: number, inSlot: (sessionId: string) => boolean): void;
}

const MEMORIES_PER_USER = 20;
const REMEMBER = /^remember(?: that)? (.+?)[.!]?$/i;

interface StoreState {
  byUser: Map<string, Memory[]>;
  cursors: Map<number, ChangesCursor>;
}

function sameSource(a: Memory, b: Memory): boolean {
  return a.source.sessionId === b.source.sessionId && a.source.seq === b.source.seq;
}

// A cursor with no seq holds its whole position, so it is past any seq inside it.
function notPast(cursor: ChangesCursor, held: ChangesCursor): boolean {
  if (cursor.after !== held.after) {
    return cursor.after < held.after;
  }

  return (cursor.seq ?? Number.POSITIVE_INFINITY) <= (held.seq ?? Number.POSITIVE_INFINITY);
}

function storeOver(state: StoreState, persist: () => void): MemoryStore {
  return {
    remember(ownerId, memory) {
      const kept = (state.byUser.get(ownerId) ?? []).filter((existing) => existing.text !== memory.text && !sameSource(existing, memory));
      state.byUser.set(ownerId, [...kept, memory].slice(-MEMORIES_PER_USER));
      persist();
    },
    recall(ownerId) {
      return state.byUser.get(ownerId) ?? [];
    },
    forget(sessionId) {
      const holding = [...state.byUser].filter(([, memories]) => memories.some((memory) => memory.source.sessionId === sessionId));

      if (holding.length === 0) {
        return;
      }

      for (const [ownerId, memories] of holding) {
        state.byUser.set(ownerId, memories.filter((memory) => memory.source.sessionId !== sessionId));
      }

      persist();
    },
    cursor(slot) {
      return state.cursors.get(slot);
    },
    advance(slot, cursor) {
      const held = state.cursors.get(slot);

      if (held && held.lineage === cursor.lineage && notPast(cursor, held)) {
        return;
      }

      state.cursors.set(slot, { ...cursor });
      persist();
    },
    resetSlot(slot, inSlot) {
      for (const [ownerId, memories] of state.byUser) {
        state.byUser.set(ownerId, memories.filter((memory) => !inSlot(memory.source.sessionId)));
      }

      state.cursors.delete(slot);
      persist();
    },
  };
}

export function createMemoryStore(): MemoryStore {
  return storeOver({ byUser: new Map(), cursors: new Map() }, () => { });
}

const MemorySchema = z.object({
  text: z.string(),
  source: z.object({ sessionId: z.string(), messageId: z.string(), seq: z.number().int() }),
});

const StoreFileSchema = z.object({
  byUser: z.array(z.tuple([z.string(), z.array(MemorySchema)])),
  cursors: z.array(z.tuple([z.number().int(), z.object({ after: z.number().int(), lineage: z.number().int(), seq: z.number().int().optional() })])),
});

function load(path: string): StoreState {
  if (!existsSync(path)) {
    return { byUser: new Map(), cursors: new Map() };
  }

  const parsed = StoreFileSchema.parse(JSON.parse(readFileSync(path, 'utf8')));

  return { byUser: new Map(parsed.byUser), cursors: new Map(parsed.cursors) };
}

/** Temp-then-rename, so a crash leaves the previous file or the next; a re-applied memory is absorbed by `remember`. */
export function createFileMemoryStore(path: string): MemoryStore {
  const state = load(path);

  return storeOver(state, function () {
    const temp = `${path}.tmp`;
    writeFileSync(temp, JSON.stringify({ byUser: [...state.byUser], cursors: [...state.cursors] }));
    renameSync(temp, path);
  });
}

function textOf(content: readonly ContentBlock[]): string {
  return content.flatMap((block) => (block.type === 'text' ? [block.text] : [])).join(' ');
}

/** Only an opening is the user's own words: a claim is never read from a decision, an answer or a summary. */
function claimOf(content: readonly ContentBlock[]): string | undefined {
  return REMEMBER.exec(textOf(content))?.[1];
}

/** A gap means records this store never read were pruned: rebuild the session's memories from what the log still folds to. */
async function rebuild(log: SessionLog, store: MemoryStore, ownerId: string, sessionId: string): Promise<void> {
  for (const entry of (await log.inspect(sessionId))?.entries ?? []) {
    const claim = entry.kind === 'opening' ? claimOf(inputBlocks(entry.input!)) : undefined;

    if (claim) {
      store.remember(ownerId, { text: claim, source: { sessionId, messageId: entry.id, seq: entry.seq } });
    }
  }
}

async function apply(log: SessionLog, store: MemoryStore, change: Change): Promise<void> {
  if (change.kind === 'deleted') {
    store.forget(change.sessionId);
    return;
  }

  if (change.kind === 'title' || change.kind === 'branched') {
    return;
  }

  if (change.kind === 'gap') {
    const ownerId = await log.ownerOf(change.sessionId);

    if (ownerId !== undefined) {
      await rebuild(log, store, ownerId, change.sessionId);
    }

    return;
  }

  const memories = change.records.flatMap(function (record): Memory[] {
    const claim = record.kind === 'entry' && record.entry === 'opening' ? claimOf(inputBlocks(record.input)) : undefined;

    return claim ? [{ text: claim, source: { sessionId: change.sessionId, messageId: entryId(record.seq), seq: record.seq } }] : [];
  });

  // Most commits claim nothing; only a claim is worth the owner lookup.
  if (memories.length === 0) {
    return;
  }

  const ownerId = await log.ownerOf(change.sessionId);

  if (ownerId === undefined) {
    return;
  }

  for (const memory of memories) {
    store.remember(ownerId, memory);
  }
}

export async function catchUp(log: SessionLog<SqliteStore>, store: MemoryStore, slot: number): Promise<void> {
  let cursor = store.cursor(slot);

  for (;;) {
    const page = await log.store.changes(slot, cursor ?? { after: 0 });

    if (page.kind === 'reset') {
      store.resetSlot(slot, (sessionId) => log.store.slotOf(sessionId) === slot);
      cursor = undefined;
      continue;
    }

    for (const change of page.changes) {
      await apply(log, store, change);
    }

    cursor = page.cursor;
    store.advance(slot, cursor);

    if (!page.more) {
      return;
    }
  }
}

export async function catchUpAll(log: SessionLog<SqliteStore>, store: MemoryStore): Promise<void> {
  for (let slot = 0; slot < log.store.slots; ++slot) {
    await catchUp(log, store, slot);
  }
}

/** `log` is a getter: the hook is part of the config the harness that owns the log is opened with. */
export function longTermMemory(store: MemoryStore, log: () => SessionLog<SqliteStore>): OnConfig {
  return {
    afterTurn(context) {
      return catchUp(log(), store, context.committed.slot);
    },
    beforeModelCall(context) {
      const memories = store.recall(context.ownerId);

      if (memories.length === 0) {
        return;
      }

      const recalled: RecalledMemories = { kind: 'memories', texts: memories.map((memory) => memory.text) };

      return { data: [recalled] };
    },
  };
}

/** What `longTermMemory` hands the memory model on `ask.data`. */
interface RecalledMemories {
  readonly kind: 'memories';
  readonly texts: readonly string[];
}

function isRecalledMemories(value: unknown): value is RecalledMemories {
  return typeof value === 'object' && value !== null && (value as { kind?: unknown }).kind === 'memories';
}

/** Reads only `data`, where `beforeModelCall` data lands, so nothing the model folds holds the memories. */
export function createMemoryModel(): Model {
  return asModel({
    ...stateless,
    async *decide({ data }) {
      const recalled = data.find(isRecalledMemories);

      yield { type: 'execution.progress', message: 'read the hook data', details: { values: data.length } };

      return { kind: 'finish', text: recalled ? recalled.texts.join('; ') : 'no memories' };
    },
  }, { id: 'memory:model', name: 'memory-model' });
}
