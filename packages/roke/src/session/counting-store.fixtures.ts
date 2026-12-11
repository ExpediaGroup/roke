// A store that shows what a turn costs it. Every call waits `latencyMs` first, as a store with a
// network between the turn and its state would, then runs on `memoryStore` and is noted in
// `trace` once it has returned. A test notes its own moments in the same trace, so the order of
// a commit and a tool's first effect is read off one array.
import type { Appended, AppendRequest, ListRequest, EntryId, NewSession, RecordStore, SearchHit, SessionClaim, SessionMeta, SessionRead } from '../core/index.js';
import { memoryStore } from './memory-store.js';
import type { MemoryStore } from './memory-store.js';

export interface CountingStoreOptions {
  /** How long each call waits before it reaches the store. Default 0: no wait at all. */
  readonly latencyMs?: number;
  /** Offer `release`, as a store that leases sessions would; each call is noted as `release <epoch>` once it returns. A function is what the release does, so a test can make it fail. */
  readonly release?: boolean | ((sessionId: string, epoch: number) => Promise<void>);
}

export type StoreMethod = 'claim' | 'create' | 'meta' | 'branches' | 'list' | 'title' | 'delete' | 'read' | 'append' | 'fork' | 'pendingSessions' | 'search' | 'release';

export class CountingStore implements RecordStore {
  readonly slots = 1;
  /** What returned, in order: the method's name, a claim as `claim <epoch>`, an append as `append <kinds of its rows>`, and whatever a test notes. */
  readonly trace: string[] = [];
  private readonly inner: MemoryStore = memoryStore();
  readonly release?: (sessionId: string, epoch: number) => Promise<void>;
  private readonly latencyMs: number;

  constructor(options: CountingStoreOptions = {}) {
    this.latencyMs = options.latencyMs ?? 0;

    if (options.release) {
      const run = typeof options.release === 'function' ? options.release : async (): Promise<void> => { };
      this.release = (sessionId, epoch) => this.call(`release ${epoch}`, () => run(sessionId, epoch));
    }
  }

  /** Each append's row kinds, in commit order: the `append` entries of the trace. */
  get appended(): string[][] {
    return this.trace.filter((entry) => entry.startsWith('append ')).map((entry) => entry.slice('append '.length).split(','));
  }

  /** The calls of `method` that have returned. */
  calls(method: StoreMethod): number {
    return this.trace.filter((entry) => entry === method || entry.startsWith(`${method} `)).length;
  }

  async claim(sessionId: string): Promise<SessionClaim> {
    return this.call((claimed) => `claim ${claimed.epoch}`, () => this.inner.claim(sessionId));
  }

  async create(session: NewSession): Promise<{ meta: SessionMeta; created: boolean }> {
    return this.call('create', () => this.inner.create(session));
  }

  async meta(sessionId: string): Promise<SessionMeta | undefined> {
    return this.call('meta', () => this.inner.meta(sessionId));
  }

  async branches(sessionId: string): Promise<SessionMeta[]> {
    return this.call('branches', () => this.inner.branches(sessionId));
  }

  async list(ownerId: string, request: ListRequest): Promise<SessionMeta[]> {
    return this.call('list', () => this.inner.list(ownerId, request));
  }

  async title(sessionId: string, title: string): Promise<void> {
    return this.call('title', () => this.inner.title(sessionId, title));
  }

  async delete(sessionId: string): Promise<string[]> {
    return this.call('delete', () => this.inner.delete(sessionId));
  }

  async read(sessionId: string): Promise<SessionRead | undefined> {
    return this.call('read', () => this.inner.read(sessionId));
  }

  async append(sessionId: string, request: AppendRequest): Promise<Appended> {
    return this.call(`append ${request.rows.map((row) => row.kind).join(',')}`, () => this.inner.append(sessionId, request));
  }

  async fork(sessionId: string, throughSeq: number, newId: string): Promise<SessionMeta> {
    return this.call('fork', () => this.inner.fork(sessionId, throughSeq, newId));
  }

  async pendingSessions(): Promise<string[]> {
    return this.call('pendingSessions', () => this.inner.pendingSessions());
  }

  async search(sessionId: string, query: string, liveIds: readonly EntryId[], limit: number): Promise<SearchHit[]> {
    return this.call('search', () => this.inner.search(sessionId, query, liveIds, limit));
  }

  private async call<T>(entry: string | ((out: T) => string), run: () => Promise<T>): Promise<T> {
    if (this.latencyMs > 0) {
      await new Promise((resolve) => setTimeout(resolve, this.latencyMs));
    }

    const out = await run();
    this.trace.push(typeof entry === 'string' ? entry : entry(out));

    return out;
  }
}

export function countingStore(options?: CountingStoreOptions): CountingStore {
  return new CountingStore(options);
}
