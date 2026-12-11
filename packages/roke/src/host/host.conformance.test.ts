import { afterAll, describe, it } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { memoryStore, sqliteStore } from '../session/index.js';
import { leasingStore } from '../session/leasing-store.fixtures.js';
import { hostConformance } from './host.conformance.js';

// A directory, not `:memory:`: a host's close closes the store, and an in-memory slot does not outlive its handle.
const root = mkdtempSync(join(tmpdir(), 'host-conformance-'));
let stores = 0;

afterAll(() => {
  rmSync(root, { recursive: true, force: true });
});

hostConformance({ describe, it }, 'memoryStore', () => memoryStore());
hostConformance({ describe, it }, 'sqliteStore', () => sqliteStore({ dir: join(root, String(stores++)), slots: 1 }));
hostConformance({ describe, it }, 'leasingStore over memoryStore', () => leasingStore(memoryStore()));
