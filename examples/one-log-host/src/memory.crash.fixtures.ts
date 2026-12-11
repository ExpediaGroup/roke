// The child of the memory crash test, on a real slot directory and a real store file. In
// `after-turn` mode a turn commits a memory and the first afterTurn registration, ahead of the
// memory's own, marks and hangs, so the memory is never filed by the hook. In `mid-apply` mode two
// turns commit with no hook, then a catch-up marks and hangs right after filing the first memory,
// before the cursor moves. The parent kills this process with SIGKILL once the marker appears.
import { writeFileSync } from 'node:fs';
import { openHarness, sqliteStore } from '@expediagroup/roke';
import type { Harness, SqliteStore } from '@expediagroup/roke';
import { createHost } from '@expediagroup/roke/host';
import { catchUpAll, createFileMemoryStore, createMemoryModel, longTermMemory } from './memory.js';
import type { MemoryStore } from './memory.js';

const [dir, storePath, marker, mode] = process.argv.slice(2) as [string, string, string, string];

const store = createFileMemoryStore(storePath);

/** Blocks this thread for good, so nothing after the marker runs: a synchronous store call has nowhere to await. */
function hangHere(): never {
  writeFileSync(marker, 'started');
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
  throw new Error('unreachable');
}

const hangAfterTurn = {
  name: 'hang',
  afterTurn() {
    hangHere();
  },
};

const harness: Harness<SqliteStore> = await openHarness({
  store: sqliteStore({ dir, slots: 4 }),
  model: createMemoryModel(),
  on: mode === 'after-turn' ? [hangAfterTurn, longTermMemory(store, () => harness.log)] : undefined,
});
const { log } = harness;
const host = createHost({ harness });

async function ask(message: string): Promise<void> {
  const sessionId = await host.create({ ownerId: 'ana' });
  await host.send(sessionId, { input: message }).result;
}

await ask('Remember that I prefer aisle seats.');

if (mode === 'mid-apply') {
  await ask('Remember that I like trains.');

  const halting: MemoryStore = {
    ...store,
    remember(ownerId, memory) {
      store.remember(ownerId, memory);
      hangHere();
    },
  };

  await catchUpAll(log, halting);
}

await new Promise(() => undefined);
