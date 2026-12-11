// The child of the concurrent-open test: in `open` mode it opens slot 0 over and over, each time
// through the store's open path and the handle's epoch claim; in `write` mode it also creates a
// session, appends a turn entry, and updates its title through SessionLog, accepting only slot
// fences (`SESSION_FENCED` with scope `'slot'` or `SLOT_FENCED`) and printing claimed epochs on
// stdout. Any other failure ends the process with code 1 and the error on stderr.
import { CoreErrors } from '../core/index.js';
import { SessionErrors } from './errors.js';
import { SessionLog } from './session-log.js';
import { sqliteStore } from './sqlite-store.js';

const [dir, rounds, mode = 'open'] = process.argv.slice(2) as [string, string, string?];

function isSlotFence(error: unknown): boolean {
  if (SessionErrors.SLOT_FENCED.is(error)) {
    return true;
  }

  return CoreErrors.SESSION_FENCED.is(error) && error.details.scope === 'slot';
}

if (mode === 'open') {
  for (let round = 0; round < Number(rounds); ++round) {
    const store = sqliteStore({ dir, slots: 1 });
    await store.changes(0, { after: 0 });
    store.closeHandles();
  }
}
else if (mode === 'write') {
  const epochs: number[] = [];

  for (let round = 0; round < Number(rounds); ++round) {
    const store = sqliteStore({ dir, slots: 1 });
    store.observe((event) => {
      if (event.kind === 'claimed') {
        epochs.push(event.epoch);
      }
    });
    const log = new SessionLog(store);

    try {
      const { session } = await log.create('agent', 'owner');
      const open = await log.open(session.sessionId);

      if (open) {
        try {
          const writer = open.writer();
          writer.append({ kind: 'entry', entry: 'opening', input: `round-${round}` });
          writer.append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'ok' });
          await open.save(open.session);
        }
        finally {
          await open.release();
        }
      }

      await log.updateTitle(session.sessionId, `title-${round}`);
    }
    catch (error) {
      if (!isSlotFence(error)) {
        throw error;
      }
    }
    finally {
      store.closeHandles();
    }
  }

  process.stdout.write(JSON.stringify(epochs));
}
else if (mode === 'fresh') {
  const slots = Number(rounds);
  const store = sqliteStore({ dir, slots });

  try {
    for (let slot = 0; slot < slots; ++slot) {
      await store.changes(slot, { after: 0 });
    }
  }
  finally {
    store.closeHandles();
  }
}
else {
  throw new Error(`unknown mode: ${mode}`);
}
