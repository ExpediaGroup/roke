// The process a scenario kills. It runs one turn that pays with the named tool and stops at the
// named point: it writes the marker and waits, and the parent sends SIGKILL once the marker exists.
// Nothing after the marker runs, as nothing runs after a real worker dies.
import { writeFileSync } from 'node:fs';
import { openHarness, sqliteStore } from '@expediagroup/roke';
import { drain } from 'shared/turn';
import { cashierModel } from './model.js';
import { paymentService } from './payments.js';
import { cashierTools } from './tools.js';
import type { ChargePoints } from './tools.js';
import { OWNER, SCENARIOS, SLOTS } from './scenarios.js';

const [dir, sessionId, marker, paymentsPath, name] = process.argv.slice(2) as [string, string, string, string, string];
const { tool, kill, commit } = SCENARIOS.find((scenario) => scenario.name === name)!;

async function dieHere(): Promise<void> {
  writeFileSync(marker, kill);
  await new Promise(() => undefined);
}

const points: ChargePoints = {
  afterLookup: kill === 'after-lookup' ? dieHere : undefined,
  afterCharge: kill === 'after-charge' ? dieHere : undefined,
};

const harness = await openHarness({
  store: sqliteStore({ dir, slots: SLOTS }),
  commit,
  model: cashierModel({ beforeReply: kill === 'after-record' ? dieHere : undefined }),
  executables: cashierTools(paymentService(paymentsPath), new Map(), points),
});

await drain(harness.turn({ input: tool, sessionId, ownerId: OWNER }));
