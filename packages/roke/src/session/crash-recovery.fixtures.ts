import { memoryStore } from './memory-store.js';
// The child of the crash test, on a real slot file. The parent kills it with SIGKILL once the
// marker appears. Harness modes run one turn whose tool marks that it started and then never
// returns (counting its runs in `hang-runs`), or, in `after-turn` mode, whose tool returns and
// whose afterTurn hook marks and hangs.
// Host modes drive the turn inbox: `inbox` sends a request whose tool hangs and queues a second
// one behind it, and `steer` does the same with the second sent as a steer, so the kill finds one
// admitted and not yet taken; `poison` recovers the host and retries one request whose tool counts
// its runs and hangs every time, so each child is one more attempt. `branch` runs one turn whose
// call is a sub-agent, and the sub-agent's own tool counts its run and hangs inside the branch.
// `image` sends one request of text and an image whose turn marks and hangs before its model call.
import { appendFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { z } from 'zod';
import { createExecutable } from '../runtime/index.js';
import type { TurnResult, Executable } from '../core/index.js';
import { chatContent } from '../chat/index.js';
import { openHarness } from '../harness/index.js';
import type { HarnessConfig } from '../harness/index.js';
import { drain, scriptedModel } from '../loop/test-helpers.fixtures.js';
import type { ToolCall } from '../loop/test-helpers.fixtures.js';
import { createHost } from '../host/index.js';
import { sqliteStore } from './sqlite-store.js';

const [dir, sessionId, marker, mode] = process.argv.slice(2) as [string, string, string, string];

/** Must match `POISON_MAX_ATTEMPTS` in crash-recovery.test.ts: the child runs the replays the parent's host will refuse. */
const POISON_MAX_ATTEMPTS = 2;

/** Must match `PICTURED` in crash-recovery.test.ts: what the parent expects the recovered turn to hold. */
const PICTURED = chatContent([
  { type: 'text', text: 'what is in this picture?' },
  { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'iVBORw0KGgo=' } },
]);

/** The parent reads this when the child ends without marking: it says how the turn ended instead of hanging in its tool. */
function recordResult(result: TurnResult): void {
  writeFileSync(join(dir, 'child-result'), JSON.stringify({ outcome: result.outcome, error: result.error }));
}

async function markAndHang(): Promise<void> {
  writeFileSync(marker, 'started');
  await new Promise(() => undefined);
}

function hangingTool(name: string, idempotent: boolean, execute: () => Promise<string>): Executable {
  return createExecutable({ name, kind: 'action', description: 'Starts, says so, and may never finish.', schema: z.object({}), idempotent, execute });
}

function toolCall(name: string, toolUseId: string): ToolCall[] {
  return [{ name, toolUseId, input: {} }];
}

function hostConfig(tool: Executable, toolUseId: string): Omit<HarnessConfig, 'store'> {
  return {
    model: scriptedModel([toolCall(tool.name, toolUseId), 'done'], []),
    executables: [tool],
  };
}

async function runHarnessTurn(): Promise<void> {
  const afterTurn = mode === 'after-turn';
  const hang = hangingTool('hang', mode === 'idempotent', async () => {
    if (!afterTurn) {
      appendFileSync(join(dir, 'hang-runs'), 'x');
      await markAndHang();
    }

    return 'returned';
  });
  const harness = await openHarness({
    store: sqliteStore({ dir, slots: 2 }),
    model: scriptedModel([toolCall('hang', 'tu-hang'), 'done'], []),
    executables: [hang],
    on: afterTurn ? { afterTurn: markAndHang } : undefined,
  });

  await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
}

/** Request A's tool hangs; it marks only once request B is admitted behind it, so the kill finds both in the log. */
async function runQueuedBehindHang(deliver: 'queue' | 'steer'): Promise<void> {
  const queuedAdmitted = Promise.withResolvers<void>();
  const hang = hangingTool('hang', false, async () => {
    await queuedAdmitted.promise;
    await markAndHang();

    return 'returned';
  });
  const host = createHost({ harness: await openHarness({ store: sqliteStore({ dir, slots: 2 }), ...hostConfig(hang, 'tu-hang') }) });
  const running = host.send(sessionId, { input: 'a', requestId: 'req-a' });
  const queued = host.send(sessionId, { input: 'b', requestId: 'req-b', deliver });
  await running.admitted;
  await queued.admitted;
  queuedAdmitted.resolve();
  recordResult(await running.result);
}

/** Each child is one attempt: the boot scan replays what the last child left owed, or the retry admits it. */
async function runPoison(): Promise<void> {
  const poison = hangingTool('poison', false, async () => {
    appendFileSync(join(dir, 'poison-runs'), 'x');
    await markAndHang();

    return 'returned';
  });
  // A fresh id per process: a continued exchange already holds the last child's call.
  const harness = await openHarness({ store: sqliteStore({ dir, slots: 2 }), ...hostConfig(poison, `tu-${crypto.randomUUID()}`) });
  const host = createHost({ harness, policy: { maxAttempts: POISON_MAX_ATTEMPTS } });
  await host.recover();
  recordResult(await host.send(sessionId, { input: 'go', requestId: 'req-poison' }).result);
}

/** The parent's one call is a sub-agent whose own tool counts its run, marks, and hangs inside the branch. */
async function runDelegateTurn(): Promise<void> {
  const lookup = hangingTool('lookup', false, async () => {
    appendFileSync(join(dir, 'lookup-runs'), 'x');
    await markAndHang();

    return 'returned';
  });
  const child = await openHarness({
    store: memoryStore(),
    model: scriptedModel([toolCall('lookup', 'tu-lookup'), 'child done'], []),
    executables: [lookup],
  });
  const research = child.asExecutable({ name: 'research', description: 'Researches.', schema: z.object({ query: z.string() }) });
  const harness = await openHarness({
    store: sqliteStore({ dir, slots: 2 }),
    model: scriptedModel([[{ name: 'research', toolUseId: 'tu-research', input: { query: 'q' } }], 'done'], []),
    executables: [research],
  });

  await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1' }));
}

/** The request is admitted before its turn starts, so the kill leaves it owed with its blocks in the log. */
async function runPicturedRequest(): Promise<void> {
  const harness = await openHarness({ store: sqliteStore({ dir, slots: 2 }), model: scriptedModel(['seen'], []), on: { beforeModelCall: markAndHang } });
  const host = createHost({ harness });

  recordResult(await host.send(sessionId, { input: PICTURED, requestId: 'req-pictured' }).result);
}

if (mode === 'inbox' || mode === 'steer') {
  await runQueuedBehindHang(mode === 'steer' ? 'steer' : 'queue');
}
else if (mode === 'branch') {
  await runDelegateTurn();
}
else if (mode === 'image') {
  await runPicturedRequest();
}
else if (mode === 'poison') {
  await runPoison();
}
else {
  await runHarnessTurn();
}
