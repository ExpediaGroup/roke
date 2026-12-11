// Each scenario runs a turn in a child process, kills it with SIGKILL at one point of a charge,
// and recovers the session in this process with a fresh harness over the same slot directory and
// the same payment service. Recovery is the kernel's: a new turn on the session settles the call
// the dead one left, rerunning an idempotent call under its logged action id and answering a call
// that is not idempotent as outcome unknown.
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SessionLog, openHarness, sqliteStore } from '@expediagroup/roke';
import type { SpineEntry } from '@expediagroup/roke';
import { printTable } from 'shared/measure';
import { drain } from 'shared/turn';
import { CHECK, answerText, cashierModel } from './model.js';
import { paymentService } from './payments.js';
import type { PaymentService } from './payments.js';
import { OWNER, SCENARIOS, SLOTS } from './scenarios.js';
import type { Scenario } from './scenarios.js';
import { CHARGE, cashierTools, referenceOf } from './tools.js';
import type { BodyRuns } from './tools.js';

const CHILD = join(import.meta.dir, 'child.ts');
const MARKER_TIMEOUT_MS = 15_000;

interface Outcome {
  readonly scenario: Scenario;
  readonly logged: number;
  readonly status: string;
  readonly answer: string;
  readonly bodyRuns: number;
  readonly lookups: number;
  readonly charges: number;
  readonly reply: string;
}

async function waitFor(condition: () => boolean): Promise<void> {
  const deadline = Date.now() + MARKER_TIMEOUT_MS;

  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error('timed out waiting for the child to reach its kill point');
    }

    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

/** A slot directory with one session, its handles closed so the child can open it. */
async function sessionOnDisk(dir: string): Promise<string> {
  const setup = new SessionLog(sqliteStore({ dir, slots: SLOTS }));
  const { session: { sessionId } } = await setup.create('cashier', OWNER);
  setup.store.closeHandles();
  setup.evictAll();

  return sessionId;
}

async function killAtPoint(scenario: Scenario, dir: string, sessionId: string, paymentsPath: string): Promise<void> {
  const marker = join(dir, 'killed-at');
  const child = Bun.spawn(['bun', '--conditions=localdev', 'run', CHILD, dir, sessionId, marker, paymentsPath, scenario.name], { stdout: 'inherit', stderr: 'inherit' });

  try {
    await waitFor(() => existsSync(marker));
  }
  finally {
    child.kill('SIGKILL');
    await child.exited;
  }
}

function answerTo(entries: readonly SpineEntry[], actionId: string): SpineEntry {
  return entries.find((entry) => entry.kind === 'answer' && entry.actionId === actionId)!;
}

function lastReply(entries: readonly SpineEntry[]): string {
  return entries.filter((entry) => entry.kind === 'decision' && entry.op === 'finish').at(-1)!.text ?? '';
}

/** The key carries a generated session id; the output shows where it sits, not its value. */
function withoutKey(text: string, key: string): string {
  return text.replaceAll(key, '<key>');
}

function bodyRunsOf(runs: BodyRuns, scenario: Scenario): number {
  return runs.get(scenario.tool) ?? 0;
}

async function recover(scenario: Scenario, dir: string, sessionId: string, payments: PaymentService): Promise<Outcome> {
  const runs: BodyRuns = new Map();
  const before = payments.counts();
  const harness = await openHarness({ store: sqliteStore({ dir, slots: SLOTS }), commit: scenario.commit, model: cashierModel(), executables: cashierTools(payments, runs) });
  const logged = (await harness.log.inspect(sessionId))!.entries.length;

  await drain(harness.turn({ input: scenario.recovery === 'retry' ? scenario.tool : 'continue', sessionId, ownerId: OWNER }));

  const recovered = (await harness.log.inspect(sessionId))!.entries;
  const action = recovered.find((entry) => entry.kind === 'decision' && entry.op === 'act')!.actions![0]!;
  const answer = answerTo(recovered, action.id);
  const key = referenceOf(sessionId, action.id);
  const after = payments.counts();
  const recoveryRuns = bodyRunsOf(runs, scenario);
  let reply = lastReply(recovered);

  if (scenario.checkLater) {
    payments.settle(key);
    await drain(harness.turn({ input: CHECK, sessionId, ownerId: OWNER }));
    reply = `${reply} | later "${CHECK}": ${lastReply((await harness.log.inspect(sessionId))!.entries)}`;
  }

  await harness.close();

  return {
    scenario,
    logged,
    status: answer.status!,
    answer: withoutKey(answerText(answer), key),
    bodyRuns: recoveryRuns,
    lookups: after.lookups - before.lookups,
    charges: payments.counts().charges,
    reply: withoutKey(reply, key),
  };
}

async function run(scenario: Scenario): Promise<Outcome> {
  const dir = mkdtempSync(join(tmpdir(), 'tool-reconciliation-'));
  const paymentsPath = join(dir, 'payments.json');
  const payments = paymentService(paymentsPath);

  try {
    payments.configure({ settles: scenario.settles });
    const sessionId = await sessionOnDisk(dir);
    await killAtPoint(scenario, dir, sessionId, paymentsPath);
    payments.configure({ readMode: scenario.recoveryReads });

    return await recover(scenario, dir, sessionId, payments);
  }
  finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

const outcomes: Outcome[] = [];

for (const scenario of SCENARIOS) {
  outcomes.push(await run(scenario));
}

printTable(`Each turn killed with SIGKILL, then recovered in a fresh process (${CHARGE} is idempotent and looks up by (sessionId, actionId) first)`, [
  ['scenario', 'tool', 'commit', 'killed', 'entries logged', 'recovered by', 'answer', 'body runs in recovery', 'lookups in recovery', 'charges'],
  ...outcomes.map((outcome) => [outcome.scenario.name, outcome.scenario.tool, outcome.scenario.commit.at, outcome.scenario.kill, String(outcome.logged), outcome.scenario.recovery, outcome.status, String(outcome.bodyRuns), String(outcome.lookups), String(outcome.charges)]),
]);

console.log('\nWhat recovery answered the call, and what the model said:');

for (const outcome of outcomes) {
  console.log(`\n  ${outcome.scenario.name}\n    answer: ${outcome.answer}\n    model:  ${outcome.reply}`);
}
