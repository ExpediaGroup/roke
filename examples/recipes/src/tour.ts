// One run of each recipe against a scripted model, returning what happened so `index.ts` can print
// it and the smoke tests can check it. Each takes a fresh directory for its SQLite files.
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { chatModel, openHarness, systemPrompt } from '@expediagroup/roke';
import type { Harness, TurnResult, ChatProvider, StreamingTurn } from '@expediagroup/roke';
import { openAgent as openChatAgent } from './01-chat-tool/agent.js';
import { openAgent as openApprovalAgent } from './02-approval/agent.js';
import { openAgent as openCrashAgent } from './03-crash/agent.js';
import { createStore } from './04-store/store.js';
import { openTeam } from './05-sub-agent/team.js';
import { drain } from 'shared/turn';
import { lastToolResultText, scripted, textOf, toolResultsFor } from './scripted.js';

export const OWNER = 'u1';
const CRASH_CHILD = join(import.meta.dir, 'crash-child.ts');
const CHARGE_START_TIMEOUT_MS = 20_000;
const POLL_MS = 10;

/** Drains a turn, counting the completed runs of one tool. */
async function run(turn: StreamingTurn, tool: string): Promise<{ result: TurnResult; runs: number }> {
  let runs = 0;

  for await (const event of turn.events) {
    if (event.type === 'execution.completed' && event.producer.name === tool) {
      runs += 1;
    }
  }

  return { result: await turn.result, runs };
}

export interface ChatToolRun {
  readonly outcome: string;
  readonly text: string;
  readonly adds: number;
  /** Spine entries a second harness over the same directory found for the session. */
  readonly reopenedEntries: number;
}

export async function chatTool(dir: string): Promise<ChatToolRun> {
  const script = scripted([[{ name: 'add', input: { a: 2, b: 3 } }], (call) => `The sum is ${lastToolResultText(call)}.`]);
  const agent = await openChatAgent({ dir, provider: script.provider });
  const { result, runs } = await run(agent.turn({ input: 'What is 2 + 3?' }), 'add');
  await agent.close();

  const reopened = await openChatAgent({ dir, provider: scripted([]).provider });
  const session = await reopened.log.get(result.sessionId);
  await reopened.close();

  return { outcome: result.outcome, text: result.text, adds: runs, reopenedEntries: session?.spine.length ?? 0 };
}

export interface ApprovalRun {
  readonly paused: { readonly outcome: string; readonly transfers: number };
  readonly approved: { readonly outcome: string; readonly transfers: number; readonly status: string };
  readonly denied: { readonly transfers: number; readonly status: string };
}

/** A turn that asks for a transfer and pauses, in a harness that is then closed. */
async function pausedTransfer(dir: string): Promise<{ sessionId: string; outcome: string; transfers: number }> {
  const agent = await openApprovalAgent({ dir, provider: scripted([[{ name: 'transfer', input: { amount: 100 } }]]).provider });
  const { result, runs } = await run(agent.turn({ input: 'Send 100.' }), 'transfer');
  await agent.close();

  return { sessionId: result.sessionId, outcome: result.outcome, transfers: runs };
}

/** Resumes a paused transfer from a new harness over the same directory. */
async function resumeTransfer(dir: string, sessionId: string, payload: unknown): Promise<{ outcome: string; transfers: number; status: string }> {
  const script = scripted([payload === true ? 'Sent.' : 'Not sent.']);
  const agent = await openApprovalAgent({ dir, provider: script.provider });
  const { result, runs } = await run(agent.resume(sessionId, payload), 'transfer');
  await agent.close();
  const [answer] = toolResultsFor(script.calls[0], 'transfer');

  return { outcome: result.outcome, transfers: runs, status: answer?.status ?? 'none' };
}

export async function approval(dir: string): Promise<ApprovalRun> {
  const first = await pausedTransfer(dir);
  const approved = await resumeTransfer(dir, first.sessionId, true);
  const second = await pausedTransfer(dir);
  const { transfers, status } = await resumeTransfer(dir, second.sessionId, false);

  return { paused: { outcome: first.outcome, transfers: first.transfers }, approved, denied: { transfers, status } };
}

export interface CrashRun {
  readonly signal: NodeJS.Signals | number | null;
  /** Charges the recovering harness ran: the settled-or-not charge is never run again. */
  readonly charges: number;
  /** What the model was told about the interrupted call. */
  readonly status: string;
}

function markedSession(marker: string): string {
  return existsSync(marker) ? readFileSync(marker, 'utf8').trim() : '';
}

async function crashMidCharge(dir: string, marker: string): Promise<NodeJS.Signals | number | null> {
  const child = Bun.spawn(['bun', '--conditions=localdev', 'run', CRASH_CHILD, dir, marker], { stdout: 'inherit', stderr: 'inherit' });
  const deadline = Date.now() + CHARGE_START_TIMEOUT_MS;

  try {
    while (markedSession(marker) === '') {
      if (child.exitCode !== null) {
        throw new Error(`the child exited with ${child.exitCode} before its charge started`);
      }

      if (Date.now() > deadline) {
        throw new Error('the child\'s charge never started');
      }

      await Bun.sleep(POLL_MS);
    }
  }
  finally {
    child.kill('SIGKILL');
    await child.exited;
  }

  return child.signalCode;
}

export async function crash(dir: string): Promise<CrashRun> {
  const marker = join(dir, 'charge-started');
  const signal = await crashMidCharge(dir, marker);
  const script = scripted(['Recovered.']);
  let charges = 0;
  const agent = await openCrashAgent({
    dir,
    provider: script.provider,
    effect: async () => {
      charges += 1;
    },
  });
  await run(agent.turn({ input: 'again', sessionId: markedSession(marker), ownerId: OWNER }), 'charge');
  await agent.close();
  const [answer] = toolResultsFor(script.calls[0], 'charge');

  return { signal, charges, status: answer?.status ?? 'none' };
}

export interface StoreRun {
  readonly outcome: string;
  readonly text: string;
  /** Spine entries a second harness over the same store found for the session. */
  readonly reopenedEntries: number;
}

export async function store(): Promise<StoreRun> {
  const records = createStore();

  function open(provider: ChatProvider): Promise<Harness> {
    return openHarness({ store: records, model: chatModel({ provider, system: systemPrompt('A greeter.') }) });
  }

  const agent = await open(scripted(['Hello from a store of your own.']).provider);
  const result = await drain(agent.turn({ input: 'Hi.' }));
  await agent.close();

  const reopened = await open(scripted([]).provider);
  const session = await reopened.log.get(result.sessionId);
  await reopened.close();

  return { outcome: result.outcome, text: result.text, reopenedEntries: session?.spine.length ?? 0 };
}

export interface DelegateRun {
  readonly outcome: string;
  readonly text: string;
  readonly childCalls: number;
  readonly branches: number;
  readonly answer: string;
}

export async function delegate(dir: string): Promise<DelegateRun> {
  const child = scripted(['The answer is 42']);
  const parent = scripted([[{ name: 'researcher', input: { question: 'What is the answer?' } }], (call) => `Research says: ${lastToolResultText(call)}`]);
  const agent = await openTeam({ dir, parentProvider: parent.provider, childProvider: child.provider });
  const { result } = await run(agent.turn({ input: 'Find the answer.' }), 'researcher');
  const branches = await agent.log.branches(result.sessionId);
  await agent.close();

  return {
    outcome: result.outcome,
    text: result.text,
    childCalls: child.calls.length,
    branches: branches.length,
    answer: toolResultsFor(parent.calls[1], 'researcher').map(textOf).join(''),
  };
}
