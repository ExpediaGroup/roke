import { createInterface } from 'node:readline';
import type { StreamingTurn } from '@expediagroup/roke';
import { SCRIPT_MODEL_ID } from './psychoscript.js';
import { openScenario } from './scenario.js';

const OWNER = 'flight-watch';
const { agent, ledger, advisor } = await openScenario(process.argv[2]!, process.argv[3] === 'live');

export type Command =
  | { kind: 'inspect' }
  | { kind: 'start'; code: string }
  | { kind: 'fork'; id: string }
  | { kind: 'resume'; id: string; approved: boolean | 'tick' };

function send(data: unknown) {
  process.stdout.write(JSON.stringify(data) + '\n');
}

async function inspect() {
  const { sessions } = await agent.log.listByOwner(OWNER);

  return Promise.all(sessions.sort((a, b) => Number(Boolean(a.origin)) - Number(Boolean(b.origin))).map(async ({ sessionId, origin }) => {
    const run = (await agent.log.inspect(sessionId))!;
    const answers = new Map(run.entries.filter((entry) => entry.kind === 'answer').map((entry) => [entry.actionId, entry]));
    const steps = run.entries.flatMap((entry) => {
      if (entry.kind !== 'decision' || entry.op !== 'act') {
        return [];
      }

      const { snapshot } = entry.body as { snapshot: string };

      return entry.actions!.map((action) => {
        const answer = answers.get(action.id);

        return { name: action.name, input: action.input, bytes: Buffer.byteLength(snapshot, 'base64'), output: answer?.output, status: answer?.status };
      });
    });

    return {
      id: sessionId,
      origin: origin?.sessionId,
      paused: run.actionExecution.kind === 'awaiting-resume',
      waiting: run.actionExecution.kind === 'awaiting-resume' && run.finalDecision?.actions?.[0]?.name === 'quote',
      checkpoint: sessionId + ':' + run.finalDecision?.seq,
      result: run.finalDecision?.text,
      steps,
      holds: ledger.read(sessionId),
      advisors: (await agent.log.branches(sessionId)).filter((branch) => branch.branch === 'delegate').length,
    };
  }));
}

export type Branch = Awaited<ReturnType<typeof inspect>>[number];

async function drive(turn: StreamingTurn) {
  for await (const event of turn.events) {
    if (event.type === 'execution.started' && event.producer.kind === 'model') {
      send({ model: event.producer.id === SCRIPT_MODEL_ID ? 'script' : 'advisor' });
    }

    if (!advisor && event.type === 'execution.started' && event.producer.kind === 'action' && event.producer.name === 'advisor') {
      send({ model: 'mock' });
    }

    if (event.type === 'execution.progress' && event.message?.endsWith(' B')) {
      send({ progress: event.message });
    }
  }

  const result = await turn.result;

  if (result.outcome !== 'success' && result.outcome !== 'suspended') {
    throw new Error(result.error?.message ?? result.outcome);
  }
}

async function execute(command: Command) {
  switch (command.kind) {
    case 'start':
      return drive(agent.turn({ ownerId: OWNER, input: { code: command.code } }));
    case 'resume':
      return drive(agent.resume(command.id, command.approved));
    case 'fork': {
      const meta = (await agent.log.store.meta(command.id))!;
      const fork = await agent.log.fork(command.id, meta.head);
      ledger.fork(command.id, fork);
    }
  }
}

for await (const line of createInterface({ input: process.stdin })) {
  try {
    await execute(JSON.parse(line));
    send({ branches: await inspect() });
  }
  catch (error) {
    send({ error: error instanceof Error ? error.message : String(error) });
  }
}

await agent.close();
await advisor?.close();
