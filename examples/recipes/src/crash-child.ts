// The process the crash recipe's tour kills: `bun run crash-child.ts <dir> <marker>` runs a turn
// whose `charge` writes the session id to the marker and never returns, so the parent can send
// SIGKILL mid-tool. Nothing after the marker runs, as nothing runs after a real worker dies.
import { appendFileSync } from 'node:fs';
import { openAgent } from './03-crash/agent.js';
import { OWNER } from './tour.js';
import { scripted } from './scripted.js';

const [dir, marker] = process.argv.slice(2) as [string, string];
let sessionId = '';

function hang(): Promise<void> {
  appendFileSync(marker, `${sessionId}\n`);

  return new Promise(() => { });
}

const agent = await openAgent({ dir, provider: scripted([[{ name: 'charge', input: { amount: 100 } }]]).provider, effect: hang });
sessionId = (await agent.log.create('default', OWNER)).session.sessionId;

for await (const event of agent.turn({ input: 'Charge 100.', sessionId, ownerId: OWNER }).events) {
  void event;
}
