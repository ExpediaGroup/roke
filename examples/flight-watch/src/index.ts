import { mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseArgs } from 'node:util';
import { z } from 'zod';
import { drain } from 'shared/turn';
import { CHECKS_PER_DAY, quotes } from './feed.js';
import { offline, REQUEST, responses } from './reason.js';
import { serveDemo } from './server.js';
import { openWatch } from './watch.js';

interface Watch {
  dir: string;
  code: string;
  scripted: boolean;
  checks: number;
  sessionId?: string;
}

async function start(scripted: boolean): Promise<Watch> {
  const reasoner = scripted ? offline : responses(process.env);
  const dir = await mkdtemp(join(tmpdir(), 'flight-watch-'));
  console.log(`\nAUS → Tokyo   ·   Simulated airline   ·   ${scripted ? 'Offline fixture' : 'Responses API'}\n${REQUEST}\n`);
  console.log(`Writing the watcher in ${dir}`);
  const code = await reasoner.author();
  await writeFile(join(dir, 'watch.js'), code);
  console.log(`\n${code}\n`);

  return { dir, code, scripted, checks: 0 };
}

async function restore(dir: string, phase: 'feed' | 'approval') {
  const schema = z.object({ sessionId: z.string(), scripted: z.boolean(), checks: z.number(), phase: z.literal(phase) });
  const state = schema.parse(JSON.parse(await readFile(join(dir, 'feed.json'), 'utf8')));
  const code = await readFile(join(dir, 'watch.js'), 'utf8');

  return { ...state, code, dir };
}

async function confirm(dir: string, approved: boolean) {
  const { code, sessionId } = await restore(dir, 'approval');
  const agent = await openWatch(dir, code, offline.review);

  try {
    const result = await drain(agent.resume(sessionId, approved));

    if (result.outcome !== 'success') {
      throw new Error(result.error?.message ?? result.outcome);
    }

    console.log(result.text);
  }
  finally {
    await agent.close();
  }
}

async function monitor(watch: Watch, days: number, pause: boolean) {
  const { dir, code, scripted } = watch;
  const reasoner = scripted ? offline : responses(process.env);
  let { sessionId, checks } = watch;
  let reviews = 0;
  const agent = await openWatch(dir, code, (terms, signal) => {
    reviews++;
    console.log(`  ↳ ${scripted ? 'Scripted' : 'LLM'} review · ${terms}`);

    return reasoner.review(terms, signal);
  });

  try {
    const count = days * CHECKS_PER_DAY;

    for (const fare of quotes(count)) {
      const result = await drain(agent.turn({ sessionId, input: fare }));
      sessionId = result.sessionId;
      checks++;

      if (checks <= 2 || checks % CHECKS_PER_DAY === 0 || checks > count) {
        console.log(`#${checks}  ${fare.id}  $${fare.price}  stops ${fare.stops}  bag ${fare.bag ?? 'unknown'}   ${result.text}`);
      }

      if (result.outcome !== 'success' && result.outcome !== 'suspended') {
        throw new Error(result.error?.message ?? result.outcome);
      }

      if (result.outcome === 'success' && !result.detail?.waiting) {
        throw new Error(result.text);
      }

      if (result.outcome === 'suspended' || (pause && checks === count)) {
        const phase = result.outcome === 'suspended' ? 'approval' : 'feed';
        await writeFile(join(dir, 'feed.json'), JSON.stringify({ sessionId, scripted, checks, phase }));
        console.log(`\n${checks} checks · 1 author · ${reviews} review(s) · ${scripted ? '0 network calls' : 'Responses API'}`);

        return phase === 'approval' ? ['approve', 'deny'] : ['resume'];
      }
    }

    return [];
  }
  finally {
    await agent.close();
  }
}

const { values } = parseArgs({
  options: {
    ui: { type: 'boolean' },
    offline: { type: 'boolean' },
    days: { type: 'string', default: '1' },
    pause: { type: 'boolean' },
    resume: { type: 'string' },
    approve: { type: 'string' },
    deny: { type: 'string' },
  },
});

if ([values.approve, values.deny, values.resume].filter(Boolean).length > 1) {
  throw new Error('Choose one of --resume, --approve or --deny.');
}

const dir = values.approve ?? values.deny;

if (values.ui) {
  serveDemo(Boolean(values.offline));
}
else if (dir) {
  await confirm(dir, Boolean(values.approve));
}
else {
  const days = Number(values.days);

  if (!Number.isInteger(days) || days < 1 || days > 30) {
    throw new Error('Use --days 1 through 30.');
  }

  const watch = values.resume ? await restore(values.resume, 'feed') : await start(Boolean(values.offline));
  if (values.resume && values.offline && !watch.scripted) {
    throw new Error('This watch requires live baggage review. Resume without --offline.');
  }

  const commands = await monitor(watch, values.resume ? 0 : days, Boolean(values.pause));
  console.log(commands.length ? 'Worker closed. Continue in a new process.' : 'No qualifying fare before the simulated feed ended.');

  for (const command of commands) {
    console.log(`  bun run example flight-watch --${command} "${watch.dir}"`);
  }
}
