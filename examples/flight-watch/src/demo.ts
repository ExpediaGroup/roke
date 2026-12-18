import { spawn } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import type { Branch, Command } from './worker.js';
import { exampleCode, offers } from './scenario.js';
import { writeProgram } from './writer.js';

export const TICK_MS = 3_000;

type Call = 'author' | 'script' | 'advisor' | 'mock';

function boot(dir: string, live: boolean, events: string[], calls: Call[]) {
  const child = spawn(process.execPath, ['--conditions=localdev', join(import.meta.dir, 'worker.ts'), dir, live ? 'live' : 'offline'], {
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  const exited = new Promise<void>((resolve) => child.once('exit', () => resolve()));

  async function request(command: Command): Promise<Branch[]> {
    child.stdin.write(JSON.stringify(command) + '\n');

    while (true) {
      const line = await lines.next();

      if (line.done) {
        throw new Error('The worker exited before it replied.');
      }

      const reply = JSON.parse(line.value);

      if (reply.error) {
        throw new Error(reply.error);
      }

      if (reply.branches) {
        return reply.branches;
      }

      if (reply.model) {
        calls.push(reply.model);
      }
      else {
        events.push(reply.progress);
      }
    }
  }

  return {
    pid: child.pid,
    request,
    async stop() {
      child.kill('SIGKILL');
      await exited;
    },
  };
}

export async function rehearse(code: string, root = tmpdir()) {
  const dir = await mkdtemp(join(root, 'flight-rehearsal-'));
  const worker = boot(dir, false, [], []);
  const timeout = setTimeout(() => void worker.stop(), 5_000);

  try {
    let [branch] = await worker.request({ kind: 'start', code });
    let denied = false;

    while (branch) {
      const quotes = branch.steps.filter((step) => step.name === 'quote' && step.status === 'success');
      const sequential = quotes.every((step, index) => (step.output as { id: string }).id === offers[index]?.id);

      if (!sequential || !quotes.length) {
        throw new Error('Use await tools.quote({index}) starting at zero and advancing one at a time.');
      }

      if (branch.waiting) {
        [branch] = await worker.request({ kind: 'resume', id: branch.id, approved: 'tick' });
        continue;
      }

      const held = branch.holds.find((hold) => hold.status === 'held');

      if (denied && branch.holds[0]?.status !== 'released') {
        throw new Error('Release the denied hold before continuing.');
      }

      if (!branch.paused) {
        if (held || (!denied && quotes.length !== offers.length)) {
          throw new Error('Read the full feed or request approval. Release any unpaid hold.');
        }

        return;
      }

      const pending = branch.steps.at(-1);

      if (!held || pending?.name !== 'charge' || pending.input.holdId !== held.holdId) {
        throw new Error('Hold the flight before requesting a charge.');
      }

      if (denied) {
        const [approved] = await worker.request({ kind: 'resume', id: branch.id, approved: true });

        if (!approved?.holds.some((hold) => hold.status === 'charged') || !approved.result) {
          throw new Error('Return a receipt immediately after a successful simulated charge.');
        }

        return;
      }

      denied = true;
      [branch] = await worker.request({ kind: 'resume', id: branch.id, approved: false });
    }
  }
  finally {
    clearTimeout(timeout);
    await worker.stop();
    await rm(dir, { recursive: true, force: true });
  }
}

export async function createDemo(prompt: string, live: boolean, root = tmpdir(), wait: (ms: number) => Promise<void> = delay) {
  const calls: Call[] = [];
  const code = live ? await writeProgram(prompt, (source) => rehearse(source, root), () => calls.push('author')) : exampleCode;
  if (!live) {
    await rehearse(code, root);
  }

  const dir = await mkdtemp(join(root, 'flight-watch-'));
  const events: string[] = [live ? 'write_psychoscript validated watch.js' : 'Rehearsed the offline program'];
  let nextAt: number | undefined;
  let worker: ReturnType<typeof boot> | undefined;
  let branches: Branch[] = [];
  let stage: 'ready' | 'approval' | 'killed' | 'restored' | 'forked' | 'finished' = 'ready';

  function view() {
    return { code, live, prompt, stage, nextAt, pid: worker?.pid, events: [...events], calls: [...calls], branches };
  }

  async function stop() {
    await worker?.stop();
    worker = undefined;
  }

  async function drive(command: Command) {
    branches = await worker!.request(command);
    let waiting = branches.find((item) => item.waiting);

    while (waiting) {
      nextAt = Date.now() + TICK_MS;
      await wait(TICK_MS);
      nextAt = undefined;
      branches = await worker!.request({ kind: 'resume', id: waiting.id, approved: 'tick' });
      waiting = branches.find((item) => item.waiting);
    }
  }

  async function advance(action: string, checkpoint?: string) {
    if (action === 'kill' && (stage === 'approval' || stage === 'restored')) {
      const pid = worker!.pid;
      await stop();
      events.push(`SIGKILL · PID ${pid} exited`);
      stage = 'killed';

      return;
    }

    if ((action === 'run' && stage === 'ready') || (action === 'restore' && stage === 'killed')) {
      worker = boot(dir, live, events, calls);
      events.push(`Worker started · PID ${worker.pid}`);
      try {
        await drive(action === 'run' ? { kind: 'start', code } : { kind: 'inspect' });
      }
      catch (error) {
        await stop();
        throw error;
      }

      if (action === 'restore') {
        events.push('Recovered the pending approval from SQLite');
        stage = 'restored';
      }
      else {
        stage = branches[0]?.paused ? 'approval' : 'finished';
      }

      return;
    }

    if (action === 'fork' && (stage === 'approval' || stage === 'restored')) {
      branches = await worker!.request({ kind: 'fork', id: branches[0]!.id });
      events.push('Forked the pending charge · two isolated ledgers');
      stage = 'forked';

      return;
    }

    const branch = branches.find((item) => item.checkpoint === checkpoint);

    if (!worker || !branch?.paused || branch.waiting || (action !== 'approve' && action !== 'deny')) {
      throw new Error('This step is unavailable. Refresh to see the current run.');
    }

    events.push(stage === 'forked' ? `Branch ${branch.origin ? 'B' : 'A'} · ${action}` : `Decision · ${action}`);
    await drive({ kind: 'resume', id: branch.id, approved: action === 'approve' });

    if (!branches.some((item) => item.paused)) {
      stage = 'finished';
      await stop();
    }
    else if (stage === 'restored') {
      stage = 'approval';
    }
  }

  return { view, advance, stop };
}
