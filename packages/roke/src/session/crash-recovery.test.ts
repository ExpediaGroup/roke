import { memoryStore } from './memory-store.js';
import { describe, expect, test } from 'bun:test';
import { appendFileSync, existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import type { Executable, Model, TurnOpening } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { chatContent } from '../chat/index.js';
import { createExecutable } from '../runtime/index.js';
import { openHarness } from '../harness/index.js';
import type { HarnessConfig } from '../harness/index.js';
import { drain, messagesIn, scriptedModel, userTexts } from '../loop/test-helpers.fixtures.js';
import { createHost } from '../host/index.js';
import type { Host, HostEvent } from '../host/index.js';
import { currentHead, currentLineage } from './change-feed.fixtures.js';
import { SessionLog } from './session-log.js';
import { sqliteStore } from './sqlite-store.js';
import type { SqliteStore } from './sqlite-store.js';

const CHILD = join(import.meta.dir, 'crash-recovery.fixtures.ts');

/** Must match the fixture's: the attempts the children make before the parent's host refuses another. */
const POISON_MAX_ATTEMPTS = 2;

type Mode = 'idempotent' | 'default' | 'after-turn' | 'inbox' | 'steer' | 'poison' | 'branch' | 'image';

/** Must match the fixture's: the text and image its one request sends. */
const PICTURED = chatContent([
  { type: 'text', text: 'what is in this picture?' },
  { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'iVBORw0KGgo=' } },
]);

/** Not a bound: a cold start takes about a quarter of a second, so a child still unstarted here is hung, and the spawn kills it so it cannot outlive the test. */
const CHILD_LEAK_CAP_MS = 60_000;

/** The test runner's own ceiling: two children at the leak cap and the turn between them; the assertions are what decide. */
const TEST_CEILING_MS = 2 * CHILD_LEAK_CAP_MS + 30_000;

/** Polls until the marker exists or the child has ended; whether the marker is there is the answer. */
async function startedBeforeEnding(child: ReturnType<typeof Bun.spawn>, marker: string): Promise<boolean> {
  while (!existsSync(marker) && child.exitCode === null && child.signalCode === null) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }

  return existsSync(marker);
}

/** A slot directory with one session, its handles closed so a child can open it; `before` is the cursor a consumer would hold before any turn. */
async function sessionOnDisk(): Promise<{ dir: string; sessionId: string; before: { after: number; lineage: number } }> {
  const dir = mkdtempSync(join(tmpdir(), 'roke-crash-'));
  const setup = new SessionLog(sqliteStore({ dir, slots: 2 }));
  const { session: { sessionId } } = await setup.create('agent', 'u1');
  const slot = setup.store.slotOf(sessionId);
  const before = { after: await currentHead(setup.store, slot), lineage: await currentLineage(setup.store, slot) };
  setup.store.closeHandles();
  setup.evictAll();

  return { dir, sessionId, before };
}

/** Runs the child in `mode` over the directory and kills it once its tool says it started. */
async function killOnMarker(dir: string, sessionId: string, mode: Mode): Promise<NodeJS.Signals | number | null> {
  const marker = join(dir, 'tool-started');
  rmSync(marker, { force: true });
  const child = Bun.spawn(['bun', 'run', CHILD, dir, sessionId, marker, mode], {
    stdout: 'inherit',
    stderr: 'inherit',
    timeout: CHILD_LEAK_CAP_MS,
    killSignal: 'SIGKILL',
  });

  if (!await startedBeforeEnding(child, marker)) {
    const result = join(dir, 'child-result');
    const how = existsSync(result) ? `; its turn ended ${readFileSync(result, 'utf8')}` : '';

    throw new Error(`the child ended (code ${child.exitCode}, signal ${child.signalCode}) before its tool started${how}`);
  }

  child.kill('SIGKILL');
  await child.exited;

  return child.signalCode;
}

/** Runs one turn in a child process, kills it on the marker, and reads what the slot file holds: its fold and its feed, whole and from the cursor taken before the turn. */
async function crashOnMarker(mode: 'idempotent' | 'default' | 'after-turn') {
  const { dir, sessionId, before } = await sessionOnDisk();

  try {
    const exitSignal = await killOnMarker(dir, sessionId, mode);
    const log = new SessionLog(sqliteStore({ dir, slots: 2 }));
    const fold = (await log.inspect(sessionId));
    const page = await log.store.changes(log.store.slotOf(sessionId), { after: 0 });
    const resumed = await log.store.changes(log.store.slotOf(sessionId), before);

    return { fold, page, resumed, sessionId, exitSignal };
  }
  finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

async function hostOver(dir: string, model: Model, maxAttempts?: number): Promise<{ host: Host; log: SessionLog<SqliteStore> }> {
  const config: Omit<HarnessConfig, 'store'> = { model };
  const harness = await openHarness({ store: sqliteStore({ dir, slots: 2 }), ...config });

  return { host: createHost({ harness, policy: maxAttempts === undefined ? undefined : { maxAttempts } }), log: harness.log };
}

/** The request records the feed carries for the session past `after`, as `op:requestId` (a halt as `halt:action`), and the position the page ends at. */
async function requestOps(log: SessionLog<SqliteStore>, sessionId: string, after = 0): Promise<{ ops: string[]; position: number }> {
  const slot = log.store.slotOf(sessionId);
  const page = await log.store.changes(slot, { lineage: await currentLineage(log.store, slot), after });
  const changes = page.kind === 'changes' ? page.changes : [];
  const records = changes.flatMap((change) => (change.kind === 'records' && change.sessionId === sessionId ? change.records : []));

  return { ops: records.flatMap((record) => (record.kind === 'request' ? [record.op === 'halt' ? `halt:${record.action}` : `${record.op}:${record.requestId}`] : [])), position: changes.at(-1)?.position ?? after };
}

function notice(host: Host, sessionId: string, message: string): Promise<HostEvent | undefined> {
  return (async function () {
    for await (const event of host.subscribe(sessionId)) {
      if (event.type === 'execution.progress' && event.producer.kind === 'host' && event.message === message) {
        return event;
      }
    }

    return undefined;
  })();
}

describe('crash recovery', () => {
  test('SIGKILL mid-tool: the user and assistant messages survive and the call is outcome-unknown', async () => {
    const { fold, exitSignal } = await crashOnMarker('default');

    expect(exitSignal).toBe('SIGKILL');
    expect(messagesIn(fold!.entries).map((m) => m.role)).toEqual(['user', 'assistant']);
    expect(messagesIn(fold!.entries)[1]!.content).toEqual([{ type: 'tool_use', name: 'hang', toolUseId: 'tu-hang', input: {} }]);
    expect(fold!.actionExecution).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-hang'] });
    expect(fold!.state).toBeUndefined();
  }, TEST_CEILING_MS);

  test('SIGKILL mid-tool, then a fresh harness: the call is answered as interrupted, the body does not run again, and the model is called once', async () => {
    const { dir, sessionId } = await sessionOnDisk();

    try {
      expect(await killOnMarker(dir, sessionId, 'default')).toBe('SIGKILL');

      const seen: Message[][] = [];
      const hang = createExecutable({
        name: 'hang',
        kind: 'action',
        description: 'Counts its runs and returns.',
        schema: z.object({}),
        idempotent: false,
        execute: async () => {
          appendFileSync(join(dir, 'hang-runs'), 'x');

          return 'returned';
        },
      });
      const harness = await openHarness({ store: sqliteStore({ dir, slots: 2 }), model: scriptedModel(['recovered'], seen), executables: [hang] });

      expect((await harness.log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-hang'] });

      await drain(harness.turn({ input: 'again', sessionId, ownerId: 'u1' }));

      const [answer] = seen[0]!.flatMap((message) => message.content).filter((block) => block.type === 'tool_result');
      const text = answer?.type === 'tool_result' ? answer.content.map((block) => (block.type === 'text' ? block.text : '')).join('') : '';

      expect(answer).toMatchObject({ type: 'tool_result', toolUseId: 'tu-hang', status: 'error' });
      expect(text).toBe('Action "hang" was interrupted: the process ended before this call returned a result. Its outcome is unknown, and it was not run again.');
      expect(readFileSync(join(dir, 'hang-runs'), 'utf8')).toBe('x');
      expect(seen).toHaveLength(1);
      expect((await harness.log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'idle' });
      await harness.close();
    }
    finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }, TEST_CEILING_MS);

  test('SIGKILL mid-tool on an idempotent tool: the call is never-started and safe to run once', async () => {
    const { fold } = await crashOnMarker('idempotent');

    expect(messagesIn(fold!.entries).map((m) => m.role)).toEqual(['user', 'assistant']);
    expect(fold!.actionExecution).toEqual({ kind: 'outstanding', neverStarted: ['tu-hang'], outcomeUnknown: [] });
  }, TEST_CEILING_MS);

  test('SIGKILL after the terminal and before afterTurn completes: the feed holds the whole turn, a cursor from before it reads exactly that turn, and the fold is idle', async () => {
    const { fold, page, resumed, sessionId, exitSignal } = await crashOnMarker('after-turn');
    const changes = page.kind === 'changes' ? page.changes : [];
    const resumedChanges = resumed.kind === 'changes' ? resumed.changes : [];
    const records = changes.flatMap((change) => (change.kind === 'records' ? change.records : []));

    expect(exitSignal).toBe('SIGKILL');
    expect(changes.every((change) => change.kind === 'records' && change.sessionId === sessionId)).toBe(true);
    expect(records.map((record) => record.seq)).toEqual(records.map((_, i) => i + 1));
    expect(records.map((record) => record.kind)).toEqual(['entry', 'entry', 'action-intent', 'entry', 'entry', 'state']);
    expect(resumedChanges).toEqual(changes);
    expect(resumed.kind === 'changes' ? resumed.cursor.after : undefined).toBe(changes.at(-1)!.position);
    expect(fold!.actionExecution).toEqual({ kind: 'idle' });
    expect(messagesIn(fold!.entries).map((m) => m.role)).toEqual(['user', 'assistant', 'user', 'assistant']);
  }, TEST_CEILING_MS);
});

/** The fixture's sub-agent tool, as a fresh process builds it, its own model and tool counting what recovery asks of them. */
async function researchOver(dir: string, childSeen: Message[][]): Promise<Executable> {
  const lookup = createExecutable({
    name: 'lookup',
    kind: 'action',
    description: 'Counts its run.',
    schema: z.object({}),
    execute: () => {
      appendFileSync(join(dir, 'lookup-runs'), 'x');

      return 'looked up';
    },
  });
  const child = await openHarness({ store: memoryStore(), model: scriptedModel(['child done'], childSeen), executables: [lookup] });

  return child.asExecutable({ name: 'research', description: 'Researches.', schema: z.object({ query: z.string() }) });
}

describe('crash recovery of a request of text and an image', () => {
  test('SIGKILL before its model call: a fresh host redelivers the request with the logged blocks, not a retry\'s, and the folded opening holds them', async () => {
    const { dir, sessionId } = await sessionOnDisk();

    try {
      expect(await killOnMarker(dir, sessionId, 'image')).toBe('SIGKILL');

      const seeds: TurnOpening[] = [];
      const scripted = scriptedModel(['seen']);
      const model: Model = {
        ...scripted,
        init(request) {
          seeds.push(request);

          return scripted.init(request);
        },
      };
      const { host, log } = await hostOver(dir, model);

      expect(await host.recover()).toEqual({ sessions: 1, pending: 1, failed: [] });
      expect((await host.send(sessionId, { input: 'ignored', requestId: 'req-pictured' }).result).text).toBe('seen');

      const openings = (await log.inspect(sessionId))!.entries.filter((entry) => entry.kind === 'opening');

      expect(seeds.map((seed) => (seed.kind === 'request' ? seed.input : undefined))).toEqual([PICTURED]);
      expect(openings.map((entry) => entry.input)).toEqual([PICTURED]);
      await host.close();
    }
    finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }, TEST_CEILING_MS);
});

describe('crash recovery of a sub-agent call', () => {
  test('SIGKILL while the sub-agent\'s tool hangs: a fresh harness answers the parent\'s call with the branch\'s summary, calls the model once, and runs nothing again', async () => {
    const { dir, sessionId } = await sessionOnDisk();

    try {
      expect(await killOnMarker(dir, sessionId, 'branch')).toBe('SIGKILL');

      const seen: Message[][] = [];
      const childSeen: Message[][] = [];
      const harness = await openHarness({
        store: sqliteStore({ dir, slots: 2 }),
        model: scriptedModel(['recovered'], seen),
        executables: [await researchOver(dir, childSeen)],
      });
      const { log } = harness;
      const [branch] = await log.branches(sessionId);

      expect((await log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-research'] });
      expect((await log.inspect(branch!.sessionId))!.actionExecution).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-lookup'] });

      await drain(harness.turn({ input: 'again', sessionId, ownerId: 'u1' }));

      const [answer] = seen[0]!.flatMap((message) => message.content).filter((block) => block.type === 'tool_result');
      const text = answer?.type === 'tool_result' ? answer.content.map((block) => (block.type === 'text' ? block.text : '')).join('') : '';

      expect(seen[0]!.map((message) => message.role)).toEqual(['user', 'assistant', 'user']);
      expect(seen[0]!.at(-1)!.content.map((block) => block.type)).toEqual(['tool_result', 'text']);
      expect(answer).toMatchObject({ type: 'tool_result', toolUseId: 'tu-research', status: 'error' });
      expect(text).toContain(`(branch \`${branch!.sessionId}\`)`);
      expect(text).toContain('started lookup, outcome unknown');
      expect(seen).toHaveLength(1);
      expect(childSeen).toEqual([]);
      expect(readFileSync(join(dir, 'lookup-runs'), 'utf8')).toBe('x');
      expect((await log.branches(sessionId)).map((entry) => entry.sessionId)).toEqual([branch!.sessionId]);
      expect((await log.inspect(branch!.sessionId))!.actionExecution).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['tu-lookup'] });
      await harness.close();
    }
    finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }, TEST_CEILING_MS);
});

describe('crash recovery of the turn inbox', () => {
  test('SIGKILL with one request mid-tool and one queued: a fresh host recovers both and runs each exactly once, one opening message per request', async () => {
    const { dir, sessionId } = await sessionOnDisk();

    try {
      expect(await killOnMarker(dir, sessionId, 'inbox')).toBe('SIGKILL');

      const seen: Message[][] = [];
      const { host, log } = await hostOver(dir, scriptedModel(['a answered', 'b answered'], seen));
      const left = await requestOps(log, sessionId);

      expect(left.ops).toEqual(['admitted:req-a', 'admitted:req-b']);
      expect(await host.recover()).toEqual({ sessions: 1, pending: 2, failed: [] });

      const retries = [host.send(sessionId, { input: 'a', requestId: 'req-a' }), host.send(sessionId, { input: 'b', requestId: 'req-b' })];
      const admissions = await Promise.all(retries.map((retry) => retry.admitted));
      const results = await Promise.all(retries.map((retry) => retry.result));
      const inbox = (await log.requests(sessionId));

      expect(admissions.map((admission) => admission.kind)).toEqual(['repeated', 'repeated']);
      expect(results.map((result) => result.text)).toEqual(['a answered', 'b answered']);
      expect(seen).toHaveLength(2);
      expect(seen[0]!.at(-1)!.content).toMatchObject([{ type: 'tool_result', toolUseId: 'tu-hang' }]);
      expect(userTexts(seen[0]!)).toEqual(['a']);
      expect([inbox.settled.get('req-a')?.attempt, inbox.settled.get('req-b')?.attempt]).toEqual([2, 2]);
      expect(inbox.pending).toEqual([]);
      expect(userTexts(messagesIn((await log.inspect(sessionId))!.entries))).toEqual(['a', 'b']);
      expect((await requestOps(log, sessionId, left.position)).ops).toEqual(['attempt:req-a', 'settled:req-a', 'attempt:req-b', 'settled:req-b']);
      expect(await log.store.pendingSessions(log.store.slotOf(sessionId))).toEqual([]);
      await host.close();
    }
    finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }, TEST_CEILING_MS);

  test('SIGKILL with a steer admitted behind a running request: a fresh host replays the request, which takes the steer at its first boundary, and the steer\'s text is in the transcript once', async () => {
    const { dir, sessionId } = await sessionOnDisk();

    try {
      expect(await killOnMarker(dir, sessionId, 'steer')).toBe('SIGKILL');

      const seen: Message[][] = [];
      const { host, log } = await hostOver(dir, scriptedModel(['carried'], seen));
      const left = await requestOps(log, sessionId);

      expect(left.ops).toEqual(['admitted:req-a', 'admitted:req-b']);
      expect(await host.recover()).toEqual({ sessions: 1, pending: 2, failed: [] });

      const retries = [host.send(sessionId, { input: 'a', requestId: 'req-a' }), host.send(sessionId, { input: 'b', requestId: 'req-b', deliver: 'steer' })];
      const results = await Promise.all(retries.map((retry) => retry.result));
      const inbox = await log.requests(sessionId);

      expect(results.map((result) => result.text)).toEqual(['carried', 'carried']);
      expect(seen).toHaveLength(1);
      expect(userTexts(seen[0]!)).toEqual(['a', 'b']);
      expect(userTexts(messagesIn((await log.inspect(sessionId))!.entries))).toEqual(['a', 'b']);
      expect(inbox.pending).toEqual([]);
      expect([inbox.settled.get('req-a')?.attempt, inbox.settled.get('req-b')?.attempt]).toEqual([2, 1]);
      await host.close();
    }
    finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }, TEST_CEILING_MS);

  test('a tool that kills the process every time: after maxAttempts deaths the request settles REQUEST_ABANDONED and the tool never runs again', async () => {
    const { dir, sessionId } = await sessionOnDisk();
    const runs = join(dir, 'poison-runs');

    try {
      for (let death = 0; death < POISON_MAX_ATTEMPTS; ++death) {
        expect(await killOnMarker(dir, sessionId, 'poison')).toBe('SIGKILL');
      }

      const seen: Message[][] = [];
      const { host, log } = await hostOver(dir, scriptedModel(['never asked'], seen), POISON_MAX_ATTEMPTS);
      const abandoned = notice(host, sessionId, 'request abandoned');
      const left = await requestOps(log, sessionId);

      expect(left.ops).toEqual(['admitted:req-poison', 'attempt:req-poison']);
      expect(await host.recover()).toEqual({ sessions: 1, pending: 1, failed: [] });

      const retry = host.send(sessionId, { input: 'go', requestId: 'req-poison' });
      const result = await retry.result;

      expect(await retry.admitted).toEqual({ kind: 'repeated', requestId: 'req-poison' });
      expect(await abandoned).toMatchObject({ details: { requestId: 'req-poison', attempts: POISON_MAX_ATTEMPTS } });
      expect(result.outcome).toBe('failure');
      expect(seen).toHaveLength(0);
      expect(readFileSync(runs, 'utf8')).toHaveLength(POISON_MAX_ATTEMPTS);
      expect((await log.requests(sessionId)).settled.get('req-poison')?.attempt).toBe(POISON_MAX_ATTEMPTS);
      expect((await log.requests(sessionId)).settled.get('req-poison')?.result).toEqual(result);
      expect((await requestOps(log, sessionId, left.position)).ops).toEqual(['settled:req-poison']);

      const again = host.send(sessionId, { input: 'go', requestId: 'req-poison' });

      expect(await again.admitted).toEqual({ kind: 'repeated', requestId: 'req-poison' });
      expect(await again.result).toEqual(result);
      expect(readFileSync(runs, 'utf8')).toHaveLength(POISON_MAX_ATTEMPTS);
      await host.close();
    }
    finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }, TEST_CEILING_MS);
});
