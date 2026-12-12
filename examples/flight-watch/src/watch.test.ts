import { afterAll, expect, test } from 'bun:test';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { drain } from 'shared/turn';
import { createDemo, rehearse } from './demo.js';
import { api, exampleCode, prompt } from './scenario.js';
import { openHarness, memoryStore, createExecutable } from '@expediagroup/roke';
import { z } from 'zod';
import { psychoscriptModel } from './psychoscript.js';
import { offline, REQUEST, responses } from './reason.js';
import { demoHandler } from './server.js';
import { writeProgram } from './writer.js';
import { openWatch } from './watch.js';

const root = mkdtempSync(join(tmpdir(), 'watch-test-'));
const fare = { id: 'Tokyo', price: 761, stops: 1, bag: null, terms: '1PC checked at no charge' };

afterAll(() => {
  rmSync(root, { recursive: true, force: true });
});

function response(text: string) {
  const events = [
    { type: 'response.created', response: {} },
    { type: 'response.output_item.added', output_index: 0, item: { id: 'msg', type: 'message', role: 'assistant', content: [] } },
    { type: 'response.output_text.delta', item_id: 'msg', output_index: 0, content_index: 0, delta: text },
    { type: 'response.output_item.done', output_index: 0, item: { id: 'msg', type: 'message', status: 'completed', content: [{ type: 'output_text', text }] } },
    { type: 'response.completed', response: { status: 'completed', output: [{ type: 'message' }], usage: { input_tokens: 20, output_tokens: 10 } } },
  ];

  return new Response(events.map((event) => `event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`).join(''), { headers: { 'content-type': 'text/event-stream' } });
}

test('Responses writes the loop once, reviews only ambiguous baggage and leaves booking to a fresh worker', async () => {
  const dir = mkdtempSync(join(root, 'live-'));
  const booking = join(dir, 'booking.json');
  const calls: string[] = [];
  const script = `let seen = 0;
    while (true) {
      const fare = await nextFare();
      if (++seen < 3) continue;
      if (await reviewBag()) return fare.id;
    }`;
  const reasoner = responses({ OPENAI_APIKEY: 'mock' }, async (_, init) => {
    expect(new Headers(init?.headers).get('authorization')).toBe('Bearer mock');
    calls.push(String(init?.body));

    return response(calls.length === 1 ? script : 'YES');
  });
  const code = await reasoner.author();
  expect(calls[0]).toContain(REQUEST);
  let sessionId: string | undefined;

  for (const price of [1000, 900, fare.price]) {
    const agent = await openWatch(dir, code, reasoner.review);
    const result = await drain(agent.turn({ sessionId, input: { ...fare, price } }));
    await agent.close();
    sessionId = result.sessionId;
    expect(result.outcome).toBe(price === fare.price ? 'suspended' : 'success');
    expect(calls).toHaveLength(price === fare.price ? 2 : 1);
  }

  expect(calls[1]).toContain(fare.terms);
  expect(existsSync(booking)).toBe(false);
  const agent = await openWatch(dir, code, reasoner.review);
  const approved = await drain(agent.resume(sessionId!, true));
  expect(approved.text).toContain('Booked Tokyo');
  expect(JSON.parse(readFileSync(booking, 'utf8'))).toEqual(fare);
  expect((await drain(agent.resume(sessionId!, true))).outcome).toBe('failure');
  await agent.close();
  expect(calls).toHaveLength(2);
});

test('a negative review resumes the loop and denying the next qualifying fare leaves no booking', async () => {
  const dir = mkdtempSync(join(root, 'deny-'));
  const agent = await openWatch(dir, await offline.author(), offline.review);
  const first = await drain(agent.turn({ input: { ...fare, terms: 'carry-on only' } }));
  expect(first.text).toContain('Waiting');
  const next = await drain(agent.turn({ sessionId: first.sessionId, input: { ...fare, bag: true } }));
  expect(next.outcome).toBe('suspended');
  const denied = await drain(agent.resume(first.sessionId, false));
  await agent.close();
  expect(denied.text).toContain('denied');
  expect(existsSync(join(dir, 'booking.json'))).toBe(false);
});

test('generated code cannot nominate a fare above the limit or bypass baggage review', async () => {
  for (const input of [fare, { ...fare, price: 800, bag: true }]) {
    const dir = mkdtempSync(join(root, 'policy-'));
    const agent = await openWatch(dir, 'return (await nextFare()).id;', offline.review);
    const result = await drain(agent.turn({ input }));
    await agent.close();
    expect(result.outcome).toBe('failure');
    expect(existsSync(join(dir, 'booking.json'))).toBe(false);
  }
});

test('the CLI restores a waiting program and an approval in separate processes', () => {
  function run(...args: string[]) {
    const result = Bun.spawnSync([process.execPath, '--conditions=localdev', join(import.meta.dir, 'index.ts'), ...args], {
      env: { ...process.env, TMPDIR: root },
    });

    expect(result.exitCode, result.stderr.toString()).toBe(0);

    return result.stdout.toString();
  }

  const first = run('--offline', '--pause');
  expect(first).toContain('48 checks · 1 author · 0 review');
  const dir = first.match(/--resume "([^"]+)"/)![1]!;
  const resumed = run('--resume', dir);
  expect(resumed).toContain('51 checks · 1 author · 1 review');
  expect(resumed).not.toContain('Writing the watcher');
  expect(existsSync(join(dir, 'booking.json'))).toBe(false);
  expect(run('--approve', dir)).toContain('Booked AUS-89');
  expect(JSON.parse(readFileSync(join(dir, 'booking.json'), 'utf8')).price).toBe(761);
});

test('a single session can decline a fare and approve the next hold without a fork', async () => {
  const demo = await createDemo(prompt, false, root, async () => {});

  try {
    await demo.advance('run');
    const first = demo.view().branches[0]!;
    await demo.advance('deny', first.checkpoint);
    const next = demo.view().branches[0]!;
    expect(next.holds).toMatchObject([{ price: 620, status: 'released' }, { price: 580, status: 'held' }]);
    await expect(demo.advance('approve', first.checkpoint)).rejects.toThrow();
    await demo.advance('approve', next.checkpoint);
    expect(demo.view().stage).toBe('finished');
    expect(demo.view().branches).toHaveLength(1);
    expect(demo.view().branches[0]?.holds.at(-1)?.status).toBe('charged');
  }
  finally {
    await demo.stop();
  }
});

test('a recovered hold can be approved directly', async () => {
  const demo = await createDemo(prompt, false, root, async () => {});

  try {
    await demo.advance('run');
    const checkpoint = demo.view().branches[0]!.checkpoint;
    await demo.advance('kill');
    await expect(demo.advance('approve', checkpoint)).rejects.toThrow();
    await demo.advance('restore');
    await demo.advance('approve', checkpoint);
    expect(demo.view().stage).toBe('finished');
  }
  finally {
    await demo.stop();
  }
});

test('a killed worker leaves a forkable approval and the two ledgers diverge without a second advisor call', async () => {
  const ticks: number[] = [];
  const demo = await createDemo(prompt, false, root, async (ms) => {
    expect(demo.view().branches.some((branch) => branch.waiting)).toBe(true);
    expect(demo.view().nextAt).toBeDefined();
    ticks.push(ms);
  });

  try {
    await demo.advance('run');
    expect(ticks).toEqual([3000, 3000]);
    expect(demo.view().nextAt).toBeUndefined();
    const first = demo.view();
    expect(first.calls).toEqual(['script', 'script', 'script', 'mock', 'script', 'script', 'script']);
    expect(first.branches[0]?.advisors).toBe(0);
    expect(first.branches[0]?.holds).toMatchObject([{ price: 620, status: 'held' }]);
    await demo.advance('kill');
    expect(demo.view().pid).toBeUndefined();
    await demo.advance('restore');
    expect(demo.view().pid).not.toBe(first.pid);
    expect(demo.view().branches).toEqual(first.branches);
    await demo.advance('fork');
    expect(demo.view().calls).toEqual(first.calls);
    expect(ticks).toHaveLength(2);
    const [origin, fork] = demo.view().branches;
    expect(fork?.origin).toBe(origin?.id);
    expect(fork?.steps).toEqual(origin?.steps);
    await demo.advance('approve', origin!.checkpoint);
    await expect(demo.advance('approve', origin!.checkpoint)).rejects.toThrow();
    await demo.advance('deny', fork!.checkpoint);
    expect(demo.view().branches[1]?.holds).toMatchObject([{ status: 'released' }, { status: 'held', price: 580 }]);
    await expect(demo.advance('approve', fork!.checkpoint)).rejects.toThrow();
    await demo.advance('approve', demo.view().branches[1]!.checkpoint);
    const [a, b] = demo.view().branches;
    expect(a?.holds).toMatchObject([{ price: 620, status: 'charged' }]);
    expect(b?.holds).toMatchObject([{ price: 620, status: 'released' }, { price: 580, status: 'charged' }]);
    expect(JSON.parse(a!.result!).lowestSeen).toBe(595);
    expect(JSON.parse(b!.result!).lowestSeen).toBe(580);
    expect(b?.advisors).toBe(0);
    expect(demo.view().stage).toBe('finished');
    expect(ticks).toEqual(Array(5).fill(3000));
    expect(demo.view().calls).toEqual([...first.calls, ...Array(8).fill('script')]);
  }
  finally {
    await demo.stop();
  }
}, 15_000);

test('parallel host calls share a decision and resume with their own results', async () => {
  const calls: number[] = [];
  const agent = await openHarness({
    model: psychoscriptModel(),
    store: memoryStore(),
    executables: [createExecutable({
      name: 'double', kind: 'action', description: 'Double a value.',
      schema: z.object({ value: z.number() }),
      execute({ value }) {
        calls.push(value);

        return value * 2;
      },
    })],
  });
  const result = await drain(agent.turn({ input: { code: 'return await Promise.all([tools.double({value:2}),tools.double({value:3})]);' } }));
  const log = await agent.log.inspect(result.sessionId);
  await agent.close();
  expect(result.text).toBe('[4,6]');
  expect(log?.entries.find((entry) => entry.op === 'act')?.actions).toHaveLength(2);
  expect(calls.sort()).toEqual([2, 3]);
});

function submission(code: string, attempt: number) {
  const item = { id: 'fc_' + attempt, call_id: 'call_' + attempt, name: 'write_psychoscript', type: 'function_call' };
  const args = JSON.stringify({ code });
  const events = [
    { type: 'response.output_item.added', item: { ...item, arguments: '' } },
    { type: 'response.function_call_arguments.delta', item_id: item.id, delta: args },
    { type: 'response.output_item.done', item: { ...item, arguments: args } },
    { type: 'response.completed', response: { status: 'completed', output: [item] } },
  ];

  return new Response(events.map((event) => `event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`).join(''), { headers: { 'content-type': 'text/event-stream' } });
}

test('the writer repairs syntax and behavior, then hands off the submitted source without a follow-up call', async () => {
  const source = exampleCode.replaceAll('lowestSeen', 'bestPrice');
  const drafts = ['let = ;', 'return "No match";', source];
  const calls: string[] = [];
  let attempts = 0;
  const result = await writeProgram(prompt, (code) => rehearse(code, root), () => attempts++, { OPENAI_API_KEY: 'mock' }, async (_, init) => {
    calls.push(String(init?.body));

    return submission(drafts[calls.length - 1]!, calls.length);
  });
  expect(result).toBe(source);
  expect(attempts).toBe(3);
  expect(calls).toHaveLength(3);
  expect(JSON.parse(calls[0]!)).toMatchObject({
    model: 'gpt-6.3-astra',
    tool_choice: { type: 'function', name: 'write_psychoscript' },
    tools: [{ type: 'function', name: 'write_psychoscript', strict: true }],
    parallel_tool_calls: false,
  });
  for (const { name, description } of Object.values(api)) {
    expect(calls[0]).toContain(JSON.stringify('tools.' + name + description).slice(1, -1));
  }
  for (const call of calls) {
    expect(call).not.toMatch(/lowestSeen|target = price|\$595|\$635|\$580|\$900|JL-067/);
  }
  expect(calls[1]).toContain('Syntax error');
  expect(calls[2]).toContain('Rehearsal failed');
});

test('the writer never substitutes the example when all drafts fail', async () => {
  let attempts = 0;
  const result = writeProgram(prompt, (code) => rehearse(code, root), () => attempts++, { OPENAI_API_KEY: 'mock' }, async () => submission('let = ;', attempts));
  await expect(result).rejects.toThrow();
  expect(attempts).toBe(3);
});

test('a custom budget can rule out every offer without being replaced by the default workflow', async () => {
  const request = 'Only hold a nonstop under $500. Skip connections.';
  const source = exampleCode.replace('650', '500').replace('620', '0');
  const written = await writeProgram(request, (code) => rehearse(code, root), () => {}, { OPENAI_API_KEY: 'mock' }, async (_, init) => {
    expect(String(init?.body)).toContain(request);

    return submission(source, 1);
  });
  expect(written).toBe(source);
});

test('the browser only receives watch.js after loading the example and clears it on reset', async () => {
  const handle = demoHandler(true);
  const url = new URL('http://127.0.0.1/watch');

  async function view(action?: string) {
    const request = action
      ? new Request(url.href + '?action=' + action, { method: 'POST', headers: { origin: url.origin } })
      : new Request(url);

    return (await handle(request, { url })).json();
  }

  const initial = await view();
  expect(initial).not.toHaveProperty('exampleCode');
  expect(initial).not.toHaveProperty('code');
  expect(await view('offline')).toMatchObject({ stage: 'ready', prompt, code: exampleCode });
  const reset = await view('reset');
  expect(reset).not.toHaveProperty('code');
  expect(reset).not.toHaveProperty('prompt');
});

test('the browser can load the mode controls and their imported callouts', async () => {
  const handle = demoHandler(true);
  const url = new URL('http://127.0.0.1/');
  const page = await handle(new Request(url), { url });
  const html = await page.text();
  expect(html).toContain('Load example');
  expect(html).toContain('Online');
  for (const path of ['/app.js', '/callouts.js']) {
    const module = await handle(new Request(new URL(path, url)), { url });
    expect(module.status).toBe(200);
    expect(module.headers.get('content-type')).toContain('javascript');
    expect(module.headers.get('cache-control')).toBe('no-store');
  }
});
