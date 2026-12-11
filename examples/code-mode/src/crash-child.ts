// Child process for the real SIGKILL crash-recovery demo and test.
// Runs a two-step script over sqliteStore; writes a marker once step 2 starts, then hangs
// so the parent can SIGKILL it mid-flight.
import { writeFileSync } from 'node:fs';
import { z } from 'zod';
import { createExecutable, openHarness, sqliteStore } from '@expediagroup/roke';
import { createHost } from '@expediagroup/roke/host';
import { codeModeModel } from './model.js';

const [dir, marker, mode] = process.argv.slice(2);

if (!dir || !marker) {
  process.exit(2);
}

const idempotentSecond = mode === 'idempotent';

const script = idempotentSecond
  ? [
    'const a = await tools.step_one({ x: 10 });',
    'const b = await tools.step_two({ y: a.value + 5 });',
    'return { a: a.value, b: b.value };',
  ].join('\n')
  : [
    'const quote = await tools.fetch_rate({ pair: "USD/EUR" });',
    'try {',
    '  const receipt = await tools.charge({ amount: quote.rate * 100 });',
    '  return { status: "charged", receipt };',
    '} catch (err) {',
    '  return { status: "needs_reconciliation", rate: quote.rate, reason: err.message };',
    '}',
  ].join('\n');

const executables = idempotentSecond
  ? [
    createExecutable({
      name: 'step_one',
      kind: 'action',
      description: 'First step.',
      schema: z.object({ x: z.number() }),
      idempotent: true,
      execute: ({ x }) => ({ value: x * 2 }),
    }),
    createExecutable({
      name: 'step_two',
      kind: 'action',
      description: 'Second step that hangs so the parent can SIGKILL.',
      schema: z.object({ y: z.number() }),
      idempotent: true,
      execute: async () => {
        writeFileSync(marker, sessionId);
        await new Promise(() => { });
      },
    }),
  ]
  : [
    createExecutable({
      name: 'fetch_rate',
      kind: 'action',
      description: 'Fetch an exchange rate.',
      schema: z.object({ pair: z.string() }),
      idempotent: true,
      execute: ({ pair }) => ({ pair, rate: 0.92 }),
    }),
    createExecutable({
      name: 'charge',
      kind: 'action',
      description: 'Charge an amount (not idempotent) and hang so the parent can SIGKILL.',
      schema: z.object({ amount: z.number() }),
      idempotent: false,
      execute: async () => {
        writeFileSync(marker, sessionId);
        await new Promise(() => { });
      },
    }),
  ];

const harness = await openHarness({
  store: sqliteStore({ dir }),
  model: codeModeModel(),
  executables,
});
const host = createHost({ harness });
const sessionId = await host.create({ ownerId: 'demo-user' });
const turn = host.send(sessionId, { input: { code: script }, requestId: 'code-req-1' });
await turn.result;
