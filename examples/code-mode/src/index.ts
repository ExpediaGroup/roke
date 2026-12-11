import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import { chatModel, createExecutable, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import type { ChatProvider, StreamResult } from '@expediagroup/roke';
import { createHost } from '@expediagroup/roke/host';
import { chatProcess } from 'shared/process';
import { drain } from 'shared/turn';
import { codeModeModel, createCodeModeExecutable } from './model.js';

export { codeModeInputSchema, codeModeModel, createCodeModeExecutable, formatToolsForPrompt } from './model.js';
export type { CodeModeDetail, CodeModeExecutableOptions, CodeModeInput, CodeModeOptions, ScriptState } from './model.js';

const CRASH_CHILD = join(import.meta.dir, 'crash-child.ts');
const START_TIMEOUT_MS = 20_000;
const POLL_MS = 10;

const PRICES: Readonly<Record<string, number>> = {
  widget: 12,
  gadget: 25,
  sprocket: 8,
};

function makeParentProvider(script: string): ChatProvider {
  let calls = 0;

  return chatProcess(async function* ({ messages }): AsyncGenerator<never, StreamResult> {
    calls += 1;
    yield* [];

    if (calls === 1) {
      return {
        message: {
          role: 'assistant',
          content: [{ type: 'tool_use', toolUseId: 'tc-code-1', name: 'run_code', input: { code: script } }],
        },
        stopReason: 'tool_use',
      };
    }

    const last = messages.at(-1);
    const summary = last?.role === 'user'
      ? last.content
        .filter((block) => block.type === 'tool_result')
        .map((block) => (typeof block.content === 'string'
          ? block.content
          : block.content.map((part) => (part.type === 'text' ? part.text : '')).join('')))
        .join('\n')
      : '';

    return {
      message: {
        role: 'assistant',
        content: [{ type: 'text', text: `Parent received one summary from run_code:\n${summary}` }],
      },
      stopReason: 'end_turn',
    };
  }, 'scripted-parent');
}

async function runParentDelegationDemo(dir: string): Promise<void> {
  const counts = { getPrice: 0, recordOrder: 0 };

  const getPrice = createExecutable({
    name: 'get_price',
    kind: 'action',
    description: 'Look up unit price for an item ({ item: string }).',
    schema: z.object({ item: z.string() }),
    idempotent: true,
    execute: ({ item }) => {
      counts.getPrice += 1;
      const price = PRICES[item];

      if (price === undefined) {
        throw new Error(`Unknown item: ${item}`);
      }

      return { item, price };
    },
  });

  const recordOrder = createExecutable({
    name: 'record_order',
    kind: 'action',
    description: 'Record an order total ({ items: string[], total: number }).',
    schema: z.object({ items: z.array(z.string()), total: z.number() }),
    execute: ({ items, total }) => {
      counts.recordOrder += 1;
      return { orderId: `ord-${counts.recordOrder}`, count: items.length, total };
    },
  });

  const script = [
    'const items = ["widget", "gadget", "sprocket"];',
    'const quotes = await Promise.all(items.map((item) => tools.get_price({ item })));',
    'const expensive = quotes.filter((q) => q.price >= 10);',
    'const total = expensive.reduce((sum, q) => sum + q.price, 0);',
    'console.log("selected", expensive.map((q) => q.item));',
    'const order = await tools.record_order({ items: expensive.map((q) => q.item), total });',
    'return { orderId: order.orderId, total };',
  ].join('\n');

  const runCode = await createCodeModeExecutable({ executables: [getPrice, recordOrder] });
  const parent = await openHarness({
    store: sqliteStore({ dir }),
    model: chatModel({
      provider: makeParentProvider(script),
      system: systemPrompt('Use run_code to batch lookups and record the order.'),
    }),
    executables: [runCode],
  });

  const { session } = await parent.log.create('parent', 'demo-user');
  const result = await drain(parent.turn({
    sessionId: session.sessionId,
    input: 'Price widget, gadget, sprocket and order those >= $10.',
  }));
  const branches = await parent.log.branches(session.sessionId);

  console.log('=== 1. Parent chat agent delegating to run_code (asExecutable) ===');
  console.log(result.text);
  console.log(`Inner tool executions: get_price=${counts.getPrice}, record_order=${counts.recordOrder}, branches=${branches.length}`);
  await parent.close();
}

export async function killChildMidScript(dir: string, mode: 'non-idempotent' | 'idempotent'): Promise<{ readonly sessionId: string; readonly signal: NodeJS.Signals | number | null }> {
  const marker = join(dir, 'step2-started');
  const child = Bun.spawn(['bun', '--conditions=localdev', 'run', CRASH_CHILD, dir, marker, mode], {
    stdout: 'inherit',
    stderr: 'inherit',
  });
  const deadline = Date.now() + START_TIMEOUT_MS;

  try {
    while (!existsSync(marker) || readFileSync(marker, 'utf8').trim() === '') {
      if (child.exitCode !== null) {
        throw new Error(`crash child exited with ${child.exitCode} before step 2 started`);
      }

      if (Date.now() > deadline) {
        throw new Error('crash child never reached step 2');
      }

      await Bun.sleep(POLL_MS);
    }
  }
  finally {
    child.kill('SIGKILL');
    await child.exited;
  }

  return { sessionId: readFileSync(marker, 'utf8').trim(), signal: child.signalCode };
}

async function runCrashRecoveryDemo(dir: string): Promise<void> {
  const { sessionId, signal } = await killChildMidScript(dir, 'non-idempotent');
  const recoveredCounts = { fetchRate: 0, charge: 0 };

  const fetchRate = createExecutable({
    name: 'fetch_rate',
    kind: 'action',
    description: 'Fetch an exchange rate.',
    schema: z.object({ pair: z.string() }),
    idempotent: true,
    execute: ({ pair }) => {
      recoveredCounts.fetchRate += 1;
      return { pair, rate: 0.92 };
    },
  });

  const charge = createExecutable({
    name: 'charge',
    kind: 'action',
    description: 'Charge an amount (not idempotent).',
    schema: z.object({ amount: z.number() }),
    execute: ({ amount }) => {
      recoveredCounts.charge += 1;
      return { charged: amount };
    },
  });

  const harness = await openHarness({
    store: sqliteStore({ dir }),
    model: codeModeModel(),
    executables: [fetchRate, charge],
  });
  const host = createHost({ harness });
  await host.recover();

  // Retry with the same requestId: joins the recovered turn and gets its settled result.
  const recovered = await host.send(sessionId, { input: { code: 'ignored-on-retry' }, requestId: 'code-req-1' }).result;

  console.log('\n=== 2. Real SIGKILL crash recovery via the fold (no bespoke journal) ===');
  console.log(`Child killed mid-charge with ${signal}.`);
  console.log(`Recovered script output: ${recovered.text}`);
  console.log(`Recovering worker executions: fetch_rate=${recoveredCounts.fetchRate} (replayed from spine), charge=${recoveredCounts.charge} (not re-run!)`);
  await host.close();
}

async function main(): Promise<void> {
  const dir = mkdtempSync(join(tmpdir(), 'roke-code-mode-'));

  try {
    await runParentDelegationDemo(join(dir, 'delegation'));
    await runCrashRecoveryDemo(join(dir, 'recovery'));
  }
  finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  await main();
}
