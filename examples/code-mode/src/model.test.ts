import { describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import { chatModel, createExecutable, memoryStore, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import type { StreamResult } from '@expediagroup/roke';
import { createHost } from '@expediagroup/roke/host';
import { chatProcess } from 'shared/process';
import { drain } from 'shared/turn';
import { killChildMidScript } from './index.js';
import { codeModeModel, createCodeModeExecutable } from './model.js';

describe('code-mode', () => {
  test('batches Promise.all calls in one Roke decision and captures logs and return value', async () => {
    let doubleCalls = 0;
    const double = createExecutable({
      name: 'double',
      kind: 'action',
      description: 'Double a number.',
      schema: z.object({ n: z.number() }),
      idempotent: true,
      execute: ({ n }) => {
        doubleCalls += 1;
        return n * 2;
      },
    });

    const harness = await openHarness({
      store: memoryStore(),
      model: codeModeModel(),
      executables: [double],
    });
    const { session } = await harness.log.create('code-mode', 'u1');

    const script = [
      'const results = await Promise.all([tools.double({ n: 3 }), tools.double({ n: 5 })]);',
      'const sum = results[0] + results[1];',
      'console.log("sum", sum);',
      'return { results, sum };',
    ].join('\n');

    const result = await drain(harness.turn({ sessionId: session.sessionId, input: { code: script } }));

    expect(result.outcome).toBe('success');
    expect(doubleCalls).toBe(2);
    // 1 decision to act (both calls batched) + 1 decision to finish = 2 iterations.
    expect(result.metadata.iterations).toBe(2);
    expect(result.text).toContain('Logs:\nsum 16');
    expect(result.text).toContain('{"results":[6,10],"sum":16}');
    await harness.close();
  });

  test('try/catch does not catch a yield, but does catch a recorded tool failure', async () => {
    let attempts = 0;
    const flaky = createExecutable({
      name: 'flaky',
      kind: 'action',
      description: 'Always fails.',
      schema: z.object({}),
      execute: () => {
        attempts += 1;
        throw new Error('upstream down');
      },
    });

    const harness = await openHarness({
      store: memoryStore(),
      model: codeModeModel(),
      executables: [flaky],
    });
    const { session } = await harness.log.create('code-mode', 'u1');

    const script = [
      'try {',
      '  await tools.flaky({});',
      '  return "unexpected";',
      '} catch (err) {',
      '  return "caught:" + err.message;',
      '}',
    ].join('\n');

    const result = await drain(harness.turn({ sessionId: session.sessionId, input: { code: script } }));

    expect(result.outcome).toBe('success');
    expect(attempts).toBe(1);
    expect(result.text).toContain('caught:');
    expect(result.text).toContain('upstream down');
    await harness.close();
  });

  test('SIGKILL mid-script: replays completed step from sqliteStore and finishes idempotent step without re-running step 1', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'roke-code-mode-test-'));

    try {
      const { sessionId, signal } = await killChildMidScript(dir, 'idempotent');
      expect(signal).toBe('SIGKILL');

      const recoveredCounts = { step1: 0, step2: 0 };
      const harness = await openHarness({
        store: sqliteStore({ dir }),
        model: codeModeModel(),
        executables: [
          createExecutable({
            name: 'step_one',
            kind: 'action',
            description: 'First step.',
            schema: z.object({ x: z.number() }),
            idempotent: true,
            execute: ({ x }) => {
              recoveredCounts.step1 += 1;
              return { value: x * 2 };
            },
          }),
          createExecutable({
            name: 'step_two',
            kind: 'action',
            description: 'Second step.',
            schema: z.object({ y: z.number() }),
            idempotent: true,
            execute: ({ y }) => {
              recoveredCounts.step2 += 1;
              return { value: y + 1 };
            },
          }),
        ],
      });

      const host = createHost({ harness });
      await host.recover();
      const recovered = await host.send(sessionId, { input: { code: 'retry' }, requestId: 'code-req-1' }).result;

      expect(recovered.outcome).toBe('success');
      expect(recoveredCounts.step1).toBe(0);
      expect(recoveredCounts.step2).toBe(1);
      expect(recovered.text).toBe('{"a":20,"b":26}');
      await host.close();
    }
    finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('parent chat agent delegates to run_code via asExecutable', async () => {
    let calls = 0;
    const lookup = createExecutable({
      name: 'lookup',
      kind: 'action',
      description: 'Look up a key.',
      schema: z.object({ key: z.string() }),
      idempotent: true,
      execute: ({ key }) => ({ key, value: key.toUpperCase() }),
    });

    const runCode = await createCodeModeExecutable({ executables: [lookup] });
    const provider = chatProcess(async function* ({ messages }): AsyncGenerator<never, StreamResult> {
      calls += 1;
      yield* [];

      if (calls === 1) {
        return {
          message: {
            role: 'assistant',
            content: [{
              type: 'tool_use',
              toolUseId: 'tc-1',
              name: 'run_code',
              input: { code: 'const r = await tools.lookup({ key: "roke" }); return r.value;' },
            }],
          },
          stopReason: 'tool_use',
        };
      }

      const last = messages.at(-1);
      const output = last?.role === 'user'
        ? last.content
          .filter((b) => b.type === 'tool_result')
          .map((b) => (typeof b.content === 'string'
            ? b.content
            : b.content.map((part) => (part.type === 'text' ? part.text : '')).join('')))
          .join('')
        : '';

      return {
        message: { role: 'assistant', content: [{ type: 'text', text: `answer=${output}` }] },
        stopReason: 'end_turn',
      };
    }, 'parent');

    const parent = await openHarness({
      store: memoryStore(),
      model: chatModel({ provider, system: systemPrompt('Delegate to run_code.') }),
      executables: [runCode],
    });
    const { session } = await parent.log.create('parent', 'u1');
    const result = await drain(parent.turn({ sessionId: session.sessionId, input: 'look up roke' }));

    expect(result.outcome).toBe('success');
    expect(result.text).toBe('answer=ROKE');
    await parent.close();
  });

  test('Math.random() and Date.now() replay deterministically across steps', async () => {
    const ping = createExecutable({
      name: 'ping',
      kind: 'action',
      description: 'Ping with a tag.',
      schema: z.object({ tag: z.string() }),
      idempotent: true,
      execute: ({ tag }) => ({ ok: tag }),
    });

    const harness = await openHarness({
      store: memoryStore(),
      model: codeModeModel(),
      executables: [ping],
    });
    const { session } = await harness.log.create('code-mode', 'u1');

    const script = [
      'const r = Math.random();',
      'const t = Date.now();',
      'const first = await tools.ping({ tag: `${t}:${r}` });',
      'const second = await tools.ping({ tag: first.ok });',
      'return second.ok;',
    ].join('\n');

    const result = await drain(harness.turn({ sessionId: session.sessionId, input: { code: script, seed: 42 } }));

    expect(result.outcome).toBe('success');
    expect(result.text).toContain('1700000000042:');
    await harness.close();
  });
});
