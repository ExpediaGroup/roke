import { describe, expect, test } from 'bun:test';
import { RokeError, asModel, createExecutable, memoryStore, openHarness } from '@expediagroup/roke';
import type { TurnResult } from '@expediagroup/roke';
import { z } from 'zod';
import { createMetricsHooks, createRateLimitModelMiddleware, createRetryActionMiddleware, createTracingHooks } from './index.js';
import type { SpanRecord } from './index.js';

async function drain(turn: { readonly events: AsyncIterable<unknown>; readonly result: Promise<TurnResult> }): Promise<TurnResult> {
  for await (const event of turn.events) {
    void event;
  }

  return turn.result;
}

function singleToolModel(toolName: string) {
  return asModel<{ step: number }, { output?: string }>({
    init: () => ({}),
    evolve(state, entry) {
      if (entry.kind === 'answer') {
        return { output: entry.status === 'success' ? String(entry.output) : `err:${(entry.output as { code?: string })?.code}` };
      }

      return state;
    },
    async *decide({ state }) {
      if (state.output === undefined) {
        return { kind: 'act', actions: [{ name: toolName, input: { value: 'ok' } }], detail: { step: 1 } };
      }

      return { kind: 'finish', text: state.output, detail: { step: 2 } };
    },
  }, { id: 'test:obs', name: 'obs-test' });
}

describe('observability middleware', () => {
  test('tracing and metrics record every model and action call', async () => {
    const spans: SpanRecord[] = [];
    const metrics = createMetricsHooks();
    const echo = createExecutable<{ value: string }>({
      name: 'echo',
      kind: 'action',
      description: 'Echoes input.',
      schema: z.object({ value: z.string() }),
      idempotent: true,
      execute: ({ value }) => `echo:${value}`,
    });

    const agent = await openHarness({
      store: memoryStore(),
      model: singleToolModel('echo'),
      executables: [echo],
      on: [createTracingHooks((span) => spans.push(span)), metrics.on],
    });

    const result = await drain(agent.turn({ input: 'hi' }));
    await agent.close();

    expect(result.outcome).toBe('success');
    expect(result.text).toBe('echo:ok');
    expect(spans.map((s) => s.name)).toEqual(['model.decide', 'action.echo', 'model.decide']);
    expect(metrics.snapshot()).toMatchObject({
      modelCalls: 2,
      modelFailures: 0,
      actionCalls: 1,
      actionFailures: 0,
    });
  });

  test('retry middleware retries retryable action failures while preserving CallEvents shape', async () => {
    let attempts = 0;
    const flaky = createExecutable<{ value: string }>({
      name: 'flaky',
      kind: 'action',
      description: 'Fails once then succeeds.',
      schema: z.object({ value: z.string() }),
      idempotent: true,
      execute({ value }) {
        attempts += 1;

        if (attempts === 1) {
          throw new RokeError('try again', { code: 'TRANSIENT', kind: 'failure', retryable: true });
        }

        return `recovered:${value}`;
      },
    });

    const metrics = createMetricsHooks();
    const agent = await openHarness({
      store: memoryStore(),
      model: singleToolModel('flaky'),
      executables: [flaky],
      on: [metrics.on, createRetryActionMiddleware({ maxRetries: 2 })],
    });

    const result = await drain(agent.turn({ input: 'hi' }));
    await agent.close();

    expect(attempts).toBe(2);
    expect(result.outcome).toBe('success');
    expect(result.text).toBe('recovered:ok');
    // Outer metrics saw one completed action call after the inner retry recovered it.
    expect(metrics.snapshot().actionCalls).toBe(1);
    expect(metrics.snapshot().actionFailures).toBe(0);
  });

  test('rate-limit middleware spaces consecutive model calls', async () => {
    const timestamps: number[] = [];
    const echo = createExecutable<{ value: string }>({
      name: 'echo',
      kind: 'action',
      description: 'Echoes input.',
      schema: z.object({ value: z.string() }),
      idempotent: true,
      execute: ({ value }) => value,
    });

    const agent = await openHarness({
      store: memoryStore(),
      model: singleToolModel('echo'),
      executables: [echo],
      on: [
        createRateLimitModelMiddleware({ minIntervalMs: 25 }),
        createTracingHooks((span) => {
          if (span.kind === 'model') {
            timestamps.push(Date.now());
          }
        }),
      ],
    });

    await drain(agent.turn({ input: 'hi' }));
    await agent.close();

    expect(timestamps.length).toBe(2);
    expect(timestamps[1]! - timestamps[0]!).toBeGreaterThanOrEqual(20);
  });
});
