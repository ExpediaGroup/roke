import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type { GuardPolicy, Model } from '../core/index.js';
import type { ModelStreamEvent, StreamResult } from '../chat/index.js';
import { LoopState, createExecutable, withPolicies } from '../runtime/index.js';
import { createLoop } from './turn-loop.js';
import type { LoopInput } from './loop-types.js';
import { ExecutableRegistry } from './executable-registry.js';
import { spineOf, testRequest, testSession, chatProcess } from './test-helpers.fixtures.js';

const HANG_AFTER_MS = 1_500;

const toolCallingModel: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
  yield { type: 'content_block_start', contentType: 'tool_use', name: 'stall', toolUseId: 'tu-1' };
  yield { type: 'tool_use_input_delta', input: '{}' };
  yield { type: 'content_block_stop' };
  yield { type: 'message_stop', stopReason: 'tool_use' };

  return { message: { role: 'assistant', content: [{ type: 'tool_use', name: 'stall', toolUseId: 'tu-1', input: {} }] }, stopReason: 'tool_use' };
});

function stalledToolLoopInput(): LoopInput {
  const stall = createExecutable({
    name: 'stall',
    kind: 'action',
    description: 'never returns',
    schema: z.object({}).passthrough(),
    execute: () => new Promise(() => { }),
  });

  return {
    model: toolCallingModel,
    spine: spineOf([{ role: 'user', content: [{ type: 'text', text: 'go' }] }]),
    registry: new ExecutableRegistry([stall]),
    config: { budget: { maxIterations: 5, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 50, errorThreshold: 50 } },
    state: new LoopState({}),
    session: testSession,
    request: testRequest,
  };
}

function settlesWithin<T>(work: Promise<T>): Promise<T | 'hung'> {
  return Promise.race([work, new Promise<'hung'>((resolve) => setTimeout(() => resolve('hung'), HANG_AFTER_MS))]);
}

describe('createLoop closing while a tool ignores its signal', () => {
  test('a consumer break closes the loop instead of hanging on the stalled tool', async () => {
    const events = createLoop('turn').execute(stalledToolLoopInput(), { executionId: 'root' });

    const closed = (async () => {
      for await (const event of events) {
        if (event.type === 'execution.started' && event.producer.kind === 'action') {
          break;
        }
      }

      return 'closed';
    })();

    expect(await settlesWithin(closed)).toBe('closed');
  });

  test('a guard terminating around a bare loop closes it instead of hanging', async () => {
    const guard: GuardPolicy = {
      name: 'stopOnTool',
      scope: 'all',
      observe(event) {
        if (event.type === 'execution.started' && event.producer.kind === 'action') {
          return { state: null, terminate: { code: 'DURATION_LIMIT', message: 'stop', kind: 'failure' } };
        }

        return { state: null };
      },
    };
    const ctx = { executionId: 'root' };

    const finished = (async () => {
      const types: string[] = [];

      for await (const event of withPolicies(createLoop('turn').execute(stalledToolLoopInput(), ctx), [guard], ctx)) {
        types.push(event.type);
      }

      return types;
    })();

    const types = await settlesWithin(finished);

    expect(types).not.toBe('hung');
    expect(types).toContain('control.terminated');
  });
});
