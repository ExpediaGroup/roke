import { memoryStore } from '../session/index.js';
import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type { HookContext, OnConfig, Usage, Model, GuardPolicy, SpineEntry } from '../core/index.js';
import type { StreamResult, ModelStreamEvent, ToolUseBlock } from '../chat/index.js';
import { CoreErrors, MAX_RECORD_BYTES, MAX_RECORD_DEPTH } from '../core/index.js';
import { createExecutable } from '../runtime/index.js';
import { openHarness } from '../harness/index.js';
import { drain, chatProcess, scriptedModel } from './test-helpers.fixtures.js';

function usage(input: number, output: number): Usage {
  return { inputTokens: input, outputTokens: output, totalTokens: input + output, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };
}

function toolUseBlock(name: string, id: string): ToolUseBlock {
  return { type: 'tool_use', name, toolUseId: id, input: {} };
}

function createScriptedModel(): Model {
  let call = 0;

  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    call += 1;

    if (call === 1) {
      const content = [toolUseBlock('good', 'a'), toolUseBlock('blocked', 'b'), toolUseBlock('missing', 'c'), toolUseBlock('shorted', 'd')];
      yield { type: 'message_stop', stopReason: 'tool_use' };
      return { message: { role: 'assistant', content }, stopReason: 'tool_use', usage: usage(10, 5) };
    }

    if (call === 2) {
      yield { type: 'message_stop', stopReason: 'tool_use' };
      return { message: { role: 'assistant', content: [toolUseBlock('good', 'e')] }, stopReason: 'tool_use', usage: usage(20, 7) };
    }

    yield { type: 'content_block_start', contentType: 'text' };
    yield { type: 'text_delta', text: 'Done' };
    yield { type: 'content_block_stop' };
    yield { type: 'message_stop', stopReason: 'end_turn' };
    return { message: { role: 'assistant', content: [{ type: 'text', text: 'Done' }] }, stopReason: 'end_turn', usage: usage(30, 3) };
  });
}

function tool(name: string) {
  return createExecutable({
    name,
    kind: 'action',
    description: name,
    schema: z.object({}).passthrough(),
    execute: () => 'ok',
  });
}

function describeCtx(point: string, ctx: HookContext): string {
  const actions = ctx.actionLog.map((a) => `${a.type}:${a.name ?? ''}`).join(',');
  return `${point} it=${ctx.iterations} tok=${ctx.tokenUsage.totalTokens} in=${ctx.tokenUsage.inputTokens} actions=[${actions}]`;
}

describe('HookContext counters at every hook point', () => {
  test('tokenUsage and actionLog are the loop\'s at each hook, so afterActionExecution sees the batch\'s settled calls', async () => {
    const seen: string[] = [];
    const record = (point: string) => async (ctx: HookContext) => { seen.push(describeCtx(point, ctx)); };

    const on: OnConfig = {
      beforeModelCall: record('beforeModelCall'),
      beforeExecutableSelection: async (ctx) => { seen.push(describeCtx('beforeExecutableSelection', ctx)); },
      afterModelCall: record('afterModelCall'),
      beforeActionExecution: async (ctx, { action }) => {
        seen.push(describeCtx(`beforeActionExecution(${action.name})`, ctx));

        if (action.name === 'blocked') {
          throw new Error('blocked by hook');
        }

        if (action.name === 'shorted') {
          return { decision: 'deny', message: 'cached' };
        }

        return { decision: 'allow' };
      },
      afterActionExecution: async (ctx, { action }) => { seen.push(describeCtx(`afterActionExecution(${action.name})`, ctx)); },
    };

    const harness = await openHarness({
    store: memoryStore(),
      model: createScriptedModel(),
      executables: [tool('good'), tool('blocked'), tool('shorted')],
      on,
    });

    const result = await drain(harness.turn({ input: 'go' }));

    expect(seen).toEqual([
      'beforeModelCall it=1 tok=0 in=0 actions=[]',
      'beforeExecutableSelection it=1 tok=0 in=0 actions=[]',
      'afterModelCall it=1 tok=15 in=10 actions=[model_call:]',
      'beforeActionExecution(good) it=1 tok=15 in=10 actions=[model_call:]',
      'beforeActionExecution(blocked) it=1 tok=15 in=10 actions=[model_call:]',
      'beforeActionExecution(missing) it=1 tok=15 in=10 actions=[model_call:]',
      'beforeActionExecution(shorted) it=1 tok=15 in=10 actions=[model_call:]',
      'afterActionExecution(good) it=1 tok=15 in=10 actions=[model_call:,action_call:blocked,action_call:missing,action_call:shorted,action_call:good]',
      'beforeModelCall it=2 tok=15 in=10 actions=[model_call:,action_call:blocked,action_call:missing,action_call:shorted,action_call:good]',
      'beforeExecutableSelection it=2 tok=15 in=10 actions=[model_call:,action_call:blocked,action_call:missing,action_call:shorted,action_call:good]',
      'afterModelCall it=2 tok=42 in=30 actions=[model_call:,action_call:blocked,action_call:missing,action_call:shorted,action_call:good,model_call:]',
      'beforeActionExecution(good) it=2 tok=42 in=30 actions=[model_call:,action_call:blocked,action_call:missing,action_call:shorted,action_call:good,model_call:]',
      'afterActionExecution(good) it=2 tok=42 in=30 actions=[model_call:,action_call:blocked,action_call:missing,action_call:shorted,action_call:good,model_call:,action_call:good]',
      'beforeModelCall it=3 tok=42 in=30 actions=[model_call:,action_call:blocked,action_call:missing,action_call:shorted,action_call:good,model_call:,action_call:good]',
      'beforeExecutableSelection it=3 tok=42 in=30 actions=[model_call:,action_call:blocked,action_call:missing,action_call:shorted,action_call:good,model_call:,action_call:good]',
      'afterModelCall it=3 tok=75 in=60 actions=[model_call:,action_call:blocked,action_call:missing,action_call:shorted,action_call:good,model_call:,action_call:good,model_call:]',
    ]);

    expect(result.metadata.iterations).toBe(3);
    expect(result.metadata.tokenUsage?.totalTokens).toBe(75);
    expect(result.metadata.actionLog.map((a) => a.type)).toEqual(['model_call', 'action_call', 'action_call', 'action_call', 'action_call', 'model_call', 'action_call', 'model_call']);
  });

  test('a rejected reducer checkpoint fails the turn but preserves the known result and last valid state', async () => {
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[{ name: 'good', toolUseId: 'a', input: {} }]]),
      executables: [tool('good')],
      initialSessionState: { count: 0 },
      sessionStateSchema: z.object({ count: z.number() }),
      sessionReducer: () => ({ count: 'invalid' }),
    });

    const result = await drain(harness.turn({ input: 'go' }));
    const fold = await harness.log.inspect(result.sessionId);

    expect(result.outcome).toBe('failure');
    expect(result.error?.message).toContain('sessionStateSchema');
    expect(fold?.entries.at(-1)).toMatchObject({ kind: 'answer', status: 'success', output: 'ok' });
    expect(fold?.state?.sessionState).toEqual({ count: 0 });
    await harness.close();
  });

  test.each([
    ['oversized', { payload: 'x'.repeat(MAX_RECORD_BYTES) }, CoreErrors.RECORD_TOO_LARGE.code],
    ['too deep', Array.from({ length: MAX_RECORD_DEPTH }).reduce<Record<string, unknown>>((inner) => ({ inner }), {}), CoreErrors.RECORD_TOO_DEEP.code],
    ['forbidden key', { ['__proto__']: true }, CoreErrors.VALIDATION_FAILED.code],
    ['non-JSON', { count: 1n }, CoreErrors.VALIDATION_FAILED.code],
  ] as const)('a refused reducer checkpoint (%s) leaves the known answer and previous checkpoint durable', async (_why, invalid, code) => {
    const store = memoryStore();
    const harness = await openHarness({
      store,
      model: scriptedModel([[{ name: 'good', toolUseId: 'a', input: {} }], [{ name: 'good', toolUseId: 'b', input: {} }]]),
      executables: [tool('good')],
      initialSessionState: { count: 0 },
      sessionReducer: (_state, action) => action.actionId === 'a' ? { count: 1 } : invalid,
    });

    const result = await drain(harness.turn({ input: 'go' }));
    const fold = await harness.log.inspect(result.sessionId);

    expect(result.outcome).toBe('failure');
    expect(result.error?.code).toBe(code);
    expect(fold?.entries.filter((entry) => entry.kind === 'answer').map(({ actionId, status, output }) => [actionId, status, output])).toEqual([
      ['a', 'success', 'ok'],
      ['b', 'success', 'ok'],
    ]);
    expect(fold?.state?.sessionState).toEqual({ count: 1 });
    expect(fold?.actionExecution).toEqual({ kind: 'idle' });
    await harness.close();
  });

  test('an index failure after staging keeps the answer and its accepted checkpoint together', async () => {
    const harness = await openHarness({
      store: memoryStore(),
      model: {
        ...scriptedModel([[{ name: 'good', toolUseId: 'a', input: {} }]]),
        index(entry) {
          if (entry.kind === 'answer') {
            throw new Error('index failed');
          }

          return undefined;
        },
      },
      executables: [tool('good')],
      initialSessionState: { count: 0 },
      sessionReducer: () => ({ count: 1 }),
    });

    const result = await drain(harness.turn({ input: 'go' }));
    const fold = await harness.log.inspect(result.sessionId);

    expect(result.error?.message).toContain('index failed');
    expect(fold?.entries.at(-1)).toMatchObject({ kind: 'answer', status: 'success', output: 'ok' });
    expect(fold?.state?.sessionState).toEqual({ count: 1 });
    await harness.close();
  });

  test('parallel hooks arrive in proposal order with the state at each settlement', async () => {
    const release = Promise.withResolvers<void>();
    const first = createExecutable({
      name: 'slow',
      kind: 'action',
      description: 'Wait for the second result.',
      schema: z.object({}),
      execute: async () => {
        await release.promise;

        return 'ok';
      },
    });
    const seen: unknown[] = [];
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[{ name: 'slow', toolUseId: 'a', input: {} }, { name: 'fast', toolUseId: 'b', input: {} }], 'done']),
      executables: [first, tool('fast')],
      initialSessionState: { results: [] },
      sessionReducer(state, action) {
        if (action.actionId === 'b') {
          release.resolve();
        }

        return { results: [...(state.results as string[]), action.actionId] };
      },
      on: { afterActionExecution(ctx, { action }) { seen.push([action.id, ctx.sessionState!.results, ctx.actionLog.filter((entry) => entry.type === 'action_call').length]); } },
    });

    const completed: string[] = [];
    const turn = harness.turn({ input: 'go' });

    for await (const event of turn.events) {
      if (event.type === 'execution.completed' && event.producer.kind === 'action') {
        completed.push(event.producer.name);
      }
    }

    expect((await turn.result).outcome).toBe('success');
    expect(completed).toEqual(['slow', 'fast']);
    expect(seen).toEqual([['a', ['b', 'a'], 2], ['b', ['b'], 1]]);
    await harness.close();
  });

  test('afterActionExecution\'s sessionState holds its own result and every earlier one of the batch', async () => {
    const settled: string[] = [];
    const seen = new Map<string, readonly string[]>();
    let calls = 0;
    const harness = await openHarness({
      store: memoryStore(),
      model: chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        calls += 1;
        yield { type: 'message_stop', stopReason: 'end_turn' };

        if (calls === 1) {
          return { message: { role: 'assistant', content: [toolUseBlock('good', 'a'), toolUseBlock('good', 'b')] }, stopReason: 'tool_use' };
        }

        return { message: { role: 'assistant', content: [{ type: 'text', text: 'Done' }] }, stopReason: 'end_turn' };
      }),
      executables: [tool('good')],
      initialSessionState: { results: [] },
      sessionReducer: (state, action) => ({ results: [...(state.results as string[]), String(action.actionId)] }),
      on: {
        afterActionExecution: async (ctx, { action }) => {
          settled.push(action.id);
          seen.set(action.id, ctx.sessionState!.results as string[]);
        },
      },
    });

    await drain(harness.turn({ input: 'go' }));

    expect([...settled].sort()).toEqual(['a', 'b']);
    expect(seen.get(settled[0]!)).toEqual(settled.slice(0, 1));
    expect(seen.get(settled[1]!)).toEqual(settled);
  });
});

// A consumer's per-turn count: the turn starts at the latest opening that is neither a steer nor a resume's words.
function turnCalls(spine: readonly SpineEntry[]): number {
  let count = 0;

  for (let i = spine.length - 1; i >= 0; --i) {
    const entry = spine[i]!;

    if (entry.kind === 'opening' && entry.steer !== true && entry.resume !== true) {
      break;
    }

    count += entry.actions?.length ?? 0;
  }

  return count;
}

/** Records, per call id, how many calls the turn holds by `ctx.spine` when that call is about to run. */
function countingCalls(counts: Map<string, number>): OnConfig {
  return {
    beforeActionExecution: (ctx, { action }) => {
      counts.set(action.id, turnCalls(ctx.spine));

      return { decision: 'allow' };
    },
  };
}

describe('a turn\'s calls, counted from ctx.spine', () => {
  test('after a turn that ended on an answer, the next turn counts only its own calls', async () => {
    const counts = new Map<string, number>();
    let ended = false;
    const endsOnce: GuardPolicy = {
      name: 'endsOnce',
      observe(event, state) {
        if (ended || event.type !== 'execution.started' || event.producer.kind !== 'action') {
          return { state };
        }

        ended = true;

        return { state, terminate: { code: CoreErrors.POLICY_DENIED.code, message: 'ended by the guard', kind: 'failure' } };
      },
    };
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[{ name: 'good', toolUseId: 'a', input: {} }], [{ name: 'good', toolUseId: 'b', input: {} }], 'done']),
      executables: [tool('good')],
      guards: [endsOnce],
      on: countingCalls(counts),
    });

    const first = await drain(harness.turn({ input: 'go' }));
    await drain(harness.turn({ input: 'again', sessionId: first.sessionId }));

    expect(first.outcome).toBe('failure');
    expect(counts.get('b')).toBe(1);
  });

  test('after a resume with words, the turn still counts the calls made before the pause', async () => {
    const counts = new Map<string, number>();
    const gated = createExecutable({
      name: 'gated',
      kind: 'action',
      description: 'Runs once approved, and passes the approver\'s words on.',
      schema: z.object({}),
      suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'Approve?' }), approved: () => true, toInput: () => 'approved by ops' },
      execute: () => 'ran',
    });
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[{ name: 'gated', toolUseId: 'a', input: {} }], [{ name: 'good', toolUseId: 'b', input: {} }], 'done']),
      executables: [gated, tool('good')],
      on: countingCalls(counts),
    });

    const paused = await drain(harness.turn({ input: 'go' }));
    const resumed = await drain(harness.resume(paused.sessionId, { approve: true }));

    expect(paused.outcome).toBe('suspended');
    expect(resumed.outcome).toBe('success');
    expect(counts.get('b')).toBe(2);
  });
});
