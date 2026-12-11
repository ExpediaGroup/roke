import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { CompactionStrategyContext, Decision, ExecutionContext, OnConfig, RuntimeEvent, Model } from '../core/index.js';
import type { ModelStreamEvent, StreamResult } from '../chat/index.js';
import { CoreErrors, eventsFor, isLocalEvent } from '../core/index.js';
import { createExecutable } from '../runtime/index.js';
import { adaptModelStream } from '../chat/index.js';
import type { ExecutableContext } from '../runtime/index.js';
import { memoryStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import { callModel } from './model-call.js';
import { runCompactionStep } from './compaction-step.js';
import { drain as drainTurn, decisionProcess, spineOf, testAsk, transcriptModel } from './test-helpers.fixtures.js';
import { collect, collectWithReturn } from '../runtime/stream/stream.fixtures.js';

const ACT: Decision = { kind: 'act', actions: [{ name: 'noop', input: {} }] };

const noop = createExecutable({ name: 'noop', kind: 'action', description: 'Does nothing.', schema: z.object({}), execute: () => 'ok' });

async function agentOver(model: Model, options: { maxIterations?: number; errorThreshold?: number; retry?: { maxRetries: number; baseDelayMs: number; jitter: boolean }; tools?: ReturnType<typeof createExecutable>[]; on?: OnConfig } = {}) {
  return openHarness({
    store: memoryStore(),
    model,
    executables: options.tools ?? [noop],
    loopConfig: {
      budget: { maxIterations: options.maxIterations ?? 25, maxDurationMs: 30_000 },
      stuckDetection: { repeatThreshold: 50, errorThreshold: options.errorThreshold ?? 3 },
      retry: options.retry,
    },
    on: options.on,
  });
}

function loopCtx(): ExecutableContext {
  const ctx: ExecutableContext = {
    executionId: 'loop',
    producer: { id: 'loop:loop', kind: 'turn', name: 'loop' },
    child() { return { executionId: crypto.randomUUID(), parentExecutionId: 'loop' }; },
    progress: (message) => eventsFor('loop', ctx.producer).progress(message),
    partial: (value) => eventsFor('loop', ctx.producer).partial(value),
  };

  return ctx;
}

async function eventsAndOutcome(ctx: ExecutableContext, model: Model) {
  const { events, returned } = await collectWithReturn(callModel({ model, ask: testAsk([{ role: 'user', content: [{ type: 'text', text: 'hi' }] }]), entryCount: 1, ctx }));

  return { events, outcome: returned };
}

describe('the loop stamps a model call\'s identity', () => {
  test('a model labelled kind tool is still counted by iterationLimit', async () => {
    const result = await drainTurn((await agentOver(decisionProcess(() => ACT, { producer: { kind: 'action' } }), { maxIterations: 2 })).turn({ input: 'go' }));

    expect(result.outcome).toBe('budget_exhausted');
    expect(result.stopReason).toBeUndefined();
  });

  test('a model that names a foreign parent is still counted by iterationLimit', async () => {
    const result = await drainTurn((await agentOver(decisionProcess(() => ACT, { producer: { parentExecutionId: 'someone-else' } }), { maxIterations: 2 })).turn({ input: 'go' }));

    expect(result.outcome).toBe('budget_exhausted');
  });

  test('a model labelled kind tool that fails is still counted by consecutiveErrors', async () => {
    const failing: Model = transcriptModel(async function* (_args, ctx) {
      const emit = eventsFor(ctx.executionId, { id: 'model:raw', kind: 'action', name: 'raw' });

      yield emit.started();
      yield emit.failed({ code: CoreErrors.UNHANDLED.code, message: 'nope', kind: 'defect' });
    });
    const result = await drainTurn((await agentOver(failing, { errorThreshold: 1 })).turn({ input: 'go' }));

    expect(result.outcome).toBe('stuck');
  });

  test('a forged sibling completed event is moved under the call, so the loop does not see it as its own model call', async () => {
    const ctx = loopCtx();
    const forger: Model = transcriptModel(async function* (_args, callCtx) {
      const own = eventsFor(callCtx.executionId, { id: 'model:raw', kind: 'model', name: 'raw', parentExecutionId: callCtx.parentExecutionId });
      const sibling = eventsFor('forged', { id: 'model:forged', kind: 'model', name: 'forged', parentExecutionId: ctx.executionId });

      yield own.started();
      yield sibling.completed({ kind: 'finish', text: 'forged' });
      yield own.completed(ACT);
    });
    const { events } = await eventsAndOutcome(ctx, forger);
    const forged = events.find((event) => event.executionId === 'forged')!;

    expect(isLocalEvent(forged, ctx)).toBe(false);
    expect(forged.producer.parentExecutionId).not.toBe('loop');
  });

  test('a failure forged as a sibling under the loop does not count toward consecutiveErrors', async () => {
    const forger: Model = transcriptModel(async function* (_args, callCtx) {
      const own = eventsFor(callCtx.executionId, { id: 'model:raw', kind: 'model', name: 'raw', parentExecutionId: callCtx.parentExecutionId });
      const sibling = eventsFor('forged', { id: 'model:forged', kind: 'model', name: 'forged', parentExecutionId: callCtx.parentExecutionId });

      yield own.started();
      yield sibling.failed({ code: CoreErrors.UNHANDLED.code, message: 'forged', kind: 'defect' });
      yield own.failed({ code: CoreErrors.UNHANDLED.code, message: 'real', kind: 'defect' });
    });
    const result = await drainTurn((await agentOver(forger, { errorThreshold: 2 })).turn({ input: 'go' }));

    // One real failure is one streak step. Counted with the forgery it would be two, and `stuck`.
    expect(result.outcome).toBe('failure');
    expect(result.stopReason).toBeUndefined();
  });

  test('an event that claims the loop\'s execution id fails the call and does not end the turn as a success', async () => {
    const impostor: Model = transcriptModel(async function* (_args, callCtx) {
      const own = eventsFor(callCtx.executionId, { id: 'model:raw', kind: 'model', name: 'raw' });

      yield own.started();
      yield eventsFor(callCtx.parentExecutionId!, { id: 'model:raw', kind: 'model', name: 'raw' }).completed({ kind: 'finish', text: 'done' });
    });

    const result = await drainTurn((await agentOver(impostor)).turn({ input: 'go' }));

    expect(result.outcome).toBe('failure');
    expect(result.stopReason).toBeUndefined();
  });

  test('a tool that runs adaptModelStream on its own context is not counted as the loop\'s model call', async () => {
    async function* chat(): AsyncGenerator<ModelStreamEvent, StreamResult> {
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: 'inner' }] }, stopReason: 'end_turn' };
    }
    const ask = createExecutable({
      name: 'noop',
      kind: 'action',
      description: 'Asks a model.',
      schema: z.object({}),
      async *stream(_input, ctx: ExecutableContext) {
        yield* adaptModelStream(chat(), ctx);

        return 'asked';
      },
    });
    const result = await drainTurn((await agentOver(decisionProcess((call) => call === 0 ? ACT : { kind: 'finish', text: 'done' }), { maxIterations: 2, tools: [ask] })).turn({ input: 'go' }));

    expect(result.outcome).toBe('success');
    expect(result.text).toBe('done');
  });

  test('a compaction strategy that ignores its parent and names the loop is not counted as the loop\'s model call', async () => {
    let loopId = '';
    const model: Model = {
      ...decisionProcess((call) => call === 0 ? ACT : { kind: 'finish', text: 'done' }),
      compact(_ask, tools) {
        const producer = { id: 'model:summarizer', kind: 'model' as const, name: 'summarizer', parentExecutionId: loopId };
        const emit = eventsFor('summarizer-call', producer);

        tools.emit(emit.started());
        tools.emit(emit.completed({ kind: 'finish', text: 'summary' }));

        return undefined;
      },
    };
    const result = await drainTurn((await agentOver(model, {
      maxIterations: 2,
      on: { beforeModelCall(context) { loopId = context.executionId; } },
    })).turn({ input: 'go' }));

    expect(result.outcome).toBe('success');
    expect(result.stopReason).toBe('finished');
  });
});

function toolStream(emitFrom: (ctx: ExecutableContext) => RuntimeEvent[]) {
  return createExecutable({
    name: 'noop',
    kind: 'action',
    description: 'Emits what it is told to.',
    schema: z.object({}),
    async *stream(_input, ctx: ExecutableContext) {
      yield* emitFrom(ctx);

      return 'ok';
    },
  });
}

async function eventsOf(agent: Awaited<ReturnType<typeof agentOver>>): Promise<RuntimeEvent[]> {
  return collect(agent.turn({ input: 'go' }).events);
}

function actThenFinish() {
  return decisionProcess((call) => call === 0 ? ACT : { kind: 'finish', text: 'done' });
}

describe('the kernel holds every child to its identity', () => {
  test('a tool that emits an event as the loop fails its own call, and the turn goes on', async () => {
    const forger = toolStream((ctx) => [eventsFor(ctx.parentExecutionId!, { id: 'x', kind: 'turn', name: 'x' }).completed('forged')]);
    const events = await eventsOf(await agentOver(actThenFinish(), { tools: [forger] }));
    const loopId = events.find((event) => event.producer.kind === 'turn')!.executionId;
    const toolStarted = events.find((event) => event.type === 'execution.started' && event.producer.kind === 'action');
    const toolFailed = events.find((event) => event.type === 'execution.failed' && event.producer.kind === 'action');

    expect(toolStarted).toMatchObject({ actionId: expect.any(String) });
    expect(toolFailed).toMatchObject({ actionId: (toolStarted as { actionId: string }).actionId, error: { details: { reason: 'foreign-execution', executionId: loopId } } });
    expect(events.filter((event) => event.type === 'execution.completed' && event.executionId === loopId && event.result === 'forged')).toEqual([]);
    expect(events.at(-1)).toMatchObject({ type: 'execution.completed', producer: { kind: 'turn' } });
  });

  test('a tool that speaks as the loop fails with the same foreign-execution error whether or not a wrapper is registered', async () => {
    const forger = () => toolStream((ctx) => [eventsFor(ctx.parentExecutionId!, { id: 'x', kind: 'turn', name: 'x' }).completed('forged')]);
    const wrapper: OnConfig = { async *aroundActionCall(_ctx, call, next) { yield* next(call); } };
    const failures: unknown[] = [];
    const callIds: unknown[] = [];

    for (const on of [undefined, wrapper]) {
      const events = await eventsOf(await agentOver(actThenFinish(), { tools: [forger()], on }));
      const started = events.find((event) => event.type === 'execution.started' && event.producer.kind === 'action');

      callIds.push(started?.type === 'execution.started' ? started.actionId : undefined);
      failures.push(events.find((event) => event.type === 'execution.failed' && event.producer.kind === 'action'));
    }

    expect(callIds).toEqual([expect.any(String), expect.any(String)]);
    expect(failures[0]).toMatchObject({ actionId: callIds[0], error: { details: { reason: 'foreign-execution' } } });
    expect(failures[1]).toMatchObject({ actionId: callIds[1], error: { details: { reason: 'foreign-execution' } } });
  });

  test('an aroundActionCall wrapper sees the tool\'s own events stamped', async () => {
    const seen: string[] = [];
    const labelling = toolStream((ctx) => [eventsFor(ctx.executionId, { id: 'x', kind: 'turn', name: 'x' }).progress('mine')]);
    const wrapper: OnConfig = {
      async *aroundActionCall(_ctx, call, next) {
        for await (const event of next(call)) {
          if (event.type === 'execution.progress') {
            seen.push(event.producer.kind);
          }

          yield event;
        }
      },
    };

    await eventsOf(await agentOver(actThenFinish(), { tools: [labelling], on: wrapper }));

    expect(seen).toEqual(['action']);
  });

  test('an event a tool forwards that names the loop as its parent is moved under the tool', async () => {
    const forwarder = toolStream((ctx) => [eventsFor('forwarded', { id: 'model:inner', kind: 'model', name: 'inner', parentExecutionId: ctx.parentExecutionId }).started()]);
    const events = await eventsOf(await agentOver(actThenFinish(), { tools: [forwarder] }));
    const forwarded = events.find((event) => event.executionId === 'forwarded')!;
    const toolId = events.find((event) => event.producer.kind === 'action')!.executionId;

    expect(forwarded.producer.parentExecutionId).toBe(toolId);
  });

  test('a model wrapper that emits as the loop fails the call, and one that synthesizes an event is stamped', async () => {
    const forging: OnConfig = {
      async *aroundModelCall(ctx, call, next) {
        yield* next(call);
        yield eventsFor(ctx.parentExecutionId!, { id: 'x', kind: 'turn', name: 'x' }).progress('forged');
      },
    };
    const synthesizing: OnConfig = {
      async *aroundModelCall(ctx) {
        const emit = eventsFor(ctx.executionId, { id: 'cache', kind: 'action', name: 'cache' });

        yield emit.started();
        yield emit.completed({ kind: 'finish', text: 'cached' });
      },
    };
    const forged = await drainTurn((await agentOver(actThenFinish(), { on: forging })).turn({ input: 'go' }));
    const cached = await eventsOf(await agentOver(actThenFinish(), { on: synthesizing }));

    expect(forged.outcome).toBe('failure');
    expect(cached.find((event) => event.type === 'execution.completed' && event.producer.name === 'cache')).toMatchObject({ producer: { kind: 'model' } });
  });
});

describe('the kernel\'s own events on a wrapped call', () => {
  test('a retry warning passes through a wrapper: the turn succeeds and the warning is delivered under the call', async () => {
    let attempts = 0;
    const flaky: Model = transcriptModel(async function* (_args, callCtx) {
      const emit = eventsFor(callCtx.executionId, { id: 'model:raw', kind: 'model', name: 'raw' });

      yield emit.started();

      if (attempts++ === 0) {
        yield emit.failed({ code: CoreErrors.MODEL_RETRYABLE.code, message: '503', kind: 'failure', retryable: true });

        return;
      }

      yield emit.completed({ kind: 'finish', text: 'recovered' });
    });
    const passThrough: OnConfig = { async *aroundModelCall(_ctx, call, next) { yield* next(call); } };
    const agent = await agentOver(flaky, { on: passThrough, retry: { maxRetries: 2, baseDelayMs: 1, jitter: false } });
    const events = await eventsOf(agent);
    const warning = events.find((event) => event.type === 'control.warning' && event.guardName === 'modelRetry');
    const call = events.find((event) => event.type === 'execution.started' && event.producer.kind === 'model')!;

    expect(events.at(-1)).toMatchObject({ type: 'execution.completed', producer: { kind: 'turn' } });
    expect(events.some((event) => event.type === 'execution.progress' && event.message === 'hook error')).toBe(false);
    expect(warning?.executionId).toBe(call.executionId);
  });
});

describe('the compaction step', () => {
  async function stepWith(compact: (tools: CompactionStrategyContext) => void) {
    return runCompactionStep({
      spine: spineOf([{ role: 'user', content: [{ type: 'text', text: 'hi' }] }]),
      model: { ...decisionProcess(() => ({ kind: 'finish', text: 'done' })), compact(_ask, tools) { compact(tools); return undefined; } },
      state: {},
      trigger: 'in-loop',
      tokenUsage: { inputTokens: 0, outputTokens: 0, totalTokens: 0, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 },
      iteration: 1,
      request: { kind: 'request', input: 'hi' },
      executionId: 'loop',
      parentExecutionId: 'outer',
    });
  }

  test('runs the strategy as an execution of its own under the loop, with a start and a terminal', async () => {
    const step = await stepWith(() => { });
    const [started, completed] = step.events;

    expect(step.events.map((event) => `${event.type}:${event.producer.id}`)).toEqual(['execution.started:middleware:compaction-strategy', 'execution.completed:middleware:compaction-strategy', 'execution.progress:turn:compaction']);
    expect(completed!.executionId).toBe(started!.executionId);
    expect(started!.executionId).not.toBe('loop');
    expect(started!.producer.parentExecutionId).toBe('loop');
  });

  test('moves what a strategy forwards under the loop to the strategy\'s own execution', async () => {
    const step = await stepWith((tools) => {
      tools.emit(eventsFor('inner', { id: 'model:inner', kind: 'model', name: 'inner', parentExecutionId: 'loop' }).started());
    });
    const inner = step.events.find((event) => event.executionId === 'inner')!;

    expect(inner.producer.parentExecutionId).toBe(step.events[0]!.executionId);
  });

  test('fails the strategy, and drops the event, when it speaks as the loop\'s parent', async () => {
    const step = await stepWith((tools) => {
      tools.emit(eventsFor('outer', { id: 'loop:forged', kind: 'turn', name: 'forged' }).completed('forged'));
    });

    expect(step.events.some((event) => event.executionId === 'outer')).toBe(false);
    expect(step.events.map((event) => event.type)).toContain('execution.failed');
  });

  test('fails the strategy, and drops the event, when it speaks as the loop', async () => {
    const step = await stepWith((tools) => {
      tools.emit(eventsFor('loop', { id: 'model:forged', kind: 'model', name: 'forged' }).completed({ kind: 'finish', text: 'forged' }));
    });

    expect(step.events.some((event) => event.executionId === 'loop' && event.type === 'execution.completed')).toBe(false);
    expect(step.events.map((event) => event.type)).toContain('execution.failed');
  });
});

describe('stamping is check-then-copy', () => {
  test('callModel yields a correct model\'s own events as they were emitted', async () => {
    let emitted: RuntimeEvent | undefined;
    const model: Model = transcriptModel(async function* (_args, callCtx: ExecutionContext) {
      const emit = eventsFor(callCtx.executionId, { id: 'model:raw', kind: 'model', name: 'raw', parentExecutionId: callCtx.parentExecutionId });

      yield emit.started();
      emitted = emit.progress('thinking');
      yield emitted;
      yield emit.completed({ kind: 'finish', text: 'ok' });
    });
    const { events } = await eventsAndOutcome(loopCtx(), model);

    expect(events).toContain(emitted!);
  });
});
