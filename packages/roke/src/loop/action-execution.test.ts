import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type {
  Answer,
  ExecutableSpec,
  OnConfig,
  RuntimeEvent,
  ControlWarningEvent,
  HookContext,
  ExecutionContext,
  Model,
  AnswerCut,
  JsonObject,
  RecordedAction,
  JsonValue,
} from '../core/index.js';
import type { ModelStreamEvent, StreamResult, Message } from '../chat/index.js';
import { CoreErrors, MAX_RECORD_BYTES, MAX_RECORD_DEPTH, isLocalEvent } from '../core/index.js';
import { chatContent } from '../chat/index.js';
import { LoopState, createExecutable, createSpine } from '../runtime/index.js';
import { memoryStore, SessionLog } from '../session/index.js';
import type { SessionWriter } from '../session/index.js';
import { resolveActionBatch, executeActionPlans } from './action-execution.js';
import { ERROR_TEXT_BYTES } from './answer.js';
import type { ResolveContext, ExecuteActionPlansOptions } from './action-execution.js';
import type { ExecutedAction } from './executed-action.js';
import { createLoop } from './turn-loop.js';
import type { LoopConfig, LoopInput, SpineSource } from './loop-types.js';
import { ExecutableRegistry } from './executable-registry.js';
import { bodiesOf, codeOf, spineOf, testRequest, testSession, chatProcess } from './test-helpers.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { progressEvents } from './pause.fixtures.js';

const TEST_HOOK_CTX: HookContext = {
  ...testSession,
  executionId: 'test-exec',
  iterations: 0,
  elapsedMs: 0,
  tokenUsage: { inputTokens: 0, outputTokens: 0, totalTokens: 0, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 },
  actionLog: [],
  spine: [],
  metadata: {},
};

const EXEC_CTX: ExecutionContext = { executionId: 'test-exec' };

const STUB_CTX = {
  executionId: 'test-exec',
  producer: { id: 'loop:test', kind: 'turn', name: 'test' },
  progress: () => ({ type: 'execution.progress', executionId: 'test-exec', timestamp: Date.now(), producer: { id: 'loop:test', kind: 'turn', name: 'test' }, message: '' }),
  partial: () => ({ type: 'execution.partial', executionId: 'test-exec', timestamp: Date.now(), producer: { id: 'loop:test', kind: 'turn', name: 'test' }, value: null }),
  child: () => ({ executionId: 'test-exec-child' }),
} as unknown as ResolveContext['ctx'];

function passthroughTool(name: string, execute: () => unknown, description = 'test tool') {
  return createExecutable({ name, kind: 'action', description, schema: z.object({}).passthrough(), execute });
}

describe('agent loop passes ExecutableSpec to beforeActionExecution', () => {
  function defaultConfig(overrides?: Partial<LoopConfig>): LoopConfig {
    return {
      budget: { maxIterations: 10, maxDurationMs: 60_000, ...overrides?.budget },
      stuckDetection: { repeatThreshold: 5, errorThreshold: 3, ...overrides?.stuckDetection },
      ...overrides,
    };
  }

  function createToolUseModel(): Model {
    let callCount = 0;
    return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      callCount++;
      if (callCount === 1) {
        yield { type: 'content_block_start', contentType: 'tool_use', name: 'myTool', toolUseId: 'tu-1' };
        yield { type: 'tool_use_input_delta', input: '{"key":"value"}' };
        yield { type: 'content_block_stop' };
        yield { type: 'message_stop', stopReason: 'tool_use' };
        return {
          message: {
            role: 'assistant',
            content: [{ type: 'tool_use', name: 'myTool', toolUseId: 'tu-1', input: { key: 'value' } }],
          },
          stopReason: 'tool_use',
        };
      }
      yield { type: 'text_delta', text: 'Done' };
      yield { type: 'message_stop', stopReason: 'end_turn' };
      return { message: { role: 'assistant', content: [{ type: 'text', text: 'Done' }] }, stopReason: 'end_turn' };
    });
  }

  test('a planned call\'s execution.started carries the action id of the answer recorded for it', async () => {
    const spine = spineOf([{ role: 'user', content: [{ type: 'text', text: 'Hello' }] }]);
    const input: LoopInput = {
      model: createToolUseModel(),
      spine,
      registry: new ExecutableRegistry([passthroughTool('myTool', () => 'result')]),
      config: defaultConfig(),
      state: new LoopState({}),
      session: testSession,
      request: testRequest,
    };

    const events = await collect(createLoop('test-agent').execute(input, EXEC_CTX));
    const started = events.filter((event) => event.type === 'execution.started' && event.producer.kind === 'action');
    const completed = events.filter((event) => event.type === 'execution.completed' && event.producer.kind === 'action');
    const answered = spine.entries.flatMap((entry) => (entry.kind === 'answer' ? [entry.actionId] : []));

    expect(answered).toEqual(['tu-1']);
    expect(started.map((event) => event.type === 'execution.started' && event.actionId)).toEqual(answered);
    expect(completed.map((event) => event.type === 'execution.completed' && event.actionId)).toEqual(answered);
  });

  test('beforeActionExecution receives the tool\'s spec with the call', async () => {
    let capturedSpec: ExecutableSpec | undefined;
    const registry = new ExecutableRegistry([
      passthroughTool('myTool', () => 'result', 'A test tool'),
    ]);

    const onConfig: OnConfig = {
      beforeActionExecution: (_ctx, call) => {
        capturedSpec = call.spec;

        return { decision: 'allow' };
      },
    };

    const exe = createLoop('test-agent');
    const input: LoopInput = {
      model: createToolUseModel(),
      spine: spineOf([{ role: 'user', content: [{ type: 'text', text: 'Hello' }] }]),
      registry,
      config: defaultConfig(),
      state: new LoopState({}),
      session: testSession,
      request: testRequest,
      on: onConfig,
    };

    await collect(exe.execute(input, EXEC_CTX));

    expect(capturedSpec).toBeDefined();
    expect(capturedSpec!.name).toBe('myTool');
    expect(capturedSpec!.description).toBe('A test tool');
  });

  test('beforeActionExecution sees the call\'s labels and every registered tool in context.tools', async () => {
    let seenSpec: ExecutableSpec | undefined;
    let seenTools: readonly ExecutableSpec[] | undefined;
    const registry = new ExecutableRegistry([
      createExecutable({
        name: 'myTool',
        kind: 'action',
        description: 'A test tool',
        schema: z.object({}).passthrough(),
        execute: () => 'result',
        labels: { source: 'files', effect: 'upload' },
      }),
      createExecutable({ name: 'other', kind: 'action', description: 'Another tool', schema: z.object({}), execute: () => 'x', labels: { source: 'email' } }),
    ]);

    const exe = createLoop('test-agent');
    const input: LoopInput = {
      model: createToolUseModel(),
      spine: spineOf([{ role: 'user', content: [{ type: 'text', text: 'Hello' }] }]),
      registry,
      config: defaultConfig(),
      state: new LoopState({}),
      session: testSession,
      request: testRequest,
      on: {
        beforeActionExecution: (ctx, call) => {
          seenSpec = call.spec;
          seenTools = ctx.executables;

          return { decision: 'allow' };
        },
      },
    };

    await collect(exe.execute(input, EXEC_CTX));

    expect(seenSpec?.labels).toEqual({ source: 'files', effect: 'upload' });
    expect(seenTools?.map((tool) => [tool.name, tool.labels])).toEqual([['myTool', { source: 'files', effect: 'upload' }], ['other', { source: 'email' }]]);
  });

  test('every call of a turn hands beforeActionExecution the registry\'s one frozen catalog', async () => {
    const registry = new ExecutableRegistry([passthroughTool('myTool', () => 'result')]);
    const seen: (readonly ExecutableSpec[])[] = [];
    const twoCalls = chatProcess(async function* (_input): AsyncGenerator<ModelStreamEvent, StreamResult> {
      yield { type: 'message_stop', stopReason: seen.length === 0 ? 'tool_use' : 'end_turn' };

      if (seen.length > 0) {
        return { message: { role: 'assistant', content: [{ type: 'text', text: 'Done' }] }, stopReason: 'end_turn' };
      }

      return {
        message: {
          role: 'assistant',
          content: [
            { type: 'tool_use', name: 'myTool', toolUseId: 'tu-1', input: {} },
            { type: 'tool_use', name: 'myTool', toolUseId: 'tu-2', input: {} },
          ],
        },
        stopReason: 'tool_use',
      };
    });
    const input: LoopInput = {
      model: twoCalls,
      spine: spineOf([{ role: 'user', content: [{ type: 'text', text: 'Hello' }] }]),
      registry,
      config: defaultConfig(),
      state: new LoopState({}),
      session: testSession,
      request: testRequest,
      on: {
        beforeActionExecution: (ctx) => {
          seen.push(ctx.executables);

          return { decision: 'allow' };
        },
      },
    };

    await collect(createLoop('test-agent').execute(input, EXEC_CTX));

    expect(seen).toHaveLength(2);
    expect(seen[1]).toBe(seen[0]!);
    expect(seen[0]).toBe(registry.getSpecs());
  });

  test('beforeActionExecution hook throw blocks tool execution', async () => {
    const registry = new ExecutableRegistry([
      passthroughTool('myTool', () => 'result', 'A test tool'),
    ]);

    const onConfig: OnConfig = {
      beforeActionExecution: () => {
        throw new Error('Denied by policy');
      },
    };

    const exe = createLoop('test-agent');
    const input: LoopInput = {
      model: createToolUseModel(),
      spine: spineOf([{ role: 'user', content: [{ type: 'text', text: 'Hello' }] }]),
      registry,
      config: defaultConfig(),
      state: new LoopState({}),
      session: testSession,
      request: testRequest,
      on: onConfig,
    };

    const events: Array<{ type: string }> = await collect(exe.execute(input, EXEC_CTX));

    const failedEvents = events.filter((e) => e.type === 'execution.failed');
    expect(failedEvents.length).toBeGreaterThanOrEqual(1);

    const hookErrors = events.filter((e) => e.type === 'execution.progress' && (e as Record<string, unknown>).message === 'hook error');
    expect(hookErrors.length).toBeGreaterThanOrEqual(1);
  });

  test('beforeActionExecution receives the model\'s call', async () => {
    let hookCalled = false;
    const registry = new ExecutableRegistry([
      passthroughTool('myTool', () => 'result', 'A test tool'),
    ]);

    const onConfig: OnConfig = {
      beforeActionExecution: (_ctx, { action }) => {
        hookCalled = true;
        expect(action.name).toBe('myTool');

        return { decision: 'allow' };
      },
    };

    const exe = createLoop('test-agent');
    const input: LoopInput = {
      model: createToolUseModel(),
      spine: spineOf([{ role: 'user', content: [{ type: 'text', text: 'Hello' }] }]),
      registry,
      config: defaultConfig(),
      state: new LoopState({}),
      session: testSession,
      request: testRequest,
      on: onConfig,
    };

    await collect(exe.execute(input, EXEC_CTX));

    expect(hookCalled).toBe(true);
  });
});

describe('resolveActionBatch', () => {
  function makeResolveCtx(overrides?: Partial<Omit<ResolveContext, 'spine' | 'records'>>): ResolveContext {
    const registry = new ExecutableRegistry([
      passthroughTool('myTool', () => 'result'),
      createExecutable({
        name: 'needs_human',
        kind: 'action',
        description: 'Pause and hand off to a human operator.',
        schema: z.object({ reason: z.string(), userMessage: z.string().optional() }),
        suspend: {
          willSuspend: (input: unknown) => ({
            mode: 'defer' as const,
            value: (input as { userMessage?: string }).userMessage ?? (input as { reason?: string }).reason ?? 'Please hold',
          }),
        },
        execute: async (_input: unknown) => {
          return (_input as { userMessage?: string }).userMessage ?? (_input as { reason?: string }).reason ?? 'Please hold';
        },
      }),
    ]);
    return {
      registry,
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      spine: createSpine(),
      ctx: STUB_CTX,
      ...overrides,
    };
  }

  test('beforeActionExecution hook throw rejects tool with error result', async () => {
    const rctx = makeResolveCtx({
      hooks: {
        beforeActionExecution: () => { throw new Error('Blocked'); },
      },
    });

    const batch = await resolveActionBatch([{ name: 'myTool', id: 'tu-1', input: {} }], rctx);

    if (batch.kind !== 'continue') {
      throw new Error(`expected continue batch, got ${batch.kind}`);
    }
    expect(batch.plans).toHaveLength(0);
    expect(batch.results).toHaveLength(1);
    expect(batch.results[0]!.status).toBe('error');
    expect(batch.results[0]!.actionId).toBe('tu-1');
    expect(codeOf(batch.results[0]!)).toBe(CoreErrors.HOOK_ERROR.code);
  });

  test('needs_human first in batch: sibling plan dropped, sibling tool does NOT run', async () => {
    let sideEffectRan = false;
    const rctx = makeResolveCtx({
      registry: new ExecutableRegistry([
        passthroughTool('sideEffectTool', () => { sideEffectRan = true; return 'ok'; }, 'side effect'),
        createExecutable({
          name: 'needs_human',
          kind: 'action',
          description: 'handoff',
          schema: z.object({ reason: z.string(), userMessage: z.string().optional() }),
          suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'Please hold' }) },
          execute: async (_input: unknown) => 'Please hold',
        }),
      ]),
    });

    const actions: RecordedAction[] = [
      { id: 'tu-nh', name: 'needs_human', input: { reason: 'stop', userMessage: 'Please hold' } },
      { id: 'tu-side', name: 'sideEffectTool', input: {} },
    ];

    const batch = await resolveActionBatch(actions, rctx);

    expect(batch.kind).toBe('defer');
    if (batch.kind !== 'defer') {
      throw new Error('expected defer batch');
    }
    expect(batch.decision.mode).toBe('defer');
    expect(batch.plan.action.name).toBe('needs_human');
    // sideEffectTool is in batch.results as an abort result (was resolved before needs_human detection)
    const abortResult = batch.results.find((r) => r.actionId === 'tu-side');
    expect(abortResult).toBeDefined();
    expect(abortResult!.status).toBe('error');
    expect(codeOf(abortResult!)).toBe(CoreErrors.SUSPENDED.code);
    // The tool was never actually executed (side effect did not run)
    expect(sideEffectRan).toBe(false);
  });

  test('needs_human last in batch: sibling plan dropped, sibling tool does NOT run', async () => {
    let sideEffectRan = false;
    const rctx = makeResolveCtx({
      registry: new ExecutableRegistry([
        passthroughTool('sideEffectTool', () => { sideEffectRan = true; return 'ok'; }, 'side effect'),
        createExecutable({
          name: 'needs_human',
          kind: 'action',
          description: 'handoff',
          schema: z.object({ reason: z.string(), userMessage: z.string().optional() }),
          suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'Please hold' }) },
          execute: async (_input: unknown) => 'Please hold',
        }),
      ]),
    });

    const actions: RecordedAction[] = [
      { id: 'tu-side', name: 'sideEffectTool', input: {} },
      { id: 'tu-nh', name: 'needs_human', input: { reason: 'stop', userMessage: 'Please hold' } },
    ];

    const batch = await resolveActionBatch(actions, rctx);

    expect(batch.kind).toBe('defer');
    if (batch.kind !== 'defer') {
      throw new Error('expected defer batch');
    }
    expect(batch.plan.action.name).toBe('needs_human');
    const abortResult = batch.results.find((r) => r.actionId === 'tu-side');
    expect(abortResult).toBeDefined();
    expect(abortResult!.status).toBe('error');
    // The tool was never actually executed
    expect(sideEffectRan).toBe(false);
  });

  test('needs_human in mixed batch: defer kind, abort result for orphaned sibling', async () => {
    const rctx = makeResolveCtx();
    const actions: RecordedAction[] = [
      { id: 'tu-1', name: 'myTool', input: {} },
      { id: 'tu-nh', name: 'needs_human', input: { reason: 'help', userMessage: 'Please hold' } },
    ];

    const batch = await resolveActionBatch(actions, rctx);

    expect(batch.kind).toBe('defer');
    if (batch.kind !== 'defer') {
      throw new Error('expected defer batch');
    }
    expect(batch.plan.action.name).toBe('needs_human'); // only the needs_human plan survives
    expect(batch.results).toHaveLength(1); // abort result for myTool (orphaned sibling)
    expect(batch.results[0]!.actionId).toBe('tu-1');
    expect(batch.results[0]!.status).toBe('error');
    expect(codeOf(batch.results[0]!)).toBe(CoreErrors.SUSPENDED.code);
  });

  test('needs_human alone: defer kind, single plan, no results', async () => {
    const rctx = makeResolveCtx();
    const batch = await resolveActionBatch([{ name: 'needs_human', id: 'tu-nh', input: { reason: 'need help', userMessage: 'Please hold' } }], rctx);

    expect(batch.kind).toBe('defer');
    if (batch.kind !== 'defer') {
      throw new Error('expected defer batch');
    }
    expect(batch.plan.action.name).toBe('needs_human');
    expect(batch.results).toHaveLength(0); // no sibling tools to abort
  });
});

describe('resolveActionBatch — approval', () => {
  function approvalTool(name: string) {
    return createExecutable({
      name,
      kind: 'action',
      description: 'asks for approval',
      schema: z.object({}).passthrough(),
      suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: `${name}?` }), approved: () => true },
      execute: () => 'ok',
    });
  }

  function plain(name: string) {
    return createExecutable({ name, kind: 'action', description: 'runs', schema: z.object({}).passthrough(), execute: () => 'ok' });
  }

  function resolveCtxOver(registry: ExecutableRegistry): ResolveContext {
    return {
      registry,
      config: { budget: { maxIterations: 10, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: {} as ResolveContext['hookCtx'],
      spine: createSpine(),
      ctx: {
        executionId: 'test-exec',
        producer: { id: 'loop:test', kind: 'turn', name: 'test' },
        progress: () => ({ type: 'execution.progress', executionId: 'test-exec', timestamp: Date.now(), producer: { id: 'loop:test', kind: 'turn', name: 'test' }, message: '' }),
      } as unknown as ResolveContext['ctx'],
    };
  }

  test('two gated calls around an ungated one resolve to one approval batch: both gated, the ungated one run beside them, nothing aborted', async () => {
    const calls = [['gate_a', 'A'], ['plain', 'C'], ['gate_b', 'B']] as const;
    const batch = await resolveActionBatch(calls.map(([name, id]) => ({ id, name, input: {} })), resolveCtxOver(new ExecutableRegistry([approvalTool('gate_a'), plain('plain'), approvalTool('gate_b')])));

    if (batch.kind !== 'approval') {
      throw new Error(`expected an approval batch, got ${batch.kind}`);
    }

    expect(batch.gated.map((plan) => plan.action.id)).toEqual(['A', 'B']);
    expect(batch.plans.map((plan) => plan.action.id)).toEqual(['C']);
    expect(batch.gated.map((plan) => plan.decision)).toEqual([{ mode: 'immediate', value: 'gate_a?' }, { mode: 'immediate', value: 'gate_b?' }]);
    expect(batch.results).toEqual([]);
  });
});

describe('resolveAction — parsed input threading', () => {
  test('resolveActionBatch plan.input carries the schema-parsed value with defaults applied', async () => {
    const registry = new ExecutableRegistry([
      createExecutable({
        name: 'myTool',
        kind: 'action',
        description: 'test tool',
        schema: z.object({ x: z.number().default(5) }),
        execute: () => 'result',
      }),
    ]);

    const rctx: ResolveContext = {
      registry,
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      spine: createSpine(),
      ctx: STUB_CTX,
    };

    const batch = await resolveActionBatch([{ name: 'myTool', id: 'tu-1', input: {} }], rctx);

    expect(batch.kind).toBe('continue');
    if (batch.kind !== 'continue') {
      throw new Error('expected continue batch');
    }
    expect(batch.plans[0]!.input).toEqual({ x: 5 });
    // The original tool_use block is left untouched -- only the plan's input is normalized.
    expect(batch.plans[0]!.action.input).toEqual({});
  });

  test('executeActionPlans calls execute() with the schema-defaulted/transformed input, not the raw toolUse.input', async () => {
    let received: unknown;
    const executable = createExecutable({
      name: 'myTool',
      kind: 'action',
      description: 'test tool',
      schema: z.object({ x: z.number().default(5), name: z.string().transform((s) => s.toUpperCase()) }),
      // .transform() can't be represented as JSON Schema (createExecutable's normal
      // derivation path); supply a stub so construction doesn't throw -- irrelevant here,
      // since this test only exercises input parsing, not schema advertisement.
      rawJsonSchema: { type: 'object' },
      execute: (input: unknown) => { received = input; return 'ok'; },
    });

    const rctx: ResolveContext = {
      registry: new ExecutableRegistry([executable]),
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      spine: createSpine(),
      ctx: STUB_CTX,
    };

    const batch = await resolveActionBatch([{ name: 'myTool', id: 'tu-1', input: { name: 'ada' } }], rctx);
    if (batch.kind !== 'continue') {
      throw new Error('expected continue batch');
    }

    const options: ExecuteActionPlansOptions = {
      plans: batch.plans,
      config: rctx.config,
      state: rctx.state,
      hooks: undefined,
      hookCtx: rctx.hookCtx,
      ctx: rctx.ctx,
    };
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      next = await gen.next();
    }

    expect(received).toEqual({ x: 5, name: 'ADA' });
  });

  test('willSuspend receives the schema-defaulted input, not raw toolUse.input', async () => {
    let receivedByWillSuspend: unknown;
    const executable = createExecutable({
      name: 'gatedTool',
      kind: 'action',
      description: 'test tool',
      schema: z.object({ approvalRequired: z.boolean().default(true) }),
      suspend: {
        willSuspend: (input: unknown) => {
          receivedByWillSuspend = input;
          // Predicate depends on the defaulted field -- with the raw `{}` input,
          // `approvalRequired` would be `undefined` (falsy) and this would never suspend.
          return (input as { approvalRequired: boolean }).approvalRequired
            ? { mode: 'immediate' as const }
            : false;
        },
      },
      execute: () => 'result',
    });

    const rctx: ResolveContext = {
      registry: new ExecutableRegistry([executable]),
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      spine: createSpine(),
      ctx: STUB_CTX,
    };

    const batch = await resolveActionBatch([{ name: 'gatedTool', id: 'tu-1', input: {} }], rctx);

    expect(receivedByWillSuspend).toEqual({ approvalRequired: true });
    expect(batch.kind).toBe('approval');
  });
});

describe('resolveActionBatch — willSuspend error handling', () => {
  function makeResolveCtx(overrides?: Partial<Omit<ResolveContext, 'spine' | 'records'>>): ResolveContext {
    return {
      registry: new ExecutableRegistry([]),
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      spine: createSpine(),
      ctx: STUB_CTX,
      ...overrides,
    };
  }

  test('willSuspend throws synchronously: tool rejected with HOOK_ERROR, no UNHANDLED escape, batch continues', async () => {
    const registry = new ExecutableRegistry([
      createExecutable({
        name: 'risky_action',
        kind: 'action',
        description: 'suspend directive that throws',
        schema: z.object({}).passthrough(),
        suspend: {
          willSuspend: () => { throw new Error('willSuspend boom'); },
        },
        execute: () => 'should not run',
      }),
    ]);
    const rctx = makeResolveCtx({ registry });

    const batch = await resolveActionBatch(
      [{ name: 'risky_action', id: 'tu-1', input: {} }],
      rctx,
    );

    // Fails closed: rejected as a normal batch (not an anonymous UNHANDLED escape),
    // and no suspend plan is captured.
    expect(batch.kind).toBe('continue');
    if (batch.kind !== 'continue') {
      throw new Error('expected continue batch');
    }
    expect(batch.plans).toHaveLength(0);
    expect(batch.results).toHaveLength(1);
    expect(batch.results[0]!.status).toBe('error');
    expect(batch.results[0]!.actionId).toBe('tu-1');
    expect(codeOf(batch.results[0]!)).toBe(CoreErrors.HOOK_ERROR.code);

    const failedEvent = batch.events.find((e) => e.type === 'execution.failed') as { error?: { code: string }; actionId?: string } | undefined;
    expect(failedEvent?.error?.code).toBe(CoreErrors.HOOK_ERROR.code);
    expect(failedEvent?.actionId).toBe('tu-1');

    const [hookErrorEvent] = progressEvents(batch.events, 'hook error');
    expect(hookErrorEvent).toBeDefined();
    expect(hookErrorEvent!.details!.hookPoint).toBe('willSuspend');
    expect(hookErrorEvent!.details!.reason).toBe('error');
  });

  test('willSuspend hangs past hookTimeoutMs: tool rejected with HOOK_TIMEOUT (fail closed), tool body never runs', async () => {
    let toolExecuted = false;
    const registry = new ExecutableRegistry([
      createExecutable({
        name: 'slow_gate',
        kind: 'action',
        description: 'suspend directive that never resolves',
        schema: z.object({}).passthrough(),
        suspend: {
          willSuspend: () => new Promise<never>(() => { /* never resolves */ }),
        },
        execute: () => { toolExecuted = true; return 'ran'; },
      }),
    ]);
    const rctx = makeResolveCtx({
      registry,
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
        hookTimeoutMs: 50,
      },
    });

    const batch = await resolveActionBatch(
      [{ name: 'slow_gate', id: 'tu-1', input: {} }],
      rctx,
    );

    expect(toolExecuted).toBe(false);
    expect(batch.kind).toBe('continue');
    if (batch.kind !== 'continue') {
      throw new Error('expected continue batch');
    }
    expect(batch.plans).toHaveLength(0);
    expect(batch.results[0]!.status).toBe('error');
    expect(codeOf(batch.results[0]!)).toBe(CoreErrors.HOOK_TIMEOUT.code);

    const [hookErrorEvent] = progressEvents(batch.events, 'hook error');
    expect(hookErrorEvent).toBeDefined();
    expect(hookErrorEvent!.details!.hookPoint).toBe('willSuspend');
    expect(hookErrorEvent!.details!.reason).toBe('timeout');
    expect(hookErrorEvent!.details!.code).toBe(CoreErrors.HOOK_TIMEOUT.code);
  }, 2_000);
});

describe('hook timeout enforcement', () => {
  function makeResolveCtx(overrides?: Partial<Omit<ResolveContext, 'spine' | 'records'>>): ResolveContext {
    const registry = new ExecutableRegistry([
      passthroughTool('myTool', () => 'result'),
    ]);
    return {
      registry,
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      spine: createSpine(),
      ctx: STUB_CTX,
      ...overrides,
    };
  }

  test('hanging beforeActionExecution: hook-error event emitted and tool not executed', async () => {
    let toolExecuted = false;
    const registry = new ExecutableRegistry([
      passthroughTool('myTool', () => { toolExecuted = true; return 'result'; }),
    ]);

    const rctx = makeResolveCtx({
      registry,
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
        hookTimeoutMs: 50,
      },
      hooks: {
        beforeActionExecution: () => new Promise<never>(() => { /* intentionally never resolves */ }),
      },
    });

    const batch = await resolveActionBatch(
      [{ name: 'myTool', id: 'tu-1', input: {} }],
      rctx,
    );

    // Tool must not execute (fail closed)
    expect(toolExecuted).toBe(false);
    if (batch.kind !== 'continue') {
      throw new Error('expected continue batch');
    }
    expect(batch.plans).toHaveLength(0);
    expect(batch.results).toHaveLength(1);
    expect(batch.results[0]!.status).toBe('error');

    // Hook-error event must be emitted, attributed to beforeActionExecution.
    const hookErrors = progressEvents(batch.events, 'hook error');
    expect(hookErrors.length).toBeGreaterThanOrEqual(1);
    const details = hookErrors[0]!.details!;
    expect(details.hookPoint).toBe('beforeActionExecution');
    expect(details.reason).toBe('timeout');
    // The hook's own timer fired (not a parent cancel), so this is HOOK_TIMEOUT, not HOOK_ERROR.
    expect(details.code).toBe(CoreErrors.HOOK_TIMEOUT.code);
  }, 2_000);

  test('parent cancel during beforeActionExecution: tool rejected with CANCELLED, not HOOK_ERROR', async () => {
    const controller = new AbortController();
    const registry = new ExecutableRegistry([
      passthroughTool('myTool', () => 'result'),
    ]);

    const rctx = makeResolveCtx({
      registry,
      hooks: {
        beforeActionExecution: () => new Promise<never>(() => { /* never resolves on its own */ }),
      },
      ctx: { ...STUB_CTX, signal: controller.signal } as ResolveContext['ctx'],
    });

    const batchPromise = resolveActionBatch(
      [{ name: 'myTool', id: 'tu-1', input: {} }],
      rctx,
    );
    controller.abort('CANCELLED');
    const batch = await batchPromise;

    const failedEvent = batch.events.find((e) => e.type === 'execution.failed') as { error?: { code: string } } | undefined;
    expect(failedEvent?.error?.code).toBe('CANCELLED');
    expect(batch.results[0]!.status).toBe('error');
    expect(codeOf(batch.results[0]!)).toBe(CoreErrors.CANCELLED.code);

    const [hookError] = progressEvents(batch.events, 'hook error');
    const details = hookError!.details!;
    expect(details.code).toBe('CANCELLED');
    expect(details.reason).toBe('cancelled');
  });

  test('hanging afterActionExecution: hook-error event emitted and result unchanged', async () => {
    const config: LoopConfig = {
      budget: { maxIterations: 10, maxDurationMs: 60_000 },
      stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      hookTimeoutMs: 50,
    };

    const executable = passthroughTool('myTool', () => 'original-result');

    const options: ExecuteActionPlansOptions = {
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable }],
      config,
      state: new LoopState({}),
      hooks: {
        afterActionExecution: () => new Promise<never>(() => { /* intentionally never resolves */ }),
      },
      hookCtx: TEST_HOOK_CTX,
      ctx: STUB_CTX,
    };

    const events: Array<{ type: string; message?: string }> = [];
    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      events.push(next.value as { type: string; message?: string });
      next = await gen.next();
    }

    // Original result must be preserved (not transformed)
    expect(results).toHaveLength(1);
    expect(results[0]!.status).toBe('success');
    expect(results[0]!.output).toBe('original-result');

    // Hook-error event must be emitted, attributed to afterActionExecution.
    const hookErrors = events.filter(
      (e) => e.type === 'execution.progress' && e.message === 'hook error',
    ) as Array<{ details?: Record<string, unknown> }>;
    expect(hookErrors.length).toBeGreaterThanOrEqual(1);
    expect(hookErrors[0]!.details!.hookPoint).toBe('afterActionExecution');
    expect(hookErrors[0]!.details!.reason).toBe('timeout');
  }, 2_000);

  test('synchronously-throwing afterActionExecution: reported and result unchanged', async () => {
    const executable = passthroughTool('myTool', () => 'original-result');

    const options: ExecuteActionPlansOptions = {
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable }],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: {
        afterActionExecution: () => { throw new Error('after boom'); },
      },
      hookCtx: TEST_HOOK_CTX,
      ctx: STUB_CTX,
    };

    const events: Array<{ type: string; message?: string; details?: Record<string, unknown> }> = [];
    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      events.push(next.value as { type: string; message?: string; details?: Record<string, unknown> });
      next = await gen.next();
    }

    expect(results).toHaveLength(1);
    expect(results[0]!.status).toBe('success');
    expect(results[0]!.output).toBe('original-result');

    const hookErrors = events.filter((e) => e.type === 'execution.progress' && e.message === 'hook error');
    expect(hookErrors.length).toBeGreaterThanOrEqual(1);
    expect(hookErrors[0]!.details!.hookPoint).toBe('afterActionExecution');
    expect(hookErrors[0]!.details!.reason).toBe('error');
  });

  test('hookTimeoutMs unset: beforeActionExecution and afterActionExecution still run', async () => {
    let beforeCalled = false;
    let afterCalled = false;

    const registry = new ExecutableRegistry([
      passthroughTool('myTool', () => 'ok'),
    ]);

    const rctx = makeResolveCtx({
      registry,
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
        // hookTimeoutMs intentionally absent
      },
      hooks: {
        beforeActionExecution: () => { beforeCalled = true; return { decision: 'allow' }; },
      },
    });

    const batch = await resolveActionBatch(
      [{ name: 'myTool', id: 'tu-1', input: {} }],
      rctx,
    );

    expect(beforeCalled).toBe(true);
    if (batch.kind !== 'continue') {
      throw new Error('expected continue batch');
    }
    expect(batch.plans).toHaveLength(1);

    // afterActionExecution called without timeout
    const executable = passthroughTool('myTool', () => 'ok');

    const opts: ExecuteActionPlansOptions = {
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable }],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: {
        afterActionExecution: () => { afterCalled = true; },
      },
      hookCtx: TEST_HOOK_CTX,
      ctx: STUB_CTX,
    };
    const gen = executeActionPlans(opts);
    let next = await gen.next();
    while (!next.done) {
      next = await gen.next();
    }

    expect(afterCalled).toBe(true);
  });
});

describe('parent cancellation propagation', () => {
  function makeCtx(overrides?: Record<string, unknown>): ExecuteActionPlansOptions['ctx'] {
    return { ...STUB_CTX, ...overrides } as unknown as ExecuteActionPlansOptions['ctx'];
  }

  function cooperativeTool(): ReturnType<typeof createExecutable> {
    return createExecutable({
      name: 'myTool',
      kind: 'action', description: 'test tool', schema: z.object({}).passthrough(),
      execute: (_input, ctx) => {
      return new Promise((_resolve, reject) => {
        if (ctx.signal?.aborted) {
          reject(CoreErrors.CANCELLED.create('aborted'));
          return;
        }
        ctx.signal?.addEventListener('abort', () => {
          reject(CoreErrors.CANCELLED.create('aborted'));
        }, { once: true });
      });
    },
    });
  }

  function hangingTool(): ReturnType<typeof createExecutable> {
    return createExecutable({
      name: 'myTool',
      kind: 'action',
      description: 'test tool',
      schema: z.object({}).passthrough(),
      stream: async function* (): AsyncGenerator<never> {
        await new Promise<void>(() => { /* never resolves */ });
      },
    });
  }

  async function failureEventsOf(gen: AsyncGenerator<unknown, unknown>): Promise<RuntimeEventLike[]> {
    const events: RuntimeEventLike[] = [];
    let next = await gen.next();
    while (!next.done) {
      events.push(next.value as RuntimeEventLike);
      next = await gen.next();
    }
    return events;
  }

  type RuntimeEventLike = { type: string; actionId?: string; error?: { code: string; message: string } };

  test('parent abort terminates an in-flight tool with no actionTimeoutMs configured', async () => {
    const parentController = new AbortController();
    const executable = cooperativeTool();

    const options: ExecuteActionPlansOptions = {
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable }],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: makeCtx({ signal: parentController.signal }),
    };
    const gen = executeActionPlans(options);
    setTimeout(() => parentController.abort(), 20);
    const events = await failureEventsOf(gen);

    const failed = events.find((e) => e.type === 'execution.failed');
    expect(failed).toBeDefined();
    expect(failed!.error!.code).toBe(CoreErrors.CANCELLED.code);
  }, 2_000);

  test('parent abort terminates an in-flight tool before its actionTimeoutMs elapses', async () => {
    const parentController = new AbortController();
    const executable = hangingTool();

    const options: ExecuteActionPlansOptions = {
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable }],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
        actionTimeoutMs: 5_000,
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: makeCtx({ signal: parentController.signal }),
    };
    const gen = executeActionPlans(options);
    setTimeout(() => parentController.abort(), 20);
    const events = await failureEventsOf(gen);

    const failed = events.find((e) => e.type === 'execution.failed');
    expect(failed).toBeDefined();
    // actionTimeoutMs is configured here, so this abort is classified by runChild's
    // classifyAbort (see with-tool-timeout.ts), unlike the no-timeout test above where
    // CANCELLED comes straight from the tool's own reject — both converge on the same code.
    expect(failed!.error!.code).toBe(CoreErrors.CANCELLED.code);
  }, 2_000);

  test('parent abort cuts off an untimed tool that ignores its signal, yielding CANCELLED and a tool result', async () => {
    const parentController = new AbortController();

    const options: ExecuteActionPlansOptions = {
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable: hangingTool() }],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: makeCtx({ signal: parentController.signal }),
    };
    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    setTimeout(() => parentController.abort(), 20);
    const events: RuntimeEventLike[] = [];
    let next = await gen.next();

    while (!next.done) {
      events.push(next.value as RuntimeEventLike);
      next = await gen.next();
    }

    const failed = events.find((e) => e.type === 'execution.failed');
    expect(failed!.error!.code).toBe(CoreErrors.CANCELLED.code);
    expect(results).toHaveLength(1);
  }, 2_000);

  test('a tool with actionTimeoutMs still times out independently when no parent abort fires', async () => {
    const executable = hangingTool();

    const options: ExecuteActionPlansOptions = {
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable }],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
        actionTimeoutMs: 50,
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: makeCtx(),
    };
    const gen = executeActionPlans(options);
    const events = await failureEventsOf(gen);

    const failed = events.find((e) => e.type === 'execution.failed');
    expect(failed).toBeDefined();
    expect(failed!.error!.code).toBe(CoreErrors.ACTION_TIMEOUT.code);
    expect(failed!.actionId).toBe('tu-1');
  }, 2_000);

  test('a per-tool timeoutMs wins over the global actionTimeoutMs: a call inside its own timeout completes', async () => {
    const executable = createExecutable({
      name: 'myTool', kind: 'action', description: 'test tool', schema: z.object({}).passthrough(), timeoutMs: 500,
      execute: async () => {
        await new Promise((resolve) => { setTimeout(resolve, 50); });
        return 'done';
      },
    });
    const results: Answer[] = [];

    const events = await failureEventsOf(executeActionPlans({
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable }],
      config: { budget: { maxIterations: 10, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 }, actionTimeoutMs: 10 },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: makeCtx(),
      results,
    }));

    expect(events.filter((e) => e.type === 'execution.failed')).toEqual([]);
    expect(results).toMatchObject([{ actionId: 'tu-1', status: 'success' }]);
  }, 2_000);

  test('the signal a tool is handed aborts at its timeout', async () => {
    let handed: AbortSignal | undefined;
    const executable = createExecutable({
      name: 'myTool', kind: 'action', description: 'test tool', schema: z.object({}).passthrough(),
      execute: (_input, ctx) => {
        handed = ctx.signal;
        return new Promise(() => { });
      },
    });

    await failureEventsOf(executeActionPlans({
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable }],
      config: { budget: { maxIterations: 10, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 }, actionTimeoutMs: 20 },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: makeCtx(),
    }));

    expect(handed?.aborted).toBe(true);
  }, 2_000);

  test('a cancelled tool that is not idempotent gets an interrupted result: outcome unknown, not run again', async () => {
    const parentController = new AbortController();

    const options: ExecuteActionPlansOptions = {
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable: hangingTool() }],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: makeCtx({ signal: parentController.signal }),
    };
    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    setTimeout(() => parentController.abort(), 20);
    let next = await gen.next();

    while (!next.done) {
      next = await gen.next();
    }

    const [result] = results;
    expect(result).toEqual({ actionId: 'tu-1', status: 'error', output: { code: CoreErrors.ACTION_OUTCOME_UNKNOWN.code, message: 'Action "myTool" was interrupted: the call was cancelled before it returned a result. Its outcome is unknown, and it was not run again.' } });
  }, 2_000);

  test('a timed-out tool that is not idempotent gets an interrupted result; an idempotent one keeps the plain timeout', async () => {
    async function timeOut(executable: ReturnType<typeof createExecutable>): Promise<string | undefined> {
      const results: Answer[] = [];
      const gen = executeActionPlans({
        plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable }],
        config: {
          budget: { maxIterations: 10, maxDurationMs: 60_000 },
          stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
          actionTimeoutMs: 30,
        },
        state: new LoopState({}),
        hooks: undefined,
        hookCtx: TEST_HOOK_CTX,
        ctx: makeCtx(),
        results,
      });
      let next = await gen.next();

      while (!next.done) {
        next = await gen.next();
      }

      return codeOf(results[0]!);
    }

    expect(await timeOut(hangingTool())).toBe(CoreErrors.ACTION_OUTCOME_UNKNOWN.code);
    expect(await timeOut(createExecutable({ name: 'myTool', kind: 'action', description: 'test tool', schema: z.object({}).passthrough(), idempotent: true, stream: async function* (): AsyncGenerator<never> { await new Promise<void>(() => { }); } }))).toBe(CoreErrors.ACTION_TIMEOUT.code);
  }, 5_000);

  test('a nested child terminal as the last event before a timeout still yields a tool result', async () => {
    const subAgentLikeTool = createExecutable({
      name: 'myTool',
      kind: 'action',
      description: 'test tool',
      schema: z.object({}).passthrough(),
      stream: async function* (): AsyncGenerator<RuntimeEvent> {
        yield {
          type: 'execution.completed',
          executionId: 'child-exec',
          timestamp: Date.now(),
          producer: { id: 'loop:child', kind: 'turn', name: 'child' },
          result: 'child done',
        };
        await new Promise<void>(() => { /* never resolves */ });
      },
    });

    const options: ExecuteActionPlansOptions = {
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable: subAgentLikeTool }],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
        actionTimeoutMs: 50,
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: makeCtx(),
    };
    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    let next = await gen.next();

    while (!next.done) {
      next = await gen.next();
    }

    expect(results).toHaveLength(1);
    expect(results[0]!.actionId).toBe('tu-1');
    expect(results[0]!.status).toBe('error');
  }, 2_000);

  test('a synthesized tool timeout failure is local to the loop that ran the tool', async () => {
    const options: ExecuteActionPlansOptions = {
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable: hangingTool() }],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
        actionTimeoutMs: 30,
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: makeCtx(),
    };

    const events = await failureEventsOf(executeActionPlans(options));
    const failed = events.find((e) => e.type === 'execution.failed') as unknown as Parameters<typeof isLocalEvent>[0];

    expect(isLocalEvent(failed, EXEC_CTX)).toBe(true);
  }, 2_000);

  test('parent abort cancels all in-flight parallel tool plans', async () => {
    const parentController = new AbortController();
    const executableA = cooperativeTool();
    const executableB = cooperativeTool();

    const options: ExecuteActionPlansOptions = {
      plans: [
        { action: { name: 'myTool', id: 'tu-1', input: {} }, executable: executableA },
        { action: { name: 'myTool', id: 'tu-2', input: {} }, executable: executableB },
      ],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: makeCtx({ signal: parentController.signal }),
    };
    const gen = executeActionPlans(options);
    setTimeout(() => parentController.abort(), 20);
    const events = await failureEventsOf(gen);

    const failures = events.filter((e) => e.type === 'execution.failed');
    expect(failures).toHaveLength(2);
    expect(failures.every((f) => f.error!.code === CoreErrors.CANCELLED.code)).toBe(true);
  }, 2_000);
});

describe('outputSchema validation — integration (createExecutable + executeActionPlans)', () => {
  function makeExecOptions(overrides?: Partial<ExecuteActionPlansOptions>): ExecuteActionPlansOptions {
    return {
      plans: [],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: STUB_CTX,
      ...overrides,
    };
  }

  test('a batch thrown out of answers every plan it was given: the settled call with its result, unsettled side effects as interrupted, unsettled idempotent calls as plain errors', async () => {
    const bad = createExecutable({ name: 'bad', kind: 'action', description: 'its result is refused by the reducer', execute: async () => 'ok' });
    const slowEffect = createExecutable({ name: 'slowEffect', kind: 'action', description: 'side effect', execute: () => new Promise<string>((resolve) => setTimeout(() => resolve('late'), 200)) });
    const slowRead = createExecutable({ name: 'slowRead', kind: 'action', description: 'read', idempotent: true, execute: () => new Promise<string>((resolve) => setTimeout(() => resolve('late'), 200)) });
    const results: Answer[] = [];
    const options = makeExecOptions({
      state: new LoopState<Record<string, unknown>, ExecutedAction>({}, function (state, action) {
        if (action.actionName === 'bad') {
          throw new Error('reducer refused');
        }

        return state;
      }),
      plans: [
        { action: { name: 'bad', id: 'tu-bad', input: {} }, executable: bad },
        { action: { name: 'slowEffect', id: 'tu-effect', input: {} }, executable: slowEffect },
        { action: { name: 'slowRead', id: 'tu-read', input: {} }, executable: slowRead },
      ],
      results,
    });

    const gen = executeActionPlans(options);
    let next = await gen.next();

    await expect((async () => {
      while (!next.done) {
        next = await gen.next();
      }
    })()).rejects.toThrow('reducer refused');

    expect(results.map((result) => [result.actionId, result.status])).toEqual([['tu-bad', 'success'], ['tu-effect', 'error'], ['tu-read', 'error']]);
    expect(results.map(codeOf)).toEqual([undefined, CoreErrors.ACTION_OUTCOME_UNKNOWN.code, CoreErrors.CANCELLED.code]);
  });

  test('valid output passes validation and produces success tool_result', async () => {
    const tools = [createExecutable({
      name: 'myTool',
      kind: 'action',
      description: 'test',
      outputSchema: z.object({ count: z.number() }),
      execute: async () => ({ count: 42 }),
    })];

    const options = makeExecOptions({
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable: tools[0]! }],
    });

    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      next = await gen.next();
    }

    expect(results).toHaveLength(1);
    expect(results[0]!.status).toBe('success');
  });

  test('absent outputSchema: no validation performed, tool succeeds', async () => {
    const tools = [createExecutable({
      name: 'myTool',
      kind: 'action',
      description: 'test',
      execute: async () => 'whatever',
    })];

    const options = makeExecOptions({
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable: tools[0]! }],
    });

    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      next = await gen.next();
    }

    expect(results).toHaveLength(1);
    expect(results[0]!.status).toBe('success');
  });

  test('invalid output — graceful default: emits execution.failed with OUTPUT_SCHEMA_INVALID and error tool_result', async () => {
    const tools = [createExecutable<unknown, unknown>({
      name: 'myTool',
      kind: 'action',
      description: 'test',
      outputSchema: z.object({ count: z.number() }),
      execute: async () => ({ count: 'not-a-number' }),
    })];

    const options = makeExecOptions({
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable: tools[0]! }],
    });

    const events: Array<{ type: string; error?: { code: string } }> = [];
    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      events.push(next.value as { type: string; error?: { code: string } });
      next = await gen.next();
    }

    const failedEvent = events.find((e) => e.type === 'execution.failed');
    expect(failedEvent).toBeDefined();
    expect(failedEvent!.error!.code).toBe(CoreErrors.OUTPUT_SCHEMA_INVALID.code);

    expect(results).toHaveLength(1);
    expect(results[0]!.status).toBe('error');
  });

  test('invalid output — graceful default: loop continues (no throw)', async () => {
    const tools = [createExecutable<unknown, unknown>({
      name: 'myTool',
      kind: 'action',
      description: 'test',
      outputSchema: z.object({ value: z.number() }),
      execute: async () => ({ value: 'bad' }),
    })];

    const options = makeExecOptions({
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable: tools[0]! }],
    });

    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      next = await gen.next();
    }
    // No throw — resolved normally
    expect(results).toHaveLength(1);
    expect(results[0]!.status).toBe('error');
  });

  test('null output against non-nullable outputSchema — graceful default: emits OUTPUT_SCHEMA_INVALID', async () => {
    const tools = [createExecutable({
      name: 'myTool',
      kind: 'action',
      description: 'test',
      outputSchema: z.object({ value: z.string() }),
      execute: async () => null,
    })];

    const options = makeExecOptions({
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable: tools[0]! }],
    });

    const events: Array<{ type: string; error?: { code: string } }> = [];
    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      events.push(next.value as { type: string; error?: { code: string } });
      next = await gen.next();
    }

    const failedEvent = events.find((e) => e.type === 'execution.failed');
    expect(failedEvent).toBeDefined();
    expect(failedEvent!.error!.code).toBe(CoreErrors.OUTPUT_SCHEMA_INVALID.code);

    expect(results).toHaveLength(1);
    expect(results[0]!.status).toBe('error');
  });

  test('invalid output — graceful default: afterActionExecution hook still runs (audit/redaction not skipped)', async () => {
    const tools = [createExecutable<unknown, unknown>({
      name: 'myTool',
      kind: 'action',
      description: 'test',
      outputSchema: z.object({ count: z.number() }),
      execute: async () => ({ count: 'not-a-number' }),
    })];

    let afterToolExecutionCalled = false;
    let observedResultStatus: string | undefined;

    const options = makeExecOptions({
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable: tools[0]! }],
      hooks: {
        afterActionExecution: (_ctx, outcome) => {
          afterToolExecutionCalled = true;
          observedResultStatus = outcome.answer.status;
        },
      },
    });

    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      next = await gen.next();
    }

    // Every other failure class runs afterActionExecution -- OUTPUT_SCHEMA_INVALID
    // must not be a silent exception to that contract.
    expect(afterToolExecutionCalled).toBe(true);
    expect(observedResultStatus).toBe('error');
    expect(results).toHaveLength(1);
    expect(results[0]!.status).toBe('error');
  });
});

describe('transientData accumulation', () => {
  function makeExecOptions(overrides?: Partial<ExecuteActionPlansOptions>): ExecuteActionPlansOptions {
    return {
      plans: [],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: STUB_CTX,
      ...overrides,
    };
  }

  test('transientData from a single successful tool is collected into pending, the values themselves', async () => {
    const note = { kind: 'test.note', text: 'Render as a table.' };
    const executable = createExecutable({
      name: 'myTool',
      kind: 'action',
      description: 'test tool',
      schema: z.object({}),
      execute: () => 'result',
      transientData: [note],
    });

    const pending: unknown[] = [];
    const options = makeExecOptions({
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable }],
      pending,
    });
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      next = await gen.next();
    }

    expect(pending).toEqual([note]);
    expect(pending[0]).toBe(note);
  });

  test('transientData from parallel tools accumulates in pending', async () => {
    const exe1 = createExecutable({
      name: 'tool1',
      kind: 'action', description: 'tool1', schema: z.object({}),
      execute: () => 'r1',
      transientData: ['Guidance from tool1'],
    });
    const exe2 = createExecutable({
      name: 'tool2',
      kind: 'action', description: 'tool2', schema: z.object({}),
      execute: () => 'r2',
      transientData: ['Guidance from tool2'],
    });

    const pending: unknown[] = [];
    const options = makeExecOptions({
      plans: [
        { action: { name: 'tool1', id: 'tu-1', input: {} }, executable: exe1 },
        { action: { name: 'tool2', id: 'tu-2', input: {} }, executable: exe2 },
      ],
      pending,
    });
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      next = await gen.next();
    }

    expect(pending).toHaveLength(2);
    expect(pending).toContain('Guidance from tool1');
    expect(pending).toContain('Guidance from tool2');
  });

  test('failed tool does not contribute transientData to pending', async () => {
    const exe = createExecutable({
      name: 'failTool',
      kind: 'action',
      description: 'failing tool',
      schema: z.object({}),
      execute: () => { throw new Error('boom'); },
      transientData: ['Should not appear'],
    });

    const pending: unknown[] = [];
    const options = makeExecOptions({
      plans: [{ action: { name: 'failTool', id: 'tu-1', input: {} }, executable: exe }],
      pending,
    });
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      next = await gen.next();
    }

    expect(pending).toHaveLength(0);
  });

  test('no pending param: transientData silently ignored (no crash)', async () => {
    const exe = createExecutable({
      name: 'myTool',
      kind: 'action', description: 'test', schema: z.object({}),
      execute: () => 'result',
      transientData: ['ignored'],
    });

    const options = makeExecOptions({
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable: exe }],
      // no pending
    });

    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    let next = await gen.next();
    while (!next.done) {
      next = await gen.next();
    }
    expect(results).toHaveLength(1);
    expect(results[0]!.status).toBe('success');
  });
});

describe('parallel tool result buffering', () => {
  function makeExecOptions(overrides?: Partial<ExecuteActionPlansOptions>): ExecuteActionPlansOptions {
    return {
      plans: [],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: STUB_CTX,
      ...overrides,
    };
  }

  test('a verbose parallel tool crossing the buffer threshold behind a slower earlier tool surfaces a control.warning', async () => {
    // Simulates the sub-agent-as-tool reachable case: an earlier tool drains
    // slowly, a later tool streams a verbose sub-agent's worth of events.
    // merge's backpressure caps the later tool's unread buffer and this
    // must surface as an observable control.warning, not a silent cap.
    const slowTool = createExecutable({
      name: 'slowTool',
      kind: 'action',
      description: 'slow',
      schema: z.object({}),
      stream: async function* (): AsyncGenerator<never> {
        for (let i = 0; i < 3; ++i) {
          await new Promise((r) => setTimeout(r, 15));
          yield { type: 'execution.progress', executionId: 'slow-exec', timestamp: Date.now(), producer: { id: 'action:slowTool', kind: 'action', name: 'slowTool' }, message: `slow ${i}` } as never;
        }
      },
    });

    const verboseTool = createExecutable({
      name: 'verboseTool',
      kind: 'action',
      description: 'verbose',
      schema: z.object({}),
      stream: async function* (): AsyncGenerator<never> {
        for (let i = 0; i < 1500; ++i) {
          yield { type: 'execution.progress', executionId: 'verbose-exec', timestamp: Date.now(), producer: { id: 'action:verboseTool', kind: 'action', name: 'verboseTool' }, message: `chunk ${i}` } as never;
        }
      },
    });

    const options = makeExecOptions({
      plans: [
        { action: { name: 'slowTool', id: 'tu-1', input: {} }, executable: slowTool },
        { action: { name: 'verboseTool', id: 'tu-2', input: {} }, executable: verboseTool },
      ],
    });
    const results: Answer[] = [];
    options.results = results;
    const gen = executeActionPlans(options);
    const events: RuntimeEvent[] = [];
    let next = await gen.next();

    while (!next.done) {
      events.push(next.value);
      next = await gen.next();
    }

    expect(results).toHaveLength(2);

    const warnings = events.filter((e) => e.type === 'control.warning') as ControlWarningEvent[];
    expect(warnings.length).toBeGreaterThan(0);
    expect(warnings[0]!.guardName).toBe('outputBuffer');
    expect(warnings[0]!.message).toContain('verboseTool');
  });
});

describe('what a tool returns is recorded as JSON', () => {
  function makeExecOptions(overrides?: Partial<ExecuteActionPlansOptions>): ExecuteActionPlansOptions {
    return {
      plans: [],
      config: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      },
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: STUB_CTX,
      ...overrides,
    };
  }

  async function runOne(execute: () => Promise<unknown>, transientData?: unknown[]): Promise<{ answer: Answer; events: RuntimeEvent[]; state: LoopState<Record<string, unknown>, ExecutedAction>; carried: unknown[] }> {
    const tools = [createExecutable({ name: 'myTool', kind: 'action', description: 'test', execute, transientData })];
    const results: Answer[] = [];
    const state = new LoopState<Record<string, unknown>, ExecutedAction>({});
    const carried: unknown[] = [];
    const events = await collect(executeActionPlans(makeExecOptions({
      plans: [{ action: { name: 'myTool', id: 'tu-1', input: {} }, executable: tools[0]! }],
      results,
      state,
      pending: carried,
    })));

    return { answer: results[0]!, events, state, carried };
  }

  test('an object is recorded as its JSON round trip, a fresh value: a Date is its ISO string and an undefined field is gone', async () => {
    const returned = { at: new Date(0), skipped: undefined, rows: [1, 2] };
    const { answer } = await runOne(async () => returned);

    expect(answer).toEqual({ actionId: 'tu-1', status: 'success', output: { at: '1970-01-01T00:00:00.000Z', rows: [1, 2] } });
    expect(answer.output).not.toBe(returned);
  });

  test('an array of content blocks is recorded as that array, not read as blocks', async () => {
    const blocks: JsonValue = [{ type: 'text', text: 'see image' }, { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'abc' } }];

    expect((await runOne(async () => blocks)).answer.output).toEqual(blocks);
  });

  test('a tool that returns nothing records no output, a success and no cut', async () => {
    const { answer } = await runOne(async () => undefined);

    expect(answer).toEqual({ actionId: 'tu-1', status: 'success' });
    expect(Object.keys(answer).sort()).toEqual(['actionId', 'status']);
  });

  test('a value with no JSON form is an error answer, ACTION_OUTPUT_NOT_JSON, with one warning after the terminal, an error action and no transient data', async () => {
    const cyclic: { self?: unknown } = {};
    cyclic.self = cyclic;
    const returns: Array<[string, () => unknown]> = [['a cycle', () => cyclic], ['a bigint', () => 10n], ['a function', () => () => 1], ['a throwing toJSON', () => ({ toJSON: () => { throw new Error('no'); } })]];

    for (const [what, value] of returns) {
      const { answer, events, state, carried } = await runOne(async () => value(), ['note']);
      const terminal = events.findIndex((event) => event.type === 'execution.completed');
      const warnings = events.flatMap((event, at) => (event.type === 'control.warning' && event.guardName === 'outputNotJson' ? [at] : []));

      expect([what, answer.status, codeOf(answer)]).toEqual([what, 'error', CoreErrors.ACTION_OUTPUT_NOT_JSON.code]);
      expect(warnings).toHaveLength(1);
      expect(warnings[0]!).toBeGreaterThan(terminal);
      expect(state.snapshot().actionLog.map((action) => action.status)).toEqual(['error']);
      expect(carried).toEqual([]);
    }
  });
});

const MEGABYTE = 1024 * 1024;

describe('a tool output over the session record cap', () => {
  const CAP_CALL = { type: 'tool_use', name: 'big', toolUseId: 'tu-big', input: {} } as const;
  const OPENED: Message[] = [
    { role: 'user', content: [{ type: 'text', text: 'go' }] },
    { role: 'assistant', content: [CAP_CALL] },
  ];
  const CAP_CONFIG: LoopConfig = { budget: { maxIterations: 10, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } };

  async function writerWithCall(): Promise<SessionWriter> {
    const log = new SessionLog(memoryStore());
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const writer = (await log.open(sessionId))!.writer();

    for (const body of OPENED.flatMap((message) => bodiesOf(message))) {
      writer.append(body);
    }

    return writer;
  }

  async function runBig(execute: () => unknown, source: SpineSource, overrides: Partial<ExecuteActionPlansOptions> = {}): Promise<{ events: RuntimeEvent[]; results: Answer[] }> {
    const big = createExecutable({ name: 'big', kind: 'action', description: 'returns what it is handed', idempotent: true, execute: async () => execute() });
    const results: Answer[] = [];
    const options = {
      plans: [{ action: { id: CAP_CALL.toolUseId, name: CAP_CALL.name, input: {} }, executable: big }],
      config: CAP_CONFIG,
      state: new LoopState({}),
      hooks: undefined,
      hookCtx: TEST_HOOK_CTX,
      ctx: STUB_CTX,
      results,
      ...source,
      ...overrides,
    } as ExecuteActionPlansOptions;

    const events = await collect(executeActionPlans(options));

    return { events, results };
  }

  function capWarnings(events: readonly RuntimeEvent[]): ControlWarningEvent[] {
    return events.filter((event): event is ControlWarningEvent => event.type === 'control.warning' && event.guardName === 'outputCap');
  }

  function recordCut(kind: 'clipped' | 'dropped'): AnswerCut {
    return { kind, cap: 'record', bytes: expect.any(Number) as unknown as number, limit: MAX_RECORD_BYTES };
  }

  function nested(depth: number): JsonValue {
    let value: JsonValue = 'leaf';

    for (let i = 0; i < depth; ++i) {
      value = { next: value };
    }

    return value;
  }

  test('a string is clipped, and one outputCap warning under the loop carries the cut after the tool ends and before afterActionExecution runs', async () => {
    const records = await writerWithCall();
    const { events, results } = await runBig(() => 'x'.repeat(MAX_RECORD_BYTES), { records }, {
      hooks: { afterActionExecution: () => { throw new Error('audit sink down'); } },
    });
    const completed = events.find((event) => event.type === 'execution.completed' && event.producer.kind === 'action')!;
    const hookError = events.find((event) => event.type === 'execution.progress' && event.message === 'hook error' && event.details?.hookPoint === 'afterActionExecution')!;
    const warnings = capWarnings(events);

    expect(warnings).toHaveLength(1);
    expect(warnings[0]!.executionId).toBe('test-exec');
    expect(warnings[0]!.details).toEqual({ actionName: 'big', actionId: 'tu-big', actionExecutionId: completed.executionId, cut: recordCut('clipped') });
    expect((warnings[0]!.details!.cut as AnswerCut).bytes).toBeGreaterThan(MAX_RECORD_BYTES);
    expect(events.indexOf(completed)).toBeLessThan(events.indexOf(warnings[0]!));
    expect(events.indexOf(warnings[0]!)).toBeLessThan(events.indexOf(hookError));
    expect(results).toEqual([{ actionId: 'tu-big', status: 'success', output: 'x'.repeat(MAX_RECORD_BYTES / 2), cut: recordCut('clipped') }]);
    expect(records.entries.at(-1)!.output).toBe(results[0]!.output);
  });

  test('any other value is dropped whole, its status kept', async () => {
    const records = await writerWithCall();
    const { events, results } = await runBig(() => ({ rows: 'x'.repeat(MAX_RECORD_BYTES) }), { records });

    expect(results).toEqual([{ actionId: 'tu-big', status: 'success', cut: recordCut('dropped') }]);
    expect(records.entries.at(-1)).toMatchObject({ kind: 'answer', status: 'success', output: undefined, cut: recordCut('dropped') });
    expect(capWarnings(events)).toHaveLength(1);
  });

  test('a chatContent value is dropped whole, its words with its media', async () => {
    const image = { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'A'.repeat(MAX_RECORD_BYTES) } } as const;
    const { results } = await runBig(() => chatContent([{ type: 'text', text: 'caption' }, image]), { records: await writerWithCall() });

    expect(results).toEqual([{ actionId: 'tu-big', status: 'success', cut: recordCut('dropped') }]);
  });

  test('a thrown error over the cap keeps its code, its message clipped to the error allowance, and lands with no cut', async () => {
    const records = await writerWithCall();
    const { events, results } = await runBig(() => {
      throw new Error('"'.repeat(MAX_RECORD_BYTES));
    }, { records });

    expect(capWarnings(events)).toEqual([]);
    expect(results).toEqual([{ actionId: 'tu-big', status: 'error', output: { code: CoreErrors.UNHANDLED.code, message: '"'.repeat(ERROR_TEXT_BYTES) } }]);
    expect(records.entries.at(-1)!.output).toBe(results[0]!.output);
  });

  test('a value with no JSON form whose cause is over the cap keeps ACTION_OUTPUT_NOT_JSON', async () => {
    const records = await writerWithCall();
    const { results } = await runBig(() => ({ toJSON: () => { throw new Error('"'.repeat(MAX_RECORD_BYTES)); } }), { records });

    expect([results[0]!.status, codeOf(results[0]!), results[0]!.cut]).toEqual(['error', CoreErrors.ACTION_OUTPUT_NOT_JSON.code, undefined]);
    expect(Buffer.byteLength(((results[0]!.output as JsonObject).details as JsonObject).cause as string)).toBe(ERROR_TEXT_BYTES);
  });

  test('a string under the cap in characters but over it in bytes is clipped on whole code points and lands', async () => {
    const records = await writerWithCall();
    const { results } = await runBig(() => '€'.repeat(MAX_RECORD_BYTES / 2), { records });

    expect(results[0]).toEqual({ actionId: 'tu-big', status: 'success', output: '€'.repeat(MAX_RECORD_BYTES / 4), cut: recordCut('clipped') });
    expect(records.entries.at(-1)!.output).toBe(results[0]!.output);
  });

  test('an output under the cap is answered once, as normalized: the recorded value itself, no second answer, no warning', async () => {
    const records = await writerWithCall();
    const answered: Answer[] = [];
    const counting: SessionWriter = {
      ...records,
      answer(answer) {
        answered.push(answer);

        return records.answer(answer);
      },
    };
    const { events, results } = await runBig(() => ({ small: true }), { records: counting });

    expect(answered).toEqual([{ actionId: 'tu-big', status: 'success', output: { small: true } }]);
    expect(results[0]).toBe(answered[0]!);
    expect(records.entries.at(-1)!.output).toBe(answered[0]!.output);
    expect(capWarnings(events)).toEqual([]);
  });

  test('with no session log an output over the cap is answered whole', async () => {
    const spine = spineOf(OPENED);
    const { events, results } = await runBig(() => 'x'.repeat(MEGABYTE), { spine });

    expect(results[0]!.output).toHaveLength(MEGABYTE);
    expect(spine.entries.at(-1)!.output).toBe(results[0]!.output);
    expect(capWarnings(events)).toEqual([]);
  });

  test('a clip that ends inside a surrogate pair keeps the whole code point before it', async () => {
    const emoji = MAX_RECORD_BYTES / 4 + 1;
    const { results } = await runBig(() => '😀'.repeat(emoji), { records: await writerWithCall() });

    expect(results[0]!.output).toBe('😀'.repeat((emoji - 1) / 2));
  });

  test('an output nested past the record depth, or with a __proto__ key, is answered ACTION_OUTPUT_NOT_JSON with a warning, and the turn goes on', async () => {
    const returns: Array<[string, () => unknown]> = [['too deep', () => nested(MAX_RECORD_DEPTH + 2)], ['a __proto__ key', () => JSON.parse('{"__proto__":{"x":1}}')]];

    for (const [what, value] of returns) {
      const records = await writerWithCall();
      const { events, results } = await runBig(value, { records });
      const warnings = events.filter((event) => event.type === 'control.warning' && event.guardName === 'outputNotJson');

      expect([what, results[0]!.status, codeOf(results[0]!)]).toEqual([what, 'error', CoreErrors.ACTION_OUTPUT_NOT_JSON.code]);
      expect(records.entries.at(-1)).toMatchObject({ kind: 'answer', actionId: 'tu-big', status: 'error' });
      expect(warnings).toHaveLength(1);
    }
  });

  describe('maxOutputBytes', () => {
    function bounded(execute: () => unknown, maxOutputBytes: number) {
      return runBig(execute, { spine: spineOf(OPENED) }, { config: { ...CAP_CONFIG, maxOutputBytes } });
    }

    function resultCut(kind: 'clipped' | 'dropped', bytes: number, limit: number): AnswerCut {
      return { kind, cap: 'result', bytes, limit };
    }

    test('a string over it is clipped to it, and one under it is the same answer, with no cut', async () => {
      const over = await bounded(() => 'x'.repeat(1_000), 100);
      const under = await bounded(() => 'short', 100);

      expect(over.results[0]).toEqual({ actionId: 'tu-big', status: 'success', output: 'x'.repeat(100), cut: resultCut('clipped', 1_000, 100) });
      expect(capWarnings(over.events).map((warning) => warning.details!.cut)).toEqual([resultCut('clipped', 1_000, 100)]);
      expect(under.results[0]).toEqual({ actionId: 'tu-big', status: 'success', output: 'short' });
      expect(capWarnings(under.events)).toEqual([]);
    });

    test('it counts bytes: a string under it in characters and over it in bytes is clipped', async () => {
      const { results } = await bounded(() => 'é'.repeat(60), 100);

      expect(results[0]).toEqual({ actionId: 'tu-big', status: 'success', output: 'é'.repeat(50), cut: resultCut('clipped', 120, 100) });
    });

    test('an object over it is dropped whole, and the status stays success', async () => {
      const value = { text: 'x'.repeat(200) };
      const { results } = await bounded(() => value, 50);

      expect(results[0]).toEqual({ actionId: 'tu-big', status: 'success', cut: resultCut('dropped', JSON.stringify(value).length, 50) });
    });

    test('a chatContent value over it is dropped whole', async () => {
      const value = chatContent([{ type: 'text', text: 'x'.repeat(200) }]);
      const { results } = await bounded(() => value, 50);

      expect(results[0]).toEqual({ actionId: 'tu-big', status: 'success', cut: resultCut('dropped', JSON.stringify(value).length, 50) });
    });

    test('an error passes whole', async () => {
      const { results } = await bounded(() => { throw new Error('e'.repeat(1_000)); }, 50);

      expect(results[0]).toEqual({ actionId: 'tu-big', status: 'error', output: { code: CoreErrors.UNHANDLED.code, message: 'e'.repeat(1_000) } });
    });

    test('a clip never ends on half a surrogate pair', async () => {
      const { results } = await bounded(() => '😀'.repeat(200), 101);

      expect(results[0]!.output).toBe('😀'.repeat(25));
    });
  });

  test('maxOutputBytes bounds first and the cap is the floor under it', async () => {
    const tight = await runBig(() => 'x'.repeat(MEGABYTE), { records: await writerWithCall() }, { config: { ...CAP_CONFIG, maxOutputBytes: 50 } });

    expect(tight.results[0]).toEqual({ actionId: 'tu-big', status: 'success', output: 'x'.repeat(50), cut: { kind: 'clipped', cap: 'result', bytes: MEGABYTE, limit: 50 } });
    expect(capWarnings(tight.events)).toHaveLength(1);

    const loose = await runBig(() => 'x'.repeat(MEGABYTE), { records: await writerWithCall() }, { config: { ...CAP_CONFIG, maxOutputBytes: 2 * MAX_RECORD_BYTES } });

    // Halved from the bounded output, so a count off the tool's own length would differ; the record cap's cut replaces the bound's.
    expect(loose.results[0]).toEqual({ actionId: 'tu-big', status: 'success', output: 'x'.repeat(MAX_RECORD_BYTES / 2), cut: recordCut('clipped') });
    expect(capWarnings(loose.events).map((warning) => (warning.details!.cut as AnswerCut).cap)).toEqual(['record']);
  });
});
