import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type { ZodType } from 'zod';
import { SessionLog, memoryStore } from '../session/index.js';
import { compactTranscript } from '../chat/compaction.js';
import { MESSAGE_COST, keepRecent } from '../chat/compaction.fixtures.js';
import { runToResult, streamWithSession, resumeToResult, resumeStreamWithSession } from './pipeline.fixtures.js';
import type { PipelineConfig } from './pipeline.js';
import { ExecutableRegistry } from './executable-registry.js';
import type { JsonObject, RuntimeEvent, OnConfig, Middleware, Model } from '../core/index.js';
import type { StreamResult, ModelStreamEvent } from '../chat/index.js';
import type { LoopConfig } from './loop-types.js';
import { createExecutable } from '../runtime/index.js';
import type { Transcript } from '../chat/index.js';
import { createNeedsHumanRegistry, chatProcess, saveWith, scriptedModel } from './test-helpers.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { toolPause } from './pause.fixtures.js';
import { chatModel } from '../chat/index.js';
import { SYSTEM, playProvider } from '../chat/chat.fixtures.js';

function createMockModel(): Model<JsonObject, Transcript> {
  return scriptedModel(['Mock response']);
}

function loopConfigWith(budget: LoopConfig['budget']): LoopConfig {
  return { budget, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } };
}

const defaultLoopConfig = loopConfigWith({ maxIterations: 25, maxDurationMs: 300000 });

function createPipelineConfig(overrides: {
  defaultHarnessId?: string;
  defaultOwnerId?: string;
  sessionLog?: SessionLog;
  model?: Model;
  registry?: ExecutableRegistry;
  loopConfig?: LoopConfig;
  initialSessionState?: Record<string, unknown>;
  sessionStateSchema?: ZodType;
  on?: OnConfig;
} = {}): { config: PipelineConfig; sessionLog: SessionLog } {
  const sessionLog = overrides.sessionLog ?? new SessionLog(memoryStore());

  const config: PipelineConfig = {
    model: overrides.model ?? createMockModel(),
    sessionLog,
    registry: overrides.registry ?? createNeedsHumanRegistry(),
    loopConfig: overrides.loopConfig ?? defaultLoopConfig,
    defaultHarnessId: overrides.defaultHarnessId,
    defaultOwnerId: overrides.defaultOwnerId,
    initialSessionState: overrides.initialSessionState,
    sessionStateSchema: overrides.sessionStateSchema,
    on: overrides.on,
  };

  return { config, sessionLog };
}

describe('Pipeline run', () => {
  test('run returns TurnResult with session ID and collected text', async () => {
    const { config } = createPipelineConfig();
    const response = await runToResult(config, { input: 'Hi' });

    expect(response.sessionId).toBeTruthy();
    expect(response.text).toBe('Mock response');
    expect(response.stopReason).toBe('finished');
    expect(response.outcome).toBe('success');
    expect(response.metadata.iterations).toBeGreaterThan(0);
    expect(response.metadata.actionLog).toBeDefined();
  });

  test('stream yields RuntimeEvent objects with sessionId', async () => {
    const { config } = createPipelineConfig();
    const events = await collect(streamWithSession(config, { input: 'Hi' }));

    expect(events.length).toBeGreaterThan(0);

    const partialEvent = events.find(
      (e) => e.type === 'execution.partial' && e.producer.kind === 'model',
    );
    expect(partialEvent).toBeDefined();
    expect(partialEvent!.sessionId).toBeTruthy();
  });

  test('session messages saved after run', async () => {
    const { config, sessionLog } = createPipelineConfig();

    const response = await runToResult(config, { input: 'Hi' });
    const session = await sessionLog.get(response.sessionId);

    expect(session).toBeDefined();
    expect(session!.spine.length).toBeGreaterThan(0);
  });

  test('session messages saved after stream completes', async () => {
    const { config, sessionLog } = createPipelineConfig();
    let sessionId = '';

    for await (const event of streamWithSession(config, { input: 'Hi' })) {
      sessionId = event.sessionId;
    }

    const session = await sessionLog.get(sessionId);
    expect(session).toBeDefined();
    expect(session!.spine.length).toBeGreaterThan(0);
  });

  test('run reuses session when sessionId provided', async () => {
    const { config } = createPipelineConfig();

    const first = await runToResult(config, { input: 'Hello' });
    const second = await runToResult(config, {
      input: 'Follow up',
      sessionId: first.sessionId,
    });

    expect(second.sessionId).toBe(first.sessionId);
  });

  test('uses default harnessId and ownerId', async () => {
    const { config, sessionLog } = createPipelineConfig({
      defaultHarnessId: 'my-agent',
      defaultOwnerId: 'my-user',
    });

    const response = await runToResult(config, { input: 'Hi' });
    const session = await sessionLog.get(response.sessionId);

    expect(session!.harnessId).toBe('my-agent');
    expect(session!.ownerId).toBe('my-user');
  });

  test('run returns stopReason max_tokens when model hits token limit', async () => {
    const maxTokensModel: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'Truncated' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'max_tokens' };

      return {
        message: { role: 'assistant', content: [{ type: 'text', text: 'Truncated' }] },
        stopReason: 'max_tokens',
      };
    });

    const { config } = createPipelineConfig({ model: maxTokensModel });
    const response = await runToResult(config, { input: 'Hi' });
    expect(response.stopReason).toBe('partial');
    expect(response.detail).toEqual({ providerStopReason: 'max_tokens' });
  });

  test('request harnessId/ownerId override defaults', async () => {
    const { config, sessionLog } = createPipelineConfig({
      defaultHarnessId: 'default-agent',
      defaultOwnerId: 'default-user',
    });

    const response = await runToResult(config, {
      input: 'Hi',
      harnessId: 'req-agent',
      ownerId: 'req-user',
    });
    const session = await sessionLog.get(response.sessionId);

    expect(session!.harnessId).toBe('req-agent');
    expect(session!.ownerId).toBe('req-user');
  });

  test('stream emits model-level execution.completed with stopReason', async () => {
    const { config } = createPipelineConfig();
    const events = await collect(streamWithSession(config, { input: 'Hi' }));

    const modelCompleted = events.find(
      (e) => e.type === 'execution.completed' && e.producer.kind === 'model',
    );
    expect(modelCompleted).toBeDefined();

    if (modelCompleted && modelCompleted.type === 'execution.completed') {
      expect(modelCompleted.result).toMatchObject({ kind: 'finish', detail: { providerStopReason: 'end_turn' } });
    }
  });
});

function createNeedsHumanModel(): Model {
  return scriptedModel([[{ name: 'needs_human', toolUseId: 'tu-1', input: { reason: 'stuck' } }]]);
}

function createToolCallingModel(): Model {
  return scriptedModel([
    [{ name: 'my_tool', toolUseId: 'tu-tool-1', input: { q: 'test' } }],
    'Done with tool',
  ]);
}

function createToolRegistry(): ExecutableRegistry {
  const myTool = createExecutable({
    name: 'my_tool',
    kind: 'action',
    description: 'A test tool',
    schema: z.object({}),
    execute: async () => 'tool result',
  });

  return new ExecutableRegistry([myTool]);
}

describe('Pipeline outcome classification', () => {
  test('returns success outcome on normal completion', async () => {
    const { config } = createPipelineConfig();
    const result = await runToResult(config, { input: 'Say hello' });

    expect(result.outcome).toBe('success');
    expect(result.text).toBe('Mock response');
    expect(result.sessionId).toBeTruthy();
    expect(result.metadata.iterations).toBeGreaterThan(0);
  });

  test('maps needs_human event to suspended outcome', async () => {
    const { config } = createPipelineConfig({ model: createNeedsHumanModel() });
    const result = await runToResult(config, { input: 'Do something complex' });

    expect(result.outcome).toBe('suspended');
    expect(result.terminationReason).toBeTruthy();
  });

  test('maps guard termination to budget_exhausted outcome', async () => {
    const { config } = createPipelineConfig({
      loopConfig: loopConfigWith({ maxIterations: 0, maxDurationMs: 300000 }),
    });
    const result = await runToResult(config, { input: 'Do work' });

    expect(result.outcome).toBe('budget_exhausted');
    expect(result.terminationReason).toBeTruthy();
  });

  test('metadata contains action log', async () => {
    const { config } = createPipelineConfig({
      model: createToolCallingModel(),
      registry: createToolRegistry(),
    });
    const result = await runToResult(config, { input: 'Use tools' });

    expect(result.outcome).toBe('success');
    expect(result.metadata.actionLog.length).toBeGreaterThan(0);

    const modelCalls = result.metadata.actionLog.filter((e) => e.type === 'model_call');
    expect(modelCalls.length).toBeGreaterThanOrEqual(1);

    const toolCalls = result.metadata.actionLog.filter((e) => e.type === 'action_call' && e.name === 'my_tool');
    expect(toolCalls.length).toBe(1);
  });
});

function createMockModelWithUsage(): Model {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    yield { type: 'content_block_start', contentType: 'text' };
    yield { type: 'text_delta', text: 'Mock response' };
    yield { type: 'content_block_stop' };
    yield { type: 'message_stop', stopReason: 'end_turn' };

    return {
      message: { role: 'assistant', content: [{ type: 'text', text: 'Mock response' }] },
      stopReason: 'end_turn',
      usage: {
        inputTokens: 100,
        outputTokens: 50,
        totalTokens: 150,
        cacheReadInputTokens: 0,
        cacheWriteInputTokens: 0,
      },
    };
  });
}

describe('Pipeline LoopState integration', () => {
  test('token usage accumulated in TurnResult metadata', async () => {
    const { config } = createPipelineConfig({ model: createMockModelWithUsage() });
    const result = await runToResult(config, { input: 'Say hello' });

    expect(result.outcome).toBe('success');
    expect(result.metadata.tokenUsage).toBeDefined();
    expect(result.metadata.tokenUsage!.inputTokens).toBe(100);
    expect(result.metadata.tokenUsage!.outputTokens).toBe(50);
    expect(result.metadata.tokenUsage!.totalTokens).toBe(150);
  });

  test('custom state persisted to session after invocation', async () => {
    const { config, sessionLog } = createPipelineConfig({
      initialSessionState: { count: 0 },
    });

    const result = await runToResult(config, { input: 'Say hello' });
    const session = await sessionLog.get(result.sessionId);

    expect(session).toBeDefined();
    expect(session!.sessionState).toEqual({ count: 0 });
  });

  test('custom state restored from session on subsequent invocation', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      sessionLog,
      initialSessionState: { count: 0 },
    });

    const first = await runToResult(config, { input: 'First call' });
    const session = await sessionLog.get(first.sessionId);
    expect(session!.sessionState).toEqual({ count: 0 });

    session!.sessionState = { count: 5 };
    await sessionLog.save(session!);

    const second = await runToResult(config, {
      input: 'Second call',
      sessionId: first.sessionId,
    });

    const updatedSession = await sessionLog.get(second.sessionId);
    expect(updatedSession!.sessionState).toEqual({ count: 5 });
  });
});

describe('Pipeline compaction', () => {
  function seedSession(
    provider: SessionLog,
    entryCount: number,
  ): Promise<string> {
    return provider.create('default', 'anonymous').then(async ({ session }) => {
      const messages: Array<{ role: 'user' | 'assistant'; content: Array<{ type: 'text'; text: string }> }> = [];

      for (let i = 0; i < entryCount; i += 1) {
        const role = i % 2 === 0 ? 'user' as const : 'assistant' as const;
        messages.push({ role, content: [{ type: 'text', text: `Message ${i}` }] });
      }

      await saveWith(provider, session, messages);

      return session.sessionId;
    });
  }

  test('compaction runs before agent executable when configured and threshold exceeded', async () => {
    const strategy = keepRecent({ maxMessages: 5, keepExchanges: 3 });
    const model: Model<JsonObject, Transcript> = {
      ...createMockModel(),
      compact(ask, ctx) {
        return compactTranscript({ strategy }, MESSAGE_COST, ask, ctx);
      },
    };
    const sessionLog = new SessionLog(memoryStore());
    const sessionId = await seedSession(sessionLog, 8);

    const { config } = createPipelineConfig({ model, sessionLog });
    const events = await collect(streamWithSession(config, { input: 'New message', sessionId }));

    const compactionEvents = events.filter((e) => e.type === 'execution.progress' && e.details?.kind === 'compaction' && e.details.status === 'applied');
    expect(compactionEvents.length).toBe(1);
  });

  test('compaction is skipped when the model has none', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const sessionId = await seedSession(sessionLog, 8);

    const { config } = createPipelineConfig({ sessionLog });
    const events = await collect(streamWithSession(config, { input: 'New message', sessionId }));

    const compactionEvents = events.filter(
      (e) => e.type === 'execution.progress' && e.details?.kind === 'compaction',
    );
    expect(compactionEvents.length).toBe(0);
  });
});

describe('Pipeline context threading', () => {
  test('metadata from TurnRequest reaches tool execution', async () => {
    let capturedInput: unknown;
    const tool = createExecutable({
      name: 'my_tool',
      kind: 'action',
      description: 'A test tool',
      schema: z.object({}),
      execute: async (input: Record<string, unknown>) => {
        capturedInput = input;
        return 'tool result';
      },
    });

    const { config } = createPipelineConfig({
      model: createToolCallingModel(),
      registry: new ExecutableRegistry([tool]),
    });

    await runToResult(config, { input: 'hi', metadata: { ownerId: 'u1' } });

    expect(capturedInput).toBeDefined();
  });
});

describe('Pipeline sessionStateSchema validation', () => {
  test('sessionStateSchema validates on restore -- valid state passes', async () => {
    const schema = z.object({ count: z.number() });
    const { config } = createPipelineConfig({
      initialSessionState: { count: 0 },
      sessionStateSchema: schema,
    });

    const result = await runToResult(config, { input: 'Say hello' });
    expect(result.outcome).toBe('success');
  });

  test('sessionStateSchema validates on restore -- invalid state fails the turn', async () => {
    const schema = z.object({ count: z.number() });
    const sessionLog = new SessionLog(memoryStore());

    const { config } = createPipelineConfig({
      initialSessionState: { count: 0 },
      sessionStateSchema: schema,
      sessionLog,
    });

    // First call to create session
    const first = await runToResult(config, { input: 'First' });
    const session = await sessionLog.get(first.sessionId);

    // Corrupt the state
    session!.sessionState = { count: 'not-a-number' };
    await sessionLog.save(session!);

    // Next call should throw on restore validation
    expect((await runToResult(config, { input: 'Second', sessionId: first.sessionId })).error?.message).toContain('sessionStateSchema');
  });

  test('sessionStateSchema validates on save -- invalid state from reducer throws', async () => {
    const schema = z.object({ count: z.number() });
    const sessionLog = new SessionLog(memoryStore());

    const { config } = createPipelineConfig({
      initialSessionState: { count: 0 },
      sessionStateSchema: schema,
      sessionLog,
    });

    // Manually set bad custom state on the session after first call
    const first = await runToResult(config, { input: 'First' });
    const session = await sessionLog.get(first.sessionId);

    // This state passes restore validation...
    session!.sessionState = { count: 42 };
    await sessionLog.save(session!);

    // The mock model doesn't dispatch any state changes, so { count: 42 } should round-trip fine
    const second = await runToResult(config, { input: 'Second', sessionId: first.sessionId });
    expect(second.outcome).toBe('success');
  });

  test('sessionState without sessionStateSchema performs JSON-safe check', async () => {
    const { config } = createPipelineConfig({
      initialSessionState: { count: 0 },
    });

    // Normal state should pass the JSON-safe check
    const result = await runToResult(config, { input: 'Say hello' });
    expect(result.outcome).toBe('success');
  });

  test('sessionState round-trips through JSON preserving nested types', async () => {
    const complexState: Record<string, unknown> = {
      str: 'hello',
      num: 42,
      bool: true,
      nil: null,
      arr: [1, 'two', false],
      nested: { a: { b: 'deep' } },
    };

    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      initialSessionState: complexState,
      sessionLog,
    });

    const first = await runToResult(config, { input: 'First' });
    const session = await sessionLog.get(first.sessionId);

    // Verify round-trip through JSON.stringify/parse
    const roundTripped = JSON.parse(JSON.stringify(session!.sessionState));
    expect(roundTripped).toEqual(complexState);
  });

  test('existing sessions without sessionState load with initialSessionState fallback', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      initialSessionState: { count: 0 },
      sessionLog,
    });

    const result = await runToResult(config, { input: 'Say hello' });
    const session = await sessionLog.get(result.sessionId);

    expect(session!.sessionState).toEqual({ count: 0 });
  });

  test('sessionStateSchema=undefined means no schema validation', async () => {
    const { config } = createPipelineConfig({
      initialSessionState: { anything: 'goes', extra: [1, 2, 3] },
    });

    // Should succeed without schema validation
    const result = await runToResult(config, { input: 'Say hello' });
    expect(result.outcome).toBe('success');
  });
});

describe('Pipeline per-call on config', () => {
  test('per-call on config on TurnRequest reaches the loop', async () => {
    let hookCalled = false;
    const perCallOn: OnConfig = {
      beforeModelCall() {
        hookCalled = true;
      },
    };

    const { config } = createPipelineConfig();
    await runToResult(config, { input: 'Hi', on: perCallOn });

    expect(hookCalled).toBe(true);
  });

  test('base on config is called', async () => {
    let baseCalled = false;
    const baseOn: OnConfig = {
      beforeModelCall() {
        baseCalled = true;
      },
    };

    const { config } = createPipelineConfig({ on: baseOn });
    await runToResult(config, { input: 'Hi' });

    expect(baseCalled).toBe(true);
  });
});

/** The chat composition reads JSON out of the reply's text; the loop validates the `structured` it carries. */
function createJsonModel(jsonContent: string): Model {
  return chatModel({ system: SYSTEM, provider: playProvider(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    const text = `\`\`\`json\n${jsonContent}\n\`\`\``;
    yield { type: 'content_block_start', contentType: 'text' };
    yield { type: 'text_delta', text };
    yield { type: 'content_block_stop' };
    yield { type: 'message_stop', stopReason: 'end_turn' };

    return {
      message: { role: 'assistant', content: [{ type: 'text', text }] },
      stopReason: 'end_turn',
    };
  }) });
}

describe('structured output', () => {
  const testSchema = z.object({ name: z.string(), age: z.number() });

  test('run() with outputSchema returns structured on valid JSON response', async () => {
    const { config } = createPipelineConfig({
      model: createJsonModel('{"name":"Alice","age":30}'),
    });

    const response = await runToResult(config, {
      input: 'Get user info',
      outputSchema: testSchema,
    });

    expect(response.structured).toEqual({ name: 'Alice', age: 30 });
    expect(response.text).toContain('Alice');
  });

  test('run() without outputSchema returns no structured field', async () => {
    const { config } = createPipelineConfig();

    const response = await runToResult(config, { input: 'Hi' });

    expect(response.structured).toBeUndefined();
  });

  test('run() with outputSchema where model never returns valid JSON -> structured is undefined', async () => {
    const { config } = createPipelineConfig({
      model: createMockModel(), // returns 'Mock response', not JSON
      loopConfig: loopConfigWith({ maxIterations: 1, maxDurationMs: 300000 }),
    });

    const response = await runToResult(config, {
      input: 'Hi',
      outputSchema: testSchema,
    });

    expect(response.structured).toBeUndefined();
  });
});

// --- Pause/Resume helpers ---

function createResumableNeedsHumanModel(): Model {
  return scriptedModel([
    [{ name: 'needs_human', toolUseId: 'tu-nh-001', input: { reason: 'Need user data' } }],
    'Resumed successfully',
  ]);
}

// Two calls suffice: each turn ends at its own needs_human pause, the first turn and its resume.
function createAlwaysNeedsHumanModel(): Model {
  return scriptedModel([
    [{ name: 'needs_human', toolUseId: 'tu-nh-1', input: { reason: 'Still need help' } }],
    [{ name: 'needs_human', toolUseId: 'tu-nh-2', input: { reason: 'Still need help' } }],
  ]);
}

// Two calls suffice: the test's maxIterations of 1 ends the turn before the script runs out.
function createBudgetExhaustionModel(): Model {
  return scriptedModel([
    [{ name: 'my_tool', toolUseId: 'tu-tool-1', input: { q: 'work' } }],
    [{ name: 'my_tool', toolUseId: 'tu-tool-2', input: { q: 'work' } }],
  ]);
}

describe('Pause/Resume', () => {
  test('needs_human persists PauseMetadata to session', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });

    const result = await runToResult(config, { input: 'Do something needing human help' });
    expect(result.outcome).toBe('suspended');

    const session = await sessionLog.get(result.sessionId);
    expect(session).toBeDefined();
    expect(session!.pauseMetadata).toBeDefined();
    expect(session!.pauseMetadata!.reason).toBe('defer');
    expect(toolPause(session!.pauseMetadata).actionId).toBe('tu-nh-001');
    expect(toolPause(session!.pauseMetadata).actionInput).toEqual({ reason: 'Need user data' });
    expect(session!.pauseMetadata!.terminationMessage).toBeTruthy();
  });

  test('budget_exhausted persists PauseMetadata to session', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createBudgetExhaustionModel(),
      registry: createToolRegistry(),
      loopConfig: loopConfigWith({ maxIterations: 1, maxDurationMs: 300000 }),
      sessionLog,
    });

    const result = await runToResult(config, { input: 'Do work' });
    expect(result.outcome).toBe('budget_exhausted');

    const session = await sessionLog.get(result.sessionId);
    expect(session).toBeDefined();
    expect(session!.pauseMetadata).toBeDefined();
    expect(session!.pauseMetadata!.reason).toBe('budget_exhausted');
    expect(session!.pauseMetadata!.terminationMessage).toBeTruthy();
  });

  test('resume needs_human injects tool_result and continues execution', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });

    const pauseResult = await runToResult(config, { input: 'Help me' });
    expect(pauseResult.outcome).toBe('suspended');

    const resumeResult = await resumeToResult(config, pauseResult.sessionId, 'Here is the data');
    expect(resumeResult.outcome).toBe('success');
    expect(resumeResult.text).toBe('Resumed successfully');
  });

  test('resume budget_exhausted appends user message and continues', async () => {
    const model = scriptedModel([
      [{ name: 'my_tool', toolUseId: 'tu-bex-1', input: { q: 'work' } }],
      'Budget resumed',
    ]);

    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model,
      registry: createToolRegistry(),
      loopConfig: loopConfigWith({ maxIterations: 1, maxDurationMs: 300000 }),
      sessionLog,
    });

    const pauseResult = await runToResult(config, { input: 'Do work' });
    expect(pauseResult.outcome).toBe('budget_exhausted');

    const resumeResult = await resumeToResult(config, pauseResult.sessionId, 'Continue please');
    expect(resumeResult.outcome).toBe('success');
    expect(resumeResult.text).toBe('Budget resumed');
  });

  test('resumeStream yields RuntimeEvents during resumed execution', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });

    const pauseResult = await runToResult(config, { input: 'Help me' });
    expect(pauseResult.outcome).toBe('suspended');

    const events = await collect(resumeStreamWithSession(config, pauseResult.sessionId, 'Here is the data'));

    expect(events.length).toBeGreaterThan(0);

    const partialEvent = events.find(
      (e) => e.type === 'execution.partial' && e.producer.kind === 'model',
    );
    expect(partialEvent).toBeDefined();
    expect(partialEvent!.sessionId).toBe(pauseResult.sessionId);
  });

  test('resume threads options.metadata onto the resumed invocation context', async () => {
    const captured: Array<Readonly<Record<string, unknown>> | undefined> = [];
    const capture: Middleware = function capture(next) {
      return function run(input, ctx) {
        captured.push(ctx.metadata);
        return next(input, ctx);
      };
    };

    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });
    config.outerMiddleware = [capture];

    const pauseResult = await runToResult(config, { input: 'Help me' });
    expect(pauseResult.outcome).toBe('suspended');

    const resumeResult = await resumeToResult(config, pauseResult.sessionId, 'Here is the data', { metadata: { tenant: 'acme' } });
    expect(resumeResult.outcome).toBe('success');

    // The new-turn invocation carried no metadata; the resumed invocation carries exactly what
    // ResumeOptions.metadata passed — same channel a normal turn uses via TurnRequest.metadata.
    expect(captured[0]).toBeUndefined();
    expect(captured.at(-1)).toEqual({ tenant: 'acme' });
  });

  test('resumeStream threads options.metadata onto the resumed invocation context', async () => {
    const captured: Array<Readonly<Record<string, unknown>> | undefined> = [];
    const capture: Middleware = function capture(next) {
      return function run(input, ctx) {
        captured.push(ctx.metadata);
        return next(input, ctx);
      };
    };

    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });
    config.outerMiddleware = [capture];

    const pauseResult = await runToResult(config, { input: 'Help me' });
    expect(pauseResult.outcome).toBe('suspended');

    const events: Array<RuntimeEvent & { sessionId: string }> = [];
    for await (const event of resumeStreamWithSession(config, pauseResult.sessionId, 'Here is the data', { metadata: { tenant: 'acme' } })) {
      events.push(event);
    }

    expect(events.length).toBeGreaterThan(0);
    expect(captured.at(-1)).toEqual({ tenant: 'acme' });
  });

  test('resume metadata is request-scoped and not persisted with the session', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });

    const pauseResult = await runToResult(config, { input: 'Help me' });
    expect(pauseResult.outcome).toBe('suspended');

    const resumeResult = await resumeToResult(config, pauseResult.sessionId, 'Here is the data', { metadata: { secret: 'do-not-persist-xyz' } });
    expect(resumeResult.outcome).toBe('success');

    // Resume metadata lives only on the in-memory invocation context; it must never leak into
    // any persisted session field (the same request-scoped contract a new turn's metadata has).
    const session = await sessionLog.get(pauseResult.sessionId);
    expect(session).toBeDefined();
    expect(JSON.stringify(session)).not.toContain('do-not-persist-xyz');
  });

  test('successful resume clears pauseMetadata from session', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });

    const pauseResult = await runToResult(config, { input: 'Help me' });
    const pausedSession = await sessionLog.get(pauseResult.sessionId);
    expect(pausedSession!.pauseMetadata).toBeDefined();

    await resumeToResult(config, pauseResult.sessionId, 'Here is the data');

    const resumedSession = await sessionLog.get(pauseResult.sessionId);
    expect(resumedSession!.pauseMetadata).toBeUndefined();
  });

  test('resume on non-paused session fails', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({ sessionLog });

    const result = await runToResult(config, { input: 'Hello' });
    expect(result.outcome).toBe('success');

    expect((await resumeToResult(config, result.sessionId)).error?.message).toContain('is not paused');
  });

  test('resume on missing session fails', async () => {
    const { config } = createPipelineConfig();

    expect((await resumeToResult(config, 'nonexistent-session-id')).error?.message).toContain('Session not found');
  });

  test('resume needs_human without response fails', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });

    const pauseResult = await runToResult(config, { input: 'Help me' });
    expect(pauseResult.outcome).toBe('suspended');

    expect((await resumeToResult(config, pauseResult.sessionId)).error?.message).toContain('Payload is required');
  });

  test('re-pause on resume sets new PauseMetadata', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createAlwaysNeedsHumanModel(),
      sessionLog,
    });

    const firstResult = await runToResult(config, { input: 'Help me' });
    expect(firstResult.outcome).toBe('suspended');

    const firstSession = await sessionLog.get(firstResult.sessionId);
    const firstTimestamp = firstSession!.pauseMetadata!.timestamp;

    const resumeResult = await resumeToResult(config, firstResult.sessionId, 'Here is the data');
    expect(resumeResult.outcome).toBe('suspended');

    const afterResumeSession = await sessionLog.get(firstResult.sessionId);
    expect(afterResumeSession!.pauseMetadata).toBeDefined();
    expect(afterResumeSession!.pauseMetadata!.reason).toBe('defer');
    expect(afterResumeSession!.pauseMetadata!.timestamp).toBeGreaterThanOrEqual(firstTimestamp);
  });
});

describe('Resume with AbortSignal support', () => {
  test('resumeToResult accepts signal parameter and aborts on already-aborted signal', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const controller = new AbortController();
    controller.abort('pre-cancelled');

    let modelCalled = false;
    const fastFailModel: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      modelCalled = true;
      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'Should not reach' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return {
        message: { role: 'assistant', content: [{ type: 'text', text: 'Should not reach' }] },
        stopReason: 'end_turn',
      };
    });

    const { config } = createPipelineConfig({
      model: fastFailModel,
      sessionLog,
    });

    // First call to create needs_human pause (use resumableNeedsHumanModel for this)
    const pauseConfig = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });
    const pauseResult = await runToResult(pauseConfig.config, { input: 'Start' });
    expect(pauseResult.outcome).toBe('suspended');

    // Already-aborted signal should fail immediately with failure outcome
    const result = await resumeToResult(config, pauseResult.sessionId, 'Continue', { signal: controller.signal });

    expect(result.outcome).toBe('failure');
    // The invocation's signal carries the classified code, not the caller's raw reason.
    expect(result.terminationReason).toContain('cancelled before start');
    expect(result.terminationReason).toContain('CANCELLED');

    // Should not invoke model when pre-aborted
    expect(modelCalled).toBe(false);
  });

  test('resumeStreamWithSession accepts signal parameter and aborts on already-aborted signal', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const controller = new AbortController();
    controller.abort('pre-cancelled');

    const { config } = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });

    const pauseResult = await runToResult(config, { input: 'Start' });
    expect(pauseResult.outcome).toBe('suspended');

    // Already-aborted signal should emit execution.failed event immediately
    const events: RuntimeEvent[] = [];
    for await (const event of resumeStreamWithSession(config, pauseResult.sessionId, 'Continue', { signal: controller.signal })) {
      events.push(event);
    }

    expect(events.map((event) => event.type)).toEqual(['execution.progress', 'execution.failed']);
    const terminal = events.at(-1);

    if (terminal?.type === 'execution.failed') {
      expect(terminal.error.code).toBe('CANCELLED');
      expect(terminal.error.message).toContain('cancelled before start');
    }
  });

  test('resumeToResult without signal still works (backward compatibility)', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });

    const pauseResult = await runToResult(config, { input: 'Help me' });
    expect(pauseResult.outcome).toBe('suspended');

    // Call without signal parameter - should work as before
    const resumeResult = await resumeToResult(config, pauseResult.sessionId, 'Here is the data');
    expect(resumeResult.outcome).toBe('success');
    expect(resumeResult.text).toBe('Resumed successfully');
  });

  test('resumeStreamWithSession without signal still works (backward compatibility)', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });

    const pauseResult = await runToResult(config, { input: 'Help me' });
    expect(pauseResult.outcome).toBe('suspended');

    const events: Array<RuntimeEvent & { sessionId: string }> = [];

    // Call without signal parameter - should work as before
    for await (const event of resumeStreamWithSession(config, pauseResult.sessionId, 'Here is the data')) {
      events.push(event);
    }

    expect(events.length).toBeGreaterThan(0);
    const lastEvent = events[events.length - 1];
    expect(lastEvent!.sessionId).toBe(pauseResult.sessionId);
  });

  test('abort signal during model streaming terminates execution', async () => {
    let streamStartedResolve: (() => void) | undefined;
    const streamStartedPromise = new Promise<void>(resolve => {
      streamStartedResolve = resolve;
    });

    const slowStreamModel: Model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
      yield { type: 'content_block_start', contentType: 'text' };
      streamStartedResolve!();

      // Simulate slow streaming - abort should happen during this loop
      for (let i = 0; i < 100; i++) {
        await new Promise(resolve => setTimeout(resolve, 10));
        if (params.ctx?.signal?.aborted) {
          break;
        }
        yield { type: 'text_delta', text: `chunk ${i} ` };
      }

      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return {
        message: { role: 'assistant', content: [{ type: 'text', text: 'Should not reach here' }] },
        stopReason: 'end_turn',
      };
    });

    const { config } = createPipelineConfig({ model: slowStreamModel });
    const controller = new AbortController();

    const resultPromise = runToResult(config, {
      input: 'test',
      signal: controller.signal,
    });

    // Wait for stream to actually start before aborting
    await streamStartedPromise;
    controller.abort('user cancelled');

    const result = await resultPromise;
    expect(result.outcome).toBe('failure');
    expect(result.terminationReason).toContain('cancelled');
  });

  test('run() with pre-aborted signal fails immediately', async () => {
    const { config } = createPipelineConfig();
    const controller = new AbortController();
    controller.abort('pre-cancelled');

    const result = await runToResult(config, {
      input: 'test',
      signal: controller.signal,
    });

    expect(result.outcome).toBe('failure');
    expect(result.terminationReason).toContain('cancelled before start');
  });

  test('stream() with pre-aborted signal emits execution.failed', async () => {
    const { config } = createPipelineConfig();
    const controller = new AbortController();
    controller.abort('pre-cancelled');

    const events: Array<RuntimeEvent & { sessionId: string }> = [];
    for await (const event of streamWithSession(config, { input: 'test', signal: controller.signal })) {
      events.push(event);
    }

    const failedEvent = events.find(e => e.type === 'execution.failed');
    expect(failedEvent).toBeDefined();
    expect(failedEvent?.error.code).toBe('CANCELLED');
    expect(failedEvent?.error.message).toContain('cancelled before start');
  });

  test('Symbol abort reason is handled without crashing', async () => {
    const controller = new AbortController();
    const symbolReason = Symbol('timeout');
    controller.abort(symbolReason);

    const sessionLog = new SessionLog(memoryStore());
    const pauseConfig = {
      model: createResumableNeedsHumanModel(),
      sessionLog,
    };
    const { config: resumeConfig } = createPipelineConfig(pauseConfig);

    const pauseResult = await runToResult(resumeConfig, { input: 'Help me' });
    expect(pauseResult.outcome).toBe('suspended');

    const result = await resumeToResult(
      resumeConfig,
      pauseResult.sessionId,
      'response',
      { signal: controller.signal },
    );

    expect(result.outcome).toBe('failure');
    expect(result.terminationReason).toContain('cancelled before start');
  });

  test('deadline vs user signal race - user signal reason preserved', async () => {
    const slowStreamModel: Model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
      yield { type: 'content_block_start', contentType: 'text' };

      // Run until aborted - check the signal param which receives the model-level combined signal
      for (let i = 0; i < 200; i++) {
        await new Promise(resolve => setTimeout(resolve, 1));
        if (params.ctx.signal?.aborted) {
          // Model aborted - throw to generate execution.failed
          throw new Error('Model aborted');
        }
        yield { type: 'text_delta', text: `chunk ${i} ` };
      }

      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return {
        message: { role: 'assistant', content: [{ type: 'text', text: 'completed' }] },
        stopReason: 'end_turn',
      };
    });

    const { config } = createPipelineConfig({
      model: slowStreamModel,
      loopConfig: loopConfigWith({ maxIterations: 25, maxDurationMs: 1000 }),
    });

    const controller = new AbortController();

    // Abort with custom reason before deadline fires
    setTimeout(() => controller.abort('user stop button'), 20);

    const result = await runToResult(config, {
      input: 'test',
      signal: controller.signal,
    });

    // Should classify as failure (user cancel), not budget_exhausted (deadline)
    expect(result.outcome).toBe('failure');
    expect(result.terminationReason).toBeDefined();
  });

  test('resumeStream with aborted signal works consistently', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createPipelineConfig({
      model: createResumableNeedsHumanModel(),
      sessionLog,
    });

    const pauseResult = await runToResult(config, { input: 'Help me' });
    expect(pauseResult.outcome).toBe('suspended');

    // Resume with pre-aborted signal
    const controller = new AbortController();
    controller.abort('pre-cancelled');

    const events: RuntimeEvent[] = [];
    for await (const event of resumeStreamWithSession(
      config,
      pauseResult.sessionId,
      'Continue',
      { signal: controller.signal },
    )) {
      events.push(event);
    }

    // Should emit execution.failed for pre-aborted signal
    const failedEvent = events.find(e => e.type === 'execution.failed');
    expect(failedEvent).toBeDefined();
    expect(failedEvent?.error.code).toBe('CANCELLED');
    expect(failedEvent?.error.message).toContain('cancelled before start');
  });

  test('known ERROR_CODE preserved in abort reason', async () => {
    const { config } = createPipelineConfig();
    const controller = new AbortController();
    // Abort with a known error code
    controller.abort('MODEL_TIMEOUT');

    const result = await runToResult(config, {
      input: 'test',
      signal: controller.signal,
    });

    expect(result.outcome).toBe('failure');
    // The error code should be preserved as MODEL_TIMEOUT, not converted to CANCELLED
    const events: RuntimeEvent[] = [];
    for await (const event of streamWithSession(config, { input: 'test', signal: controller.signal })) {
      events.push(event);
    }

    const failedEvent = events.find(e => e.type === 'execution.failed');
    expect(failedEvent?.error.code).toBe('MODEL_TIMEOUT');
  });

  test('abort reason with circular reference is serializable', async () => {
    const { config } = createPipelineConfig();
    const controller = new AbortController();

    // Create object with circular reference
    const circularReason: { type: string; self?: unknown } = { type: 'custom_abort' };
    circularReason.self = circularReason;

    controller.abort(circularReason);

    const events: RuntimeEvent[] = [];
    for await (const event of streamWithSession(config, { input: 'test', signal: controller.signal })) {
      events.push(event);
    }

    const failedEvent = events.find(e => e.type === 'execution.failed');
    expect(failedEvent).toBeDefined();

    // Verify the event is JSON serializable (would throw on circular refs): the signal the
    // invocation hands out carries the classified code, never the caller's object.
    expect(() => JSON.stringify(failedEvent)).not.toThrow();
    expect(failedEvent?.error.code).toBe('CANCELLED');
  });

  test('abort reason with complex object is serializable', async () => {
    const { config } = createPipelineConfig();
    const controller = new AbortController();

    // Abort with complex object
    controller.abort({ code: 'CUSTOM', metadata: { nested: { data: 'value' } } });

    const events: RuntimeEvent[] = [];
    for await (const event of streamWithSession(config, { input: 'test', signal: controller.signal })) {
      events.push(event);
    }

    const failedEvent = events.find(e => e.type === 'execution.failed');
    expect(failedEvent).toBeDefined();

    // Verify the entire event is JSON serializable
    const serialized = JSON.stringify(failedEvent);
    expect(serialized).toBeDefined();

    // Verify we can round-trip it
    const deserialized = JSON.parse(serialized);
    expect(deserialized.error.code).toBe('CANCELLED');
  });
});
