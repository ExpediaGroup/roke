import { describe, test, expect, spyOn } from 'bun:test';
import type {
  RuntimeEvent,
  ExecutionFailedEvent,
  ControlTerminatedEvent,
  ControlSuspendedEvent,
  TurnOutcome,
  OnConfig,
  SessionData,
  Middleware,
  Process,
  ModelAsk,
  ExecutionContext,
  JsonObject,
  Model,
  TurnRequest,
  Decision,
  JsonValue,
  SpineEntry,
  TurnOpening,
} from '../core/index.js';
import type { Message, StreamResult, ModelStreamEvent, ToolResultBlock, TextBlock } from '../chat/index.js';
import { z } from 'zod';
import type { ZodType } from 'zod';
import { RokeError, CoreErrors, eventsFor, isTerminalEvent, toRuntimeError } from '../core/index.js';
import type { RecordStore } from '../core/index.js';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SessionLog, memoryStore, sqliteStore } from '../session/index.js';
import { keepRecent } from '../chat/compaction.fixtures.js';
import { isOverTrigger, unchanged } from '../chat/index.js';
import type { ChatCompactionOptions, CompactionStrategy, Transcript } from '../chat/index.js';
import { asModel, createExecutable, refusedResult } from '../runtime/index.js';
import type { SessionReducer } from '../runtime/index.js';
import { rootScope } from '../runtime/kernel/scope.js';
import {
  classifyTermination,
  streamTurn,
  hydrateSession,
  openSession,
  compact,
  createTerminationTracker,
  finalizeInvocation,
  runStream,
  refusedTurn,
  extractLoopResult,
  createResultFold,
  ORCH_REF,
} from './pipeline.js';
import type { PipelineConfig } from './pipeline.js';
import type { SessionEntry } from './session-hydration.js';
import type { OpenSession } from '../session/index.js';
import { runToResult, streamWithSession, resumeToResult, resumeStreamWithSession } from './pipeline.fixtures.js';
import type { LoopConfig } from './loop-types.js';
import { ExecutableRegistry } from './executable-registry.js';
import { drain, gate, withCompaction, createNeedsHumanRegistry, scriptedModel, chatProcess, onTurnSave, saveWith, testAsk, bodiesOf } from './test-helpers.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { toolPause } from './pause.fixtures.js';
import { openHarness } from '../harness/index.js';
import { chatModel, messageOf } from '../chat/index.js';
import { SYSTEM, playProvider } from '../chat/chat.fixtures.js';

// --- Characterization test fixtures ---

async function hydrate(config: PipelineConfig, entry: SessionEntry) {
  return hydrateSession(config, entry, await openSession(config, entry));
}

const defaultCharLoopConfig: LoopConfig = {
  budget: { maxIterations: 25, maxDurationMs: 300000 },
  stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
};

const oneIterationLoopConfig: LoopConfig = { ...defaultCharLoopConfig, budget: { maxIterations: 1, maxDurationMs: 300000 } };

const shortDeadlineLoopConfig: LoopConfig = {
  ...defaultCharLoopConfig,
  budget: { ...defaultCharLoopConfig.budget, maxDurationMs: 30 },
};

function createCharNeedsHumanModel(): Model<JsonObject, Transcript> {
  return scriptedModel([
    [{ name: 'needs_human', toolUseId: 'tu-nh-char-1', input: { reason: 'Need user input', userMessage: 'I need some help from a human agent' } }],
    'Resumed OK',
  ]);
}

function createCharBudgetExhaustionModel(): Model<JsonObject, Transcript> {
  return scriptedModel([[{ name: 'my_tool', toolUseId: 'tu-loop-1', input: { q: 'loop' } }], 'Budget resumed']);
}

function createCommittedMidStreamFailureModel(): Model<JsonObject, Transcript> {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    yield { type: 'content_block_start', contentType: 'text' };
    yield { type: 'text_delta', text: 'partial' };
    throw new RokeError('503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
  });
}

function createCharToolRegistry(): ExecutableRegistry {
  const myTool = createExecutable({
    name: 'my_tool',
    kind: 'action',
    description: 'Test tool',
    schema: z.object({}).passthrough(),
    execute: async () => 'tool done',
  });

  return new ExecutableRegistry([myTool]);
}

function createTestPipelineConfig(overrides: {
  model?: Model<JsonObject, Transcript>;
  sessionLog?: SessionLog;
  registry?: ExecutableRegistry;
  loopConfig?: LoopConfig;
  on?: OnConfig;
  compaction?: ChatCompactionOptions;
  initialSessionState?: Record<string, unknown>;
  sessionStateSchema?: ZodType;
  sessionReducer?: PipelineConfig['sessionReducer'];
} = {}): { config: PipelineConfig; sessionLog: SessionLog } {
  const sessionLog = overrides.sessionLog ?? new SessionLog(memoryStore());

  const config: PipelineConfig = {
    model: overrides.compaction ? withCompaction(overrides.model ?? scriptedModel(['Test response']), overrides.compaction) : overrides.model ?? scriptedModel(['Test response']),
    sessionLog,
    registry: overrides.registry ?? createNeedsHumanRegistry(),
    loopConfig: overrides.loopConfig ?? defaultCharLoopConfig,
    on: overrides.on,
    initialSessionState: overrides.initialSessionState,
    sessionStateSchema: overrides.sessionStateSchema,
    sessionReducer: overrides.sessionReducer,
  };

  return { config, sessionLog };
}

/** The root's start opens the stream, and each execution starts after the start of a parent the stream holds. */
function expectStartsAfterParents(events: readonly RuntimeEvent[]): void {
  const started = new Set<string>();
  const executions = new Set(events.map((event) => event.executionId));

  expect(events[0]).toMatchObject({ type: 'execution.started', producer: { kind: 'turn', name: 'turn' } });

  for (const event of events) {
    if (event.type !== 'execution.started') {
      continue;
    }

    const parent = event.producer.parentExecutionId;

    if (parent !== undefined && executions.has(parent)) {
      expect({ producer: event.producer.name, parentStarted: started.has(parent) }).toEqual({ producer: event.producer.name, parentStarted: true });
    }

    started.add(event.executionId);
  }
}

describe('classifyTermination', () => {
  test('non-retryable model execution.failed → failure', () => {
    const event: ExecutionFailedEvent = {
      type: 'execution.failed',
      executionId: 'test',
      timestamp: Date.now(),
      producer: { id: 'model:test', kind: 'turn', name: 'test' },
      error: {
        code: CoreErrors.UNHANDLED.code,
        message: '400 Bad Request',
        retryable: false,
        kind: 'defect',
      },
    };

    const result = classifyTermination(event as RuntimeEvent);
    expect(result).toEqual({ outcome: 'failure', reason: '400 Bad Request' });
  });

  test('retry-exhausted model failure (MODEL_REQUEST_FAILED) → failure', () => {
    const event: ExecutionFailedEvent = {
      type: 'execution.failed',
      executionId: 'test',
      timestamp: Date.now(),
      producer: { id: 'model:test', kind: 'turn', name: 'test' },
      error: {
        code: CoreErrors.MODEL_REQUEST_FAILED.code,
        message: 'Model call failed after 3 retries: 503',
        retryable: false,
        kind: 'failure',
        details: { exhaustedRetries: 3, originalCode: CoreErrors.MODEL_RETRYABLE.code },
      },
    };

    const result = classifyTermination(event as RuntimeEvent);
    expect(result).toEqual({ outcome: 'failure', reason: 'Model call failed after 3 retries: 503' });
  });

  test('a retryable execution.failed on the root is a failure like any other: the loop retries a model call as a child, never on the root', () => {
    const event: ExecutionFailedEvent = {
      type: 'execution.failed',
      executionId: 'test',
      timestamp: Date.now(),
      producer: { id: 'loop:test', kind: 'turn', name: 'test' },
      error: {
        code: CoreErrors.MODEL_RETRYABLE.code,
        message: '503 Service Unavailable',
        retryable: true,
        kind: 'failure',
      },
    };

    const result = classifyTermination(event as RuntimeEvent);
    expect(result).toEqual({ outcome: 'failure', reason: '503 Service Unavailable' });
  });

  test('non-model execution.failed is NOT classified', () => {
    const event: ExecutionFailedEvent = {
      type: 'execution.failed',
      executionId: 'test',
      timestamp: Date.now(),
      producer: { id: 'action:test', kind: 'action', name: 'test' },
      error: {
        code: CoreErrors.UNHANDLED.code,
        message: 'tool failed',
        retryable: false,
        kind: 'defect',
      },
    };

    const result = classifyTermination(event as RuntimeEvent);
    expect(result).toBeUndefined();
  });

  test('control.terminated with ITERATION_LIMIT → budget_exhausted', () => {
    const event: ControlTerminatedEvent = {
      type: 'control.terminated',
      executionId: 'test',
      timestamp: Date.now(),
      producer: { id: 'loop:test', kind: 'turn', name: 'test' },
      guardName: 'iterationLimit',
      error: {
        code: CoreErrors.ITERATION_LIMIT.code,
        message: 'Exceeded 25 iterations',
        kind: 'failure',
      },
    };

    const result = classifyTermination(event as RuntimeEvent);
    expect(result).toEqual({ outcome: 'budget_exhausted', reason: 'Exceeded 25 iterations' });
  });
});

describe('event precedence', () => {
  test('first failure classification wins — subsequent terminal events do not overwrite', () => {
    const events: RuntimeEvent[] = [
      {
        type: 'execution.failed',
        executionId: 'test',
        timestamp: Date.now(),
        producer: { id: 'model:test', kind: 'turn', name: 'test' },
        error: { code: CoreErrors.MODEL_REQUEST_FAILED.code, message: 'retries exhausted', retryable: false, kind: 'failure' },
      } as RuntimeEvent,
      {
        type: 'control.terminated',
        executionId: 'test',
        timestamp: Date.now(),
        producer: { id: 'loop:test', kind: 'turn', name: 'test' },
        guardName: 'iterationLimit',
        error: { code: CoreErrors.ITERATION_LIMIT.code, message: 'Exceeded 25 iterations', kind: 'failure' },
      } as RuntimeEvent,
    ];

    let outcome: TurnOutcome = 'success';
    let reason: string | undefined;

    for (const event of events) {
      const classified = classifyTermination(event);

      if (classified && outcome === 'success') {
        outcome = classified.outcome;
        reason = classified.reason;
      }
    }

    expect(outcome).toBe('failure');
    expect(reason).toBe('retries exhausted');
  });
});

describe('DEADLINE_EXCEEDED classification', () => {
  test('control.terminated with DEADLINE_EXCEEDED → budget_exhausted', () => {
    const event: ControlTerminatedEvent = {
      type: 'control.terminated',
      executionId: 'test',
      timestamp: Date.now(),
      producer: { id: 'guard:runtime', kind: 'guard', name: 'runtime' },
      guardName: 'runtime',
      error: {
        code: CoreErrors.DEADLINE_EXCEEDED.code,
        message: 'Pipeline deadline exceeded',
        kind: 'interrupted',
        reason: CoreErrors.DEADLINE_EXCEEDED.code,
        scope: 'all',
      },
    };

    const result = classifyTermination(event as RuntimeEvent);
    expect(result).toEqual({ outcome: 'budget_exhausted', reason: 'Pipeline deadline exceeded' });
  });
});

describe('CANCELLED classification', () => {
  test('control.terminated with CANCELLED → failure', () => {
    const event: ControlTerminatedEvent = {
      type: 'control.terminated',
      executionId: 'test',
      timestamp: Date.now(),
      producer: { id: 'guard:runtime', kind: 'guard', name: 'runtime' },
      guardName: 'runtime',
      error: {
        code: CoreErrors.CANCELLED.code,
        message: 'User cancelled operation',
        kind: 'interrupted',
        reason: CoreErrors.CANCELLED.code,
        scope: 'all',
      },
    };

    const result = classifyTermination(event as RuntimeEvent);
    expect(result).toEqual({ outcome: 'failure', reason: 'User cancelled operation' });
  });

  test('execution.failed with CANCELLED from model → failure', () => {
    const event: ExecutionFailedEvent = {
      type: 'execution.failed',
      executionId: 'test',
      timestamp: Date.now(),
      producer: { id: 'model:test', kind: 'turn', name: 'test' },
      error: {
        code: CoreErrors.CANCELLED.code,
        message: 'Request was cancelled',
        retryable: false,
        kind: 'interrupted',
        reason: CoreErrors.CANCELLED.code,
        scope: 'all',
      },
    };

    const result = classifyTermination(event as RuntimeEvent);
    expect(result).toEqual({ outcome: 'failure', reason: 'Request was cancelled' });
  });
});


// --- createTerminationTracker tests ---

describe('createTerminationTracker', () => {
  const ROOT = { id: 'turn:root', kind: 'turn', name: 'root' } as const;
  const RETRYABLE = { code: 'SESSION_BUSY', message: 'another writer holds the session', retryable: true, kind: 'failure' } as const;

  test('a retryable failure that ends the root is the turn\'s failure, with its error', () => {
    const tracker = createTerminationTracker();

    tracker.observe({ type: 'execution.started', executionId: 'root', timestamp: 1, producer: ROOT });
    tracker.observe({ type: 'execution.failed', executionId: 'root', timestamp: 2, producer: ROOT, error: RETRYABLE });

    expect(tracker.result()).toMatchObject({ outcome: 'failure', error: { code: 'SESSION_BUSY', retryable: true } });
  });

  test('a child\'s retryable failure is excluded by root scoping, not by the classifier', () => {
    const tracker = createTerminationTracker();
    const MODEL_RETRYABLE = { code: CoreErrors.MODEL_RETRYABLE.code, message: '503 Service Unavailable', retryable: true, kind: 'failure' } as const;

    tracker.observe({ type: 'execution.started', executionId: 'root', timestamp: 1, producer: ROOT });
    tracker.observe({ type: 'execution.failed', executionId: 'model-call', timestamp: 2, producer: { id: 'model:test', kind: 'model', name: 'test', parentExecutionId: 'root' }, error: MODEL_RETRYABLE });
    tracker.observe({ type: 'execution.completed', executionId: 'root', timestamp: 3, producer: ROOT, result: { text: 'done' } });

    expect(tracker.result()).toEqual({ outcome: 'success', terminationReason: undefined, error: undefined, pauseMetadata: undefined });
  });

  test('buildPauseMetadata succeeds when actionId is present on event', () => {
    const tracker = createTerminationTracker();

    tracker.observe({
      type: 'control.suspended',
      executionId: 'test',
      timestamp: Date.now(),
      producer: { id: 'turn:root', kind: 'turn', name: 'root' },
      reason: 'help needed',
      details: { mode: 'immediate', calls: [{ actionId: 'tu-nh-42', actionName: 'needs_human', actionInput: { reason: 'help needed' } }] },
    });

    const { pauseMetadata } = tracker.result();
    expect(pauseMetadata).toBeDefined();
    expect(toolPause(pauseMetadata).actionId).toBe('tu-nh-42');
    expect(toolPause(pauseMetadata).actionInput).toEqual({ reason: 'help needed' });
  });

  test('empty reason floors terminationMessage to a non-empty default (no dead-air on the suspend path)', () => {
    const tracker = createTerminationTracker();

    // A tool can emit control.suspended with empty reason — the pause must still
    // carry a non-empty terminationMessage so the session is renderable while paused.
    tracker.observe({
      type: 'control.suspended',
      executionId: 'test',
      timestamp: Date.now(),
      producer: { id: 'turn:root', kind: 'turn', name: 'root' },
      reason: '',
      details: { mode: 'immediate', calls: [{ actionId: 'tu-esc-1', actionName: 'escalate', actionInput: {} }] },
    });

    const { pauseMetadata } = tracker.result();
    expect(pauseMetadata).toBeDefined();
    expect(pauseMetadata!.terminationMessage).toBeTruthy();
    expect(pauseMetadata!.terminationMessage.length).toBeGreaterThan(0);
  });
});

// --- Characterization tests ---

// Always calls `delegate` again, never reaches end_turn on its own -- so the run's only
// exit is the iterationLimit guard cutting it off mid-iteration, right after the tool
// dispatch. That's what makes the corruption observable: with no later 'agent'-kind
// execution.completed to overwrite it, a corrupted `finalText` survives to the result.
function createDelegatingModel(): Model<JsonObject, Transcript> {
  let callCount = 0;

  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    callCount += 1;

    yield { type: 'content_block_start', contentType: 'tool_use', name: 'delegate', toolUseId: `tu-delegate-${callCount}` };
    yield { type: 'tool_use_input_delta', input: '{}' };
    yield { type: 'content_block_stop' };
    yield { type: 'message_stop', stopReason: 'tool_use' };

    return {
      message: { role: 'assistant', content: [{ type: 'tool_use', name: 'delegate', toolUseId: `tu-delegate-${callCount}`, input: {} }] },
      stopReason: 'tool_use',
    };
  });
}

// A tool that behaves like a sub-agent: it yields its OWN nested 'agent'-kind
// execution.started/completed pair (LoopResult-shaped result) before returning its own
// tool-level result. Simulates sub-agent composition (a tool that internally delegates
// to another agent loop) inside a single pipeline run.
function createFakeDelegateToolRegistry(): ExecutableRegistry {
  const delegateTool = createExecutable({
    name: 'delegate',
    kind: 'action',
    description: 'Delegates to a nested sub-agent',
    schema: z.object({}).passthrough(),
    stream: async function* (_input, ctx) {
      const subRef = { id: 'turn:sub', kind: 'turn' as const, name: 'sub', parentExecutionId: ctx.executionId };
      const subExecutionId = crypto.randomUUID();

      yield { type: 'execution.started', executionId: subExecutionId, timestamp: Date.now(), producer: subRef };
      yield {
        type: 'execution.completed',
        executionId: subExecutionId,
        timestamp: Date.now(),
        producer: subRef,
        result: { text: 'CORRUPTED: sub-agent result leaked into the root' },
      };

      return 'delegated ok';
    },
  });

  return new ExecutableRegistry([delegateTool]);
}

describe('C16: a nested sub-agent-shaped tool result does not corrupt the root result', () => {
  test('a guard cutoff right after a delegating tool call does not surface the nested agent-kind result as the run\'s own text', async () => {
    const { config } = createTestPipelineConfig({
      model: createDelegatingModel(),
      registry: createFakeDelegateToolRegistry(),
      loopConfig: oneIterationLoopConfig,
    });

    const result = await runToResult(config, { input: 'Hi' });

    expect(result.outcome).toBe('budget_exhausted');
    expect(result.text).not.toContain('CORRUPTED');
  });
});

describe('characterization: runToResult', () => {
  test('natural completion returns success outcome with collected text', async () => {
    const { config } = createTestPipelineConfig();
    const result = await runToResult(config, { input: 'Hi' });

    expect(result.outcome).toBe('success');
    expect(result.text).toBe('Test response');
    expect(result.stopReason).toBe('finished');
    expect(result.terminationReason).toBeUndefined();
    expect(result.structured).toBeUndefined();
    expect(result.sessionId).toBeTruthy();
    expect(result.metadata.iterations).toBeGreaterThanOrEqual(1);
    expect(result.metadata.elapsedMs).toBeGreaterThanOrEqual(0);
  });

  test('natural completion saves messages to session', async () => {
    const { config, sessionLog } = createTestPipelineConfig();
    const result = await runToResult(config, { input: 'Hi' });

    const session = await sessionLog.get(result.sessionId);
    expect(session).toBeDefined();
    expect(session!.spine.length).toBeGreaterThanOrEqual(2);
    expect(session!.pauseMetadata).toBeUndefined();

    expect(session!.spine.at(-1)!.kind).toBe('decision');
  });

  // A guard's termination (`withPolicies`/`takeUntil`) closes the run purely by
  // returning out of a `for await...of` over the agent's stream -- no AbortSignal
  // involved. This middleware reproduces exactly that shape (yield the terminal
  // event, then return) so the test isolates the generator-closing cascade from
  // `ctx.signal`: `adaptModelStream`'s own `driveUnderAbort` independently races
  // the shared deadline signal and would mask a broken cascade above it if this
  // used the deadline instead.
  function stopAfterModelPartials(n: number): Middleware {
    let count = 0;

    return function (next) {
      return async function* (input, ctx) {
        for await (const event of next(input, ctx)) {
          yield event;

          if (event.type === 'execution.partial' && event.producer.kind === 'model') {
            count += 1;

            if (count >= n) {
              yield {
                type: 'control.terminated',
                executionId: ctx.executionId,
                timestamp: Date.now(),
                producer: { id: 'test:stop', kind: 'guard', name: 'test-stop' },
                guardName: 'test-stop',
                error: { code: CoreErrors.DURATION_LIMIT.code, message: 'test stop', kind: 'failure' },
              };
              return;
            }
          }
        }
      };
    };
  }

  // C1/C2 regression (W3): callModel (C1) and streamCallDetectingOverflow (C2)
  // used to drive their inner generator by hand with no `finally`, so an early
  // close never reached deep enough to close the in-flight model call. Fails on
  // pre-fix code: modelGenClosed stays false.
  test('a guard-shaped termination mid-stream releases the model\'s own generator', async () => {
    let modelGenClosed = false;

    const stuckModel = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      try {
        yield { type: 'content_block_start', contentType: 'text' };

        // Streams forever -- long enough for the middleware below to stop
        // consuming mid-attempt, never completing on its own. Only a
        // cascaded close (never natural completion) reaches this finally.
        while (true) {
          yield { type: 'text_delta', text: 'x' };
        }
      }
      finally {
        modelGenClosed = true;
      }
    });

    const { config } = createTestPipelineConfig({
      model: stuckModel,
      loopConfig: {
        ...defaultCharLoopConfig,
        // Large and irrelevant to this test: closing happens via the middleware
        // below, not via this deadline firing.
        budget: { maxIterations: 25, maxDurationMs: 60_000 },
      },
    });

    config.outerMiddleware = [stopAfterModelPartials(3)];

    const result = await runToResult(config, { input: 'Hi' });

    expect(result.outcome).toBe('budget_exhausted');
    expect(modelGenClosed).toBe(true);
  });

  // Same C2 regression, but with in-loop compaction configured (T5/T11) so the
  // model call runs through streamCallDetectingOverflow, not directly through
  // callModel -- that wrapper had its own unclosed manual `.next()` loop.
  test('a guard-shaped termination mid-stream releases the model\'s own generator, through streamCallDetectingOverflow', async () => {
    let modelGenClosed = false;

    const stuckModel = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      try {
        yield { type: 'content_block_start', contentType: 'text' };

        while (true) {
          yield { type: 'text_delta', text: 'x' };
        }
      }
      finally {
        modelGenClosed = true;
      }
    });

    const { config } = createTestPipelineConfig({
      model: stuckModel,
      loopConfig: {
        ...defaultCharLoopConfig,
        budget: { maxIterations: 25, maxDurationMs: 60_000 },
      },
      // Never actually invoked in this test (the model never context-overflows) --
      // only a model that compacts routes the call through streamCallDetectingOverflow.
      compaction: {
        strategy: { compact: (ctx) => ({ messages: [...ctx.messages] }) },
        triggerTokens: 1_000_000,
        targetTokens: 1,
      },
    });

    config.outerMiddleware = [stopAfterModelPartials(3)];

    const result = await runToResult(config, { input: 'Hi' });

    expect(result.outcome).toBe('budget_exhausted');
    expect(modelGenClosed).toBe(true);
  });

  test('committed mid-stream retryable model failure surfaces as failure outcome, not success', async () => {
    const { config } = createTestPipelineConfig({
      model: createCommittedMidStreamFailureModel(),
      loopConfig: {
        ...defaultCharLoopConfig,
        retry: { maxRetries: 2, baseDelayMs: 1, jitter: false },
      },
    });
    const result = await runToResult(config, { input: 'Hi' });

    expect(result.outcome).toBe('failure');
  });

  test('a textless (thinking-only) final assistant message on a normal (non-degrade) turn returns "", not a prior turn\'s stale text', async () => {
    let callCount = 0;
    const model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      callCount++;
      if (callCount === 1) {
        yield { type: 'content_block_start', contentType: 'text' };
        yield { type: 'text_delta', text: 'first answer' };
        yield { type: 'content_block_stop' };
        yield { type: 'message_stop', stopReason: 'end_turn' };
        return {
          message: { role: 'assistant', content: [{ type: 'text', text: 'first answer' }] },
          stopReason: 'end_turn',
        };
      }
      yield { type: 'message_stop', stopReason: 'end_turn' };
      return {
        // Thinking-only: no `type: 'text'` block, but content is non-empty — the
        // model genuinely finished the turn with nothing to say, not a degraded call.
        message: { role: 'assistant', content: [{ type: 'thinking', text: 'internal reasoning only' }] },
        stopReason: 'end_turn',
      };
    });
    const { config } = createTestPipelineConfig({ model });
    const first = await runToResult(config, { input: 'Hi' });
    expect(first.text).toBe('first answer');

    const second = await runToResult(config, { input: 'Again', sessionId: first.sessionId });

    expect(second.outcome).toBe('success');
    expect(second.text).toBe('');
  });

  test('a model that ignores signal and never yields is still terminated by maxDurationMs mid-stream', async () => {
    // Regression for the model-stream wall-clock bound: a non-cooperative Model
    // parked inside the model (never observing the abort signal) must still be
    // bounded by the outer pipeline deadline, not hang the run indefinitely.
    function nonCooperativeModel(): Model<JsonObject, Transcript> {
      return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        await new Promise<void>(() => {});
        yield { type: 'text_delta', text: 'never' };
        return { message: { role: 'assistant', content: [] }, stopReason: 'end_turn' };
      });
    }

    const { config } = createTestPipelineConfig({
      model: nonCooperativeModel(),
      loopConfig: shortDeadlineLoopConfig,
    });

    const result = await runToResult(config, { input: 'Hi' });

    expect(result.outcome).toBe('budget_exhausted');
    expect(result.terminationReason).toContain('deadline');
  });

  test('compaction applies when the strategy compacts', async () => {
    const mockCompaction: CompactionStrategy = {
      compact(ctx) {
        const msgs = ctx.messages.slice(-2);
        return { messages: [...msgs] };
      },
    };

    const sessionLog = new SessionLog(memoryStore());
    const { config } = createTestPipelineConfig({ compaction: { strategy: mockCompaction }, sessionLog });

    // First run creates session with messages
    const first = await runToResult(config, { input: 'First' });

    // Second run triggers compaction on accumulated messages
    const second = await runToResult(config, { input: 'Second', sessionId: first.sessionId });

    const session = await sessionLog.get(second.sessionId);
    expect(session).toBeDefined();
    // After compaction keeps last 2 + new user + new assistant = 4 messages max
    expect(session!.spine.length).toBeLessThanOrEqual(4);
  });

  test('turn-entry compaction emits a discriminated compaction event (decision 11)', async () => {
    const mockCompaction: CompactionStrategy = {
      compact: (ctx) => ({ messages: ctx.messages.slice(-1) }),
    };
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createTestPipelineConfig({ compaction: { strategy: mockCompaction }, sessionLog });

    // The final decision is pinned and its opening must stay with it, so the strategy needs two earlier exchanges to drop from.
    const first = await runToResult(config, { input: 'First' });
    await runToResult(config, { input: 'Second', sessionId: first.sessionId });
    const events = await collect(streamWithSession(config, { input: 'Third', sessionId: first.sessionId }));

    const compactionEvent = events.find(
      (e) => e.type === 'execution.progress' && (e.details as Record<string, unknown> | undefined)?.kind === 'compaction',
    );
    expect(compactionEvent).toBeDefined();
    expect((compactionEvent as { details: Record<string, unknown> }).details.trigger).toBe('turn-entry');
  });
});

describe('compaction persists as an operation over ids', () => {
  function text(role: Message['role'], value: string): Message {
    return { role, content: [{ type: 'text', text: value }] };
  }

  /** A session over `sessionLog` whose spine is `count` alternating messages, entry `i` at seq `i`, saved with its state. */
  async function alternatingSession(sessionLog: SessionLog, count: number): Promise<SessionData> {
    const { session } = await sessionLog.create('agent', 'user');
    await saveWith(sessionLog, session, Array.from({ length: count }, (_, i) => text(i % 2 === 0 ? 'user' : 'assistant', `m${i + 1}`)));

    return session;
  }

  async function streamed(config: PipelineConfig, message: string, sessionId: string): Promise<RuntimeEvent[]> {
    return collect(streamWithSession(config, { input: message, sessionId, ownerId: 'user' }));
  }

  function committedOf(events: readonly RuntimeEvent[]): Record<string, unknown> | undefined {
    const committed = events.find((event) => event.type === 'execution.progress' && event.message === 'session committed');

    return committed?.type === 'execution.progress' ? committed.details : undefined;
  }

  test('a front drop moves the floor to the oldest kept exchange and prunes every record below it', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'pipeline-'));
    const sessionLog = new SessionLog(sqliteStore({ dir, slots: 1 }));
    const session = await alternatingSession(sessionLog, 8);
    const { config } = createTestPipelineConfig({ sessionLog, compaction: { strategy: keepRecent({ maxMessages: 4, keepExchanges: 2 }) } });

    const events = await streamed(config, 'Hi', session.sessionId);
    const folded = (await sessionLog.inspect(session.sessionId))!;

    expect(folded.entries.slice(0, 2).map((entry) => entry.id)).toEqual(['5', '6']);
    expect(folded.state!.retainedFromSeq).toBe(5);
    expect(committedOf(events)).toMatchObject({ pruned: { below: 5, records: 4 } });
    expect((await sessionLog.store.read(session.sessionId))!.rows.every((row) => row.seq >= 5)).toBe(true);
    sessionLog.store.closeHandles();
    rmSync(dir, { recursive: true, force: true });
  });

  test('an old entry a strategy keeps pins the floor at its record, so the records of what it dropped after it remain', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const session = await alternatingSession(sessionLog, 20);
    const pinning: CompactionStrategy = { compact: (ctx) => ({ messages: [ctx.messages[0]!, ctx.messages.at(-1)!] }) };
    const { config } = createTestPipelineConfig({ sessionLog, compaction: { strategy: pinning } });

    await streamed(config, 'Hi', session.sessionId);
    const folded = (await sessionLog.inspect(session.sessionId))!;
    const seqs = (await sessionLog.store.read(session.sessionId))!.rows.map((row) => row.seq);

    expect(folded.entries[0]!.id).toBe('1');
    expect(folded.state!.retainedFromSeq).toBe(1);
    expect(Array.from({ length: 19 }, (_, i) => i + 2).every((seq) => seqs.includes(seq))).toBe(true);
  });

  test('at turn entry a call the last turn left unanswered keeps its place before this turn\'s message, and is answered under it', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { session } = await sessionLog.create('agent', 'user');
    const call: Message = { role: 'assistant', content: [{ type: 'tool_use', name: 'probe', toolUseId: 'tu-1', input: {} }] };
    const open = (await sessionLog.open(session.sessionId))!;
    const writer = open.writer();
    for (const message of [text('user', 'old'), text('assistant', 'older'), text('user', 'go')]) {
      writer.append(bodiesOf(message)[0]!);
    }

    writer.actionIntent(writer.append(bodiesOf(call)[0]!).id, ['tu-1']);
    await writer.flush('commit');
    await open.release();
    sessionLog.evict(session.sessionId);
    // Turn-entry compaction runs before the turn's message is appended, so the strategy sees [old, older, go] with the call protected.
    const keepLast: CompactionStrategy = { compact: (ctx) => ({ messages: ctx.messages.slice(-1) }) };
    const { config } = createTestPipelineConfig({ sessionLog, compaction: { strategy: keepLast } });

    const events = await streamed(config, 'again', session.sessionId);
    const folded = (await sessionLog.inspect(session.sessionId))!;

    expect(events.some((event) => event.type === 'execution.progress' && event.details?.kind === 'compaction' && event.details.status === 'applied')).toBe(true);
    expect(folded.entries.slice(0, 2).map((entry) => entry.id)).toEqual(['3', '4']);
    expect(folded.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'opening', 'decision']);
    expect(folded.entries[2]).toMatchObject({ kind: 'answer', actionId: 'tu-1' });
    expect(folded.entries[3]!.input).toBe('again');
    expect(folded.actionExecution).toEqual({ kind: 'idle' });
  });
});

describe('a large opening the turn-entry compaction never saw', () => {
  // Turn-entry compaction runs before the opening is appended, so the in-loop consultation before
  // the first call is what sees it.
  test('is compacted around by the in-loop consultation before the first model call', async () => {
    const consulted: { trigger: string; over: boolean; messages: number }[] = [];
    const keepLastTwo: CompactionStrategy = {
      compact(ctx) {
        consulted.push({ trigger: ctx.trigger, over: isOverTrigger(ctx), messages: ctx.messages.length });

        return isOverTrigger(ctx) ? { messages: ctx.messages.slice(-2) } : unchanged(ctx);
      },
    };
    const sessionLog = new SessionLog(memoryStore());
    const { config: triggered } = createTestPipelineConfig({ sessionLog, compaction: { strategy: keepLastTwo, triggerTokens: 5_000, targetTokens: 1_000 } });
    // The final decision is pinned with the opening that precedes it, so the strategy needs earlier exchanges to drop from.
    const seed = await runToResult(triggered, { input: 'a short question' });
    await runToResult(triggered, { input: 'another short question', sessionId: seed.sessionId });
    consulted.length = 0;

    const events = await collect(streamWithSession(triggered, { input: 'x'.repeat(40_000), sessionId: seed.sessionId }));

    const applied = events.findIndex((event) => event.type === 'execution.progress' && event.details?.kind === 'compaction' && event.details.status === 'applied');
    const firstCall = events.findIndex((event) => event.type === 'execution.started' && event.producer.kind === 'model');

    expect(consulted[0]).toEqual({ trigger: 'turn-entry', over: false, messages: 3 });
    expect(consulted[1]).toEqual({ trigger: 'in-loop', over: true, messages: 4 });
    expect(applied).toBeGreaterThan(-1);
    expect(applied).toBeLessThan(firstCall);
  });
});

describe('the turn\'s opening under in-loop compaction', () => {
  test('is hidden from the strategy while its request is pending, so no strategy can drop what the model is answering', async () => {
    const seen: { trigger: string; texts: string[] }[] = [];
    const observing: CompactionStrategy = {
      compact(ctx) {
        seen.push({ trigger: ctx.trigger, texts: ctx.messages.flatMap((message) => message.content.flatMap((block) => (block.type === 'text' ? [block.text] : []))) });

        return unchanged(ctx);
      },
    };
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createTestPipelineConfig({ sessionLog, compaction: { strategy: observing } });
    const seed = await runToResult(config, { input: 'first question' });
    await sessionLog.admit(seed.sessionId, { requestId: 'req-pending', input: { kind: 'input', input: 'pending question' } });
    seen.length = 0;

    await runToResult(config, { input: 'pending question', sessionId: seed.sessionId, requestId: 'req-pending' });

    const inLoop = seen.find((consulted) => consulted.trigger === 'in-loop');
    expect(inLoop!.texts).toEqual(['first question']);
  });
});

describe('compaction on resume (T4)', () => {
  const dropToRecent: CompactionStrategy = {
    compact: (ctx) => {
      if (ctx.messages.length <= 3) {
        return unchanged(ctx);
      }

      const kept = [ctx.messages[0]!, ...ctx.messages.slice(-2)];
      return { messages: kept };
    },
  };

  async function pauseSessionWithHistory(strategy: CompactionStrategy) {
    const sessionLog = new SessionLog(memoryStore());
    const { session } = await sessionLog.create('default', 'anonymous');
    await saveWith(sessionLog, session, [
      { role: 'user', content: [{ type: 'text', text: 'old-1' }] },
      { role: 'assistant', content: [{ type: 'text', text: 'old-2' }] },
      { role: 'user', content: [{ type: 'text', text: 'old-3' }] },
      { role: 'assistant', content: [{ type: 'text', text: 'old-4' }] },
    ]);

    const { config } = createTestPipelineConfig({
      model: createCharNeedsHumanModel(),
      registry: createNeedsHumanRegistry(),
      sessionLog,
      compaction: { strategy },
    });

    const first = await runToResult(config, { input: 'help me', sessionId: session.sessionId });
    expect(first.outcome).toBe('suspended');
    return { config, sessionLog, sessionId: session.sessionId };
  }

  test('resumeStreamWithSession runs the shared compaction step when the predicate fires', async () => {
    const { config, sessionLog, sessionId } = await pauseSessionWithHistory(dropToRecent);

    const events = await collect(resumeStreamWithSession(config, sessionId, 'here is the help'));

    const resumeCompaction = events.find(
      (e) => e.type === 'execution.progress' && (e.details as Record<string, unknown> | undefined)?.trigger === 'resume',
    );
    expect(resumeCompaction).toBeDefined();

    const session = await sessionLog.get(sessionId);
    // The pre-pause history was dropped on resume.
    expect(session!.spine.some((entry) => entry.text === 'old-2' || entry.input === 'old-2')).toBe(false);
  });

  const GATED_CALL = { name: 'gated', toolUseId: 'tu-gated', input: {} };

  function gatedTool(approved: () => Promise<boolean> | boolean) {
    return createExecutable({
      name: 'gated',
      kind: 'action',
      description: 'Asks first.',
      schema: z.object({}),
      suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'confirm?' }), approved },
      execute: () => 'ran',
    });
  }

  function countingCompaction(counter: { calls: number }, script: Array<string | Array<typeof GATED_CALL>> = [[GATED_CALL], 'done']): Model<JsonObject, Transcript> {
    const model = withCompaction(scriptedModel(script), { strategy: keepRecent({ maxMessages: 1, keepExchanges: 1 }), triggerTokens: 0 });

    return {
      ...model,
      compact(ask, ctx) {
        counter.calls += 1;

        return model.compact!(ask, ctx);
      },
    };
  }

  test('a resume fenced by another log\'s resume consults no compaction, and its resident view stays the store\'s fold', async () => {
    const store = sqliteStore({ dir: ':memory:' });
    const counter = { calls: 0 };
    let sessionId = '';
    const harnessB = await openHarness({ store, model: scriptedModel(['done']), executables: [gatedTool(() => true)] });
    const harnessA = await openHarness({
      store,
      model: countingCompaction(counter),
      executables: [gatedTool(async () => {
        expect((await drain(harnessB.resume(sessionId, 'yes'))).outcome).toBe('success');

        return true;
      })],
    });
    const paused = await drain(harnessA.turn({ input: 'go' }));
    sessionId = paused.sessionId;
    expect(paused.outcome).toBe('suspended');
    counter.calls = 0;

    const resumed = await drain(harnessA.resume(sessionId, 'yes'));

    expect(resumed.error?.code).toBe(CoreErrors.SESSION_FENCED.code);
    expect(counter.calls).toBe(0);
    const cold = (await new SessionLog(store).inspect(sessionId))!;
    expect((await harnessA.log.get(sessionId))!.spine.map((entry) => entry.id)).toEqual(cold.entries.map((entry) => entry.id));
  });

  test('a claimed resume records its claim before the compaction it then makes', async () => {
    const store = memoryStore();
    const harness = await openHarness({ store, model: countingCompaction({ calls: 0 }, ['hi', [GATED_CALL], 'done']), executables: [gatedTool(() => true)] });
    const first = await drain(harness.turn({ input: 'hello' }));
    const paused = await drain(harness.turn({ input: 'go', sessionId: first.sessionId }));
    const { rows: before } = (await store.read(paused.sessionId))!;
    const lastSeq = before.at(-1)!.seq;

    expect((await drain(harness.resume(paused.sessionId, 'yes'))).outcome).toBe('success');

    const rows = (await store.read(paused.sessionId))!.rows.filter((row) => row.seq > lastSeq);
    const claim = rows.find((row) => row.kind === 'state')!;
    const compaction = rows.find((row) => row.kind === 'compaction')!;
    expect(claim.seq).toBeLessThan(compaction.seq);
  });

  test('a resume that compacts opens its stream with the root\'s start, and the compaction starts under it', async () => {
    const { config, sessionId } = await pauseSessionWithHistory(dropToRecent);

    const events = await collect(resumeStreamWithSession(config, sessionId, 'here is the help'));

    expect(events.some((event) => event.type === 'execution.progress' && event.details?.kind === 'compaction' && event.details.trigger === 'resume')).toBe(true);
    expectStartsAfterParents(events);
  });

  test('a resume below the threshold is unchanged: its compaction says only that it was declined', async () => {
    const highThreshold: CompactionStrategy = { compact: (ctx) => unchanged(ctx) };
    const { config, sessionId } = await pauseSessionWithHistory(highThreshold);

    const events = await collect(resumeStreamWithSession(config, sessionId, 'here is the help'));

    const resumeCompaction = events.flatMap((e) => (e.type === 'execution.progress' && e.details?.kind === 'compaction' && e.details.trigger === 'resume' ? [e.details.status] : []));
    expect(resumeCompaction).toEqual(['declined']);
  });
});

describe('a turn\'s stream opens with its root\'s start', () => {
  const keepLast: CompactionStrategy = { compact: (ctx) => ({ messages: ctx.messages.slice(-1) }) };

  async function compactingAtEntry(on?: OnConfig): Promise<{ config: PipelineConfig; sessionId: string }> {
    const { config } = createTestPipelineConfig({ compaction: { strategy: keepLast }, on });
    // The final decision is pinned with its opening, so two earlier exchanges give the strategy something to drop.
    const first = await runToResult(config, { input: 'First' });
    await runToResult(config, { input: 'Second', sessionId: first.sessionId });

    return { config, sessionId: first.sessionId };
  }

  function isPrefix(event: RuntimeEvent): boolean {
    return event.producer.id === 'middleware:compaction-strategy' || (event.type === 'execution.progress' && event.details?.kind === 'compaction');
  }

  test('a plain turn', async () => {
    const { config } = createTestPipelineConfig();

    expectStartsAfterParents(await collect(streamWithSession(config, { input: 'Hi' })));
  });

  test('a turn that compacts at entry: the compaction starts under the root, after its start', async () => {
    const { config, sessionId } = await compactingAtEntry();

    const events = await collect(streamWithSession(config, { input: 'Third', sessionId }));

    expect(events.some((event) => event.type === 'execution.progress' && event.details?.kind === 'compaction' && event.details.status === 'applied')).toBe(true);
    expectStartsAfterParents(events);
  });

  test('outer middleware and eachEvent still see the prefix, after the root\'s start', async () => {
    const hooked: RuntimeEvent[] = [];
    const wrapped: RuntimeEvent[] = [];
    const { config, sessionId } = await compactingAtEntry({ eachEvent(event) { hooked.push(event); } });
    config.outerMiddleware = [function (next: Process): Process {
      return async function* (input, ctx) {
        for await (const event of next(input, ctx)) {
          wrapped.push(event);
          yield event;
        }
      };
    }];

    await collect(streamWithSession(config, { input: 'Third', sessionId }));

    for (const seen of [hooked, wrapped]) {
      expect(seen.some(isPrefix)).toBe(true);
      expectStartsAfterParents(seen);
    }
  });

  test('a turn aborted before its root starts still delivers its prefix, ahead of the root\'s terminal', async () => {
    const { config, sessionId } = await compactingAtEntry();
    const invCtx = await hydrate(config, { mode: 'new', request: { input: 'Third', sessionId } });
    const { events: prefixEvents, invCtx: ctx } = await compact(config, invCtx);
    const controller = new AbortController();
    controller.abort('stop');
    expect(prefixEvents.some(isPrefix)).toBe(true);

    const events = await collect(runStream(config, ctx, controller.signal, prefixEvents));

    expect(events.slice(0, -1).filter(isPrefix)).toHaveLength(prefixEvents.filter(isPrefix).length);
    expect(events.at(-1)).toMatchObject({ type: 'execution.failed', error: { code: CoreErrors.CANCELLED.code } });
    // Rebound to the root's id, as a prefix is when the root runs.
    expect(events.filter((event) => event.executionId === '' || event.producer.parentExecutionId === '')).toEqual([]);
  });
});

describe('characterization: streamWithSession', () => {
  test('yields events with sessionId and ends with correct session state', async () => {
    const { config, sessionLog } = createTestPipelineConfig();
    const events = await collect(streamWithSession(config, { input: 'Hi' }));

    expect(events.length).toBeGreaterThan(0);

    for (const event of events) {
      expect(event.sessionId).toBeTruthy();
    }

    const partialEvent = events.find(
      (e) => e.type === 'execution.partial' && e.producer.kind === 'model',
    );
    expect(partialEvent).toBeDefined();

    const completedEvent = events.find(
      (e) => e.type === 'execution.completed' && e.producer.kind === 'turn',
    );
    expect(completedEvent).toBeDefined();

    expect(events[0]).toBeDefined();
    const sessionId = events[0]!.sessionId;
    const session = await sessionLog.get(sessionId);
    expect(session).toBeDefined();
    expect(session!.pauseMetadata).toBeUndefined();
    expect(session!.spine.length).toBeGreaterThanOrEqual(2);
  });
});

describe('a turn that pauses persists its pauseMetadata, whichever way it is driven', () => {
  const entries: Array<[string, (config: PipelineConfig, message: string, outcome: TurnOutcome) => Promise<string>]> = [
    ['runToResult', async (config, message, outcome) => {
      const result = await runToResult(config, { input: message });

      expect(result.outcome).toBe(outcome);
      expect(result.terminationReason).toBeTruthy();

      return result.sessionId;
    }],
    ['streamWithSession', async (config, message) => {
      const events = await collect(streamWithSession(config, { input: message }));

      expect(events[0]).toBeDefined();

      return events[0]!.sessionId;
    }],
  ];

  test.each(entries)('%s: needs_human sets pauseMetadata on the session', async (_entry, drive) => {
    const { config, sessionLog } = createTestPipelineConfig({ model: createCharNeedsHumanModel() });

    const session = await sessionLog.get(await drive(config, 'Help', 'suspended'));

    expect(session).toBeDefined();
    expect(session!.pauseMetadata).toBeDefined();
    expect(session!.pauseMetadata!.reason).toBe('defer');
    expect(toolPause(session!.pauseMetadata).actionId).toBe('tu-nh-char-1');
    expect(toolPause(session!.pauseMetadata).actionInput).toEqual({ reason: 'Need user input', userMessage: 'I need some help from a human agent' });
  });

  test.each(entries)('%s: budget_exhausted sets pauseMetadata on the session', async (_entry, drive) => {
    const { config, sessionLog } = createTestPipelineConfig({
      model: createCharBudgetExhaustionModel(),
      registry: createCharToolRegistry(),
      loopConfig: oneIterationLoopConfig,
    });

    const session = await sessionLog.get(await drive(config, 'Work', 'budget_exhausted'));

    expect(session).toBeDefined();
    expect(session!.pauseMetadata).toBeDefined();
    expect(session!.pauseMetadata!.reason).toBe('budget_exhausted');
  });
});

describe('TurnRequest.parentExecutionId (sub-agent-trace-nesting)', () => {
  test('propagates to the agent-kind execution.started event as producer.parentExecutionId', async () => {
    const { config } = createTestPipelineConfig();
    const events = await collect(streamWithSession(config, { input: 'Hi', parentExecutionId: 'delegating-tool-exec-1' }));

    const started = events.find(
      (e) => e.type === 'execution.started' && e.producer.kind === 'turn',
    );

    expect(started).toBeDefined();
    expect(started!.producer.parentExecutionId).toBe('delegating-tool-exec-1');
  });

  test('absent parentExecutionId leaves producer.parentExecutionId undefined (regression: unchanged single-agent shape)', async () => {
    const { config } = createTestPipelineConfig();
    const events = await collect(streamWithSession(config, { input: 'Hi' }));

    const started = events.find(
      (e) => e.type === 'execution.started' && e.producer.kind === 'turn',
    );

    expect(started).toBeDefined();
    expect(started!.producer.parentExecutionId).toBeUndefined();
  });
});

describe('ResumeOptions.parentExecutionId', () => {
  test('links the resumed agent execution.started to the enclosing execution', async () => {
    const { config } = createTestPipelineConfig({ model: createCharNeedsHumanModel() });
    const pauseResult = await runToResult(config, { input: 'Help' });
    const events = await collect(resumeStreamWithSession(config, pauseResult.sessionId, 'User response', { parentExecutionId: 'delegating-tool-exec-1' }));

    const started = events.find((e) => e.type === 'execution.started' && e.producer.kind === 'turn');

    expect(started?.producer.parentExecutionId).toBe('delegating-tool-exec-1');
  });
});

describe('characterization: resumeToResult', () => {
  test('resume needs_human continues execution and clears pauseMetadata', async () => {
    const model = createCharNeedsHumanModel();
    const { config, sessionLog } = createTestPipelineConfig({ model });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');

    const resumeResult = await resumeToResult(config, pauseResult.sessionId, 'User response');
    expect(resumeResult.outcome).toBe('success');
    expect(resumeResult.text).toBe('Resumed OK');

    const session = await sessionLog.get(pauseResult.sessionId);
    expect(session!.pauseMetadata).toBeUndefined();
  });

  test('state reduced earlier in a turn survives a later mid-turn suspend; resume hydrates the reduced state', async () => {
    const model = scriptedModel([
      [{ name: 'tally', toolUseId: 'tu-fold-1', input: {} }],
      [{ name: 'needs_human', toolUseId: 'tu-nh-1', input: { reason: 'Need input' } }],
      'Resumed after fold',
    ]);

    const needsHuman = createExecutable({
      name: 'needs_human',
      kind: 'action',
      description: 'Pause and hand off to a human operator.',
      schema: z.object({ reason: z.string() }),
      suspend: {
        willSuspend(input: unknown) {
          return { mode: 'defer' as const, value: (input as { reason?: string }).reason ?? 'Connecting you to a human' };
        },
      },
      execute: async (input: unknown) => (input as { reason?: string }).reason ?? 'Connecting you to a human',
    });
    const tally = createExecutable({
      name: 'tally',
      kind: 'action',
      description: 'Count a call.',
      schema: z.object({}),
      execute: () => 'counted',
    });
    const countReducer: SessionReducer<Record<string, unknown>> = (state, action) => {
      if (action.type !== 'executed' || action.actionName !== 'tally' || action.status !== 'success') {
        return state;
      }
      return { calls: (state.calls as number) + 1 };
    };

    const { config, sessionLog } = createTestPipelineConfig({
      model,
      registry: new ExecutableRegistry([needsHuman, tally]),
      initialSessionState: { calls: 0 },
      sessionReducer: countReducer,
    });

    const pauseResult = await runToResult(config, { input: 'Count this, then check with a human.' });
    expect(pauseResult.outcome).toBe('suspended');

    // The count from before the suspend is already persisted -- not lost, not re-applied.
    const pausedSession = await sessionLog.get(pauseResult.sessionId);
    expect(pausedSession!.sessionState).toEqual({ calls: 1 });

    const resumeResult = await resumeToResult(config, pauseResult.sessionId, 'Go ahead');
    expect(resumeResult.outcome).toBe('success');

    const resumedSession = await sessionLog.get(pauseResult.sessionId);
    expect(resumedSession!.sessionState).toEqual({ calls: 1 });
  });

  test('resume budget_exhausted continues execution', async () => {
    const model = createCharBudgetExhaustionModel();
    const { config, sessionLog } = createTestPipelineConfig({
      model,
      registry: createCharToolRegistry(),
      loopConfig: oneIterationLoopConfig,
    });

    const pauseResult = await runToResult(config, { input: 'Work' });
    expect(pauseResult.outcome).toBe('budget_exhausted');

    const resumeResult = await resumeToResult(config, pauseResult.sessionId, 'Continue');
    expect(resumeResult.outcome).toBe('success');
    expect(resumeResult.text).toBe('Budget resumed');

    const session = await sessionLog.get(pauseResult.sessionId);
    expect(session!.pauseMetadata).toBeUndefined();
  });

  test('resume fails when session not found', async () => {
    const { config } = createTestPipelineConfig();

    expect((await resumeToResult(config, 'nonexistent-session-id')).error?.message).toContain('Session not found');
  });

  test('resume fails when session not paused', async () => {
    const { config } = createTestPipelineConfig();
    const result = await runToResult(config, { input: 'Hello' });
    expect(result.outcome).toBe('success');

    expect((await resumeToResult(config, result.sessionId)).error?.message).toContain('is not paused');
  });

  test('resume needs_human fails when response not provided', async () => {
    const { config } = createTestPipelineConfig({
      model: createCharNeedsHumanModel(),
    });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');

    expect((await resumeToResult(config, pauseResult.sessionId)).error?.message).toContain('Payload is required');
  });

  test('resume with outputSchema threads to assembleResult', async () => {
    const model = createCharNeedsHumanModel();
    const { config } = createTestPipelineConfig({ model });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');

    const schema = z.object({ answer: z.string() });
    const resumeResult = await resumeToResult(config, pauseResult.sessionId, 'User response', { outputSchema: schema });
    // Model returns non-JSON text ('Resumed OK'), so structured should be undefined
    expect(resumeResult.structured).toBeUndefined();
  });
});

describe('resume validation failures', () => {
  function createDeleteFileModel(): Model<JsonObject, Transcript> {
    return scriptedModel([[{ name: 'delete_file', toolUseId: 'tu-del-1', input: { path: '/tmp/x' } }], 'Done']);
  }

  function createDeleteFileRegistry(onInvalidResume?: (payload: unknown) => unknown): ExecutableRegistry {
    const tool = createExecutable<{ path: string }>({
      name: 'delete_file',
      kind: 'action',
      description: 'Delete a file.',
      schema: z.object({ path: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm deletion' }),
        resumeSchema: z.object({ decision: z.literal('approve') }),
        onInvalidResume,
        approved: () => true,
      },
      execute: async () => 'deleted',
    });
    return new ExecutableRegistry([tool]);
  }

  async function toolResultFor(sessionLog: SessionLog, sessionId: string, toolUseId: string): Promise<ToolResultBlock | undefined> {
    const session = await sessionLog.get(sessionId);
    const answer = session!.spine.find((entry) => entry.actionId === toolUseId);

    return answer && messageOf(answer)!.content[0] as ToolResultBlock;
  }

  test('invalid resume payload emits a resume-validation-failed event with actionName and issues', async () => {
    const model = createDeleteFileModel();
    const registry = createDeleteFileRegistry();
    const { config } = createTestPipelineConfig({ model, registry });

    const pauseResult = await runToResult(config, { input: 'delete' });
    expect(pauseResult.outcome).toBe('suspended');

    const events = await collect(resumeStreamWithSession(config, pauseResult.sessionId, { decision: 'reject' }));

    const validationEvent = events.find(
      (e) => e.type === 'execution.progress' && (e as { message?: string }).message === 'resume validation failed',
    ) as { details?: Record<string, unknown> } | undefined;

    expect(validationEvent).toBeDefined();
    expect(validationEvent!.details?.actionName).toBe('delete_file');
    expect(Array.isArray(validationEvent!.details?.issues)).toBe(true);
    expect((validationEvent!.details?.issues as unknown[]).length).toBeGreaterThan(0);
  });

  test('onInvalidResume that throws is caught: resume does not crash, and a hook-error tool_result is recorded', async () => {
    const model = createDeleteFileModel();
    const registry = createDeleteFileRegistry(() => {
      throw new Error('handler exploded');
    });
    const { config, sessionLog } = createTestPipelineConfig({ model, registry });

    const pauseResult = await runToResult(config, { input: 'delete' });
    expect(pauseResult.outcome).toBe('suspended');

    const resumeResult = await resumeToResult(config, pauseResult.sessionId, { decision: 'reject' });
    expect(resumeResult.outcome).toBe('success');

    const toolResult = await toolResultFor(sessionLog, pauseResult.sessionId, 'tu-del-1');
    expect(toolResult).toBeDefined();
    expect(toolResult!.status).toBe('error');
    expect((toolResult!.content[0] as TextBlock).text).toContain('onInvalidResume handler failed');
  });

  test('onInvalidResume returning undefined does not leak the literal string "undefined" onto the wire', async () => {
    const model = createDeleteFileModel();
    const registry = createDeleteFileRegistry(() => undefined);
    const { config, sessionLog } = createTestPipelineConfig({ model, registry });

    const pauseResult = await runToResult(config, { input: 'delete' });
    const resumeResult = await resumeToResult(config, pauseResult.sessionId, { decision: 'reject' });
    expect(resumeResult.outcome).toBe('success');

    const toolResult = await toolResultFor(sessionLog, pauseResult.sessionId, 'tu-del-1');
    expect(toolResult).toBeDefined();
    expect((toolResult!.content[0] as TextBlock).text).not.toBe('undefined');
  });

  test('invalid immediate-mode resume without onInvalidResume reports the tool as NOT run (status: error), not success', async () => {
    const model = createDeleteFileModel();
    const registry = createDeleteFileRegistry(); // no onInvalidResume
    const { config, sessionLog } = createTestPipelineConfig({ model, registry });

    const pauseResult = await runToResult(config, { input: 'delete' });
    await resumeToResult(config, pauseResult.sessionId, { decision: 'reject' });

    const toolResult = await toolResultFor(sessionLog, pauseResult.sessionId, 'tu-del-1');
    expect(toolResult).toBeDefined();
    expect(toolResult!.status).toBe('error');
    expect((toolResult!.content[0] as TextBlock).text).toContain('did not run');
  });
});

describe('characterization: resumeStreamWithSession', () => {
  test('resume stream forwards outputSchema to the loop, same as resumeToResult', async () => {
    let callCount = 0;
    // The chat composition reads the schema off the view to extract the reply's JSON, so a resume that dropped it would not validate.
    const model = chatModel({ system: SYSTEM, provider: playProvider(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      callCount += 1;

      if (callCount === 1) {
        return {
          message: { role: 'assistant', content: [{ type: 'tool_use', name: 'needs_human', toolUseId: 'tu-nh-schema-1', input: { reason: 'Need input', userMessage: 'help' } }] },
          stopReason: 'tool_use',
        };
      }

      return {
        message: { role: 'assistant', content: [{ type: 'text', text: '```json\n{"answer":"ok"}\n```' }] },
        stopReason: 'end_turn',
      };
    }) });
    const { config } = createTestPipelineConfig({ model });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');

    const schema = z.object({ answer: z.string() });
    const events = await collect(resumeStreamWithSession(config, pauseResult.sessionId, 'User response', { outputSchema: schema }));

    // Previously omitted on this path (unlike resumeToResult), so a streaming resume never
    // injected the schema instruction or validated the final text against it.
    const completed = events.find((e) => e.type === 'execution.completed' && e.producer.kind === 'turn');
    expect((completed as { result: { structured: unknown } } | undefined)?.result.structured).toEqual({ answer: 'ok' });
  });

  test('resume stream yields events with sessionId', async () => {
    const model = createCharNeedsHumanModel();
    const { config } = createTestPipelineConfig({ model });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');

    const events = await collect(resumeStreamWithSession(config, pauseResult.sessionId, 'User response'));

    expect(events.length).toBeGreaterThan(0);

    for (const event of events) {
      expect(event.sessionId).toBeTruthy();
    }

    const partialEvent = events.find(
      (e) => e.type === 'execution.partial' && e.producer.kind === 'model',
    );
    expect(partialEvent).toBeDefined();
  });

  test('resume stream clears pauseMetadata after successful resume', async () => {
    const model = createCharNeedsHumanModel();
    const { config, sessionLog } = createTestPipelineConfig({ model });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');

    const pausedSession = await sessionLog.get(pauseResult.sessionId);
    expect(pausedSession!.pauseMetadata).toBeDefined();
    const pausedMessageCount = pausedSession!.spine.length;

    await collect(resumeStreamWithSession(config, pauseResult.sessionId, 'User response'));

    const resumedSession = await sessionLog.get(pauseResult.sessionId);
    expect(resumedSession!.pauseMetadata).toBeUndefined();
    expect(resumedSession!.spine.length).toBeGreaterThan(pausedMessageCount);
  });
});

describe('PERF-07: partial text accumulation', () => {
  test('reduceToResult does not retain partials when finalText is set', async () => {
    // Normal completion: agent loop produces execution.completed with loopResult.text.
    // reduceToResult sets finalText and releases textParts (no duplicate retention).
    const { config } = createTestPipelineConfig({ model: scriptedModel(['Test response']) });
    const result = await runToResult(config, { input: 'test' });

    // Text comes from finalText (loopResult), not textParts.join('')
    expect(result.text).toBe('Test response');
    expect(result.outcome).toBe('success');
  });

  test('guard-terminated run without finalText falls back to accumulated partials', async () => {
    // When a guard terminates before the agent produces execution.completed,
    // there is no finalText. Text falls back to accumulated textParts.
    const { config } = createTestPipelineConfig({
      model: createCharBudgetExhaustionModel(),
      registry: createCharToolRegistry(),
      loopConfig: oneIterationLoopConfig,
    });

    const result = await runToResult(config, { input: 'test' });

    expect(result.outcome).toBe('budget_exhausted');
    // Model only does tool_use (no text_delta events), so no partials accumulated
    // and no finalText — text is empty string
    expect(result.text).toBe('');
  });
});

describe('composition: pipeline primitives', () => {
  test('manual composition produces same result as runToResult', async () => {
    const { config, sessionLog } = createTestPipelineConfig();

    // Step 1: Hydrate
    const invCtx = await hydrate(config, { mode: 'new', request: { input: 'Hi' } });

    // Step 2: Compact
    const { events: prefixEvents, invCtx: ctx } = await compact(config, invCtx);

    // Step 3: Stream + track
    const tracker = createTerminationTracker();
    const collectedEvents: RuntimeEvent[] = [];

    for await (const event of runStream(config, ctx, undefined, prefixEvents)) {
      tracker.observe(event);
      collectedEvents.push(event);
    }

    // Step 4: Finalize
    const { pauseMetadata } = tracker.result();
    ctx.session.pauseMetadata = pauseMetadata;
    await finalizeInvocation(config, ctx);

    // Assert: matches runToResult contract
    const { outcome, terminationReason } = tracker.result();
    expect(outcome).toBe('success');
    expect(terminationReason).toBeUndefined();
    expect(collectedEvents.length).toBeGreaterThan(0);

    // Assert: session persisted correctly
    const session = await sessionLog.get(ctx.session.sessionId);
    expect(session).toBeDefined();
    expect(session!.spine.length).toBeGreaterThanOrEqual(2);
    expect(session!.pauseMetadata).toBeUndefined();

    // Assert: events contain expected lifecycle events
    const hasModelPartial = collectedEvents.some(
      (e) => e.type === 'execution.partial' && e.producer.kind === 'model',
    );
    expect(hasModelPartial).toBe(true);

    const hasTurnCompleted = collectedEvents.some(
      (e) => e.type === 'execution.completed' && e.producer.kind === 'turn',
    );
    expect(hasTurnCompleted).toBe(true);
  });
});

describe('the turn\'s identity is the log\'s', () => {
  function seenUsers(): { seen: string[]; on: OnConfig } {
    const seen: string[] = [];

    return { seen, on: { beforeModelCall(context) { seen.push(context.ownerId); }, afterTurn(context) { seen.push(context.ownerId); } } };
  }

  test('a turn on an existing session runs as its stored owner, whatever ownerId the request names', async () => {
    const { seen, on } = seenUsers();
    const { config, sessionLog } = createTestPipelineConfig({ on });
    const first = await runToResult(config, { input: 'Hi', ownerId: 'ada' });
    seen.length = 0;

    expect((await runToResult(config, { input: 'Hi again', sessionId: first.sessionId, ownerId: 'bob' })).outcome).toBe('success');
    expect(seen).toEqual(['ada', 'ada']);
    expect(await sessionLog.ownerOf(first.sessionId)).toBe('ada');
  });

  test('a turn with no sessionId creates a session owned by its ownerId, else by defaultOwnerId, else by anonymous', async () => {
    const { config, sessionLog } = createTestPipelineConfig();
    const named = await runToResult(config, { input: 'Hi', ownerId: 'ada' });
    const defaulted = await runToResult({ ...config, defaultOwnerId: 'svc' }, { input: 'Hi' });
    const anonymous = await runToResult(config, { input: 'Hi' });

    expect([await sessionLog.ownerOf(named.sessionId), await sessionLog.ownerOf(defaulted.sessionId), await sessionLog.ownerOf(anonymous.sessionId)]).toEqual(['ada', 'svc', 'anonymous']);
  });

  test('a resume names no user and runs as the stored owner', async () => {
    const { seen, on } = seenUsers();
    const { config } = createTestPipelineConfig({ model: createCharNeedsHumanModel(), on });
    const paused = await runToResult(config, { input: 'Help', ownerId: 'ada' });
    expect(paused.outcome).toBe('suspended');
    seen.length = 0;

    // @ts-expect-error a resume takes no user
    const resumed = await resumeToResult(config, paused.sessionId, 'User response', { ownerId: 'bob' });

    expect(resumed.error?.code).toBeUndefined();
    expect(seen.length).toBeGreaterThan(0);
    expect(new Set(seen)).toEqual(new Set(['ada']));
  });
});

describe('a session id the log does not hold', () => {
  test.each([[`0.${'0'.repeat(32)}`], ['caller-chosen'], ['']])('runToResult on %j fails with SESSION_NOT_FOUND under that id and creates nothing', async (sessionId) => {
    const { config, sessionLog } = createTestPipelineConfig();

    const result = await runToResult(config, { input: 'Hi', sessionId, ownerId: 'user-1' });

    expect(result.outcome).toBe('failure');
    expect(result.error?.code).toBe(CoreErrors.SESSION_NOT_FOUND.code);
    expect(result.sessionId).toBe(sessionId);
    expect((await sessionLog.listByOwner('user-1', { delegates: true })).sessions).toEqual([]);
  });

  test.each([[`0.${'0'.repeat(32)}`], ['']])('streamWithSession on %j ends in one started and one failed with SESSION_NOT_FOUND, each under that id', async (sessionId) => {
    const { config, sessionLog } = createTestPipelineConfig();
    const events = await collect(streamWithSession(config, { input: 'Hi', sessionId, ownerId: 'user-1' }));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.failed']);
    expect(events.at(-1)).toMatchObject({ type: 'execution.failed', error: { code: CoreErrors.SESSION_NOT_FOUND.code, details: { sessionId } } });
    expect(events.every((event) => event.sessionId === sessionId)).toBe(true);
    expect((await sessionLog.listByOwner('user-1', { delegates: true })).sessions).toEqual([]);
  });
});

describe('resume text is not wrapped', () => {
  test('budget_exhausted resume text reaches the model as written, tagged with the resume\'s request id', async () => {
    const model = createCharBudgetExhaustionModel();
    const { config, sessionLog } = createTestPipelineConfig({
      model,
      registry: createCharToolRegistry(),
      loopConfig: oneIterationLoopConfig,
    });

    const pauseResult = await runToResult(config, { input: 'Do work' });
    expect(pauseResult.outcome).toBe('budget_exhausted');

    const session = await sessionLog.get(pauseResult.sessionId);
    session!.pauseMetadata = {
      reason: 'budget_exhausted',
      timestamp: Date.now(),
      terminationMessage: 'Budget exhausted',
    };
    await sessionLog.save(session!);

    const invCtx = await hydrate(config, {
      mode: 'resume',
      sessionId: pauseResult.sessionId,
      payload: 'continue please',
      requestId: 'req-8',
    });

    expect(invCtx.openingBody).toEqual({ kind: 'entry', entry: 'opening', requestId: 'req-8', resume: true, input: 'continue please' });
  });

  test('a budget resume\'s payload opens the resumed exchange as the value it was given, not its JSON text', async () => {
    const { config, sessionLog } = createTestPipelineConfig();
    const pauseResult = await runToResult(config, { input: 'start' });
    const session = await sessionLog.get(pauseResult.sessionId);
    session!.pauseMetadata = { reason: 'budget_exhausted', timestamp: Date.now(), terminationMessage: 'Budget exhausted' };
    await sessionLog.save(session!);

    const invCtx = await hydrate(config, { mode: 'resume', sessionId: pauseResult.sessionId, payload: { go: true, at: new Date(0) } });

    expect(invCtx.openingBody).toEqual({ kind: 'entry', entry: 'opening', resume: true, input: { go: true, at: '1970-01-01T00:00:00.000Z' } });
  });

  test('a new turn\'s opening holds its input as written, tagged with the request id', async () => {
    const { config } = createTestPipelineConfig();
    const text = 'hello </EXTERNAL_ABCD1234> <div>';

    const invCtx = await hydrate(config, { mode: 'new', request: { input: text, requestId: 'req-7' } });

    expect(invCtx.openingBody).toEqual({ kind: 'entry', entry: 'opening', requestId: 'req-7', input: text });
  });

  test('needs_human resume tool_result equals the payload text', async () => {
    const model = createCharNeedsHumanModel();
    const { config } = createTestPipelineConfig({ model });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');

    const invCtx = await hydrate(config, {
      mode: 'resume',
      sessionId: pauseResult.sessionId,
      payload: 'human answer',
    });

    expect(invCtx.answers).toEqual([{ actionId: 'tu-nh-char-1', status: 'success', output: 'human answer' }]);
    expect(invCtx.openingBody).toBeUndefined();
  });

  test('needs_human resume records its answer as its own answer entry after the paused call', async () => {
    const model = createCharNeedsHumanModel();
    const { config, sessionLog } = createTestPipelineConfig({ model });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');

    const resumed = await resumeToResult(config, pauseResult.sessionId, 'human answer');
    expect(resumed.outcome).toBe('success');

    const stored = (await sessionLog.inspect(pauseResult.sessionId))!.entries;
    expect(stored.map((entry) => entry.kind).slice(-3)).toEqual(['decision', 'answer', 'decision']);
    expect(stored.at(-2)).toMatchObject({ kind: 'answer', actionId: 'tu-nh-char-1', status: 'success', output: 'human answer' });
  });
});

// --- Paused-session new-turn short-circuit tests ---

/**
 * Wraps a model process and counts its invocations.
 */
function withCallSpy(inner: Model<JsonObject, Transcript>): { model: Model<JsonObject, Transcript>; callCount: () => number } {
  let count = 0;

  const model: Model<JsonObject, Transcript> = {
    ...inner,
    decide(call: ModelAsk<Transcript>, ctx: ExecutionContext): AsyncIterable<RuntimeEvent> {
      count += 1;

      return inner.decide(call, ctx);
    },
  };

  return { model, callCount: () => count };
}

/** Runs a first turn that pauses the session, counting the model calls it took. */
async function pausedSession(inner: Model<JsonObject, Transcript>, message: string, outcome: TurnOutcome, overrides: Parameters<typeof createTestPipelineConfig>[0] = {}) {
  const { model, callCount } = withCallSpy(inner);
  const { config, sessionLog } = createTestPipelineConfig({ ...overrides, model });
  const pauseResult = await runToResult(config, { input: message });

  expect(pauseResult.outcome).toBe(outcome);

  return { config, sessionLog, pauseResult, callCount, callsAfterPause: callCount() };
}

function pausedByBudget(inner = createCharBudgetExhaustionModel()) {
  return pausedSession(inner, 'Work', 'budget_exhausted', { registry: createCharToolRegistry(), loopConfig: oneIterationLoopConfig });
}

describe('paused-session new-turn short-circuit', () => {
  test('needs_human: runToResult short-circuits and model is not called', async () => {
    const { config, sessionLog, pauseResult, callCount, callsAfterPause } = await pausedSession(createCharNeedsHumanModel(), 'Help', 'suspended');

    // Second turn on the same session — should short-circuit
    const secondResult = await runToResult(config, { input: 'Still here', sessionId: pauseResult.sessionId });
    expect(secondResult.outcome).toBe('suspended');
    expect(secondResult.terminationReason).toBe(pauseResult.terminationReason);
    // text carries the user-facing message (userMessage field), not the operator-facing reason
    expect(secondResult.text).toBe(pauseResult.text);
    expect(secondResult.stopReason).toBeUndefined();
    expect(secondResult.sessionId).toBe(pauseResult.sessionId);

    // Model must not have been called for the short-circuited turn
    expect(callCount()).toBe(callsAfterPause);

    // Session must not have been modified — pauseMetadata still present
    const session = await sessionLog.get(pauseResult.sessionId);
    expect(session!.pauseMetadata).toBeDefined();
    expect(session!.pauseMetadata!.reason).toBe('defer');
    expect(toolPause(session!.pauseMetadata).actionId).toBe('tu-nh-char-1');
  });

  test('needs_human: pauseMetadata preserved after short-circuit, resumeToResult still works', async () => {
    const { config, sessionLog, pauseResult, callCount } = await pausedSession(createCharNeedsHumanModel(), 'Help', 'suspended');

    // Short-circuit
    await runToResult(config, { input: 'Ignored', sessionId: pauseResult.sessionId });

    // pauseMetadata must be intact
    const session = await sessionLog.get(pauseResult.sessionId);
    expect(session!.pauseMetadata).toBeDefined();
    expect(session!.pauseMetadata!.reason).toBe('defer');
    expect(toolPause(session!.pauseMetadata).actionId).toBe('tu-nh-char-1');

    const callsBeforeResume = callCount();

    // Resume still works
    const resumeResult = await resumeToResult(config, pauseResult.sessionId, 'Human response');
    expect(resumeResult.outcome).toBe('success');
    expect(resumeResult.text).toBe('Resumed OK');

    // Model was called once more for the actual resume
    expect(callCount()).toBe(callsBeforeResume + 1);

    const sessionAfterResume = await sessionLog.get(pauseResult.sessionId);
    expect(sessionAfterResume!.pauseMetadata).toBeUndefined();
  });

  test('budget_exhausted: runToResult short-circuits and model is not called', async () => {
    const { config, sessionLog, pauseResult, callCount, callsAfterPause } = await pausedByBudget();

    const secondResult = await runToResult(config, { input: 'More work', sessionId: pauseResult.sessionId });
    expect(secondResult.outcome).toBe('budget_exhausted');
    expect(secondResult.stopReason).toBeUndefined();

    // Model must not have been called for the short-circuited turn
    expect(callCount()).toBe(callsAfterPause);

    const session = await sessionLog.get(pauseResult.sessionId);
    expect(session!.pauseMetadata).toBeDefined();
    expect(session!.pauseMetadata!.reason).toBe('budget_exhausted');
    // The tracker captures the true terminating code (iteration limit here) for faithful re-emit
    expect((session!.pauseMetadata as { code?: string }).code).toBe(CoreErrors.ITERATION_LIMIT.code);
  });

  // One terminal event comes out of a new turn on a paused session, however it is entered.
  test('streamWithSession paused (suspended): emits single control.suspended and does not call the model', async () => {
    const { config, pauseResult, callCount, callsAfterPause } = await pausedSession(createCharNeedsHumanModel(), 'Help', 'suspended');

    const events = await collect(streamWithSession(config, { input: 'Still here', sessionId: pauseResult.sessionId }));

    expect(callCount()).toBe(callsAfterPause);
    expect(events).toHaveLength(1);
    const evt = events[0] as ControlSuspendedEvent & { sessionId: string };
    expect(evt.type).toBe('control.suspended');
    expect((evt.details as { actionId: string }).actionId).toBe('tu-nh-char-1');
    expect(evt.sessionId).toBe(pauseResult.sessionId);
  });

  test('streamWithSession paused (budget_exhausted): emits budget-coded control.terminated and does not call the model', async () => {
    const { config, pauseResult, callCount, callsAfterPause } = await pausedByBudget();

    const events = await collect(streamWithSession(config, { input: 'More', sessionId: pauseResult.sessionId }));

    expect(callCount()).toBe(callsAfterPause);
    expect(events).toHaveLength(1);
    const evt = events[0] as ControlTerminatedEvent & { sessionId: string };
    expect(evt.type).toBe('control.terminated');
    expect(evt.sessionId).toBe(pauseResult.sessionId);

    // Code must be one of the budget codes classifyTermination maps to budget_exhausted
    const budgetCodes = ['ITERATION_LIMIT', 'DURATION_LIMIT', 'TOKEN_BUDGET_HARD', 'DEADLINE_EXCEEDED'];
    expect(budgetCodes).toContain(evt.error.code);
  });

  test('runStream directly on a paused session yields the terminal event and does not call the model', async () => {
    const { config, pauseResult, callCount, callsAfterPause } = await pausedSession(createCharNeedsHumanModel(), 'Help', 'suspended');

    // Re-hydrate the paused session as a new turn and drive the low-level primitive directly.
    const invCtx = await hydrate(config, { mode: 'new', request: { input: 'Still here', sessionId: pauseResult.sessionId } });
    const events = await collect(runStream(config, invCtx));

    // The primitive itself short-circuits — the model is never called
    expect(callCount()).toBe(callsAfterPause);
    expect(events).toHaveLength(1);
    const evt = events[0] as ControlSuspendedEvent;
    expect(evt.type).toBe('control.suspended');
    expect((evt.details as { actionId: string }).actionId).toBe('tu-nh-char-1');
  });

  test('the commit of a deferred opening on a paused session appends nothing: a pause outranks a new message', async () => {
    const { config, sessionLog, pauseResult } = await pausedSession(createCharNeedsHumanModel(), 'Help', 'suspended');
    const before = (await sessionLog.get(pauseResult.sessionId))!.spine.map((entry) => entry.id);
    const invCtx = await hydrate(config, { mode: 'new', request: { input: 'Still here', sessionId: pauseResult.sessionId } });

    // Deferred as a turn behind recovery is, so the commit, not runStream, owns the opening.
    await finalizeInvocation(config, { ...invCtx, seededExecutions: [] });

    const cold = (await new SessionLog(sessionLog.store).inspect(pauseResult.sessionId))!;
    expect(cold.entries.map((entry) => entry.id)).toEqual(before);
    expect(cold.actionExecution.kind).toBe('awaiting-resume');
  });

  test('streamWithSession short-circuit preserves actionInput on the re-emit and the stored pause, and remains resumable', async () => {
    const { config, sessionLog, pauseResult, callCount, callsAfterPause } = await pausedSession(createCharNeedsHumanModel(), 'Help', 'suspended');

    const events = await collect(streamWithSession(config, { input: 'Still here', sessionId: pauseResult.sessionId }));

    // Model not called; the re-emit carries the pending tool's input (parity with the live event)
    expect(callCount()).toBe(callsAfterPause);
    const evt = events[0] as ControlSuspendedEvent & { sessionId: string };
    expect((evt.details as { actionInput: unknown }).actionInput).toEqual({ reason: 'Need user input', userMessage: 'I need some help from a human agent' });

    // The stored pause is untouched — actionInput survives so resume can render the pending args
    const session = await sessionLog.get(pauseResult.sessionId);
    expect(session!.pauseMetadata!.reason).toBe('defer');
    expect((session!.pauseMetadata as { actionInput?: unknown }).actionInput).toEqual({ reason: 'Need user input', userMessage: 'I need some help from a human agent' });

    // Still resumable after the short-circuit
    const resumeResult = await resumeToResult(config, pauseResult.sessionId, 'Human response');
    expect(resumeResult.outcome).toBe('success');
    expect(resumeResult.text).toBe('Resumed OK');
  });

  test('streamWithSession paused (budget_exhausted) re-emits the original code, not a hardcoded default', async () => {
    const { config, sessionLog } = createTestPipelineConfig();

    // Seed a budget pause whose true cause is a duration limit, not the default iteration limit
    const { session: seeded } = await sessionLog.create('default', 'anonymous');
    seeded.pauseMetadata = {
      reason: 'budget_exhausted',
      timestamp: 1,
      terminationMessage: 'Duration limit exceeded',
      code: CoreErrors.DURATION_LIMIT.code,
    };
    await sessionLog.save(seeded);

    const events = await collect(streamWithSession(config, { input: 'More', sessionId: seeded.sessionId }));

    expect(events).toHaveLength(1);
    const evt = events[0] as ControlTerminatedEvent & { sessionId: string };
    expect(evt.type).toBe('control.terminated');
    expect(evt.error.code).toBe(CoreErrors.DURATION_LIMIT.code);
  });
});

// --- pipeline-deadline-does-not-bound-lifecycle ---

function neverResolvingLog(): SessionLog {
  const log = new SessionLog(memoryStore());
  log.get = () => new Promise<SessionData | undefined>(() => {});
  log.open = () => new Promise<OpenSession | undefined>(() => {});
  log.openNew = () => new Promise<OpenSession>(() => {});
  return log;
}

/** The same log (so a seeded session is still there to hydrate), but saves hang. */
function saveHangsLog(base: SessionLog = new SessionLog(memoryStore())): SessionLog {
  const log = Object.create(base) as SessionLog;
  onTurnSave(log, () => new Promise<never>(() => {}));
  return log;
}

async function failureOf(stream: AsyncIterable<RuntimeEvent>): Promise<unknown> {
  const events = await collect(stream);

  const terminal = events.at(-1);
  expect(events.filter((event) => event.type === 'execution.failed')).toHaveLength(1);

  return terminal?.type === 'execution.failed' ? terminal.error : undefined;
}

type Bounds = Parameters<typeof runToResult>[2];

describe('the deadline bounds hydration, compaction, and persistence at every entry point (streaming-hang-coverage gap)', () => {
  const newTurnEntries: Array<[string, (config: PipelineConfig, bounds?: Bounds) => Promise<unknown>]> = [
    ['runToResult', async (config, bounds) => (await runToResult(config, { input: 'Hi' }, bounds)).error],
    ['streamWithSession', (config, bounds) => failureOf(streamWithSession(config, { input: 'Hi' }, bounds))],
  ];
  const resumeEntries: Array<[string, (config: PipelineConfig, sessionId: string) => Promise<unknown>]> = [
    ['resumeToResult', async (config, sessionId) => (await resumeToResult(config, sessionId, 'User response')).error],
    ['resumeStreamWithSession', (config, sessionId) => failureOf(resumeStreamWithSession(config, sessionId, 'User response'))],
  ];

  test.each(newTurnEntries)('%s: a SessionLog whose openNew never resolves terminates at the deadline instead of hanging', async (_entry, enter) => {
    const sessionLog = neverResolvingLog();
    const { config } = createTestPipelineConfig({ sessionLog, loopConfig: shortDeadlineLoopConfig });

    expect(await enter(config)).toMatchObject({ code: CoreErrors.DEADLINE_EXCEEDED.code });
  });

  test.each(newTurnEntries)('%s: a CompactionStrategy whose compact step never resolves at turn entry terminates at the deadline instead of hanging', async (_entry, enter) => {
    const alwaysHangs: CompactionStrategy = {
      compact: () => new Promise(() => {}),
    };
    const { config } = createTestPipelineConfig({ compaction: { strategy: alwaysHangs }, loopConfig: shortDeadlineLoopConfig });

    expect(await enter(config)).toMatchObject({ code: CoreErrors.DEADLINE_EXCEEDED.code });
  });

  test.each(newTurnEntries)('%s: a SessionLog.save that never resolves terminates the finalize step at the finalizer budget instead of hanging', async (_entry, enter) => {
    const sessionLog = saveHangsLog();
    const { config } = createTestPipelineConfig({ sessionLog, loopConfig: shortDeadlineLoopConfig });

    expect(await enter(config, { finalizerBudgetMs: 20 })).toMatchObject({ code: CoreErrors.DEADLINE_EXCEEDED.code });
  });

  test.each(resumeEntries)('%s: a CompactionStrategy whose compact step never resolves on resume terminates at the deadline instead of hanging', async (_entry, enter) => {
    const hangsOnResumeOnly: CompactionStrategy = {
      compact: (ctx) => (ctx.trigger === 'resume' ? new Promise(() => {}) : unchanged(ctx)),
    };
    const { config } = createTestPipelineConfig({
      model: createCharNeedsHumanModel(),
      compaction: { strategy: hangsOnResumeOnly },
      loopConfig: shortDeadlineLoopConfig,
    });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');

    expect(await enter(config, pauseResult.sessionId)).toMatchObject({ code: CoreErrors.DEADLINE_EXCEEDED.code });
  });
});

describe('pipeline deadline bounds hydration, compaction, and persistence (deadline-lifecycle spec)', () => {
  test('a CompactionStrategy receives the pipeline deadline signal in its context (cooperative-cancel layer, additive to the outer race)', async () => {
    let receivedSignal: AbortSignal | undefined;
    const capturingCompaction: CompactionStrategy = {
      compact: (ctx, stratCtx) => {
        receivedSignal = stratCtx?.signal;
        return { messages: [...ctx.messages] };
      },
    };
    const { config } = createTestPipelineConfig({ compaction: { strategy: capturingCompaction } });

    await runToResult(config, { input: 'Hi' });

    expect(receivedSignal).toBeInstanceOf(AbortSignal);
    expect(receivedSignal!.aborted).toBe(false);
  });

  test('a non-deadline abort mid-flight at a raced boundary does not claim "before start" (that framing is runStream\'s pre-flight check only)', async () => {
    const sessionLog = neverResolvingLog();
    const controller = new AbortController();
    const { config } = createTestPipelineConfig({ sessionLog });

    const promise = runToResult(config, { input: 'Hi', signal: controller.signal });
    queueMicrotask(() => controller.abort('user cancelled'));
    const { error } = await promise;

    expect(error).toMatchObject({ code: CoreErrors.CANCELLED.code });
    expect(error?.message).toContain('during session hydration');
    expect(error?.message).not.toContain('before start');
  });

  test('a SessionLog.save that never resolves, with the signal already aborted before persistence starts, is bounded by the finalizer budget instead of hanging indefinitely (composite case)', async () => {
    // The signal is aborted *before* runToResult is even called (not during the loop). Hydration
    // and compaction are fast (in-memory log, no compaction configured) so the invocation's
    // pre-aborted grace lets them settle immediately regardless; the pre-aborted signal then
    // reaches runStream's own pre-flight check, which classifies gracefully ("cancelled before
    // start") without ever calling the model. That leaves persistence as the only hung call,
    // bounded by nothing but the finalizer budget, which is exactly what this test pins.
    const sessionLog = saveHangsLog();
    const controller = new AbortController();
    controller.abort('pre-cancelled');
    const { config } = createTestPipelineConfig({ sessionLog });

    expect((await runToResult(config, { input: 'Hi', signal: controller.signal }, { finalizerBudgetMs: 20 })).error).toMatchObject({ code: CoreErrors.DEADLINE_EXCEEDED.code });
  });

  test('a near-deadline completion with fast persistence still returns the classified result, not a backstop error (regression check for the rejected reject-if-aborted approach)', async () => {
    const slowModel = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      await new Promise((resolve) => setTimeout(resolve, 60));
      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'slow response' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return {
        message: { role: 'assistant', content: [{ type: 'text', text: 'slow response' }] },
        stopReason: 'end_turn',
      };
    });
    const { config } = createTestPipelineConfig({ model: slowModel, loopConfig: shortDeadlineLoopConfig });

    const start = Date.now();
    const result = await runToResult(config, { input: 'Hi' });

    // The 30ms deadline fires mid-model-call; the loop classifies gracefully off that same
    // signal before finalize ever runs. Persistence (fast, in-memory log) must complete
    // normally, well under the backstop timeout -- not be treated as hung.
    expect(['budget_exhausted', 'failure']).toContain(result.outcome);
    expect(Date.now() - start).toBeLessThan(1_000);
  });

  test('a pre-aborted request.signal at hydration is bounded by the boundary budget instead of hanging on a never-resolving SessionLog.openNew (critical: hydration-unbounded-on-preabort gap)', async () => {
    // A boundary under an already-aborted signal runs detached (a fast-resolving hydration call
    // must still hand off to runStream's own graceful "cancelled before start" classification)
    // -- the boundary budget is what bounds a call that not only started pre-aborted but also
    // genuinely never resolves, which is exactly what this test pins.
    const sessionLog = neverResolvingLog();
    const controller = new AbortController();
    controller.abort();
    const { config } = createTestPipelineConfig({ sessionLog });

    expect((await runToResult(config, { input: 'Hi', signal: controller.signal }, { boundaryMs: 20 })).error).toMatchObject({ code: CoreErrors.DEADLINE_EXCEEDED.code });
  });

  test('a pre-aborted request.signal at turn-entry compaction cancels a never-resolving CompactionStrategy.compact instead of hanging (critical: compaction-unbounded-on-preabort gap)', async () => {
    const alwaysHangs: CompactionStrategy = {
      compact: () => new Promise(() => {}),
    };
    const controller = new AbortController();
    controller.abort();
    const { config } = createTestPipelineConfig({ compaction: { strategy: alwaysHangs } });

    expect((await runToResult(config, { input: 'Hi', signal: controller.signal }, { boundaryMs: 20 })).error).toMatchObject({ code: CoreErrors.CANCELLED.code });
  });

  test('a turn-entry compaction that outlasts the boundary budget is bounded by hookTimeoutMs, not failed by the boundary', async () => {
    const slow: CompactionStrategy = {
      compact: async (context) => {
        await new Promise((resolve) => setTimeout(resolve, 60));

        return { messages: [...context.messages] };
      },
    };
    const { config } = createTestPipelineConfig({ compaction: { strategy: slow }, loopConfig: { ...defaultCharLoopConfig, hookTimeoutMs: 1_000 } });

    const result = await runToResult(config, { input: 'Hi' }, { boundaryMs: 20 });

    expect(result.outcome).toBe('success');
  });

  test('a turn-entry compaction past hookTimeoutMs is skipped and the turn goes on', async () => {
    const hangs: CompactionStrategy = { compact: () => new Promise(() => {}) };
    const { config } = createTestPipelineConfig({ compaction: { strategy: hangs }, loopConfig: { ...defaultCharLoopConfig, hookTimeoutMs: 30 } });

    const result = await runToResult(config, { input: 'Hi' }, { boundaryMs: 20 });

    expect(result.outcome).toBe('success');
  });

  class StoreTimeoutError extends Error {
    constructor(readonly label: string) {
      super(`${label} timed out`);
      this.name = 'TimeoutError';
    }
  }

  test('the persistence finalizer does not mislabel a timeout error thrown internally by SessionLog.save', async () => {
    const sessionLog = new SessionLog(memoryStore());
    onTurnSave(sessionLog, async () => {
      throw new StoreTimeoutError('slot-append');
    });
    const { config } = createTestPipelineConfig({ sessionLog });

    const { error } = await runToResult(config, { input: 'Hi' });

    // The store's own timeout error propagates unchanged -- it must not be mislabeled as
    // the finalizer budget firing (a fabricated bound the store never hit).
    expect(error).toMatchObject({ code: CoreErrors.UNHANDLED.code, message: 'slot-append timed out' });
    expect(error?.message).not.toContain('backstop');
  });

  test('a CompactionStrategy receives the pipeline deadline signal on resume too', async () => {
    let receivedSignal: AbortSignal | undefined;
    const capturingOnResume: CompactionStrategy = {
      compact: (ctx, stratCtx) => {
        if (ctx.trigger !== 'resume') {
          return unchanged(ctx);
        }

        receivedSignal = stratCtx?.signal;
        return { messages: [...ctx.messages] };
      },
    };
    const { config } = createTestPipelineConfig({ model: createCharNeedsHumanModel(), compaction: { strategy: capturingOnResume } });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');

    await resumeToResult(config, pauseResult.sessionId, 'User response');

    expect(receivedSignal).toBeInstanceOf(AbortSignal);
    expect(receivedSignal!.aborted).toBe(false);
  });
});

// --- pipeline-streaming-invocation-finalization-dedup ---

function countingSaveLog(): { log: SessionLog; saveCount: () => number } {
  let count = 0;
  const log = new SessionLog(memoryStore());
  onTurnSave(log, async (session, options, save) => {
    count += 1;
    return save(session, options);
  });
  return { log, saveCount: () => count };
}

describe('streaming invocation finalization runs exactly once (finalization-dedup spec)', () => {
  test('normal completion', async () => {
    const { log, saveCount } = countingSaveLog();
    const { config } = createTestPipelineConfig({ sessionLog: log });

    await collect(streamWithSession(config, { input: 'Hi' }));

    expect(saveCount()).toBe(1);
  });

  test('early consumer return() on the stream', async () => {
    const { log, saveCount } = countingSaveLog();
    const { config } = createTestPipelineConfig({ sessionLog: log });

    const gen = streamWithSession(config, { input: 'Hi' });
    await gen.next();
    await gen.return(undefined as unknown as RuntimeEvent & { sessionId: string });

    expect(saveCount()).toBe(1);
  });

  test('a thrown/rejected middleware', async () => {
    const { log, saveCount } = countingSaveLog();
    const { config } = createTestPipelineConfig({ sessionLog: log });

    const throwingMiddleware: Middleware = () => {
      return async function* (): AsyncIterable<RuntimeEvent> {
        throw new Error('middleware boom');
      };
    };
    config.outerMiddleware = [throwingMiddleware];

    const result = await runToResult(config, { input: 'Hi' });

    expect(result).toMatchObject({ outcome: 'failure', error: { message: 'middleware boom' } });
    expect(saveCount()).toBe(1);
  });
});

describe('the streaming wrappers bound hydration, compaction, and persistence too, not just the reduceToResult path (streaming-hang-coverage gap)', () => {
  test('resumeStreamWithSession: a SessionLog whose get never resolves on resume terminates at the deadline instead of hanging', async () => {
    const { config } = createTestPipelineConfig({ model: createCharNeedsHumanModel(), loopConfig: shortDeadlineLoopConfig });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');

    const hangingProvider = neverResolvingLog();
    const hangConfig = { ...config, sessionLog: hangingProvider };

    expect(await failureOf(resumeStreamWithSession(hangConfig, pauseResult.sessionId, 'User response'))).toMatchObject({ code: CoreErrors.DEADLINE_EXCEEDED.code });
  });

  test('resumeStreamWithSession: a SessionLog.save that never resolves on resume ends the stream with one failed terminal at the finalizer budget instead of hanging', async () => {
    const seedLog = new SessionLog(memoryStore());
    const { config } = createTestPipelineConfig({
      model: createCharNeedsHumanModel(),
      sessionLog: seedLog,
      loopConfig: shortDeadlineLoopConfig,
    });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');

    // Same underlying store (so the paused session is still there to hydrate), but saves hang.
    const hangConfig = { ...config, sessionLog: saveHangsLog(seedLog) };

    expect(await failureOf(resumeStreamWithSession(hangConfig, pauseResult.sessionId, 'User response', undefined, { finalizerBudgetMs: 20 }))).toMatchObject({ code: CoreErrors.DEADLINE_EXCEEDED.code });
  });
});

describe('resumeStreamWithSession finalization dedup (finalization-dedup spec, resume leg)', () => {
  test('a normal resume completion finalizes exactly once', async () => {
    const { log, saveCount } = countingSaveLog();
    const sessionLog = log;
    const { config } = createTestPipelineConfig({ model: createCharNeedsHumanModel(), sessionLog });

    const pauseResult = await runToResult(config, { input: 'Help' });
    expect(pauseResult.outcome).toBe('suspended');
    // The seeding runToResult call above also finalizes once -- count from here.
    const countAfterSeed = saveCount();

    await collect(resumeStreamWithSession(config, pauseResult.sessionId, 'User response'));

    expect(saveCount() - countAfterSeed).toBe(1);
  });
});

// --- pipeline-finalize-error-masks-primary-error ---

function throwingSaveLog(message: string): SessionLog {
  const log = new SessionLog(memoryStore());
  onTurnSave(log, async () => {
    throw new Error(message);
  });
  return log;
}

const throwingMiddleware: Middleware = () => {
  return async function* (): AsyncIterable<RuntimeEvent> {
    throw new Error('middleware boom');
  };
};

describe('a primary stream/loop error is preserved when finalize also throws (finalize-masks-primary-error fix)', () => {
  test('streamWithSession: the primary error ends the stream as its failed terminal, and the finalize failure is surfaced as an event rather than replacing it', async () => {
    const sessionLog = throwingSaveLog('save exploded');
    const { config } = createTestPipelineConfig({ sessionLog });
    config.outerMiddleware = [throwingMiddleware];

    const events = await collect(streamWithSession(config, { input: 'Hi' }));

    expect(events.at(-1)).toMatchObject({ type: 'execution.failed', error: { message: 'middleware boom' } });

    const finalizeFailureEvent = events.find(
      (e) => e.type === 'execution.progress' && (e as { message?: string }).message === 'finalize failed after a primary stream error',
    );
    expect(finalizeFailureEvent).toBeDefined();
    expect((finalizeFailureEvent as { details?: { error?: string } }).details?.error).toBe('save exploded');
  });

  test('runToResult: the primary error is the failed result\'s error, not the finalize failure', async () => {
    const sessionLog = throwingSaveLog('save exploded');
    const { config } = createTestPipelineConfig({ sessionLog });
    config.outerMiddleware = [throwingMiddleware];

    const result = await runToResult(config, { input: 'Hi' });

    expect(result).toMatchObject({ outcome: 'failure', error: { message: 'middleware boom' } });
  });
});

// --- concurrent-turns-lose-session-state ---

describe('turns on one session through one log run one at a time', () => {
  test('of two turns started in the same tick, the second is refused with SESSION_BUSY, and the log folds with the first one\'s write', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { config } = createTestPipelineConfig({ sessionLog });

    const seed = await runToResult(config, { input: 'seed' });
    const sessionId = seed.sessionId;

    const [a, b] = await Promise.all([
      runToResult(config, { input: 'Turn A', sessionId }),
      runToResult(config, { input: 'Turn B', sessionId }),
    ]);

    expect(a.outcome).toBe('success');
    expect(b).toMatchObject({ outcome: 'failure', error: { code: CoreErrors.SESSION_BUSY.code, retryable: true } });

    // A second open would append to the first turn's live spine; the fold refuses the interleaving.
    const folded = (await new SessionLog(sessionLog.store).inspect(sessionId))!;
    const userTexts = folded.entries
      .filter((entry) => entry.kind === 'opening')
      .map((entry) => entry.input);

    expect(userTexts).toEqual(['seed', 'Turn A']);
    expect((await runToResult(config, { input: 'Turn B', sessionId })).outcome).toBe('success');
  });
});

describe('request-scoped metadata (act-as-the-user guarantees)', () => {
  const PRINCIPAL = { ownerId: 'ada', token: 'tok-ada-secret' };

  async function probeHarness(turns: Parameters<typeof scriptedModel>[0], seenByTool: unknown[]) {
    const probe = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Records the metadata it runs under.',
      schema: z.object({}),
      execute: function (_input, ctx) {
        seenByTool.push(ctx.metadata);

        return 'probed';
      },
    });
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel(turns, []),
      executables: [probe, createNeedsHumanRegistry().get('needs_human')!],
      loopConfig: defaultCharLoopConfig,
    });

    return { harness, store: harness.log };
  }

  const probeCall = [{ name: 'probe', toolUseId: 'tu-probe', input: {} }];
  const handoffCall = [{ name: 'needs_human', toolUseId: 'tu-nh', input: { reason: 'approval' } }];

  test('metadata reaches the tool unchanged and is never written to the session', async () => {
    const seenByTool: unknown[] = [];
    const { harness, store } = await probeHarness([probeCall, 'done'], seenByTool);

    const result = await drain(harness.turn({ input: 'go', ownerId: 'ada', metadata: PRINCIPAL }));

    expect(seenByTool).toEqual([PRINCIPAL]);
    expect(JSON.stringify(await store.get(result.sessionId))).not.toContain('tok-ada-secret');
    expect(JSON.stringify((await store.inspect(result.sessionId)))).not.toContain('tok-ada-secret');
  });

  test('a resume without metadata runs the tool with no metadata, not the original turn\'s', async () => {
    const seenByTool: unknown[] = [];
    const { harness } = await probeHarness([handoffCall, probeCall, 'done'], seenByTool);

    const paused = await drain(harness.turn({ input: 'go', ownerId: 'ada', metadata: PRINCIPAL }));
    await drain(harness.resume(paused.sessionId, 'approved'));

    expect(paused.outcome).toBe('suspended');
    expect(seenByTool).toEqual([undefined]);
  });

  test('a resume runs the tool under the resume request\'s metadata', async () => {
    const seenByTool: unknown[] = [];
    const { harness } = await probeHarness([handoffCall, probeCall, 'done'], seenByTool);
    const approver = { ownerId: 'ada', token: 'tok-resume' };

    const paused = await drain(harness.turn({ input: 'go', ownerId: 'ada', metadata: PRINCIPAL }));
    await drain(harness.resume(paused.sessionId, 'approved', { metadata: approver }));

    expect(seenByTool).toEqual([approver]);
  });
});

// --- terminal after commit ---

describe('the root terminal goes out after the session is committed', () => {
  function countSaves(log: SessionLog): { log: SessionLog; saves: () => number } {
    let saves = 0;
    onTurnSave(log, async (session, options, save) => {
      const appended = await save(session, options);
      saves += 1;
      return appended;
    });

    return { log, saves: () => saves };
  }

  test('stream: a session committed event with the seq range and feed position precedes the terminal, which finds the session already saved', async () => {
    const { log, saves } = countSaves(new SessionLog(memoryStore()));
    const { config } = createTestPipelineConfig({ sessionLog: log });
    const types: string[] = [];
    let savesAtTerminal = -1;
    let committed: RuntimeEvent | undefined;

    for await (const event of streamWithSession(config, { input: 'Hi' })) {
      types.push(event.type);

      if (event.type === 'execution.progress' && event.message === 'session committed') {
        committed = event;
      }

      if (event.type === 'execution.completed' && event.producer.kind === 'turn') {
        savesAtTerminal = saves();
      }
    }

    expect(savesAtTerminal).toBe(1);
    expect(saves()).toBe(1);
    expect(committed).toMatchObject({ details: { fromSeq: expect.any(Number), toSeq: expect.any(Number), records: expect.any(Number), slot: 0, position: 1 } });
    expect(types.indexOf('execution.progress')).toBeLessThan(types.lastIndexOf('execution.completed'));
  });

  test('stream: a commit that prunes below the advanced floor reports the prune on session committed', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const { session } = await sessionLog.create('agent', 'user');
    await saveWith(sessionLog, session, [{ role: 'user', content: [{ type: 'text', text: 'old question' }] }, { role: 'assistant', content: [{ type: 'text', text: 'old answer' }] }, { role: 'user', content: [{ type: 'text', text: 'older follow-up' }] }, { role: 'assistant', content: [{ type: 'text', text: 'older reply' }] }]);
    const keepLatest: CompactionStrategy = {
      compact(context) {
        return { messages: context.messages.slice(-1) };
      },
    };
    const { config } = createTestPipelineConfig({ sessionLog, compaction: { strategy: keepLatest } });
    let committed: RuntimeEvent | undefined;

    for await (const event of streamWithSession(config, { input: 'Hi', sessionId: session.sessionId, ownerId: 'user' })) {
      if (event.type === 'execution.progress' && event.message === 'session committed') {
        committed = event;
      }
    }

    // The drop-only compaction leaves the opening of the last exchange (seq 3) the oldest live entry; the final decision (seq 4) is pinned, so what the op dropped (seqs 1 and 2) is pruned.
    expect(committed).toMatchObject({ details: { pruned: { below: 3, records: 2 } } });
  });

  test('stream: a save failure yields exactly one failed terminal in place of the held one and does not throw', async () => {
    const { config } = createTestPipelineConfig({ sessionLog: throwingSaveLog('save exploded') });
    const events = await collect(streamWithSession(config, { input: 'Hi' }));

    const rootEvents = events.filter((event) => event.producer.kind === 'turn');
    expect(rootEvents.map((event) => event.type)).toEqual(['execution.started', 'execution.failed']);
    expect(events.some((event) => event.type === 'execution.progress' && event.message === 'session committed')).toBe(false);
    expect(rootEvents.at(-1)).toMatchObject({ error: { message: 'save exploded' } });
  });

  test('run: eachEvent and outer middleware see the terminal only after the save', async () => {
    const { log, saves } = countSaves(new SessionLog(memoryStore()));
    const eachEventSaves: number[] = [];
    const middlewareSaves: number[] = [];
    const { config } = createTestPipelineConfig({
      sessionLog: log,
      on: {
        eachEvent(event) {
          if (event.type === 'execution.completed' && event.producer.kind === 'turn') {
            eachEventSaves.push(saves());
          }
        },
      },
    });
    config.outerMiddleware = [function (next: Process): Process {
      return async function* (input, ctx) {
        for await (const event of next(input, ctx)) {
          if (event.type === 'execution.completed' && event.producer.kind === 'turn') {
            middlewareSaves.push(saves());
          }

          yield event;
        }
      };
    }];

    await runToResult(config, { input: 'Hi' });

    expect(eachEventSaves).toEqual([1]);
    expect(middlewareSaves).toEqual([1]);
    expect(saves()).toBe(1);
  });

  test('a save failure fails the result, after eachEvent has seen the one failed terminal', async () => {
    const terminals: string[] = [];
    const { config } = createTestPipelineConfig({
      sessionLog: throwingSaveLog('save exploded'),
      on: {
        eachEvent(event) {
          if (event.producer.kind === 'turn' && (event.type === 'execution.completed' || event.type === 'execution.failed')) {
            terminals.push(event.type);
          }
        },
      },
    });

    expect((await runToResult(config, { input: 'Hi' })).error?.message).toContain('save exploded');
    expect(terminals).toEqual(['execution.failed']);
  });

  test('a suspended turn commits its pause before the suspension goes out', async () => {
    const { log, saves } = countSaves(new SessionLog(memoryStore()));
    const { config } = createTestPipelineConfig({ model: createCharNeedsHumanModel(), sessionLog: log });
    let savesAtSuspend = -1;

    for await (const event of streamWithSession(config, { input: 'Help' })) {
      if (event.type === 'control.suspended') {
        savesAtSuspend = saves();
      }
    }

    expect(savesAtSuspend).toBe(1);
    expect(saves()).toBe(1);
  });

  test('a consumer that stops early still commits once through the fallback', async () => {
    const { log, saves } = countSaves(new SessionLog(memoryStore()));
    const { config } = createTestPipelineConfig({ sessionLog: log });
    const turn = streamWithSession(config, { input: 'Hi' });

    await turn.next();
    await turn.return(undefined as unknown as RuntimeEvent & { sessionId: string });

    expect(saves()).toBe(1);
  });
});

describe('a turn that cannot open ends the stream with its own failed terminal', () => {
  test('stream: a session the log does not hold is one started and one failed, and the result resolves failed', async () => {
    const { config } = createTestPipelineConfig();
    const sessionId = `0.${'0'.repeat(32)}`;
    const turn = streamTurn(config, { mode: 'new', request: { input: 'Hi again', sessionId } });
    const events = await collect(turn.events);

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.failed']);
    expect(events.every((event) => (event as { sessionId?: string }).sessionId === sessionId)).toBe(true);
    expect((await turn.result).outcome).toBe('failure');
    expect((await turn.result).error?.code).toBe(CoreErrors.SESSION_NOT_FOUND.code);
  });
});

describe('streamTurn().result when the consumer stops early', () => {
  test('rejects as cancelled instead of hanging', async () => {
    const { config } = createTestPipelineConfig();
    const turn = streamTurn(config, { mode: 'new', request: { input: 'Hi' } });

    await turn.events.next();
    await turn.events.return(undefined as unknown as RuntimeEvent & { sessionId: string });

    await expect(turn.result).rejects.toMatchObject({ code: CoreErrors.CANCELLED.code });
  });

  test('a turn for a request whose consumer left still settles the request in its commit, as a failure', async () => {
    const { config, sessionLog } = createTestPipelineConfig();
    const turn = streamTurn(config, { mode: 'new', request: { input: 'Hi', requestId: 'req-1' } });

    const first = await turn.events.next();
    await turn.events.return(undefined as unknown as RuntimeEvent & { sessionId: string });
    const committed = await turn.committed;
    const sessionId = (first.value as { sessionId: string }).sessionId;

    expect(committed).toEqual({ slot: 0, position: 1, lineage: expect.any(Number) });
    expect((await sessionLog.requests(sessionId)).settled.get('req-1')).toMatchObject({ attempt: 1, result: { outcome: 'failure', terminationReason: 'The turn ended before its terminal event' } });
  });

  test('stream(): a SessionLog.save that throws in the close-time finalizer fails the result, not the return() of the consumer that left, and the commit asked after the close is failed, never committed without records', async () => {
    const { config, sessionLog } = createTestPipelineConfig();
    const exploded = new Error('save exploded');
    let saves = 0;
    onTurnSave(sessionLog, async () => {
      saves += 1;
      throw exploded;
    });
    const unhandled: unknown[] = [];
    function onUnhandled(reason: unknown): void {
      unhandled.push(reason);
    }
    process.on('unhandledRejection', onUnhandled);
    const turn = streamTurn(config, { mode: 'new', request: { input: 'Hi' } });

    await turn.events.next();
    const left = await turn.events.return(undefined as unknown as RuntimeEvent & { sessionId: string }).then(() => 'resolved', (error: unknown) => error);

    expect(left).toBe('resolved');
    expect(await turn.result.then(() => undefined, (error: unknown) => error)).toBe(exploded);
    expect(await turn.committed).toBeUndefined();
    expect(saves).toBe(1);
    await new Promise((resolve) => setTimeout(resolve, 0));
    process.off('unhandledRejection', onUnhandled);
    expect(unhandled).toEqual([]);
  });
});

describe('StreamingTurn.committed', () => {
  test('StreamingTurn.committed resolves to the commit position after the terminal, and to undefined when the save failed', async () => {
    const { config, sessionLog } = createTestPipelineConfig();
    const turn = streamTurn(config, { mode: 'new', request: { input: 'Hi' } });
    const events = await collect(turn.events);
    const committedEvent = events.find((event) => event.type === 'execution.progress' && event.message === 'session committed');

    expect(await turn.committed).toEqual({ slot: 0, position: 1, lineage: expect.any(Number) });
    expect(committedEvent).toMatchObject({ details: { slot: 0, position: 1 } });

    onTurnSave(sessionLog, async () => {
      throw new Error('save exploded');
    });
    const failed = streamTurn(config, { mode: 'new', request: { input: 'Hi', sessionId: (await turn.result).sessionId } });
    await collect(failed.events);

    expect(await failed.committed).toBeUndefined();
    expect((await failed.result).outcome).toBe('failure');
  });

  test('a turn that never opened has committed undefined', async () => {
    const { config } = createTestPipelineConfig();
    const turn = streamTurn(config, { mode: 'resume', sessionId: 'nope', payload: 'x' });
    await collect(turn.events);

    expect(await turn.committed).toBeUndefined();
  });
});

// --- compaction strategy events are not the loop's ---

describe('a summarizing strategy\'s model call is not the agent\'s', () => {
  const longHistory = async (config: PipelineConfig): Promise<string> => {
    const first = await runToResult(config, { input: 'one' });
    await runToResult(config, { input: 'two', sessionId: first.sessionId });
    return first.sessionId;
  };

  /** Past three persisted messages (a turn-entry compaction runs before the turn's own is appended), makes its own model call, as a summarizer does, and keeps a summary pair and the newest message. */
  function summarizing(): CompactionStrategy {
    const model = scriptedModel(['SYNOPSIS'], []);

    return {
      async compact(context, ctx) {
        if (context.messages.length <= 3) {
          return unchanged(context);
        }

        const execCtx = { executionId: crypto.randomUUID(), parentExecutionId: ctx?.parentExecutionId, signal: ctx?.signal };

        for await (const event of model.decide(testAsk([...context.messages]), execCtx)) {
          ctx?.emit(event);
        }

        const kept: Message[] = [
          { role: 'user', content: [{ type: 'text', text: 'SYNOPSIS' }] },
          { role: 'assistant', content: [{ type: 'text', text: 'Understood.' }] },
          context.messages.at(-1)!,
        ];

        return { messages: kept };
      },
    };
  }

  test('at turn entry its events keep their own execution, and none is the root terminal', async () => {
    const { config } = createTestPipelineConfig({ compaction: { strategy: summarizing() } });
    const sessionId = await longHistory(config);
    const events = await collect(streamWithSession(config, { input: 'three', sessionId }));

    const rootId = events.find((event) => event.producer.kind === 'turn')!.executionId;
    const summarizerCall = events.filter((event) => event.producer.kind === 'model' && event.producer.parentExecutionId !== rootId);
    const rootTerminals = events.filter((event) => event.executionId === rootId && (event.type === 'execution.completed' || event.type === 'execution.failed'));

    expect(summarizerCall.map((event) => event.type)).toContain('execution.completed');
    expect(summarizerCall.every((event) => event.executionId !== rootId)).toBe(true);
    expect(rootTerminals.map((event) => event.producer.kind)).toEqual(['turn']);
  });

  test('it does not spend the turn\'s iteration limit, and the turn\'s own answer is the result', async () => {
    const { config } = createTestPipelineConfig({
      model: scriptedModel(['first', 'second', 'ANSWER'], []),
      compaction: { strategy: summarizing() },
      loopConfig: { ...defaultCharLoopConfig, budget: { ...defaultCharLoopConfig.budget, maxIterations: 1 } },
    });
    const sessionId = await longHistory(config);

    const result = await runToResult(config, { input: 'three', sessionId });

    expect(result).toMatchObject({ outcome: 'success', text: 'ANSWER' });
  });
});

describe('turns under the harness\'s scope', () => {
  function settledYet(pending: Promise<unknown>): Promise<boolean> {
    let settled = false;
    void pending.then(() => { settled = true; });
    return new Promise((resolve) => setTimeout(() => resolve(settled), 10));
  }

  test('close waits for a turn in flight, so the turn runs under the harness\'s scope', async () => {
    const reply = gate();
    const model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      await reply.opened;
      yield { type: 'message_stop', stopReason: 'end_turn' };
      return { message: { role: 'assistant', content: [{ type: 'text', text: 'ok' }] }, stopReason: 'end_turn' };
    });
    const harness = await openHarness({ store: memoryStore(), model });
    const turn = drain(harness.turn({ input: 'Hi' }));
    await new Promise((resolve) => setTimeout(resolve, 5));
    const closing = harness.close();

    expect(await settledYet(closing)).toBe(false);

    reply.open();

    expect((await turn).outcome).toBe('success');
    expect((await closing).drained).toBe(true);
  });

  test('an afterTurn hook holds the drain from before the turn\'s invocation closes until the hook returns', async () => {
    const hook = gate();
    const entered = gate();
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel(['Test response']),
      on: { afterTurn: async () => { entered.open(); await hook.opened; } },
    });
    const turn = harness.turn({ input: 'Hi' });
    const first = await turn.events.next();
    const rootId = first.done ? undefined : first.value.executionId;
    let next = first;

    while (!next.done && !(next.value.type === 'execution.completed' && next.value.executionId === rootId)) {
      next = await turn.events.next();
    }

    expect(next.done).toBe(false);

    // Parked on the turn's terminal, its invocation still open: the drain starts here.
    const closing = harness.close();
    await new Promise((resolve) => setTimeout(resolve, 5));
    const rest = drain(turn);
    await entered.opened;

    expect(await settledYet(closing)).toBe(false);

    hook.open();
    await rest;

    expect((await closing).drained).toBe(true);
  });

  function isAfterTurnEvent(event: RuntimeEvent): boolean {
    return event.producer.name === 'on:afterTurn';
  }

  function closeProgress(event: RuntimeEvent): string | undefined {
    return event.type === 'execution.progress' && (event.message === 'store closed' || event.message === 'close unwind exceeded') ? event.message : undefined;
  }

  test('a forced close aborts a running afterTurn through its hold: the hook sees HARNESS_CLOSED before the store closes, and close finishes inside its second bound', async () => {
    const entered = gate();
    const order: string[] = [];
    const harness = await openHarness({
      store: sqliteStore({ dir: ':memory:' }),
      model: scriptedModel(['Test response']),
      closeTimeoutMs: 10,
      loopConfig: { hookTimeoutMs: 500 },
      on: {
        async afterTurn({ signal }) {
          entered.open();
          await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
          order.push(`hook aborted:${String(signal.reason)}`);
        },
      },
    });
    harness.observe(function (event) {
      const message = closeProgress(event);

      if (message) {
        order.push(message);
      }
    });
    const turn = harness.turn({ input: 'Hi' });
    const events = collect(turn.events);
    await entered.opened;
    const closed = await harness.close();
    const seen = await events;

    expect(order).toEqual(['hook aborted:HARNESS_CLOSED', 'store closed']);
    expect(closed.errors).toEqual([]);
    expect(seen.at(-1)).toMatchObject({ type: 'execution.failed', producer: { name: 'on:afterTurn' }, error: { code: CoreErrors.HARNESS_CLOSED.code } });
    expect(seen.find((event) => event.type === 'execution.progress' && event.message === 'hook error')).toMatchObject({ details: { reason: 'cancelled', code: CoreErrors.HARNESS_CLOSED.code } });
  });

  test('an afterTurn hook that ignores its signal is abandoned at the interrupt: close still finishes inside its second bound and the turn ends on:afterTurn failed HARNESS_CLOSED', async () => {
    const entered = gate();
    const progress: string[] = [];
    const harness = await openHarness({
      store: sqliteStore({ dir: ':memory:' }),
      model: scriptedModel(['Test response']),
      closeTimeoutMs: 10,
      loopConfig: { hookTimeoutMs: 60_000 },
      on: {
        async afterTurn() {
          entered.open();
          await new Promise(() => { });
        },
      },
    });
    harness.observe(function (event) {
      const message = closeProgress(event);

      if (message) {
        progress.push(message);
      }
    });
    const turn = harness.turn({ input: 'Hi' });
    const events = collect(turn.events);
    await entered.opened;
    const closed = await harness.close();
    const seen = await events;

    expect(closed.errors).toEqual([]);
    expect(progress).toEqual(['store closed']);
    expect(seen.at(-1)).toMatchObject({ type: 'execution.failed', producer: { name: 'on:afterTurn' }, error: { code: CoreErrors.HARNESS_CLOSED.code } });
  });

  test('a turn interrupted by the close that still commits starts no afterTurn', async () => {
    const entered = gate();
    let calls = 0;
    const model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
      entered.open();
      await new Promise((resolve) => params.ctx.signal!.addEventListener('abort', resolve, { once: true }));
      throw params.ctx.signal!.reason;
    });
    const harness = await openHarness({ store: memoryStore(), model, closeTimeoutMs: 10, on: { afterTurn() { calls += 1; } } });
    const turn = harness.turn({ input: 'Hi' });
    const events = collect(turn.events);
    await entered.opened;
    await harness.close();
    const seen = await events;

    expect(calls).toBe(0);
    expect(seen.filter(isAfterTurnEvent)).toEqual([]);
    expect(await turn.result).toMatchObject({ outcome: 'failure', error: { code: CoreErrors.HARNESS_CLOSED.code } });
    expect(await turn.committed).toBeDefined();
  });

  test('a turn cancelled by its own signal before it committed runs no afterTurn', async () => {
    const entered = gate();
    const controller = new AbortController();
    let calls = 0;
    const model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
      entered.open();
      await new Promise((resolve) => params.ctx.signal!.addEventListener('abort', resolve, { once: true }));
      throw params.ctx.signal!.reason;
    });
    const harness = await openHarness({ store: memoryStore(), model, on: { afterTurn() { calls += 1; } } });
    const turn = harness.turn({ input: 'Hi', signal: controller.signal });
    const events = collect(turn.events);
    await entered.opened;
    controller.abort();
    const seen = await events;
    await harness.close();

    expect(calls).toBe(0);
    expect(seen.filter(isAfterTurnEvent)).toEqual([]);
    expect(await turn.committed).toBeDefined();
  });

  test('a close whose drain runs out interrupts the turn with HARNESS_CLOSED, which ends it with a failed result carrying it', async () => {
    const model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
      await new Promise((resolve) => params.ctx.signal!.addEventListener('abort', resolve, { once: true }));
      throw params.ctx.signal!.reason;
    });
    const harness = await openHarness({ store: memoryStore(), model, closeTimeoutMs: 10 });
    const turn = drain(harness.turn({ input: 'Hi' }));
    await new Promise((resolve) => setTimeout(resolve, 5));
    const closed = await harness.close();
    const result = await turn;

    expect(closed.drained).toBe(false);
    expect(result.outcome).toBe('failure');
    expect(result.error?.code).toBe(CoreErrors.HARNESS_CLOSED.code);
  });

  test('a turn whose body ignores the interrupt ends with one failed terminal carrying the interrupt code, never a throw', async () => {
    const store = memoryStore();
    let entered!: () => void;
    const inFlush = new Promise<void>((resolve) => { entered = resolve; });
    // The flush before the tool batch never settles, so the loop is parked when the interrupt
    // lands; the invocation's budget is shorter than the kernel's, so the invocation gives up first.
    store.append = function () {
      entered();
      return new Promise(() => { });
    };
    const { config } = createTestPipelineConfig({
      sessionLog: new SessionLog(store),
      model: scriptedModel([[{ name: 'my_tool', toolUseId: 'tu-1', input: {} }], 'done'], []),
      registry: createCharToolRegistry(),
    });
    const within = rootScope({ finalizerBudgetMs: 200 });
    const turn = streamTurn(config, { mode: 'new', request: { input: 'Hi' } }, { within, finalizerBudgetMs: 20 });
    const consumed = collect(turn.events);

    await inFlush;
    within.interrupt(CoreErrors.HARNESS_CLOSED.code);
    const events = await consumed;

    const root = events[0]!.executionId;

    expect(events.filter((event) => event.executionId === root && (event.type === 'execution.failed' || event.type === 'execution.completed'))).toHaveLength(1);
    expect(events.at(-1)).toMatchObject({ type: 'execution.failed', executionId: root, error: { code: CoreErrors.HARNESS_CLOSED.code } });
    expect(await turn.result).toMatchObject({ outcome: 'failure', error: { code: CoreErrors.HARNESS_CLOSED.code } });
    expect(await turn.committed).toBeUndefined();
    await within.close({ ok: true, value: undefined, suppressed: [] });
  });
});

describe('refusedTurn', () => {
  test('yields one started and one failed, resolves a failed result with the code, and commits nothing', async () => {
    const error = { code: CoreErrors.HARNESS_CLOSED.code, message: 'refused', retryable: false, kind: 'failure' as const };
    const turn = refusedTurn('s-1', error);
    const events = await collect(turn.events);

    expect(events.map((event) => [event.type, event.producer.id, (event as { sessionId?: string }).sessionId])).toEqual([
      ['execution.started', 'turn:orchestrator', 's-1'],
      ['execution.failed', 'turn:orchestrator', 's-1'],
    ]);
    expect(await turn.result).toMatchObject({ sessionId: 's-1', outcome: 'failure', error: { code: CoreErrors.HARNESS_CLOSED.code } });
    expect(await turn.committed).toBeUndefined();
  });
});

describe('refusedResult', () => {
  test.each([
    ['CANCELLED', toRuntimeError(CoreErrors.CANCELLED.create('Turn cancelled: operator'))],
    ['DEADLINE_EXCEEDED', toRuntimeError(CoreErrors.DEADLINE_EXCEEDED.create('late'))],
    ['REQUEST_SETTLED stuck', toRuntimeError(CoreErrors.REQUEST_SETTLED.create('stuck before', { requestId: 'r', outcome: 'stuck' }))],
  ])('is what the result fold folds from one started and one failed with %s', (_name, error) => {
    const build = eventsFor('root', ORCH_REF);
    const fold = createResultFold();

    for (const event of [build.started(), build.failed(error)]) {
      fold.observe(event);
    }

    expect(refusedResult('s-1', error)).toEqual(fold.result('s-1', { iterations: 0, elapsedMs: 0, actionLog: [] }).result);
  });
});

describe('a halt naming a request nothing admitted', () => {
  const CALL: ToolCall = { name: 'probe', toolUseId: 'tu-1', input: {} };
  const BY_OPERATOR = 'Turn cancelled: operator';

  /** Holds the turn inside the tool's body until `letGo` opens. */
  function heldProbe(ran: string[]) {
    const reached = gate();
    const letGo = gate();
    const tool = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Records that it ran, then waits.',
      schema: z.object({}),
      idempotent: false,
      execute: async (_input, ctx) => {
        ran.push(ctx.actionId ?? '?');
        reached.open();
        await letGo.opened;

        return 'probe ran';
      },
    });

    return { tool, reached, letGo };
  }

  /** Every settlement an append landed, so one a later floor pruned still counts. */
  function settlementsWritten(store: RecordStore): string[] {
    const written: string[] = [];
    const append = store.append.bind(store);
    spyOn(store, 'append').mockImplementation(async (sessionId, request) => {
      const appended = await append(sessionId, request);

      for (const row of request.rows) {
        const record = JSON.parse(row.stored) as { kind?: string; op?: string; requestId?: string };

        if (record.kind === 'request' && record.op === 'settled' && record.requestId !== undefined) {
          written.push(record.requestId);
        }
      }

      return appended;
    });

    return written;
  }

  function rootEnds(events: readonly RuntimeEvent[]): string[] {
    return events.filter((event) => event.producer.kind === 'turn' && (event.type === 'execution.started' || isTerminalEvent(event))).map((event) => event.type);
  }

  test('from another log settles it CANCELLED: the running turn is fenced with nothing after the halt, and a redelivery on either log is refused DUPLICATE_REQUEST and runs nothing', async () => {
    const store = memoryStore();
    const written = settlementsWritten(store);
    const ran: string[] = [];
    const seen: Message[][] = [];
    const { tool, reached, letGo } = heldProbe(ran);
    const a = await openHarness({ store, model: scriptedModel([[CALL], 'done'], seen), executables: [tool] });
    const { session: { sessionId } } = await a.log.create('agent', 'u1');
    const running = drain(a.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' }));
    await reached.opened;

    const halted = await new SessionLog(store).halt(sessionId, { action: 'cancel', reason: 'operator', requestId: 'r' });
    const atHalt = (await store.read(sessionId))!;
    letGo.open();

    expect(halted).toEqual({ kind: 'written', claimed: true, seq: atHalt.head, committed: expect.any(Object), settled: 'r' });
    expect(await running).toMatchObject({ outcome: 'failure', error: { code: CoreErrors.SESSION_FENCED.code } });
    expect(await store.read(sessionId)).toEqual(atHalt);

    const calls = seen.length;
    const b = await openHarness({ store, model: scriptedModel(['again'], seen), executables: [tool] });

    for (const harness of [a, b]) {
      expect(await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' }))).toMatchObject({ outcome: 'failure', error: { code: CoreErrors.DUPLICATE_REQUEST.code } });
    }

    expect(seen).toHaveLength(calls);
    expect(ran).toEqual(['tu-1']);
    expect(await new SessionLog(store).settlementOf(sessionId, 'r')).toMatchObject({ attempt: 1, result: { outcome: 'failure', terminationReason: BY_OPERATOR, error: { code: CoreErrors.CANCELLED.code } } });
    expect(written.filter((id) => id === 'r')).toHaveLength(1);
  });

  test('on the log a turn for it is running on rides that turn\'s open: the turn commits its entries, settles nothing of its own and ends CANCELLED, one started and one failed', async () => {
    const store = memoryStore();
    const written = settlementsWritten(store);
    const { tool, reached, letGo } = heldProbe([]);
    const harness = await openHarness({ store, model: scriptedModel([[CALL], 'done']), executables: [tool] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    const turn = harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' });
    const events = collect(turn.events);
    await reached.opened;

    expect(await harness.log.halt(sessionId, { action: 'cancel', reason: 'operator', requestId: 'r' })).toMatchObject({ kind: 'written', claimed: false, settled: 'r' });
    await harness.log.admit(sessionId, { requestId: 's', input: { kind: 'input', input: 'also' }, deliver: 'steer' });
    letGo.open();

    expect(rootEnds(await events)).toEqual(['execution.started', 'execution.failed']);
    expect(await turn.result).toMatchObject({ outcome: 'failure', terminationReason: BY_OPERATOR, error: { code: CoreErrors.CANCELLED.code } });
    expect(await turn.committed).toBeDefined();

    const folded = (await new SessionLog(store).inspect(sessionId))!;

    expect(folded.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'opening', 'decision']);
    expect(folded.state).toBeDefined();
    expect(folded.requests.settled.get('r')).toMatchObject({ attempt: 1, result: { terminationReason: BY_OPERATOR, error: { code: CoreErrors.CANCELLED.code } } });
    // The steer's message and the reply to it are committed, so it settles with the run that answered it.
    expect(folded.requests.settled.get('s')).toMatchObject({ result: { outcome: 'success', text: 'done' } });
    expect(written.filter((id) => id === 'r')).toHaveLength(1);
  });

  test('a turn for it that suspends after the halt landed keeps no pause: it ends CANCELLED, the fold holds no pause, a resume finds none, and the next turn answers the call as not run', async () => {
    const store = memoryStore();
    const reached = gate();
    const letGo = gate();
    const confirm = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Asks before it runs.',
      schema: z.object({}),
      suspend: {
        willSuspend: async () => {
          reached.open();
          await letGo.opened;

          return { mode: 'immediate' as const, value: 'confirm?' };
        },
        approved: () => true,
      },
      execute: () => 'probe ran',
    });
    const harness = await openHarness({ store, model: scriptedModel([[CALL], 'next']), executables: [confirm] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    const turn = harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' });
    const events = collect(turn.events);
    await reached.opened;

    await harness.log.halt(sessionId, { action: 'cancel', reason: 'operator', requestId: 'r' });
    letGo.open();

    expect(rootEnds(await events)).toEqual(['execution.started', 'execution.failed']);
    expect(await turn.result).toMatchObject({ outcome: 'failure', error: { code: CoreErrors.CANCELLED.code } });
    expect(await turn.committed).toBeDefined();
    const folded = (await new SessionLog(store).inspect(sessionId))!;

    expect(folded.state!.pause).toBeUndefined();
    expect(folded.requests.settled.get('r')!.pause).toBeUndefined();
    expect(await drain(harness.resume(sessionId, 'yes'))).toMatchObject({ error: { code: CoreErrors.SESSION_NOT_PAUSED.code } });

    expect(await drain(harness.turn({ input: 'again', sessionId, ownerId: 'u1', requestId: 'r2' }))).toMatchObject({ outcome: 'success', text: 'next' });
    const after = (await new SessionLog(store).inspect(sessionId))!;

    expect(after.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'opening', 'decision']);
    expect(after.entries[2]).toMatchObject({ kind: 'answer', actionId: CALL.toolUseId, status: 'error', output: { code: CoreErrors.CANCELLED.code, message: 'Action "probe" was not run again: the request that made this call ended before its result was recorded.' } });
  });

  test('on the log a turn for another request is running on settles the named one while the turn goes on to its own outcome', async () => {
    const store = memoryStore();
    const written = settlementsWritten(store);
    const { tool, reached, letGo } = heldProbe([]);
    const harness = await openHarness({ store, model: scriptedModel([[CALL], 'done']), executables: [tool] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    const turn = drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' }));
    await reached.opened;

    expect(await harness.log.halt(sessionId, { action: 'cancel', reason: 'operator', requestId: 'queued' })).toMatchObject({ kind: 'written', claimed: false, settled: 'queued' });
    letGo.open();

    expect(await turn).toMatchObject({ outcome: 'success', text: 'done' });
    const { settled } = (await new SessionLog(store).inspect(sessionId))!.requests;

    expect(settled.get('r')).toMatchObject({ result: { outcome: 'success', text: 'done' } });
    expect(settled.get('queued')).toMatchObject({ result: { error: { code: CoreErrors.CANCELLED.code } } });
    expect(written).toEqual(['queued', 'r']);
  });

  test('a turn whose commit landed first keeps its real result: the halt reads it settled fresh, returns idle and writes nothing', async () => {
    const store = memoryStore();
    const { tool, letGo } = heldProbe([]);
    letGo.open();
    const harness = await openHarness({ store, model: scriptedModel([[CALL], 'done']), executables: [tool] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');

    expect(await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' }))).toMatchObject({ outcome: 'success' });
    const before = await store.read(sessionId);

    expect(await new SessionLog(store).halt(sessionId, { action: 'cancel', reason: 'operator', requestId: 'r' })).toEqual({ kind: 'idle' });
    expect(await store.read(sessionId)).toEqual(before);
    expect(await new SessionLog(store).settlementOf(sessionId, 'r')).toMatchObject({ result: { outcome: 'success', text: 'done' } });
  });

  test('a pending one is flagged and not settled: the halt returns written with no settled id, and the turn that runs it settles it once, CANCELLED', async () => {
    const store = memoryStore();
    const written = settlementsWritten(store);
    const harness = await openHarness({ store, model: scriptedModel(['done']) });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    await harness.log.admit(sessionId, { requestId: 'r', input: { kind: 'input', input: 'go' } });

    const halted = await new SessionLog(store).halt(sessionId, { action: 'cancel', reason: 'operator', requestId: 'r' });

    expect(halted).toEqual({ kind: 'written', claimed: true, seq: expect.any(Number), committed: expect.any(Object) });
    expect(written).toEqual([]);
    expect(await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' }))).toMatchObject({ error: { code: CoreErrors.CANCELLED.code } });
    expect(written.filter((id) => id === 'r')).toHaveLength(1);
  });
});

describe('the commit names each request it settled', () => {
  const CALL: ToolCall = { name: 'probe', toolUseId: 'tu-1', input: {} };

  /** What the turn said from its commit on, by message and the request it names. */
  function told(events: readonly RuntimeEvent[]): string[] {
    const from = events.findIndex((event) => event.type === 'execution.progress' && event.message === 'session committed');

    return events.slice(from).filter((event) => event.producer.kind === 'turn').map((event) => {
      const requestId = event.type === 'execution.progress' ? event.details?.requestId : undefined;

      return requestId === undefined ? event.type : `${event.type === 'execution.progress' ? event.message : event.type}:${String(requestId)}`;
    });
  }

  function heldProbe(during: () => Promise<unknown> = async () => { }) {
    const reached = gate();
    const letGo = gate();
    const tool = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Waits until let go.',
      schema: z.object({}),
      execute: async () => {
        await during();
        reached.open();
        await letGo.opened;

        return 'probed';
      },
    });

    return { tool, reached, letGo };
  }

  test('a committed turn for a request yields request settled after session committed and before its terminal, naming the request and its outcome only', async () => {
    const harness = await openHarness({ store: memoryStore(), model: scriptedModel(['done']) });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    const events = await collect(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' }).events);
    const settled = events.find((event) => event.type === 'execution.progress' && event.message === 'request settled');

    expect(told(events)).toEqual(['execution.progress', 'request settled:r', 'execution.completed']);
    expect(settled).toMatchObject({ producer: ORCH_REF });
    // Where the commit landed is the store's: `session committed` and `afterCommit` carry it, the notice does not.
    expect(settled?.type === 'execution.progress' ? settled.details : undefined).toEqual({ requestId: 'r', attempt: 1, outcome: 'success' });
  });

  test('a turn that absorbed steers names each steer, in admission order, then its own request', async () => {
    let sessionId = '';
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[CALL], 'done']),
      executables: [createExecutable({
        name: 'probe',
        kind: 'action',
        description: 'Admits two steers while it runs.',
        schema: z.object({}),
        execute: async () => {
          for (const requestId of ['s1', 's2']) {
            await harness.log.admit(sessionId, { requestId, input: { kind: 'input', input: requestId }, deliver: 'steer' });
          }

          return 'probed';
        },
      })],
    });
    sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;
    const events = await collect(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' }).events);

    expect(told(events)).toEqual(['execution.progress', 'request settled:s1', 'request settled:s2', 'request settled:r', 'execution.completed']);
    expect([...(await harness.log.requests(sessionId)).settled.keys()]).toEqual(['s1', 's2', 'r']);
  });

  test('a turn whose request a halt settled while it ran yields request settled while it ran and no request settled of its own', async () => {
    const { tool, reached, letGo } = heldProbe();
    const harness = await openHarness({ store: memoryStore(), model: scriptedModel([[CALL], 'done']), executables: [tool] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    const events = collect(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' }).events);
    await reached.opened;

    await harness.log.halt(sessionId, { action: 'cancel', reason: 'operator', requestId: 'r' });
    letGo.open();

    expect(told(await events)).toEqual(['execution.progress', 'request settled while it ran:r', 'execution.failed']);
  });

  test('a steer such a turn absorbed is still named: the commit settled it', async () => {
    const { tool, reached, letGo } = heldProbe();
    const harness = await openHarness({ store: memoryStore(), model: scriptedModel([[CALL], 'done']), executables: [tool] });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    const events = collect(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' }).events);
    await reached.opened;

    await harness.log.halt(sessionId, { action: 'cancel', reason: 'operator', requestId: 'r' });
    await harness.log.admit(sessionId, { requestId: 's', input: { kind: 'input', input: 'also' }, deliver: 'steer' });
    letGo.open();

    expect(told(await events)).toEqual(['execution.progress', 'request settled:s', 'request settled while it ran:r', 'execution.failed']);
  });

  test('a turn with no request yields no request settled', async () => {
    const events = await collect(streamWithSession(createTestPipelineConfig().config, { input: 'Hi' }));

    expect(told(events)).toEqual(['execution.progress', 'execution.completed']);
  });

  test('a request cancelled before it ran yields request cancelled before it ran, then request settled failed from the synthetic commit', async () => {
    const harness = await openHarness({ store: memoryStore(), model: scriptedModel(['done']) });
    const { session: { sessionId } } = await harness.log.create('agent', 'u1');
    await harness.log.admit(sessionId, { requestId: 'r', input: { kind: 'input', input: 'go' } });
    await harness.log.halt(sessionId, { action: 'cancel' });
    const events = await collect(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'r' }).events);
    const progress = events.filter((event) => event.type === 'execution.progress' && event.producer.id === ORCH_REF.id).map((event) => event.type === 'execution.progress' ? event.message : '');

    expect(progress).toEqual(['request cancelled before it ran', 'session committed', 'request settled']);
    expect(events.find((event) => event.type === 'execution.progress' && event.message === 'request settled')).toMatchObject({ details: { requestId: 'r', attempt: 1, outcome: 'failure' } });
    expect(isTerminalEvent(events.at(-1)!) && events.at(-1)!.type).toBe('execution.failed');
  });
});

describe('extractLoopResult', () => {
  test('reads the result of the agent\'s own completion and of no other kind', () => {
    const result = { text: 'done' };

    expect(ORCH_REF.kind).toBe('turn');
    expect(extractLoopResult(eventsFor('root', { id: 'turn:agent', kind: 'turn', name: 'agent' }).completed(result))).toEqual(result);
    expect(extractLoopResult(eventsFor('root', { id: 'loop:agent', kind: 'loop', name: 'agent' }).completed(result))).toBeUndefined();
    expect(extractLoopResult(eventsFor('call', { id: 'model:m', kind: 'model', name: 'm' }).completed(result))).toBeUndefined();
  });
});

describe('every event a turn emits for itself names the turn\'s parent', () => {
  type Parent = { parentExecutionId?: string };
  type Path = (parent: Parent) => Promise<RuntimeEvent[]>;

  async function answeredEarlier(parent: Parent): Promise<RuntimeEvent[]> {
    const { config, sessionLog } = createTestPipelineConfig();
    const { session: { sessionId } } = await sessionLog.create('agent', 'u1');
    const open = (await sessionLog.open(sessionId))!;
    const writer = open.writer();

    for (const body of [...bodiesOf({ role: 'user', content: [{ type: 'text', text: 'go' }] }, 'r'), ...bodiesOf({ role: 'assistant', content: [{ type: 'text', text: 'done' }] })]) {
      writer.append(body);
    }

    await writer.flush('commit');
    await open.release();

    return collect(streamWithSession(config, { input: 'go', sessionId, ownerId: 'u1', requestId: 'r', ...parent }));
  }

  async function cancelledBeforeItRan(parent: Parent): Promise<RuntimeEvent[]> {
    const { config, sessionLog } = createTestPipelineConfig();
    const { session: { sessionId } } = await sessionLog.create('agent', 'u1');
    await sessionLog.admit(sessionId, { requestId: 'r', input: { kind: 'input', input: 'go' } });
    await sessionLog.halt(sessionId, { action: 'cancel' });

    return collect(streamWithSession(config, { input: 'go', sessionId, ownerId: 'u1', requestId: 'r', ...parent }));
  }

  const paths: [string, Path, string[]][] = [
    ['a committed turn', async (parent) => collect(streamWithSession(createTestPipelineConfig().config, { input: 'Hi', ...parent })), ['execution.progress:session committed']],
    ['a paused session', async (parent) => {
      const { config, pauseResult } = await pausedSession(createCharNeedsHumanModel(), 'Help', 'suspended');

      return collect(streamWithSession(config, { input: 'Still here', sessionId: pauseResult.sessionId, ...parent }));
    }, ['control.suspended:']],
    ['a request cancelled before it ran', cancelledBeforeItRan, ['execution.started:', 'execution.progress:request cancelled before it ran', 'execution.progress:session committed', 'execution.progress:request settled', 'execution.failed:']],
    ['a request answered earlier', answeredEarlier, ['execution.started:', 'execution.progress:request answered earlier', 'execution.progress:session committed', 'execution.progress:request settled', 'execution.completed:']],
    ['a turn that cannot open', async (parent) => collect(streamWithSession(createTestPipelineConfig().config, { input: 'Hi again', sessionId: `0.${'0'.repeat(32)}`, ...parent })), ['execution.started:', 'execution.failed:']],
    ['a turn whose signal was aborted', async (parent) => {
      const controller = new AbortController();
      controller.abort();

      return collect(streamWithSession(createTestPipelineConfig().config, { input: 'Hi', signal: controller.signal, ...parent }));
    }, ['execution.progress:session committed', 'execution.failed:']],
  ];

  function orchestrated(events: readonly RuntimeEvent[]): RuntimeEvent[] {
    return events.filter((event) => event.producer.id === ORCH_REF.id);
  }

  function shapeOf(event: RuntimeEvent): string {
    return `${event.type}:${event.type === 'execution.progress' ? event.message : ''}`;
  }

  test.each(paths)('%s, run under a parent, names it on every orchestrator event', async (_name, path, shape) => {
    const orchestrator = orchestrated(await path({ parentExecutionId: 'p' }));

    expect(orchestrator.map(shapeOf)).toEqual(shape);
    expect(orchestrator.map((event) => event.producer)).toStrictEqual(orchestrator.map(() => ({ ...ORCH_REF, parentExecutionId: 'p' })));
  });

  test.each(paths)('%s, run with no parent, names none', async (_name, path, shape) => {
    const orchestrator = orchestrated(await path({}));

    expect(orchestrator.map(shapeOf)).toEqual(shape);
    expect(orchestrator.map((event) => event.producer)).toStrictEqual(orchestrator.map(() => ORCH_REF));
  });

  test('a turn-entry compaction speaks under the turn\'s parent, and its strategy under the turn', async () => {
    const model: Model<JsonObject, Transcript> = { ...scriptedModel(['done']), compact: () => ({ drop: ['no-such-entry'] }) };
    const { config } = createTestPipelineConfig({ model });
    const events = await collect(streamWithSession(config, { input: 'Hi', parentExecutionId: 'p' }));
    const rootId = events[0]!.executionId;
    // The prefix follows the root's start and ends with the turn-entry step's outcome; the in-loop consultation comes next.
    const atEntry = events.slice(1, events.findIndex((event) => event.type === 'execution.progress' && event.details?.trigger === 'turn-entry') + 1);
    const step = atEntry.filter((event) => event.producer.id === 'turn:compaction');
    const strategy = atEntry.filter((event) => event.producer.id === 'middleware:compaction-strategy');

    expect(step.map((event) => [event.executionId, event.producer.parentExecutionId, event.type === 'execution.progress' && event.details?.reason])).toEqual([[rootId, 'p', 'unknown entry']]);
    expect(strategy.map((event) => [event.type, event.producer.parentExecutionId])).toEqual([['execution.started', rootId], ['execution.completed', rootId]]);
  });
});

describe('a request\'s input', () => {
  const READING = z.object({ sensor: z.string(), celsius: z.number() });

  // Records what `init` and `evolve` are handed; finishes at once.
  function readingModel(schema: ZodType | undefined, seeds: TurnOpening[] = [], openings: SpineEntry[] = []): Model {
    return asModel<JsonObject, null>({
      ...(schema ? { input: schema } : {}),
      init(request) {
        seeds.push(request);

        return null;
      },
      evolve(state, entry) {
        if (entry.kind === 'opening') {
          openings.push(entry);
        }

        return state;
      },
      decide: async function* (): AsyncGenerator<never, Decision> {
        return { kind: 'finish', text: 'done' };
      },
    }, { id: 'rules:reading', name: 'reading' });
  }

  function configWith(model: Model): { config: PipelineConfig; sessionLog: SessionLog } {
    const { config, sessionLog } = createTestPipelineConfig();

    return { config: { ...config, model }, sessionLog };
  }

  test('is handed to init and recorded in the opening as the JSON it was sent, not the caller\'s object, and a later mutation changes neither', async () => {
    const seeds: TurnOpening[] = [];
    const openings: SpineEntry[] = [];
    const { config, sessionLog } = configWith(readingModel(undefined, seeds, openings));
    const sent = { sensor: 'boiler', readings: [95, 96], at: new Date(0) };
    const recorded = { sensor: 'boiler', readings: [95, 96], at: '1970-01-01T00:00:00.000Z' };

    const result = await runToResult(config, { input: sent as unknown as JsonValue, ownerId: 'u1' });
    sent.readings.push(97);

    const seeded = seeds[0]!.kind === 'request' ? seeds[0]!.input : undefined;
    const stored = (await sessionLog.inspect(result.sessionId))!.entries[0]!;

    expect(result.outcome).toBe('success');
    expect(seeded).toEqual(recorded);
    expect(seeded).not.toBe(sent);
    expect(openings[0]!.input).toBe(seeded!);
    expect(stored.input).toEqual(recorded);
  });

  test('one the model\'s input refuses fails the turn with INPUT_SCHEMA_INVALID before a session is opened: init is never called and nothing is recorded', async () => {
    const seeds: TurnOpening[] = [];
    const { config, sessionLog } = configWith(readingModel(READING, seeds));

    const result = await runToResult(config, { input: 'boiler', ownerId: 'u1' });

    expect(result.outcome).toBe('failure');
    expect(result.error?.code).toBe(CoreErrors.INPUT_SCHEMA_INVALID.code);
    expect((result.error?.details as { issues?: unknown[] } | undefined)?.issues?.length).toBeGreaterThan(0);
    expect(seeds).toEqual([]);
    expect((await sessionLog.listByOwner('u1')).sessions).toEqual([]);
  });

  test('one refused on an existing session leaves its records as they were', async () => {
    const { config, sessionLog } = configWith(readingModel(READING));
    const first = await runToResult(config, { input: { sensor: 'boiler', celsius: 95 }, ownerId: 'u1' });
    const before = (await sessionLog.store.read(first.sessionId))!.rows.length;

    const refused = await runToResult(config, { input: { sensor: 'boiler' }, sessionId: first.sessionId });

    expect(first.outcome).toBe('success');
    expect(refused.error?.code).toBe(CoreErrors.INPUT_SCHEMA_INVALID.code);
    expect((await sessionLog.store.read(first.sessionId))!.rows.length).toBe(before);
  });

  test('the schema is a check, not a transform: a coercing schema\'s input is recorded as sent', async () => {
    const seeds: TurnOpening[] = [];
    const { config, sessionLog } = configWith(readingModel(z.object({ n: z.coerce.number() }), seeds));

    const result = await runToResult(config, { input: { n: '5' }, ownerId: 'u1' });

    expect(result.outcome).toBe('success');
    expect(seeds).toEqual([{ kind: 'request', input: { n: '5' } }]);
    expect((await sessionLog.inspect(result.sessionId))!.entries[0]!.input).toEqual({ n: '5' });
  });

  test('a request with no input, or one with no JSON form, fails VALIDATION_FAILED and records nothing', async () => {
    const seeds: TurnOpening[] = [];
    const { config, sessionLog } = configWith(readingModel(undefined, seeds));

    const missing = await runToResult(config, { ownerId: 'u1' } as TurnRequest);
    const unrepresentable = await runToResult(config, { input: { n: 10n } as unknown as JsonValue, ownerId: 'u1' });

    expect([missing.error?.code, unrepresentable.error?.code]).toEqual([CoreErrors.VALIDATION_FAILED.code, CoreErrors.VALIDATION_FAILED.code]);
    expect(seeds).toEqual([]);
    expect((await sessionLog.listByOwner('u1')).sessions).toEqual([]);
  });
});
