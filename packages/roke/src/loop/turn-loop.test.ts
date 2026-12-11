import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type {
  ExecutableSpec,
  OnConfig,
  AfterModelCallOutcome,
  RuntimeEvent,
  RuntimeError,
  ExecutionContext,
  ExecutionStartedEvent,
  ExecutionCompletedEvent,
  ExecutionFailedEvent,
  ExecutionPartialEvent,
  ExecutionProgressEvent,
  ControlWarningEvent,
  ControlSuspendedEvent,
  TurnResult,
  Model,
  Decision,
  SpineEntry,
  Steer,
  SteeringSource,
} from '../core/index.js';
import type { Message, StreamResult, ModelStreamEvent } from '../chat/index.js';
import { RokeError, CoreErrors, eventsFor, toRuntimeError } from '../core/index.js';
import { LoopState } from '../runtime/index.js';
import { createExecutable } from '../runtime/index.js';
import type { ExecutableContext, Spine } from '../runtime/index.js';
import { SessionLog, memoryStore } from '../session/index.js';
import { createLoop, driveLoopStream } from './turn-loop.js';
import type { LoopConfig, LoopInput } from './loop-types.js';
import { runToResult } from './pipeline.fixtures.js';
import type { PipelineConfig } from './pipeline.js';
import { ExecutableRegistry } from './executable-registry.js';
import { createMockRegistry, createNeedsHumanRegistry, decisionProcess, messagesIn, scriptedModel, scriptedPlay, spineOf, testRequest, testSession, chatProcess, withCompaction } from './test-helpers.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { userText } from '../runtime/session-fold.fixtures.js';
import { toolPause } from './pause.fixtures.js';
import { chatContext, chatGuidance, chatModel, messagesOf, transcript } from '../chat/index.js';
import { SYSTEM, playProvider } from '../chat/chat.fixtures.js';

// -- Mock Model Helpers --

function createToolUseModel(): Model {
  return scriptedModel([[{ name: 'myTool', toolUseId: 'tu-1', input: { key: 'value' } }], 'Done']);
}

function createMultiToolUseModel(): Model {
  return scriptedModel([[{ name: 'toolA', toolUseId: 'tu-a', input: { id: 'a' } }, { name: 'toolB', toolUseId: 'tu-b', input: { id: 'b' } }], 'Done']);
}

function createNeedsHumanModel(): Model {
  return scriptedModel([[{ name: 'needs_human', toolUseId: 'tu-nh-1', input: { reason: 'Cannot access database' } }]]);
}

function createMaxTokensModel(): Model {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    yield { type: 'text_delta', text: 'Partial' };
    yield { type: 'message_stop', stopReason: 'max_tokens' };

    return {
      message: { role: 'assistant', content: [{ type: 'text', text: 'Partial' }] },
      stopReason: 'max_tokens',
    };
  });
}

// -- Helpers --

function defaultConfig(overrides?: Partial<LoopConfig>): LoopConfig {
  return {
    budget: { maxIterations: 10, maxDurationMs: 60_000, ...overrides?.budget },
    stuckDetection: { repeatThreshold: 5, errorThreshold: 3, ...overrides?.stuckDetection },
    ...overrides,
  };
}

const defaultCtx: ExecutionContext = { executionId: 'test-exec-1' };

function helloSpine(): Spine {
  return spineOf([userText('Hello')]);
}

function createMyToolRegistry(): ExecutableRegistry {
  return createMockRegistry([{ name: 'myTool', handler: () => 'tool result' }]);
}

/** A bare loop's input: none of these tests runs under a session log. */
function makeInput(overrides?: Partial<Omit<LoopInput, 'spine' | 'records'>> & { spine?: Spine }): LoopInput & { spine: Spine } {
  return {
    model: scriptedModel(['Hello world']),
    spine: helloSpine(),
    registry: createNeedsHumanRegistry(),
    config: defaultConfig(),
    state: new LoopState({}),
    session: testSession,
    request: testRequest,
    ...overrides,
  };
}

async function executeLoop(input: LoopInput, name = 'test-agent'): Promise<{ events: RuntimeEvent[]; result: unknown }> {
  const events = await collect(createLoop(name).execute(input, defaultCtx));

  const completed = events.find(
    (e) => e.type === 'execution.completed' && e.producer.name === name,
  ) as ExecutionCompletedEvent | undefined;

  return { events, result: completed?.result };
}

async function loopEvents(input: LoopInput): Promise<RuntimeEvent[]> {
  const { events } = await executeLoop(input);
  return events;
}

function findMessageByText(msgs: readonly Message[], text: string): Message | undefined {
  return msgs.find((m) =>
    m.content.some((b) => b.type === 'text' && (b as { text: string }).text === text),
  );
}

function hasMessageWithText(msgs: readonly Message[], text: string): boolean {
  return msgs.some((m) =>
    m.content.some((b) => b.type === 'text' && (b as { text: string }).text === text),
  );
}

function userMessageIncluding(spine: Spine, text: string): Message | undefined {
  return messagesIn(spine.entries).find((m) =>
    m.role === 'user' && m.content.some((b) => b.type === 'text' && (b as { text: string }).text.includes(text)),
  );
}

// -- Tests --

describe('createLoop', () => {
  describe('lifecycle events', () => {
    test('execution.started has producer.kind = loop', async () => {
      const { events } = await executeLoop(makeInput());
      const started = events.find(
        (e) => e.type === 'execution.started' && e.producer.kind === 'turn',
      ) as ExecutionStartedEvent | undefined;

      expect(started).toBeDefined();
      expect(started!.producer.name).toBe('test-agent');
    });

    test('execution.completed wraps text result', async () => {
      const { events, result } = await executeLoop(makeInput());

      expect(result).toEqual({ text: 'Hello world' });

      const completed = events.find(
        (e) => e.type === 'execution.completed' && e.producer.kind === 'turn',
      ) as ExecutionCompletedEvent | undefined;

      expect(completed).toBeDefined();
      expect(completed!.result).toEqual({ text: 'Hello world' });
    });

    test('uncaught error yields execution.failed from the loop', async () => {
      const registry = createMockRegistry([
        { name: 'myTool', handler: () => 'ok' },
      ]);

      // A reducer that throws escapes the loop body and is caught by createExecutable,
      // yielding execution.failed.
      const state = new LoopState({}, function () {
        throw new Error('reducer refused');
      });

      // A one-call script is enough: the reducer's throw ends the loop, not the model.
      const model = scriptedModel([[{ name: 'myTool', toolUseId: 'tu-1', input: {} }]]);

      const { events } = await executeLoop(makeInput({ model, registry, state }));
      const failed = events.find(
        (e) => e.type === 'execution.failed' && e.producer.kind === 'turn',
      ) as ExecutionFailedEvent | undefined;

      expect(failed).toBeDefined();
      expect(failed!.error.message).toContain('reducer refused');
    });
  });

  describe('single-turn text', () => {
    test('yields model lifecycle events and returns text', async () => {
      const model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        yield { type: 'content_block_start', contentType: 'text' };
        yield { type: 'text_delta', text: 'Hello ' };
        yield { type: 'text_delta', text: 'world' };
        yield { type: 'content_block_stop' };
        yield { type: 'message_stop', stopReason: 'end_turn' };

        return {
          message: { role: 'assistant', content: [{ type: 'text', text: 'Hello world' }] },
          stopReason: 'end_turn',
        };
      });
      const { events, result } = await executeLoop(makeInput({ model }));

      expect(result).toEqual({ text: 'Hello world' });

      const modelStarted = events.filter((e) => e.type === 'execution.started' && e.producer.kind === 'model');
      const partials = events.filter((e) => e.type === 'execution.partial') as ExecutionPartialEvent[];
      const modelCompleted = events.filter((e) => e.type === 'execution.completed' && e.producer.kind === 'model');

      expect(modelStarted.length).toBeGreaterThanOrEqual(1);
      expect(partials.length).toBe(2);
      expect(partials[0]!.value).toBe('Hello ');
      expect(partials[1]!.value).toBe('world');
      expect(modelCompleted.length).toBeGreaterThanOrEqual(1);
    });

    test('model events have producer.kind = model', async () => {
      const events = await loopEvents(makeInput());
      const modelStarted = events.find((e) => e.type === 'execution.started' && e.producer.kind === 'model');

      expect(modelStarted).toBeDefined();
    });
  });

  describe('tool use cycle', () => {
    test('model returns tool_use then tool executes and model called again', async () => {
      const registry = createMyToolRegistry();

      const { events, result } = await executeLoop(makeInput({
        model: createToolUseModel(),
        registry,
      }));

      expect(result).toEqual({ text: 'Done' });

      const toolStarted = events.filter((e) => e.type === 'execution.started' && e.producer.kind === 'action');
      const toolCompleted = events.filter((e) => e.type === 'execution.completed' && e.producer.kind === 'action');

      expect(toolStarted.length).toBe(1);
      expect(toolCompleted.length).toBe(1);
    });

    test('each model execution.started carries the summary of what that call was sent', async () => {
      const registry = createMyToolRegistry();

      const { events } = await executeLoop(makeInput({
        model: createToolUseModel(),
        registry,
      }));

      const modelStarted = events.filter(
        (e) => e.type === 'execution.started' && e.producer.kind === 'model',
      ) as ExecutionStartedEvent[];

      expect(modelStarted.length).toBe(2);
      expect(modelStarted.map((e) => e.input)).toEqual([
        { kind: 'summary', entryCount: 1 },
        { kind: 'summary', entryCount: 3 },
      ]);
    });

    test('the overflow-retry call carries the summary of what the retry was sent', async () => {
      let call = 0;
      const overflowThenRecover = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        call += 1;
        if (call === 1) {
          throw new RokeError('prompt is too long: 300000 tokens > 200000 maximum', { code: 'CONTEXT_OVERFLOW', kind: 'failure', retryable: false });
        }
        return { message: { role: 'assistant', content: [{ type: 'text', text: 'recovered' }] }, stopReason: 'end_turn' };
      });
      const overflowThenRecoverModel = withCompaction(overflowThenRecover, {
        strategy: { compact: (c) => ({ messages: [...c.messages] }) },
        triggerTokens: 1_000_000,
        targetTokens: 500_000,
      }, { estimate: (msgs) => msgs.length * 100, system: 0 });

      const { events } = await executeLoop(makeInput({ model: overflowThenRecoverModel }));

      const modelStarted = events.filter(
        (e) => e.type === 'execution.started' && e.producer.kind === 'model',
      ) as ExecutionStartedEvent[];

      // Single lifecycle: the withheld overflow attempt yields no started event, only the retry's.
      expect(modelStarted.length).toBe(1);
      expect(modelStarted[0]!.input).toEqual({ kind: 'summary', entryCount: 1 });
    });

    test('a non-compactable overflow throws with the real CONTEXT_OVERFLOW code, not a generic MODEL_REQUEST_FAILED', async () => {
      // Regression pin for ModelCallOutcome's discriminated failure reason: with no prior
      // assistant text to fall back on and a strategy that can never compact, the thrown
      // RokeError must preserve the overflow's own code instead of collapsing every
      // !outcome.ok cause to the generic MODEL_REQUEST_FAILED shape.
      const overflow = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        throw new RokeError('prompt is too long: 300000 tokens > 200000 maximum', { code: 'CONTEXT_OVERFLOW', kind: 'failure', retryable: false });
      });
      const overflowModel = withCompaction(overflow, {
        strategy: { compact: (c) => ({ messages: [...c.messages] }) },
        triggerTokens: 1_000_000,
        targetTokens: 500_000,
      }, { estimate: (msgs) => msgs.length * 100, system: 0 });

      const { events } = await executeLoop(makeInput({ model: overflowModel }));

      const agentFailed = events.find((e) => e.type === 'execution.failed' && e.producer.kind === 'turn') as ExecutionFailedEvent | undefined;
      expect(agentFailed).toBeDefined();
      expect(agentFailed!.error.code).toBe('CONTEXT_OVERFLOW');
    });

    test('tool results pushed to messages as ToolResultBlock', async () => {
      const spine = helloSpine();
      const registry = createMyToolRegistry();

      await executeLoop(makeInput({
        model: createToolUseModel(),
        registry,
        spine,
      }));

      const toolResultMsg = messagesIn(spine.entries).find((m) =>
        m.content.some((b) => b.type === 'tool_result'),
      );

      expect(toolResultMsg).toBeDefined();
    });

    test('each tool result is its own answer entry, in call order', async () => {
      const spine = helloSpine();
      const registry = createMockRegistry([
        { name: 'toolA', handler: () => 'a' },
        { name: 'toolB', handler: () => 'b' },
      ]);

      await executeLoop(makeInput({ model: createMultiToolUseModel(), registry, spine }));

      expect(spine.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'answer', 'decision']);
      expect(spine.entries.slice(2, 4).map((entry) => entry.actionId)).toEqual(['tu-a', 'tu-b']);
    });

    test('a steer taken after a tool phase is its own entry, sent to the model joined to the results', async () => {
      const spine = helloSpine();
      const sent: Message[][] = [];
      const model = scriptedModel([[{ name: 'myTool', toolUseId: 'tu-1', input: {} }], 'Done'], sent);
      let armed = false;
      const steering: SteeringSource = {
        pending: () => armed,
        take() {
          const taken: Steer[] = armed ? [{ requestId: 'req-steer', input: 'also this' }] : [];
          armed = false;

          return taken;
        },
      };
      const registry = createMockRegistry([{ name: 'myTool', handler: () => { armed = true; return 'tool result'; } }]);

      await executeLoop(makeInput({ model, registry, spine, steering }));

      expect(spine.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'opening', 'decision']);
      expect(spine.entries[3]).toMatchObject({ steer: true, resume: undefined, requestId: 'req-steer' });
      expect(sent[1]!.map((message) => message.role)).toEqual(['user', 'assistant', 'user']);
      expect(sent[1]![2]!.content).toEqual([
        { type: 'tool_result', toolUseId: 'tu-1', status: 'success', content: [{ type: 'text', text: 'tool result' }] },
        { type: 'text', text: 'also this' },
      ]);
    });

    test('does not execute a tool_use block when the model reports stopReason end_turn', async () => {
      // Contract boundary: the loop trusts stopReason and never sniffs content for tool calls.
      // Reconciling a provider's mislabeled stop reason (finish_reason "stop"/dropped function_call)
      // is the model adapter's job — `finalizeStreamState` in a model adapter. This test pins
      // the boundary: if that reconciliation were ever bypassed, the symptom is a silent tool drop here.
      let called = false;
      const registry = createMockRegistry([
        { name: 'myTool', handler: () => { called = true; return 'ran'; } },
      ]);

      const droppingModel: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        yield { type: 'content_block_start', contentType: 'tool_use', name: 'myTool', toolUseId: 'tu-1' };
        yield { type: 'content_block_stop' };
        yield { type: 'message_stop', stopReason: 'end_turn' };

        return {
          message: { role: 'assistant', content: [{ type: 'tool_use', name: 'myTool', toolUseId: 'tu-1', input: {} }] },
          stopReason: 'end_turn',
        };
      });

      const { events } = await executeLoop(makeInput({ model: droppingModel, registry }));

      expect(called).toBe(false);
      expect(events.filter((e) => e.type === 'execution.started' && e.producer.kind === 'action')).toHaveLength(0);
    });

    test('unknown tool yields execution.failed', async () => {
      const registry = createMockRegistry();

      const { events } = await executeLoop(makeInput({
        model: createToolUseModel(),
        registry,
      }));

      const failed = events.find((e) => e.type === 'execution.failed' && e.producer.kind === 'action') as ExecutionFailedEvent | undefined;

      expect(failed).toBeDefined();
      expect(failed!.error.message).toContain('Unknown executable');
    });
  });

  describe('parallel tool execution', () => {
    test('multiple tools execute via merge', async () => {
      const registry = createMockRegistry([
        { name: 'toolA', handler: () => 'result-a' },
        { name: 'toolB', handler: () => 'result-b' },
      ]);

      const { events } = await executeLoop(makeInput({
        model: createMultiToolUseModel(),
        registry,
      }));

      const toolCompleted = events.filter((e) => e.type === 'execution.completed' && e.producer.kind === 'action');

      expect(toolCompleted.length).toBe(2);
    });
  });

  describe('needs_human', () => {
    test('yields control.suspended and returns with user-facing text', async () => {
      const { events, result } = await executeLoop(makeInput({ model: createNeedsHumanModel() }));

      const suspended = events.find((e) => e.type === 'control.suspended');

      expect(suspended).toBeDefined();
      // reason on ControlSuspendedEvent is a framework-set synthetic string; the
      // user-facing text comes from details.value (the willSuspend return value).
      expect((suspended as { details?: { value?: string } }).details?.value).toBe('Cannot access database');
      // control.suspended is the loop's terminal: no execution.completed follows it (axiom 2).
      expect(result).toBeUndefined();
      expect(events.filter((e) => e.type === 'execution.completed' && e.producer.name === 'test-agent')).toHaveLength(0);
    });

    test('suspension result carries user-facing text from the needs_human directive', async () => {
      const model: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        yield { type: 'text_delta', text: 'Working on it...' };
        yield { type: 'content_block_start', contentType: 'tool_use', name: 'needs_human', toolUseId: 'tu-nh-text' };
        yield { type: 'content_block_stop' };
        yield { type: 'message_stop', stopReason: 'tool_use' };
        return {
          message: {
            role: 'assistant',
            content: [
              { type: 'text', text: 'Working on it...' },
              { type: 'tool_use', name: 'needs_human', toolUseId: 'tu-nh-text', input: { reason: 'Cannot access database' } },
            ],
          },
          stopReason: 'tool_use',
        };
      });

      const { events, result } = await executeLoop(makeInput({ model }));

      const suspended = events.find((e) => e.type === 'control.suspended') as { details?: { value?: string } } | undefined;
      expect(suspended).toBeDefined();
      // The suspension carries the user-facing text; the pre-suspension assistant text lives in
      // the message history, and no execution.completed follows the terminal (axiom 2).
      expect((suspended!.details as { value?: unknown }).value).toBe('Cannot access database');
      expect(result).toBeUndefined();
    });

  });

  describe('on config hooks', () => {
    test('beforeModelCall context reaches the model and is not added to the transcript', async () => {
      const spine = helloSpine();
      const sent: Message[][] = [];
      const model = scriptedModel(['ok'], sent);
      const onConfig: OnConfig = {
        beforeModelCall: () => ({ data: [chatContext([{ role: 'user', content: [{ type: 'text', text: 'injected' }] }])] }),
      };

      await executeLoop(makeInput({ on: onConfig, spine, model }));

      expect(hasMessageWithText(sent[0]!, 'injected')).toBe(true);
      expect(hasMessageWithText(messagesIn(spine.entries), 'injected')).toBe(false);
    });

    test('beforeModelCall throwing yields a hook-error event but does not stop the loop', async () => {
      const registry = createMyToolRegistry();
      let calls = 0;
      const onConfig: OnConfig = {
        beforeModelCall: () => { calls++; throw new Error('beforeModelCall boom'); },
      };

      const { events, result } = await executeLoop(makeInput({
        model: createToolUseModel(),
        registry,
        on: onConfig,
      }));

      expect(calls).toBe(2);
      expect(result).toEqual({ text: 'Done' });

      const hookErrors = events.filter((e) =>
        e.type === 'execution.progress' && (e as ExecutionProgressEvent).message === 'hook error',
      ) as ExecutionProgressEvent[];
      expect(hookErrors.length).toBe(2);
      expect(hookErrors[0]!.details).toEqual(expect.objectContaining({ hookPoint: 'beforeModelCall', error: 'beforeModelCall boom' }));
    });

    test('beforeActionExecution deny answers the call with an error and never runs the tool', async () => {
      let ran = false;
      const registry = createMockRegistry([
        { name: 'myTool', handler: () => { ran = true; return 'should not run'; } },
      ]);

      const onConfig: OnConfig = {
        beforeActionExecution: () => ({ decision: 'deny', message: 'not today' }),
      };

      const { events } = await executeLoop(makeInput({
        model: createToolUseModel(),
        registry,
        on: onConfig,
      }));

      const toolStarted = events.filter((e) => e.type === 'execution.started' && e.producer.kind === 'action');
      const toolFailed = events.filter((e) => e.type === 'execution.failed' && e.producer.kind === 'action');

      expect(ran).toBe(false);
      expect(toolStarted).toHaveLength(1);
      expect(toolFailed).toHaveLength(1);
      expect(toolFailed[0]!.executionId).toBe(toolStarted[0]!.executionId);
      expect((toolFailed[0] as ExecutionFailedEvent).error.code).toBe('POLICY_DENIED');
    });

    test('hook error yields execution.progress with hook error details', async () => {
      const onConfig: OnConfig = {
        beforeModelCall: () => { throw new Error('hook boom'); },
      };

      const events = await loopEvents(makeInput({ on: onConfig }));
      const hookError = events.find((e) =>
        e.type === 'execution.progress' && (e as ExecutionProgressEvent).message === 'hook error',
      ) as ExecutionProgressEvent | undefined;

      expect(hookError).toBeDefined();
      expect(hookError!.details).toEqual(expect.objectContaining({
        hookPoint: 'beforeModelCall',
        error: 'hook boom',
      }));
    });

    test('HookContext.signal reflects the run\'s own cancellation (absorbed: cancellation-not-propagated-to-onconfig-hooks)', async () => {
      const controller = new AbortController();
      let capturedSignal: AbortSignal | undefined;

      const onConfig: OnConfig = {
        beforeModelCall: (context) => {
          capturedSignal = context.signal;
          controller.abort('CANCELLED');
        },
      };

      await collect(createLoop('test-agent').execute(makeInput({ on: onConfig }), { executionId: 'x', signal: controller.signal }));

      // A signal derived from the run's own ctx.signal, not a disconnected copy -- a hook
      // that adds its own 'abort' listener, or checks .aborted later, observes this abort.
      expect(capturedSignal!.aborted).toBe(true);
    });
  });

  describe('max_tokens stop reason', () => {
    test('returns text immediately without pushing to messages', async () => {
      const spine = helloSpine();
      const { result } = await executeLoop(makeInput({
        model: createMaxTokensModel(),
        spine,
      }));

      expect(result).toEqual({ text: 'Partial' });
      expect(messagesIn(spine.entries).length).toBe(1);
    });
  });

  describe('metadata threading', () => {
    test('passes the model call\'s own child ctx to the model process', async () => {
      let capturedParams: Record<string, unknown> = {};
      const model: Model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
        capturedParams = params as unknown as Record<string, unknown>;
        yield { type: 'text_delta', text: 'ok' };
        yield { type: 'message_stop', stopReason: 'end_turn' };
        return { message: { role: 'assistant', content: [{ type: 'text', text: 'ok' }] }, stopReason: 'end_turn' };
      });

      const ctx: ExecutionContext = {
        executionId: 'test-meta-1',
        metadata: {
          principalJwt: 'user-token-123',
        },
      };

      await collect(createLoop('meta-test').execute(makeInput({ model }), ctx));

      const modelCtx = capturedParams.ctx as ExecutionContext;

      expect(modelCtx.parentExecutionId).toBe('test-meta-1');
      expect(modelCtx.executionId).not.toBe('test-meta-1');
      expect(modelCtx.metadata).toEqual({ principalJwt: 'user-token-123' });
    });
  });

  describe('tool spec includes user-registered handoff tools', () => {
    test('user-registered needs_human tool appears in model tool specs', async () => {
      let capturedSpecs: readonly ExecutableSpec[] = [];
      const model: Model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
        capturedSpecs = params.tools ?? [];
        yield { type: 'text_delta', text: 'ok' };
        yield { type: 'message_stop', stopReason: 'end_turn' };
        return { message: { role: 'assistant', content: [{ type: 'text', text: 'ok' }] }, stopReason: 'end_turn' };
      });

      // makeInput defaults to createNeedsHumanRegistry() which includes needs_human
      await executeLoop(makeInput({ model }));

      const hasNeedsHuman = capturedSpecs.some((s) => s.name === 'needs_human');

      expect(hasNeedsHuman).toBe(true);
    });
  });

  describe('input validation', () => {
    test('invalid input yields execution.failed with VALIDATION_FAILED', async () => {
      const registry = new ExecutableRegistry([
        createExecutable({
          name: 'myTool',
          kind: 'action',
          description: 'Mock myTool',
          schema: z.object({ key: z.string() }),
          execute: () => 'result',
        }),
      ]);

      const model = scriptedModel([[{ name: 'myTool', toolUseId: 'tu-1', input: { key: 42 } }], 'Done']);

      const { events, result } = await executeLoop(makeInput({
        model,
        registry,
      }));

      const failed = events.find((e) =>
        e.type === 'execution.failed' && (e as ExecutionFailedEvent).error.code === 'VALIDATION_FAILED',
      ) as ExecutionFailedEvent | undefined;

      expect(failed).toBeDefined();
      expect(failed!.error.message).toContain('Invalid input');
      expect(result).toEqual({ text: 'Done' });
    });

    test('valid input proceeds to execution', async () => {
      const registry = new ExecutableRegistry([
        createExecutable({
          name: 'myTool',
          kind: 'action',
          description: 'Mock myTool',
          schema: z.object({ key: z.string() }),
          execute: () => 'result',
        }),
      ]);

      const { events } = await executeLoop(makeInput({
        model: createToolUseModel(),
        registry,
      }));

      const toolCompleted = events.filter((e) => e.type === 'execution.completed' && e.producer.kind === 'action');

      expect(toolCompleted.length).toBe(1);
    });

    test('tool without schema (MCP) skips validation', async () => {
      const registry = new ExecutableRegistry([
        createExecutable({
          name: 'myTool',
          kind: 'action',
          description: 'Mock myTool',
          rawJsonSchema: { type: 'object' },
          execute: () => 'result',
        }),
      ]);

      const { events } = await executeLoop(makeInput({
        model: createToolUseModel(),
        registry,
      }));

      const toolCompleted = events.filter((e) => e.type === 'execution.completed' && e.producer.kind === 'action');

      expect(toolCompleted.length).toBe(1);

      const validationFailed = events.filter((e) =>
        e.type === 'execution.failed' && (e as ExecutionFailedEvent).error.code === 'VALIDATION_FAILED',
      );

      expect(validationFailed.length).toBe(0);
    });
  });

  describe('model retry', () => {
    test('retryable model error triggers retry and succeeds', async () => {
      let callCount = 0;
      const model: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        callCount++;
        if (callCount === 1) {
          throw new RokeError('Bedrock API error: 503 Service Unavailable', {
            code: 'MODEL_REQUEST_FAILED',
            kind: 'failure',
            retryable: true,
          });
        }
        yield { type: 'text_delta', text: 'Recovered' };
        yield { type: 'message_stop', stopReason: 'end_turn' };
        return {
          message: { role: 'assistant', content: [{ type: 'text', text: 'Recovered' }] },
          stopReason: 'end_turn',
        };
      });

      const config = defaultConfig({ retry: { maxRetries: 2, baseDelayMs: 1, jitter: false } });
      const { events, result } = await executeLoop(makeInput({ model, config }));

      expect(callCount).toBe(2);
      expect(result).toEqual({ text: 'Recovered' });
      const warnings = events.filter((e) => e.type === 'control.warning' && (e as ControlWarningEvent).guardName === 'modelRetry');
      expect(warnings.length).toBe(1);
    });

    test('non-retryable model error does NOT retry', async () => {
      let callCount = 0;
      const model: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        callCount++;
        throw new Error('Bedrock API error: 400 Bad Request');
      });

      const config = defaultConfig({ retry: { maxRetries: 3, baseDelayMs: 1, jitter: false } });
      await executeLoop(makeInput({ model, config }));

      expect(callCount).toBe(1);
    });

    test('no retry config = no retries (backward compat)', async () => {
      let callCount = 0;
      const model: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        callCount++;
        throw new Error('Bedrock API error: 503 Service Unavailable');
      });

      await executeLoop(makeInput({ model }));

      expect(callCount).toBe(1);
    });
  });

  describe('model timeout and abort', () => {
    function createSlowModel(delayMs: number): Model {
      return chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
        await new Promise<void>((resolve, reject) => {
          const timer = setTimeout(resolve, delayMs);
          params.ctx.signal?.addEventListener('abort', () => {
            clearTimeout(timer);
            reject(new Error('aborted'));
          }, { once: true });
        });
        yield { type: 'text_delta', text: 'late' };
        yield { type: 'message_stop', stopReason: 'end_turn' };
        return { message: { role: 'assistant', content: [{ type: 'text', text: 'late' }] }, stopReason: 'end_turn' };
      });
    }

    test('modelTimeoutMs fires MODEL_TIMEOUT when the model exceeds the budget', async () => {
      const config = defaultConfig({ modelTimeoutMs: 20 });
      const events = await loopEvents(makeInput({ model: createSlowModel(500), config }));

      const failed = events.find(
        (e) => e.type === 'execution.failed' && (e as ExecutionFailedEvent).error.code === 'MODEL_TIMEOUT',
      ) as ExecutionFailedEvent | undefined;

      expect(failed).toBeDefined();
      expect(failed!.producer.kind).toBe('model');
    });

    test('model completing before modelTimeoutMs produces no timeout error', async () => {
      const config = defaultConfig({ modelTimeoutMs: 500 });
      const events = await loopEvents(makeInput({ model: createSlowModel(5), config }));

      const timeouts = events.filter(
        (e) => e.type === 'execution.failed' && (e as ExecutionFailedEvent).error.code === 'MODEL_TIMEOUT',
      );
      expect(timeouts.length).toBe(0);
    });

    test('already-aborted parent signal fails fast before the model is called', async () => {
      let called = false;
      const model: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        called = true;
        yield { type: 'message_stop', stopReason: 'end_turn' };
        return { message: { role: 'assistant', content: [] }, stopReason: 'end_turn' };
      });

      const controller = new AbortController();
      controller.abort();
      const config = defaultConfig({ modelTimeoutMs: 1000 });
      const events = await collect(createLoop('test-agent').execute(makeInput({ model, config }), { executionId: 'x', signal: controller.signal }));

      expect(called).toBe(false);
      // The loop's own scope is born interrupted, so the loop fails before its body runs:
      // one started, one terminal, and nothing under it was ever invoked.
      expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.failed']);
      const failed = events[1] as ExecutionFailedEvent;
      expect(failed.error).toMatchObject({ code: 'CANCELLED', kind: 'interrupted' });
    });
  });

  describe('structured output', () => {
    const personSchema = z.object({ name: z.string(), age: z.number() });

    // The loop validates `structured` only; the chat composition is what reads JSON out of the reply's text.
    function createJsonModel(jsonText: string): Model {
      return createRetryModel([jsonText]);
    }

    function createRetryModel(responses: string[]): Model {
      let callCount = 0;
      return chatModel({ system: SYSTEM, provider: playProvider(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        const text = responses[callCount] ?? responses[responses.length - 1]!;
        callCount++;
        yield { type: 'text_delta', text };
        yield { type: 'message_stop', stopReason: 'end_turn' };
        return {
          message: { role: 'assistant', content: [{ type: 'text', text }] },
          stopReason: 'end_turn',
        };
      }) });
    }

    test('valid JSON in code fence returns { text, structured }', async () => {
      const json = '```json\n{"name":"Alice","age":30}\n```';
      const { result } = await executeLoop(makeInput({
        model: createJsonModel(json),
        outputSchema: personSchema,
      }));

      expect(result).toEqual({ text: json, structured: { name: 'Alice', age: 30 } });
    });

    test('valid JSON without fence (raw) returns { text, structured }', async () => {
      const json = '{"name":"Bob","age":25}';
      const { result } = await executeLoop(makeInput({
        model: createJsonModel(json),
        outputSchema: personSchema,
      }));

      expect(result).toEqual({ text: json, structured: { name: 'Bob', age: 25 } });
    });

    test('invalid JSON retries then succeeds, with neither the attempt nor any instruction in the messages', async () => {
      const model = createRetryModel([
        '{"name":"Alice","age":"not-a-number"}',
        '{"name":"Alice","age":30}',
      ]);

      const spine = spineOf([{ role: 'user', content: [{ type: 'text', text: 'Give me person data' }] }]);
      const { result } = await executeLoop(makeInput({
        model,
        spine,
        outputSchema: personSchema,
      }));

      expect(result).toEqual({
        text: '{"name":"Alice","age":30}',
        structured: { name: 'Alice', age: 30 },
      });

      const errorMsg = userMessageIncluding(spine, 'Structured output validation failed:');
      const instructionMsg = userMessageIncluding(spine, 'Respond with valid JSON matching this schema:');

      expect(errorMsg).toBeUndefined();
      expect(instructionMsg).toBeUndefined();
    });

    test('execution.progress event emitted on validation failure', async () => {
      const model = createRetryModel([
        '{"name":"Alice","age":"not-a-number"}',
        '{"name":"Alice","age":30}',
      ]);

      const { events } = await executeLoop(makeInput({
        model,
        outputSchema: personSchema,
      }));

      const progressEvents = events.filter(
        (e) => e.type === 'execution.progress' && (e as ExecutionProgressEvent).message === 'structured output validation failed',
      ) as ExecutionProgressEvent[];

      expect(progressEvents.length).toBeGreaterThanOrEqual(1);
      expect(progressEvents[0]!.details).toBeDefined();
    });

    test('no outputSchema returns LoopResult without structured field', async () => {
      const { result } = await executeLoop(makeInput());

      expect(result).toEqual({ text: 'Hello world' });
    });

    test('the JSON instruction never enters the messages under an outputSchema', async () => {
      const json = '{"name":"Alice","age":30}';
      const spine = spineOf([{ role: 'user', content: [{ type: 'text', text: 'Give me data' }] }]);

      await executeLoop(makeInput({
        model: createJsonModel(json),
        spine,
        outputSchema: personSchema,
      }));

      const instructionMsg = userMessageIncluding(spine, 'Respond with valid JSON');

      expect(instructionMsg).toBeUndefined();
    });

    test('the JSON instruction is not in the messages when the model call fails (C12)', async () => {
      const failingModel: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        throw new Error('model exploded');
      });

      const spine = spineOf([{ role: 'user', content: [{ type: 'text', text: 'Give me data' }] }]);

      await executeLoop(makeInput({
        model: failingModel,
        spine,
        outputSchema: personSchema,
      }));

      const instructionMsg = userMessageIncluding(spine, 'Respond with valid JSON matching this schema:');

      expect(instructionMsg).toBeUndefined();
    });

    test('the JSON instruction is not in the messages when a later model call fails the turn (C12)', async () => {
      let call = 0;
      const failOnSecondCall: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        call++;

        if (call === 1) {
          yield { type: 'content_block_start', contentType: 'tool_use', name: 'myTool', toolUseId: 'tu-1' };
          yield { type: 'message_stop', stopReason: 'tool_use' };

          return {
            message: {
              role: 'assistant',
              content: [
                { type: 'text', text: 'partial answer' },
                { type: 'tool_use', name: 'myTool', toolUseId: 'tu-1', input: {} },
              ],
            },
            stopReason: 'tool_use',
          };
        }

        throw new Error('model exploded on retry');
      });

      const registry = createMyToolRegistry();
      const spine = spineOf([{ role: 'user', content: [{ type: 'text', text: 'Give me data' }] }]);

      const { result } = await executeLoop(makeInput({
        model: failOnSecondCall,
        registry,
        spine,
        outputSchema: personSchema,
      }));

      expect(result).toBeUndefined();

      const instructionMsg = userMessageIncluding(spine, 'Respond with valid JSON matching this schema:');

      expect(instructionMsg).toBeUndefined();
    });
  });

  describe('maxOutputBytes', () => {
    function createLongResultToolModel(): Model {
      return scriptedModel([[{ name: 'longTool', toolUseId: 'tu-long', input: {} }], 'Done']);
    }

    test('over limit = clipped to its bytes, with a cut the model is sent as its own note', async () => {
      const input = makeInput({
        model: createLongResultToolModel(),
        registry: createMockRegistry([{ name: 'longTool', handler: () => 'x'.repeat(500) }]),
        config: defaultConfig({ maxOutputBytes: 100 }),
      });

      await executeLoop(input);

      const toolResultMsg = messagesIn(input.spine.entries).find(
        (m) => m.role === 'user' && m.content.some((b) => b.type === 'tool_result'),
      );

      expect(toolResultMsg).toBeDefined();
      const resultBlock = toolResultMsg!.content[0] as { type: 'tool_result'; content: Array<{ type: string; text: string }> };
      expect(resultBlock.content).toEqual([{ type: 'text', text: 'x'.repeat(100) }, { type: 'text', text: '[truncated -- result exceeded maxOutputBytes of 100 bytes]' }]);
    });
  });

  describe('tool timeout', () => {
    function createSlowToolModel(): Model {
      return scriptedModel([[{ name: 'slowTool', toolUseId: 'tu-slow', input: {} }], 'Done']);
    }

    function createDelayExecutable(name: string, delayMs: number): ReturnType<typeof createExecutable> {
      return createExecutable({
        name,
        execute: async function (_input: unknown, _ctx: ExecutableContext) {
          await new Promise(function (resolve) { setTimeout(resolve, delayMs); });
          return `${name} completed`;
        },
        kind: 'action',
        description: `Slow tool ${name}`,
        schema: z.object({}).passthrough(),
      });
    }

    test('global actionTimeoutMs causes slow tool to fail with ACTION_TIMEOUT', async () => {
      const registry = new ExecutableRegistry([createDelayExecutable('slowTool', 200)]);
      const config = defaultConfig({ actionTimeoutMs: 50 });

      const { events, result } = await executeLoop(makeInput({
        model: createSlowToolModel(),
        registry,
        config,
      }));

      const failed = events.find(
        (e) => e.type === 'execution.failed' && (e as ExecutionFailedEvent).error.code === 'ACTION_TIMEOUT',
      ) as ExecutionFailedEvent | undefined;

      expect(failed).toBeDefined();
      expect(failed!.error.message).toContain('timed out');
      expect(result).toEqual({ text: 'Done' });
    });

  });

  describe('durationMs tracking', () => {
    test('model_call action has non-zero durationMs', async () => {
      const state = new LoopState({});
      await executeLoop(makeInput({ state }));

      const snap = state.snapshot();
      const modelActions = snap.actionLog.filter((a) => a.type === 'model_call');

      expect(modelActions.length).toBeGreaterThanOrEqual(1);
      expect(typeof modelActions[0]!.durationMs).toBe('number');
      expect(modelActions[0]!.durationMs).toBeGreaterThanOrEqual(0);
    });

    test('action_call action has non-zero durationMs after execution', async () => {
      const state = new LoopState({});
      const registry = createMyToolRegistry();

      await executeLoop(makeInput({
        model: createToolUseModel(),
        registry,
        state,
      }));

      const snap = state.snapshot();
      const toolActions = snap.actionLog.filter((a) => a.type === 'action_call' && a.name === 'myTool');

      expect(toolActions.length).toBeGreaterThanOrEqual(1);

      // Executed tools should have a real duration (>= 0, not hardcoded 0)
      const executedAction = toolActions.find((a) => a.status === 'success');
      expect(executedAction).toBeDefined();
      expect(typeof executedAction!.durationMs).toBe('number');
      expect(executedAction!.durationMs).toBeGreaterThanOrEqual(0);
    });

    test('rejected action_call actions have durationMs 0', async () => {
      const state = new LoopState({});
      const registry = createMockRegistry([
        { name: 'myTool', handler: () => 'result' },
      ]);

      await executeLoop(makeInput({
        model: createToolUseModel(),
        registry,
        on: { beforeExecutableSelection: () => ({ executables: [] }) },
        state,
      }));

      const snap = state.snapshot();
      const toolActions = snap.actionLog.filter((a) => a.type === 'action_call' && a.status === 'error');

      expect(toolActions.length).toBeGreaterThanOrEqual(1);
      expect(toolActions[0]!.durationMs).toBe(0);
    });
  });

  describe('middleware integration', () => {
    test('afterModelCall observes the completed call with its decision', async () => {
      const outcomes: AfterModelCallOutcome[] = [];
      const onConfig: OnConfig = {
        afterModelCall: (_ctx, outcome) => { outcomes.push(outcome); },
      };

      const input = makeInput({ on: onConfig });
      await executeLoop(input);

      expect(outcomes).toHaveLength(1);
      expect(outcomes[0]).toMatchObject({ kind: 'completed', decision: { kind: 'finish', text: 'Hello world' } });
    });

    test('model middleware preserves StreamResult propagation through yield*', async () => {
      const onConfig: OnConfig = {
        beforeModelCall: () => { },
      };

      const input = makeInput({ on: onConfig });
      const { events, result } = await executeLoop(input);

      // Harness should complete normally — StreamResult propagated through middleware
      expect(result).toEqual({ text: 'Hello world' });
      const completed = events.filter((e) => e.type === 'execution.completed');
      expect(completed.length).toBeGreaterThan(0);
    });

    test('tool middleware receives correct per-tool context in parallel execution', async () => {
      const capturedToolNames: string[] = [];
      const onConfig: OnConfig = {
        beforeActionExecution: (_ctx, { action }) => {
          capturedToolNames.push(action.name);

          return { decision: 'allow' };
        },
      };

      const input = makeInput({
        model: createMultiToolUseModel(),
        registry: createMockRegistry([
          { name: 'toolA', handler: () => 'result-a' },
          { name: 'toolB', handler: () => 'result-b' },
        ]),
        on: onConfig,
      });

      await executeLoop(input);

      // Each tool should receive its own name, not the last tool's name
      expect(capturedToolNames).toContain('toolA');
      expect(capturedToolNames).toContain('toolB');
      expect(capturedToolNames.length).toBe(2);
    });

    test('a hook reads the live spine\'s own entries, which were frozen when they landed', async () => {
      const handed: SpineEntry[] = [];
      const input = makeInput({ on: { afterModelCall: (context) => { handed.push(...context.spine); } } });

      await executeLoop(input);

      expect(handed).toHaveLength(2);
      expect(handed[0]).toBe(input.spine.entries[0]!);
      expect(handed[1]).toBe(input.spine.entries[1]!);
      expect(handed.every((entry) => Object.isFrozen(entry) && (entry.actions ?? []).every(Object.isFrozen))).toBe(true);
    });

    test('beforeModelCall is called once per iteration via onConfig', async () => {
      let iterationCount = 0;
      const onConfig: OnConfig = {
        beforeModelCall: () => { iterationCount++; },
      };

      const input = makeInput({ on: onConfig });
      await executeLoop(input);

      // End-turn model = 1 iteration
      expect(iterationCount).toBe(1);
    });
  });

  describe('every tool-phase exit keeps the assistant message', () => {
    test('generator teardown during tool execution keeps the assistant message and answers the call as interrupted', async () => {
      const slowTool = createExecutable({
        name: 'myTool',
        kind: 'action', description: 'slow tool', schema: z.object({}).passthrough(),
        stream: async function* (_input: unknown, ctx: ExecutableContext) {
          yield { type: 'execution.partial', value: 'working...', timestamp: Date.now(), producer: { id: 'action:myTool', kind: 'action' as const, name: 'myTool' }, executionId: ctx.executionId } satisfies ExecutionPartialEvent;
          await new Promise((r) => setTimeout(r, 50));
          return 'done';
        },
      });

      const registry = new ExecutableRegistry([slowTool]);
      const spine = helloSpine();
      const input = makeInput({ model: createToolUseModel(), registry, spine });
      const exe = createLoop('test-agent');
      const gen = exe.execute(input, defaultCtx)[Symbol.asyncIterator]();

      let sawPartial = false;
      let next = await gen.next();
      while (!next.done) {
        const event = next.value as RuntimeEvent;
        if (event.type === 'execution.partial') {
          sawPartial = true;
          break;
        }
        next = await gen.next();
      }

      expect(sawPartial).toBe(true);
      await gen.return!(undefined as never);

      expect(messagesIn(spine.entries).map((m) => m.role)).toEqual(['user', 'assistant', 'user']);
      expect(messagesIn(spine.entries)[2]!.content).toEqual([{
        type: 'tool_result',
        toolUseId: 'tu-1',
        status: 'error',
        content: [{ type: 'text', text: 'Action "myTool" was interrupted: the turn failed or was closed before this call returned a result. Its outcome is unknown, and it was not run again.' }],
      }]);
    });

    test('needs_human terminal preserves assistant message for resume', async () => {
      const spine = helloSpine();

      await executeLoop(makeInput({ model: createNeedsHumanModel(), spine }));

      const hasToolUse = messagesIn(spine.entries).some((m) =>
        m.role === 'assistant' && m.content.some((b) => b.type === 'tool_use'),
      );

      expect(hasToolUse).toBe(true);
    });

    test('successful tool execution preserves both messages', async () => {
      const spine = helloSpine();
      const registry = createMyToolRegistry();

      await executeLoop(makeInput({ model: createToolUseModel(), registry, spine }));

      const assistantMsg = messagesIn(spine.entries).find((m) =>
        m.role === 'assistant' && m.content.some((b) => b.type === 'tool_use'),
      );
      const toolResultMsg = messagesIn(spine.entries).find((m) =>
        m.content.some((b) => b.type === 'tool_result'),
      );

      expect(assistantMsg).toBeDefined();
      expect(toolResultMsg).toBeDefined();
    });
  });

  describe('beforeExecutableSelection hook', () => {
    test('hook filters tools so model receives only allowed tools', async () => {
      let capturedSpecs: readonly ExecutableSpec[] = [];
      let callCount = 0;
      const model: Model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
        capturedSpecs = params.tools ?? [];
        callCount++;

        if (callCount === 1) {
          yield { type: 'content_block_start', contentType: 'tool_use', name: 'toolA', toolUseId: 'tu-a' };
          yield { type: 'content_block_stop' };
          yield { type: 'message_stop', stopReason: 'tool_use' };
          return {
            message: {
              role: 'assistant',
              content: [{ type: 'tool_use', name: 'toolA', toolUseId: 'tu-a', input: {} }],
            },
            stopReason: 'tool_use',
          };
        }

        yield { type: 'text_delta', text: 'Done' };
        yield { type: 'message_stop', stopReason: 'end_turn' };
        return { message: { role: 'assistant', content: [{ type: 'text', text: 'Done' }] }, stopReason: 'end_turn' };
      });

      const registry = createMockRegistry([
        { name: 'toolA', handler: () => 'a' },
        { name: 'toolB', handler: () => 'b' },
      ]);

      let selectionTools: readonly ExecutableSpec[] | undefined;
      const onConfig: OnConfig = {
        beforeExecutableSelection: (selection) => {
          selectionTools = selection.executables;

          return { executables: [{ name: 'toolA', description: 'Mock toolA', inputSchema: {} }] };
        },
      };

      await executeLoop(makeInput({ model, registry, on: onConfig }));

      const toolNames = capturedSpecs.map((s) => s.name);
      expect(toolNames).toContain('toolA');
      expect(toolNames).not.toContain('toolB');
      expect(selectionTools).toBe(registry.getSpecs());
    });

    test('a tool left out of beforeExecutableSelection is denied when the model calls it anyway', async () => {
      let ran = false;
      const registry = createMockRegistry([
        { name: 'myTool', handler: () => { ran = true; return 'result'; } },
      ]);

      const onConfig: OnConfig = {
        beforeExecutableSelection: () => ({ executables: [] }),
      };

      const { events, result } = await executeLoop(makeInput({
        model: createToolUseModel(),
        registry,
        on: onConfig,
      }));

      const failed = events.find((e) => e.type === 'execution.failed') as ExecutionFailedEvent | undefined;
      expect(ran).toBe(false);
      expect(failed).toBeDefined();
      expect(failed!.error.code).toBe('POLICY_DENIED');
      expect(result).toEqual({ text: 'Done' });
    });

    test('a tool the ask lists but does not offer is denied POLICY_DENIED when the model calls it, and does not run', async () => {
      let ran = false;
      const listed: string[][] = [];
      const play = scriptedPlay([[{ name: 'myTool', toolUseId: 'tu-1', input: {} }], 'Done']);
      const model = chatProcess(function (params) {
        listed.push(params.ask.listedExecutables.map((tool) => tool.name));

        return play(params);
      });
      const registry = createMockRegistry([
        { name: 'other', handler: () => 'other' },
        { name: 'myTool', handler: () => { ran = true; return 'result'; } },
      ]);

      const { events } = await executeLoop(makeInput({
        model,
        registry,
        on: { beforeExecutableSelection: (selection) => ({ executables: selection.executables.filter((tool) => tool.name === 'other') }) },
      }));

      const failed = events.find((e): e is ExecutionFailedEvent => e.type === 'execution.failed' && e.producer.name === 'myTool');
      expect(listed[0]).toEqual(['other', 'myTool']);
      expect(failed?.error.code).toBe(CoreErrors.POLICY_DENIED.code);
      expect(ran).toBe(false);
    });

    test('a hidden tool is refused only on the iteration that hid it', async () => {
      const model = scriptedModel([[{ name: 'myTool', toolUseId: 'tu-1', input: {} }], [{ name: 'myTool', toolUseId: 'tu-2', input: {} }], 'Done']);

      let runs = 0;
      const registry = createMockRegistry([
        { name: 'myTool', handler: () => { runs++; return 'result'; } },
      ]);

      let selections = 0;
      const onConfig: OnConfig = {
        beforeExecutableSelection: (selection) => {
          selections++;
          return { executables: selections === 1 ? [] : [...selection.executables] };
        },
      };

      const { events } = await executeLoop(makeInput({ model, registry, on: onConfig }));

      const failed = events.filter((e): e is ExecutionFailedEvent => e.type === 'execution.failed' && e.producer.kind === 'action');
      expect(failed.map((e) => e.error.code)).toEqual(['POLICY_DENIED']);
      expect(runs).toBe(1);
    });

    test('hook with empty allow-list filters all tools (including handoff tools)', async () => {
      let capturedSpecs: readonly ExecutableSpec[] = [];
      const model: Model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
        capturedSpecs = params.tools ?? [];
        yield { type: 'text_delta', text: 'ok' };
        yield { type: 'message_stop', stopReason: 'end_turn' };
        return { message: { role: 'assistant', content: [{ type: 'text', text: 'ok' }] }, stopReason: 'end_turn' };
      });

      const registry = createNeedsHumanRegistry([
        { name: 'toolA', handler: () => 'a' },
      ]);

      const onConfig: OnConfig = {
        beforeExecutableSelection: () => ({
          executables: [],
        }),
      };

      await executeLoop(makeInput({ model, registry, on: onConfig }));

      const toolNames = capturedSpecs.map((s) => s.name);
      // No force-keep: empty allow-list means no tools reach the model
      expect(toolNames).toHaveLength(0);
    });
  });

  describe('transient injection', () => {
    test('beforeModelCall context is in the model\'s view after the persistent messages, and the next call sees only its own', async () => {
      const sent: Message[][] = [];
      const model = scriptedModel([[{ name: 'myTool', toolUseId: 'tu-1', input: {} }], 'Done'], sent);
      let calls = 0;
      const onConfig: OnConfig = {
        beforeModelCall: () => {
          calls += 1;
          return { data: [chatContext([{ role: 'user', content: [{ type: 'text', text: `transient-${calls}` }] }])] };
        },
      };

      await executeLoop(makeInput({ model, on: onConfig, registry: createMockRegistry([{ name: 'myTool', handler: () => 'ok' }]) }));

      expect(sent.map((messages) => messages.at(-1))).toMatchObject([{ content: [{ text: 'transient-1' }] }, { content: [{ text: 'transient-2' }] }]);
      expect(findMessageByText(sent[1]!, 'transient-1')).toBeUndefined();
    });
  });

  describe('empty-content turn guard (session poisoning prevention)', () => {
    function createEmptyContentModel(): Model {
      return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        // Simulates model-adapter catch path: returns empty content on stream abort
        yield { type: 'message_stop', stopReason: 'end_turn' };
        return {
          message: { role: 'assistant', content: [] },
          stopReason: 'end_turn',
        };
      });
    }

    test('an empty-content assistant turn is recorded as an empty decision and sends the model no message', async () => {
      const spine = helloSpine();

      await executeLoop(makeInput({
        model: createEmptyContentModel(),
        spine,
      }));

      expect(spine.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision']);
      expect(spine.entries[1]).toMatchObject({ op: 'finish', actions: [], text: undefined, body: undefined });
      expect(messagesOf(spine.entries)).toEqual([{ role: 'user', content: [{ type: 'text', text: 'Hello' }] }]);
    });

    test('a finish with a structured value and no words is recorded as a decision with no words', async () => {
      const spine = helloSpine();

      const { result } = await executeLoop(makeInput({
        model: decisionProcess(() => ({ kind: 'finish', structured: { name: 'Alice', age: 30 } })),
        spine,
        outputSchema: z.object({ name: z.string(), age: z.number() }),
      }));

      expect(spine.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision']);
      expect(spine.entries[1]).toMatchObject({ op: 'finish', actions: [], text: undefined, structured: { name: 'Alice', age: 30 } });
      expect(result).toMatchObject({ structured: { name: 'Alice', age: 30 } });
    });

    test('prior user turn is intact after empty-content guard fires', async () => {
      const spine = helloSpine();

      await executeLoop(makeInput({
        model: createEmptyContentModel(),
        spine,
      }));

      expect(messagesIn(spine.entries)[0]).toBeDefined();
      expect(messagesIn(spine.entries)[0]!.role).toBe('user');
      expect((messagesIn(spine.entries)[0]!.content[0] as { text: string }).text).toBe('Hello');
    });

    test('normal end_turn with text content is unaffected by guard', async () => {
      const spine = helloSpine();

      const { result } = await executeLoop(makeInput({
        model: scriptedModel(['Hello world']),
        spine,
      }));

      expect(result).toEqual({ text: 'Hello world' });

      const assistantMsg = messagesIn(spine.entries).find((m) => m.role === 'assistant');
      expect(assistantMsg).toBeDefined();
      expect(assistantMsg!.content.length).toBeGreaterThan(0);
    });

    test('with real prior assistant text, an empty response returns "", never the earlier answer, and warns of nothing', async () => {
      const spine = spineOf([
        { role: 'user', content: [{ type: 'text', text: 'first' }] },
        { role: 'assistant', content: [{ type: 'text', text: 'previous real answer' }] },
        { role: 'user', content: [{ type: 'text', text: 'second' }] },
      ]);

      const { events, result } = await executeLoop(makeInput({
        model: createEmptyContentModel(),
        spine,
      }));

      expect(result).toEqual({ text: '' });
      expect(events.find((e) => e.type === 'control.warning')).toBeUndefined();
    });
  });
});

// ---------------------------------------------------------------------------
// Security/resilience: a first-turn model-call failure must not echo the raw
// user message back as a fabricated successful reply, and must
// not be indistinguishable from a normal completion in the event stream.
// ---------------------------------------------------------------------------

describe('first-turn model-call failure', () => {
  function createThrowingModel(message: string): Model {
    return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      throw new Error(message);
    });
  }

  test('a first-call failure with no prior assistant text never completes with the raw user message', async () => {
    const spine = helloSpine();

    const { events, result } = await executeLoop(makeInput({
      model: createThrowingModel('upstream 500'),
      spine,
    }));

    // No successful completion at all — let alone one echoing the user's own message.
    expect(result).toBeUndefined();
    const completed = events.find((e) => e.type === 'execution.completed' && e.producer.kind === 'turn');
    expect(completed).toBeUndefined();
  });

  test('the failure is observable as a terminal agent-level execution.failed, not silent', async () => {
    const spine = helloSpine();

    const { events } = await executeLoop(makeInput({
      model: createThrowingModel('upstream 500'),
      spine,
    }));

    // The terminal event is what a collectTrace-style consumer keys off of (kind:
    // 'agent') for outcome — no execution.completed follows it that would read as
    // a normal success.
    const lastEvent = events[events.length - 1] as ExecutionFailedEvent;
    expect(lastEvent.type).toBe('execution.failed');
    expect(lastEvent.producer.kind).toBe('turn');
    expect(lastEvent.error.code).toBe('MODEL_REQUEST_FAILED');

    // Exactly one terminal failure for this one failed call — not double-counted
    // (e.g. by a lower layer also promoting a duplicate kind: 'turn' event on top
    // of the one createExecutable's own catch produces here).
    const failedTurnEvents = events.filter((e) => e.type === 'execution.failed' && e.producer.kind === 'turn');
    expect(failedTurnEvents).toHaveLength(1);
  });

  test('a later-turn failure fails the turn with the call\'s code and never returns the earlier answer', async () => {
    const spine = spineOf([
      { role: 'user', content: [{ type: 'text', text: 'first' }] },
      { role: 'assistant', content: [{ type: 'text', text: 'previous real answer' }] },
      { role: 'user', content: [{ type: 'text', text: 'second' }] },
    ]);

    const { events, result } = await executeLoop(makeInput({
      model: createThrowingModel('upstream 500'),
      spine,
    }));

    expect(result).toBeUndefined();
    const failedTurnEvents = events.filter((e): e is ExecutionFailedEvent => e.type === 'execution.failed' && e.producer.kind === 'turn');
    expect(failedTurnEvents.map((e) => e.error.code)).toEqual(['MODEL_REQUEST_FAILED']);
    expect(events.filter((e) => e.type === 'execution.completed' && e.producer.kind === 'turn')).toHaveLength(0);
    expect(events.find((e) => e.type === 'control.warning')).toBeUndefined();
  });
});

// ---------------------------------------------------------------------------
// Behavioral-parity: LLM-driven needs_human selection produces control.suspended
// and 'suspended' outcome. These tests prove the internal plumbing
// changed but every observable outcome is equivalent.
// ---------------------------------------------------------------------------

describe('needs_human behavioral parity', () => {
  // Helpers shared by all parity tests
  function createNeedsHumanModelWithReason(reason: string, toolUseId = 'tu-nh-parity'): Model {
    return scriptedModel([[{ name: 'needs_human', toolUseId, input: { reason } }]]);
  }

  test('user-registered needs_human tool ExecutableSpec has expected shape', () => {
    const registry = createNeedsHumanRegistry();
    const spec = registry.getSpecs().find((s) => s.name === 'needs_human');

    expect(spec).toBeDefined();
    expect(spec!.name).toBe('needs_human');
    expect(spec!.description).toBe('Pause and hand off to a human operator.');

    const schema = spec!.inputSchema as {
      type: string;
      properties: Record<string, { type: string }>;
      required?: string[];
    };
    expect(schema.type).toBe('object');
    expect(schema.properties).toHaveProperty('reason');
    expect(schema.properties.reason?.type).toBe('string');
    expect(schema.required).toContain('reason');
  });

  test('LLM-provided reason propagates as details.value on control.suspended', async () => {
    const { events } = await executeLoop(
      makeInput({ model: createNeedsHumanModelWithReason('Cannot access database') }),
    );
    const suspended = events.find((e) => e.type === 'control.suspended') as ControlSuspendedEvent | undefined;

    expect(suspended).toBeDefined();
    // details.value carries the user-facing text from willSuspend; reason is a
    // synthetic framework string (e.g. "Human handoff required for 'needs_human'").
    expect((suspended!.details as { value?: unknown }).value).toBe('Cannot access database');
  });

  test('loop terminates with suspended outcome (end-to-end via runToResult)', async () => {
    const { config } = createTestPipelineConfigForParity(
      createNeedsHumanModelWithReason('Need operator review', 'tu-nh-e2e'),
    );
    const result = await runToResultForParity(config, 'Help');

    expect(result.outcome).toBe('suspended');
    expect(result.terminationReason).toBeTruthy();
  });

  test('pause/resume round-trip carries action id provenance from needs_human call', async () => {
    const { config, sessionLog } = createTestPipelineConfigForParity(
      createNeedsHumanModelWithReason('blocked', 'tu-nh-resume'),
    );

    const pauseResult = await runToResultForParity(config, 'Do something');
    expect(pauseResult.outcome).toBe('suspended');

    const session = await sessionLog.get(pauseResult.sessionId);
    expect(toolPause(session!.pauseMetadata).actionId).toBe('tu-nh-resume');
    expect(session!.pauseMetadata!.reason).toBe('defer');
  });

  test('sibling tools in same batch are neutralized (do not execute)', async () => {
    let sideEffectRan = false;
    const registry = createNeedsHumanRegistry([
      { name: 'side_effect_tool', handler: () => { sideEffectRan = true; return 'ran'; } },
    ]);

    const model = scriptedModel([[{ name: 'side_effect_tool', toolUseId: 'tu-side', input: {} }, { name: 'needs_human', toolUseId: 'tu-nh-sibling', input: { reason: 'stop' } }]]);

    const { events } = await executeLoop(makeInput({ model, registry }));

    const suspended = events.find((e) => e.type === 'control.suspended') as ControlSuspendedEvent | undefined;
    expect(suspended).toBeDefined();
    // The sibling tool was dropped at resolve-time and never started
    expect(sideEffectRan).toBe(false);
    const toolStarted = events.filter((e) => e.type === 'execution.started' && e.producer.kind === 'action');
    // Only needs_human tool started — side_effect_tool never ran
    expect(toolStarted.every((e) => (e as ExecutionStartedEvent).producer.name === 'needs_human')).toBe(true);
  });
});

// ---------------------------------------------------------------------------
// A sub-agent loop run directly inside a tool body has no session, so its pause cannot
// be resumed: the parent keeps running and the model gets an error result for the call.
// ---------------------------------------------------------------------------

describe('sub-agent suspended propagation', () => {
  test('a raw sub-agent loop that pauses does not pause the PARENT pipeline; the call gets an error result and a warning', async () => {
    const delegateNeedsHumanToolUseId = 'tu-nh-sub-42';

    const delegateModel = scriptedModel([[{ name: 'needs_human', toolUseId: delegateNeedsHumanToolUseId, input: { reason: 'sub-agent blocked' } }]]);

    // Build the sub-agent as a tool
    const delegateLoop = createLoop('research-sub-agent');
    const delegateRegistry = createNeedsHumanRegistry();

    const researchTool = createExecutable({
      name: 'research',
      kind: 'action', description: 'research sub-agent', schema: z.object({ query: z.string() }),
      stream: async function* (input: unknown, ctx: ExecutableContext) {
        const subInput: LoopInput = {
          model: delegateModel,
          spine: spineOf([{ role: 'user', content: [{ type: 'text', text: JSON.stringify(input) }] }]),
          registry: delegateRegistry,
          config: defaultConfig(),
          state: new LoopState({}),
          session: testSession,
          request: testRequest,
        };
        yield* delegateLoop.execute(subInput, ctx);
      },
    });

    // Parent model calls research (the sub-agent tool), then answers in text
    const parentModel = scriptedModel([[{ name: 'research', toolUseId: 'tu-sub-1', input: { query: 'investigate breach' } }], 'parent done']);

    // Run through the full pipeline
    const parentRegistry = new ExecutableRegistry([researchTool]);
    const sessionLog = new SessionLog(memoryStore());
    const config: PipelineConfig = {
      model: parentModel,
      sessionLog,
      registry: parentRegistry,
      loopConfig: defaultConfig(),
    };

    const result = await runToResult(config, { input: 'Research the breach' });

    // The parent is not paused: the sub-agent's pause is not the parent's terminal
    expect(result.outcome).toBe('success');
    expect(result.text).toBe('parent done');

    const session = await sessionLog.get(result.sessionId);
    expect(session!.pauseMetadata).toBeUndefined();

    // The research call was answered with an error result, never a success
    const researchResult = session!.spine.find((entry) => entry.actionId === 'tu-sub-1');
    expect(researchResult?.status).toBe('error');
  });
});

// ---------------------------------------------------------------------------
// Descriptor-declared transientData
// ---------------------------------------------------------------------------

describe('descriptor transientData', () => {
  function createTwoIterationModel(seen: Message[][] = []): Model {
    return scriptedModel([[{ name: 'myTool', toolUseId: 'tu-1', input: {} }], 'Done'], seen);
  }

  test('transientData declared on a tool reaches the following model call', async () => {
    const guidance = [{ role: 'user' as const, content: [{ type: 'text' as const, text: 'Render as a table.' }] }];

    const seen: Message[][] = [];
    const model = createTwoIterationModel(seen);

    const executable = createExecutable({
      name: 'myTool',
      kind: 'action',
      description: 'test tool',
      schema: z.object({}),
      execute: () => 'result',
      transientData: [chatGuidance(guidance)],
    });

    await executeLoop(makeInput({
      model,
      registry: new ExecutableRegistry([executable]),
    }));

    expect(hasMessageWithText(seen[1]!, 'Render as a table.')).toBe(true);
  });

  test('transientData is evicted after one generation (not present in third model call)', async () => {
    const guidance = [{ role: 'user' as const, content: [{ type: 'text' as const, text: 'Evict me.' }] }];

    // Iteration 1: calls myTool (has transientData)
    // Iteration 2: calls otherTool (no transientData) — the data was already drained
    // Iteration 3: end_turn — the data must NOT appear here
    const seen: Message[][] = [];
    const model = scriptedModel([[{ name: 'myTool', toolUseId: 'tu-1', input: {} }], [{ name: 'otherTool', toolUseId: 'tu-2', input: {} }], 'Done'], seen);

    const myToolExe = createExecutable({
      name: 'myTool',
      kind: 'action', description: 'test tool', schema: z.object({}),
      execute: () => 'result',
      transientData: [chatGuidance(guidance)],
    });

    const otherToolExe = createExecutable({
      name: 'otherTool',
      kind: 'action', description: 'other tool', schema: z.object({}),
      execute: () => 'result',
    });

    await executeLoop(makeInput({
      model,
      registry: new ExecutableRegistry([myToolExe, otherToolExe]),
    }));

    // Guidance was injected in call 2 (immediately after myTool) but must be gone by call 3.
    expect(hasMessageWithText(seen[2]!, 'Evict me.')).toBe(false);
  });

  test('a traceable execution.progress event is emitted when transient data is injected', async () => {
    const guidance = [{ role: 'user' as const, content: [{ type: 'text' as const, text: 'Some guidance.' }] }];
    const model = createTwoIterationModel();

    const executable = createExecutable({
      name: 'myTool',
      kind: 'action',
      description: 'test tool',
      schema: z.object({}),
      execute: () => 'result',
      transientData: [chatGuidance(guidance)],
    });

    const { events } = await executeLoop(makeInput({
      model,
      registry: new ExecutableRegistry([executable]),
    }));

    const progressEvent = events.find(
      (e) => e.type === 'execution.progress'
        && (e as ExecutionProgressEvent).message === 'transient data injected',
    ) as ExecutionProgressEvent | undefined;
    expect(progressEvent).toBeDefined();
    expect((progressEvent!.details as Record<string, unknown>).count).toBe(1);
  });

  test('transientData is dropped on needs_human pause — not injected into next call', async () => {
    const guidance = [{ role: 'user' as const, content: [{ type: 'text' as const, text: 'Should be dropped.' }] }];

    // Round 1 calls myTool (has transientData) and needs_human together.
    const seen: Message[][] = [];
    const model = scriptedModel([[{ name: 'myTool', toolUseId: 'tu-1', input: {} }, { name: 'needs_human', toolUseId: 'tu-nh', input: { reason: 'need help' } }], 'Done'], seen);

    const executable = createExecutable({
      name: 'myTool',
      kind: 'action',
      description: 'test tool',
      schema: z.object({}),
      execute: () => 'result',
      transientData: [chatGuidance(guidance)],
    });

    const needsHumanExe = createExecutable({
      name: 'needs_human',
      kind: 'action',
      description: 'Pause and hand off to a human operator.',
      schema: z.object({ reason: z.string() }),
      suspend: {
        willSuspend: (input: unknown) => ({
          mode: 'defer' as const,
          value: (input as { reason?: string }).reason ?? 'Connecting you to a human',
        }),
      },
      execute: async () => 'Connecting you to a human',
    });

    const { events } = await executeLoop(makeInput({
      model,
      registry: new ExecutableRegistry([executable, needsHumanExe]),
    }));

    // Loop terminated at suspend — only one model call was made, no subsequent
    // model call could have received the transient data.
    expect(seen.length).toBe(1);

    // No 'transient data injected' event should have been emitted
    // (the data was never drained because the loop exited at needs_human).
    const injectionEvent = events.find(
      (e) => e.type === 'execution.progress'
        && (e as ExecutionProgressEvent).message === 'transient data injected',
    );
    expect(injectionEvent).toBeUndefined();  });
});

// ---------------------------------------------------------------------------
// Stuck-loop detection: a model that keeps calling the same tool must terminate
// as 'stuck' (repeatedPattern), not run all the way to the iteration limit.
// Regression for the guard never observing tool executions (tool events run
// under a non-local child executionId, so a 'local'-scoped guard skipped them).
// ---------------------------------------------------------------------------

describe('stuck-loop detection (repeatedPattern) end-to-end', () => {
  function createRepeatingToolModel(): Model {
    // A unique id per turn, identical name and input.
    return scriptedModel(Array.from({ length: 10 }, (_, i) => [{ name: 'loopTool', toolUseId: `tu-loop-${i + 1}`, input: { q: 'Hi' } }]));
  }

  test('terminates as "stuck" when the model repeatedly calls the same tool', async () => {
    const sessionLog = new SessionLog(memoryStore());
    const config: PipelineConfig = {
      model: createRepeatingToolModel(),
      sessionLog,
      registry: createMockRegistry([{ name: 'loopTool', handler: () => 'same result' }]),
      loopConfig: {
        budget: { maxIterations: 10, maxDurationMs: 60_000 },
        stuckDetection: { repeatThreshold: 3, errorThreshold: 3 },
      },
    };

    const result = await runToResult(config, { input: 'go' });

    // Before the fix, tool events were non-local so repeatedPattern never fired;
    // the loop only stopped at maxIterations → outcome 'budget_exhausted'.
    // It must now stop early as 'stuck'.
    expect(result.outcome).toBe('stuck');
    expect(result.terminationReason).toContain('Repeated action pattern');
  });
});

// ---------------------------------------------------------------------------
// Parity helpers (minimal pipeline infra shared by behavioral-parity tests)
// ---------------------------------------------------------------------------

function createTestPipelineConfigForParity(model: Model): { config: PipelineConfig; sessionLog: SessionLog } {
  const sessionLog = new SessionLog(memoryStore());
  return {
    config: {
      model,
      sessionLog,
      registry: createNeedsHumanRegistry(),
      loopConfig: { budget: { maxIterations: 10, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } },
    },
    sessionLog,
  };
}

async function runToResultForParity(config: PipelineConfig, message: string): Promise<TurnResult> {
  return runToResult(config, { input: message });
}

describe('the held prefix bound', () => {
  // The documented count a call may hold before its first content.
  const LIMIT = 1000;

  // A compacting model whose calls send progress notes forever, after a start unless `startless`; it throws past `LIMIT + 10` pulls, so a hold that never stops fails instead of hanging.
  function notingForever(options: { startless?: boolean } = {}): { model: Model; attempts: () => number; closed: () => boolean } {
    let attempts = 0;
    let closed = false;
    const model: Model = {
      ...transcript,
      compact() {
        return {};
      },
      async *decide(_ask, ctx) {
        attempts += 1;
        const emit = eventsFor(ctx.executionId, { id: 'model:noting', kind: 'model', name: 'noting', parentExecutionId: ctx.parentExecutionId });
        let pulls = 0;

        try {
          if (!options.startless) {
            yield emit.started();
          }

          while (true) {
            pulls += 1;

            if (pulls > LIMIT + 10) {
              throw new Error(`pulled ${pulls} times`);
            }

            yield emit.progress('note');
          }
        }
        finally {
          closed = true;
        }
      },
    };

    return { model, attempts: () => attempts, closed: () => closed };
  }

  const heldPrefixLimit = { code: CoreErrors.MODEL_REQUEST_FAILED.code, kind: 'failure', retryable: false, details: { reason: 'held-prefix-limit', limit: LIMIT } };

  function callEvents(events: readonly RuntimeEvent[]): Array<[string, string]> {
    return events.flatMap((e): Array<[string, string]> => (e.producer.kind === 'model' ? [[e.type, e.executionId]] : []));
  }

  function callFailures(events: readonly RuntimeEvent[]): RuntimeError[] {
    return events.flatMap((e) => (e.type === 'execution.failed' && e.producer.kind === 'model' ? [e.error] : []));
  }

  function loopEnds(events: readonly RuntimeEvent[]): string[] {
    return events.flatMap((e) => ((e.type === 'execution.failed' || e.type === 'execution.completed') && e.producer.kind === 'turn' ? [e.type === 'execution.failed' ? e.error.code : 'completed'] : []));
  }

  test('the overflow net alone: the call shows its held start and one held-prefix-limit failure, none of its notes; one loop lifecycle; the producer closed', async () => {
    const noting = notingForever();
    const outcomes: AfterModelCallOutcome[] = [];

    const { events } = await executeLoop(makeInput({ model: noting.model, on: { afterModelCall: (_ctx, outcome) => { outcomes.push(outcome); } } }));

    const calls = callEvents(events);
    expect(calls.map(([type]) => type)).toEqual(['execution.started', 'execution.failed']);
    expect(calls[1]![1]).toBe(calls[0]![1]);
    expect((events.find((e) => e.type === 'execution.started' && e.producer.kind === 'model') as ExecutionStartedEvent).input).toEqual({ kind: 'summary', entryCount: 1 });
    expect(callFailures(events)).toEqual([expect.objectContaining(heldPrefixLimit)]);
    expect(events.filter((e) => e.type === 'execution.started' && e.producer.kind === 'turn')).toHaveLength(1);
    expect(loopEnds(events)).toEqual([CoreErrors.MODEL_REQUEST_FAILED.code]);
    expect(outcomes).toEqual([expect.objectContaining({ kind: 'failed', error: expect.objectContaining(heldPrefixLimit) })]);
    expect(noting.attempts()).toBe(1);
    expect(noting.closed()).toBe(true);
  });

  test('the overflow net alone, over a call that holds the limit before any start: a start is built for it, then the one failure', async () => {
    const noting = notingForever({ startless: true });

    const { events } = await executeLoop(makeInput({ model: noting.model }));

    const calls = callEvents(events);
    expect(calls.map(([type]) => type)).toEqual(['execution.started', 'execution.failed']);
    expect(calls[1]![1]).toBe(calls[0]![1]);
    expect(events.find((event) => event.type === 'execution.started' && event.executionId === calls[0]![1])?.producer.kind).toBe('model');
    expect(callFailures(events)).toEqual([expect.objectContaining(heldPrefixLimit)]);
    expect(loopEnds(events)).toEqual([CoreErrors.MODEL_REQUEST_FAILED.code]);
    expect(noting.closed()).toBe(true);
  });

  test('the retry inside the net: the turn fails with held-prefix-limit, not UNHANDLED, and the producer is closed', async () => {
    const noting = notingForever();

    const { events } = await executeLoop(makeInput({ model: noting.model, config: defaultConfig({ retry: { maxRetries: 2, baseDelayMs: 1, jitter: false } }) }));

    expect(callEvents(events).map(([type]) => type)).toEqual(['execution.started', 'execution.failed']);
    expect(callFailures(events)).toEqual([expect.objectContaining(heldPrefixLimit)]);
    expect(loopEnds(events)).toEqual([CoreErrors.MODEL_REQUEST_FAILED.code]);
    expect(noting.attempts()).toBe(1);
    expect(noting.closed()).toBe(true);
  });

  test('the retry\'s own warning counts toward the net: a retried attempt that holds exactly the limit, then commits, fails the call with held-prefix-limit', async () => {
    let attempts = 0;
    const unavailable = toRuntimeError(new RokeError('503', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true }));
    const model: Model = {
      ...transcript,
      compact() {
        return {};
      },
      async *decide(_ask, ctx) {
        attempts += 1;
        const emit = eventsFor(ctx.executionId, { id: 'model:retried', kind: 'model', name: 'retried', parentExecutionId: ctx.parentExecutionId });

        yield emit.started();

        if (attempts === 1) {
          yield emit.failed(unavailable);

          return;
        }

        for (let i = 1; i < LIMIT; ++i) {
          yield emit.progress('note');
        }

        yield emit.partial('hi');
        yield emit.completed({ kind: 'finish', text: 'hi' } satisfies Decision);
      },
    };

    const { events, result } = await executeLoop(makeInput({ model, config: defaultConfig({ retry: { maxRetries: 1, baseDelayMs: 1, jitter: false } }) }));

    expect(attempts).toBe(2);
    expect(result).toBeUndefined();
    expect(callEvents(events).map(([type]) => type)).toEqual(['execution.started', 'execution.failed']);
    expect(callFailures(events)).toEqual([expect.objectContaining(heldPrefixLimit)]);
    expect(loopEnds(events)).toEqual([CoreErrors.MODEL_REQUEST_FAILED.code]);
  });
});

describe('loop stream generator semantics', () => {
  test('early return() mid-model-stream closes the active model generator and waits for cleanup', async () => {
    let modelClosed = false;
    let markFinallyEntered!: () => void;
    const finallyEntered = new Promise<void>((resolve) => { markFinallyEntered = resolve; });
    let releaseFinally!: () => void;

    const model: Model = {
      ...transcript,
      compact() {
        return {};
      },
      async *decide(_ask, ctx) {
        const emit = eventsFor(ctx.executionId, { id: 'model:slow', kind: 'model', name: 'slow', parentExecutionId: ctx.parentExecutionId });
        yield emit.started();

        try {
          while (true) {
            yield emit.partial('tok');
          }
        }
        finally {
          await new Promise<void>((resolve) => {
            releaseFinally = () => {
              modelClosed = true;
              resolve();
            };
            markFinallyEntered();
          });
        }
      },
    };

    const loop = createLoop('test');
    const gen = loop.execute(makeInput({ model }), defaultCtx)[Symbol.asyncIterator]();

    // Advance until the first model partial is yielded through driveLoopStream's active delegate.
    let sawPartial = false;

    for (let i = 0; i < 10; ++i) {
      const step = await gen.next();
      if (!step.done && step.value.type === 'execution.partial') {
        sawPartial = true;
        break;
      }
    }

    expect(sawPartial).toBe(true);

    let firstSettled = false;
    let secondSettled = false;
    const r1 = gen.return!(undefined as never).then(() => { firstSettled = true; });
    const r2 = gen.return!(undefined as never).then(() => { secondSettled = true; });
    await finallyEntered;

    expect(firstSettled).toBe(false);
    expect(secondSettled).toBe(false);

    releaseFinally();
    await Promise.all([r1, r2]);

    expect(modelClosed).toBe(true);
    expect(firstSettled).toBe(true);
    expect(secondSettled).toBe(true);
  });

  test('early return() settles cleanly even if the active model generator throws in finally', async () => {
    let finallyRan = false;
    const model: Model = {
      ...transcript,
      compact() {
        return {};
      },
      async *decide(_ask, ctx) {
        const emit = eventsFor(ctx.executionId, { id: 'model:throw', kind: 'model', name: 'throw', parentExecutionId: ctx.parentExecutionId });
        yield emit.started();

        try {
          while (true) {
            yield emit.partial('tok');
          }
        }
        finally {
          finallyRan = true;
          const fail = (): never => { throw new Error('cleanup boom'); };
          fail();
        }
      },
    };

    const loop = createLoop('test');
    const gen = loop.execute(makeInput({ model }), defaultCtx)[Symbol.asyncIterator]();

    for (let i = 0; i < 10; ++i) {
      const step = await gen.next();
      if (!step.done && step.value.type === 'execution.partial') {
        break;
      }
    }

    const returned = await gen.return!(undefined as never);
    expect(returned.done).toBe(true);
    expect(finallyRan).toBe(true);
    const after = await gen.next();
    expect(after.done).toBe(true);
  });

  test('throw() mid-model-stream closes the active model generator and propagates the error', async () => {
    let modelClosed = false;
    const model: Model = {
      ...transcript,
      compact() {
        return {};
      },
      async *decide(_ask, ctx) {
        const emit = eventsFor(ctx.executionId, { id: 'model:catch', kind: 'model', name: 'catch', parentExecutionId: ctx.parentExecutionId });
        yield emit.started();

        try {
          yield emit.partial('before');
          yield emit.partial('after');
        }
        finally {
          modelClosed = true;
        }
      },
    };

    const loop = createLoop('test');
    const gen = loop.execute(makeInput({ model }), defaultCtx)[Symbol.asyncIterator]();

    for (let i = 0; i < 10; ++i) {
      const step = await gen.next();
      if (!step.done && step.value.type === 'execution.partial') {
        break;
      }
    }

    const injected = new Error('inject-into-delegate');
    await expect(gen.throw!(injected)).rejects.toBe(injected);
    expect(modelClosed).toBe(true);
    expect((await gen.next()).done).toBe(true);
  });

  test('return() arriving while the loop awaits a non-delegate compaction still unwinds the body and runs finally', async () => {
    let compactCalls = 0;
    let compactEntered!: () => void;
    const entered = new Promise<void>((resolve) => { compactEntered = resolve; });
    let releaseCompact!: () => void;
    let modelCalls = 0;

    let armed = false;
    const steering: SteeringSource = {
      pending: () => armed,
      take() {
        const taken: Steer[] = armed ? [{ requestId: 'steer-1', input: 'pivot' }] : [];
        armed = false;
        return taken;
      },
    };

    const base = scriptedModel([
      [{ name: 'noop', toolUseId: 'c1', input: {} }],
      'never reached',
    ]);
    const model: typeof base = {
      ...base,
      decide(ask, ctx) {
        modelCalls += 1;
        armed = true;
        return base.decide(ask, ctx);
      },
      async compact() {
        compactCalls += 1;
        if (compactCalls < 2) {
          return undefined;
        }
        compactEntered();
        await new Promise<void>((resolve) => { releaseCompact = resolve; });
        return undefined;
      },
    };

    const spine = helloSpine();
    const registry = createMockRegistry([{ name: 'noop', handler: () => 'ok' }]);
    const loop = createLoop('test');
    const gen = loop.execute(makeInput({ model, registry, spine, steering }), defaultCtx)[Symbol.asyncIterator]();

    // Advance until iteration 2 enters the non-delegate `model.compact()` await (after steer was taken).
    const pulling = (async () => {
      while (true) {
        const step = await gen.next();
        if (step.done) {
          return step;
        }
      }
    })();

    await entered;

    let returnSettled = false;
    const closing = gen.return!(undefined as never).then((r) => {
      returnSettled = true;
      return r;
    });

    await Promise.resolve();
    expect(returnSettled).toBe(false);

    releaseCompact();
    const [pullRes, retRes] = await Promise.all([pulling, closing]);

    expect(returnSettled).toBe(true);
    expect(retRes.done).toBe(true);
    expect(pullRes.done).toBe(true);
    expect(modelCalls).toBe(1);
    // Body's `finally` appended the taken steer to the spine before `return()` resolved.
    expect(spine.entries.some((e) => e.kind === 'opening' && e.requestId === 'steer-1')).toBe(true);
  });

  test('driveLoopStream delivers doneResult error when waitingNext is unset instead of swallowing it', async () => {
    const build = eventsFor('loop-err', { id: 'loop', kind: 'turn', name: 'loop' });
    const gen = driveLoopStream<string>(
      async (stream) => {
        // Emit without awaiting so `pendingEmit` holds the event and the driver rejects before the second `next()`.
        void stream.emit(build.progress('before-fail'));
        throw new Error('driver exploded');
      },
      () => { },
    );

    const first = await gen.next();
    expect(first.done).toBe(false);
    expect(first.value).toMatchObject({ type: 'execution.progress', message: 'before-fail' });

    // Let the rejected promise settle while no `next()` pull is waiting.
    await Promise.resolve();
    await expect(gen.next()).rejects.toThrow('driver exploded');
    // Subsequent pulls after completion resolve `{ done: true, value: undefined }`.
    expect(await gen.next()).toEqual({ done: true, value: undefined as unknown as string });
  });

  test('driveLoopStream returns undefined on post-completion next() and serializes concurrent next() pulls', async () => {
    const build = eventsFor('loop-seq', { id: 'loop', kind: 'turn', name: 'loop' });
    const gen = driveLoopStream<string>(
      async (stream) => {
        await Promise.resolve();
        await stream.emit(build.progress('one'));
        await Promise.resolve();
        await stream.emit(build.progress('two'));
        return 'final-result';
      },
      () => { },
    );

    const [a, b, c, d] = await Promise.all([gen.next(), gen.next(), gen.next(), gen.next()]);

    expect(a).toMatchObject({ done: false, value: { type: 'execution.progress', message: 'one' } });
    expect(b).toMatchObject({ done: false, value: { type: 'execution.progress', message: 'two' } });
    expect(c).toEqual({ done: true, value: 'final-result' });
    expect(d).toEqual({ done: true, value: undefined as unknown as string });
  });
});
