/**
 * Tests for runActionPhase — focused on the load-bearing invariants:
 *
 * 1. Every exit keeps the assistant message: a pause keeps it for the resume, and a throw
 *    or a teardown answers every call it left open, so the transcript stays balanced.
 * 2. willSuspend decision routes correctly: immediate suspends without running,
 *    defer runs then suspends, false runs normally.
 * 3. Framework emits control.suspended — body does not need to.
 * 4. Normal tool execution appends one answer entry per result and continues.
 */

import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type {
  Answer,
  RuntimeEvent,
  SpineEntry,
} from '../core/index.js';
import type { Message } from '../chat/index.js';
import { CoreErrors } from '../core/index.js';
import { LoopState, createExecutable, createSpine, suspension } from '../runtime/index.js';
import type { ExecutableContext } from '../runtime/index.js';
import { messagesOf, transcript } from '../chat/index.js';
import { runActionPhase } from './action-phase.js';
import type { ActionPhaseOptions } from './action-phase.js';
import { SessionLog, memoryStore } from '../session/index.js';
import type { SessionWriter } from '../session/index.js';
import { ExecutableRegistry } from './executable-registry.js';
import { bodiesOf, codeOf, testSession, testRequest } from './test-helpers.fixtures.js';
import { foldModelState } from './model-call.js';
import type { ResolveContext } from './action-execution.js';
import type { LoopConfig, SpineSource } from './loop-types.js';
import { liveSpineOf } from './loop-utils.js';
import { collectWithReturn } from '../runtime/stream/stream.fixtures.js';

// The answer an entry holds: `toEqual` reads an undefined field as absent.
function answerOf(entry: SpineEntry): Partial<Answer> {
  return { actionId: entry.actionId, status: entry.status, output: entry.output, cut: entry.cut };
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const BASE_CONFIG: LoopConfig = {
  budget: { maxIterations: 10, maxDurationMs: 60_000 },
  stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
};

const BASE_CTX: ExecutableContext = {
  executionId: 'tool-phase-test',
  producer: { id: 'turn:tool-phase-test', kind: 'turn', name: 'tool-phase-test' },
  child() { return this; },
  progress(message: string, details?: Record<string, unknown>): RuntimeEvent {
    return {
      type: 'execution.progress',
      executionId: this.executionId,
      timestamp: Date.now(),
      producer: this.producer,
      message,
      details: details ?? {},
    } as RuntimeEvent;
  },
  partial(value: unknown): RuntimeEvent {
    return {
      type: 'execution.partial',
      executionId: this.executionId,
      timestamp: Date.now(),
      producer: this.producer,
      value,
    } as RuntimeEvent;
  },
};

function makeImmediateTool(name: string, value?: string) {
  return createExecutable({
    name,
    execute: async () => 'Please hold while we connect you',
    kind: 'action',
    description: 'immediate suspend',
    schema: z.object({ reason: z.string(), userMessage: z.string().optional() }),
    suspend: {
      willSuspend: () => ({ mode: 'immediate' as const, value: value ?? 'Please hold while we connect you' }),
      approved: () => true,
    },
  });
}

function makeImmediateMessage(actionName: string, toolUseId = 'tu-nh-1'): Message {
  return {
    role: 'assistant',
    content: [
      {
        type: 'tool_use',
        name: actionName,
        toolUseId,
        input: { reason: 'test handoff', userMessage: 'Please hold while we connect you' },
      },
    ],
  };
}

function refuseEveryAction(): never {
  throw new Error('reducer refused');
}

function makeResolveCtx(registry: ExecutableRegistry, config: LoopConfig, source: SpineSource = { spine: createSpine() }): ResolveContext {
  const state = new LoopState({});
  return {
    ...source,
    registry,
    config,
    state,
    hooks: undefined,
    hookCtx: {
      ...testSession,
      executionId: 'test-exec',
      iterations: 0,
      elapsedMs: 0,
      tokenUsage: { inputTokens: 0, outputTokens: 0, totalTokens: 0, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 },
      actionLog: [],
      spine: [],
    },
    ctx: BASE_CTX,
  };
}

/** The phase's options after the loop's own step: the opening and the decision appended to the spine, the decision's entry handed on. */
function decide(resolveCtx: ResolveContext, decision: Message): ActionPhaseOptions {
  const spine = liveSpineOf(resolveCtx);

  spine.append(bodiesOf({ role: 'user', content: [{ type: 'text', text: 'Hello' }] })[0]!);

  return { decision: spine.append(bodiesOf(decision)[0]!), hidden: new Set(), resolveCtx };
}

async function toolPhaseOver(options: ActionPhaseOptions): Promise<{ events: RuntimeEvent[]; outcome: unknown }> {
  const { events, returned } = await collectWithReturn(runActionPhase(options));
  return { events, outcome: returned };
}

// ---------------------------------------------------------------------------
// Test 1: every exit keeps the assistant message and answers its calls
// ---------------------------------------------------------------------------

describe('runActionPhase — every exit keeps the decision', () => {
  test('immediate preserves assistant message in messages', async () => {
    const registry = new ExecutableRegistry([makeImmediateTool('my_handoff')]);
    const config = BASE_CONFIG;
    const resolveCtx = makeResolveCtx(registry, config);

    const assistantMessage = makeImmediateMessage('my_handoff');
    const { entries } = liveSpineOf(resolveCtx);
    await toolPhaseOver(decide(resolveCtx, assistantMessage));

    const hasToolUseDecision = entries.some((entry) => entry.kind === 'decision' && entry.actions!.length > 0);
    expect(hasToolUseDecision).toBe(true);
  });

  test('immediate outcome is suspend', async () => {
    const registry = new ExecutableRegistry([makeImmediateTool('my_handoff2')]);
    const config = BASE_CONFIG;
    const resolveCtx = makeResolveCtx(registry, config);

    const assistantMessage = makeImmediateMessage('my_handoff2', 'tu-nh-text');

    const { outcome } = await toolPhaseOver(decide(resolveCtx, assistantMessage));

    expect((outcome as { kind: string }).kind).toBe('done');
  });

  test('a batch that throws after its flush keeps the assistant message and the answer that landed before the throw', async () => {
    const registry = new ExecutableRegistry([
      createExecutable({
        name: 'badOutput',
        kind: 'action',
        description: 'returns a result the reducer refuses',
        schema: z.object({}).passthrough(),
        execute: () => 'ok',
      }),
    ]);
    const config = BASE_CONFIG;
    const resolveCtx = { ...makeResolveCtx(registry, config), state: new LoopState({}, refuseEveryAction) };
    const assistantMessage: Message = { role: 'assistant', content: [{ type: 'tool_use', name: 'badOutput', toolUseId: 'tu-bad', input: {} }] };
    const { entries } = liveSpineOf(resolveCtx);

    await expect(toolPhaseOver(decide(resolveCtx, assistantMessage))).rejects.toThrow('reducer refused');

    expect(entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer']);
    expect(answerOf(entries[2]!)).toEqual({ actionId: 'tu-bad', status: 'success', output: 'ok' });
  });

  test('a throw while the batch resolves keeps the assistant message and answers every call as not run', async () => {
    const throwingSchema = z.object({}).passthrough().refine(() => {
      throw new Error('schema threw');
    });
    const registry = new ExecutableRegistry([
      createExecutable({ name: 'brittle', kind: 'action', description: 'a schema that throws', schema: throwingSchema, execute: () => 'ok' }),
    ]);
    const resolveCtx = makeResolveCtx(registry, BASE_CONFIG);
    const assistantMessage: Message = {
      role: 'assistant',
      content: [
        { type: 'tool_use', name: 'brittle', toolUseId: 'tu-a', input: {} },
        { type: 'tool_use', name: 'brittle', toolUseId: 'tu-b', input: {} },
      ],
    };
    const { entries } = liveSpineOf(resolveCtx);

    await expect(toolPhaseOver(decide(resolveCtx, assistantMessage))).rejects.toThrow('schema threw');

    expect(entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'answer']);
    expect(entries.slice(2).map(answerOf)).toEqual(['tu-a', 'tu-b'].map((actionId) => ({
      actionId,
      status: 'error',
      output: { code: CoreErrors.CANCELLED.code, message: 'Action "brittle" was not run: the turn failed or was closed before this call started.' },
    })));
  });

  test('an immediate pause with no consent gate runs nothing: every call of the batch is answered as not run', async () => {
    const registry = new ExecutableRegistry([
      createExecutable({
        name: 'ungated',
        kind: 'action',
        description: 'immediate with no approved',
        schema: z.object({}).passthrough(),
        suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm' }) },
        execute: () => 'unused',
      }),
      createExecutable({ name: 'sibling', kind: 'action', description: 'runs normally', schema: z.object({}).passthrough(), execute: () => 'ok' }),
    ]);
    const resolveCtx = makeResolveCtx(registry, BASE_CONFIG);
    const assistantMessage: Message = {
      role: 'assistant',
      content: [
        { type: 'tool_use', name: 'ungated', toolUseId: 'tu-gate', input: {} },
        { type: 'tool_use', name: 'sibling', toolUseId: 'tu-sib', input: {} },
      ],
    };
    const { entries } = liveSpineOf(resolveCtx);

    await expect(toolPhaseOver(decide(resolveCtx, assistantMessage))).rejects.toMatchObject({ code: 'SUSPEND_DIRECTIVE_INVALID' });

    expect(entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'answer']);
    expect(entries.slice(2).map(answerOf)).toEqual([
      { actionId: 'tu-gate', status: 'error', output: { code: CoreErrors.CANCELLED.code, message: 'Action "ungated" was not run: the turn failed or was closed before this call started.' } },
      { actionId: 'tu-sib', status: 'error', output: { code: CoreErrors.CANCELLED.code, message: 'Action "sibling" was not run: the turn failed or was closed before this call started.' } },
    ]);
  });

  test('a actionIntent that throws stages the not-run answers, so the commit holds the decision balanced', async () => {
    const registry = new ExecutableRegistry([
      createExecutable({ name: 'effect', kind: 'action', description: 'not idempotent', schema: z.object({}).passthrough(), execute: () => 'ok' }),
    ]);
    const log = new SessionLog(memoryStore());
    const { session: { sessionId } } = await log.create('agent', 'u1');
    const writer = (await log.open(sessionId))!.writer();
    const records: SessionWriter = { ...writer, actionIntent: () => { throw new Error('intent refused'); } };
    const resolveCtx = makeResolveCtx(registry, BASE_CONFIG, { records });
    const assistantMessage: Message = { role: 'assistant', content: [{ type: 'tool_use', name: 'effect', toolUseId: 'tu-fx', input: {} }] };
    const { entries } = liveSpineOf(resolveCtx);

    await expect(toolPhaseOver(decide(resolveCtx, assistantMessage))).rejects.toThrow('intent refused');
    await writer.flush('commit');

    const folded = (await log.inspect(sessionId))!;
    expect(folded.entries).toEqual(entries);
    expect(answerOf(folded.entries[2]!)).toEqual({ actionId: 'tu-fx', status: 'error', output: { code: CoreErrors.CANCELLED.code, message: 'Action "effect" was not run: the turn failed or was closed before this call started.' } });
    expect(folded.actionExecution).toEqual({ kind: 'idle' });
  });

  test('a teardown while a call runs answers it as interrupted, since it may have run', async () => {
    const registry = new ExecutableRegistry([
      createExecutable({
        name: 'slow',
        kind: 'action',
        description: 'streams, then settles',
        schema: z.object({}).passthrough(),
        stream: async function* (_input: unknown, ctx: ExecutableContext) {
          yield ctx.partial('working');
          await new Promise((resolve) => setTimeout(resolve, 20));

          return 'done';
        },
      }),
    ]);
    const resolveCtx = makeResolveCtx(registry, BASE_CONFIG);
    const assistantMessage: Message = { role: 'assistant', content: [{ type: 'tool_use', name: 'slow', toolUseId: 'tu-slow', input: {} }] };
    const { entries } = liveSpineOf(resolveCtx);
    const gen = runActionPhase(decide(resolveCtx, assistantMessage));

    for (let next = await gen.next(); !next.done && next.value.type !== 'execution.partial'; next = await gen.next()) {
      // Runs to the call's first partial.
    }
    await gen.return({ kind: 'continue', pending: [] });

    expect(entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer']);
    expect(answerOf(entries[2]!)).toEqual({
      actionId: 'tu-slow',
      status: 'error',
      output: { code: CoreErrors.ACTION_OUTCOME_UNKNOWN.code, message: 'Action "slow" was interrupted: the turn failed or was closed before this call returned a result. Its outcome is unknown, and it was not run again.' },
    });
  });

  test('normal tool execution pushes its tool_result and continues', async () => {
    const registry = new ExecutableRegistry([
      createExecutable({
        name: 'myTool',
        execute: () => 'result',
        kind: 'action',
        description: 'test',
        schema: z.object({}),
      }),
    ]);
    const config = BASE_CONFIG;
    const resolveCtx = makeResolveCtx(registry, config);

    const assistantMessage: Message = {
      role: 'assistant',
      content: [{
        type: 'tool_use',
        name: 'myTool',
        toolUseId: 'tu-normal',
        input: {},
      }],
    };

    const { entries } = liveSpineOf(resolveCtx);

    const { outcome } = await toolPhaseOver(decide(resolveCtx, assistantMessage));

    expect((outcome as { kind: string }).kind).toBe('continue');
    expect(entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer']);
    expect(answerOf(entries[2]!)).toEqual({ actionId: 'tu-normal', status: 'success', output: 'result' });
  });

  test('each answer the phase appends is its own entry, and folding them as they land gives the state a rebuild gives', async () => {
    const registry = new ExecutableRegistry([
      createExecutable({ name: 'first', kind: 'action', description: 'x', schema: z.object({}).passthrough(), execute: () => 'one' }),
      createExecutable({ name: 'second', kind: 'action', description: 'x', schema: z.object({}).passthrough(), execute: () => 'two' }),
    ]);
    const resolveCtx = makeResolveCtx(registry, BASE_CONFIG);
    const assistantMessage: Message = {
      role: 'assistant',
      content: [
        { type: 'tool_use', name: 'first', toolUseId: 'tu-1', input: {} },
        { type: 'tool_use', name: 'second', toolUseId: 'tu-2', input: {} },
      ],
    };
    const { entries } = liveSpineOf(resolveCtx);
    const options = decide(resolveCtx, assistantMessage);
    let live = foldModelState(transcript, testRequest, entries);
    const answeredFrom = entries.length;

    await toolPhaseOver(options);

    for (let i = answeredFrom; i < entries.length; ++i) {
      live = transcript.evolve(live, entries[i]!);
    }

    expect(entries.slice(answeredFrom).map((entry) => entry.kind)).toEqual(['answer', 'answer']);
    expect(entries.slice(answeredFrom).map((entry) => entry.actionId)).toEqual(['tu-1', 'tu-2']);
    expect(live).toEqual(foldModelState(transcript, testRequest, entries));
    expect(live.messages).toEqual(messagesOf(entries));
    expect(live.messages.map((message) => message.role)).toEqual(['user', 'assistant', 'user']);
    expect(live.messages[2]!.content.map((block) => (block.type === 'tool_result' ? block.toolUseId : block.type))).toEqual(['tu-1', 'tu-2']);
  });
});

// ---------------------------------------------------------------------------
// Test 2: Framework owns the terminal event — body does not emit it
// ---------------------------------------------------------------------------

describe('runActionPhase — framework-owned terminal event', () => {
  test('immediate tool without body-emitted control.suspended still pauses (framework emits it)', async () => {
    const noEmitTool = createExecutable({
      name: 'no_emit_handoff',
      execute: async () => 'Please hold',
      kind: 'action',
      description: 'immediate tool that does not emit the control event',
      schema: z.object({ reason: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'immediate' as const, value: 'Please hold' }),
        approved: () => true,
      },
    });

    const registry = new ExecutableRegistry([noEmitTool]);
    const config = BASE_CONFIG;
    const resolveCtx = makeResolveCtx(registry, config);

    const assistantMessage: Message = {
      role: 'assistant',
      content: [{ type: 'tool_use', name: 'no_emit_handoff', toolUseId: 'tu-no-emit', input: { reason: 'test' } }],
    };

    const { outcome, events } = await toolPhaseOver(decide(resolveCtx, assistantMessage));

    expect((outcome as { kind: string }).kind).toBe('done');
    const terminalEvent = events.find((e) => e.type === 'control.suspended');
    expect(terminalEvent).toBeDefined();
  });

  test('immediate: decision.value becomes the pause result text', async () => {
    const pauseValue = 'Escalating to our specialist team';
    const tool = createExecutable({
      name: 'routed_handoff',
      execute: async () => 'body return (unused)',
      kind: 'action',
      description: 'immediate with value',
      schema: z.object({ reason: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'immediate' as const, value: pauseValue }),
        approved: () => true,
      },
    });

    const registry = new ExecutableRegistry([tool]);
    const config = BASE_CONFIG;
    const resolveCtx = makeResolveCtx(registry, config);

    const assistantMessage: Message = {
      role: 'assistant',
      content: [{ type: 'tool_use', name: 'routed_handoff', toolUseId: 'tu-route', input: { reason: 'test' } }],
    };

    const { outcome } = await toolPhaseOver(decide(resolveCtx, assistantMessage));

    expect((outcome as { kind: string }).kind).toBe('done');
    expect((outcome as { result?: { text?: string } }).result?.text).toBe(pauseValue);
  });

  test('willSuspend → false: runs normally; body return becomes tool_result', async () => {
    const normalResult = 'No approver available — please try again later';
    const tool = createExecutable({
      name: 'routed_skip',
      execute: async () => normalResult,
      kind: 'action',
      description: 'skips suspend',
      schema: z.object({ reason: z.string() }),
      suspend: {
        willSuspend: () => false,
      },
    });

    const registry = new ExecutableRegistry([tool]);
    const config = BASE_CONFIG;
    const resolveCtx = makeResolveCtx(registry, config);

    const assistantMessage: Message = {
      role: 'assistant',
      content: [{ type: 'tool_use', name: 'routed_skip', toolUseId: 'tu-skip', input: { reason: 'test' } }],
    };
    const { entries } = liveSpineOf(resolveCtx);

    const { outcome } = await toolPhaseOver(decide(resolveCtx, assistantMessage));

    expect((outcome as { kind: string }).kind).toBe('continue');

    expect(entries.find((entry) => entry.kind === 'answer')?.output).toBe(normalResult);
  });
});

// ---------------------------------------------------------------------------
// Test 3: defer kind — executes (handoff) then suspends
// ---------------------------------------------------------------------------

describe('runActionPhase — defer kind', () => {
  test('defer tool runs (handoff), then suspends; control.suspended with mode: defer', async () => {
    const executed = { value: false };
    const tool = createExecutable({
      name: 'deferred_action',
      execute: async () => {
        executed.value = true;
        return 'executed';
      },
      kind: 'action',
      description: 'defer',
      schema: z.object({ accountId: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'defer' as const, value: 'Connecting you now' }),
      },
    });

    const registry = new ExecutableRegistry([tool]);
    const config = BASE_CONFIG;
    const resolveCtx = makeResolveCtx(registry, config);

    const assistantMessage: Message = {
      role: 'assistant',
      content: [{ type: 'tool_use', name: 'deferred_action', toolUseId: 'tu-defer', input: { accountId: 'acct_1' } }],
    };

    const { outcome, events } = await toolPhaseOver(decide(resolveCtx, assistantMessage));

    expect(executed.value).toBe(true);
    expect((outcome as { kind: string }).kind).toBe('done');

    const suspended = events.find((e) => e.type === 'control.suspended');
    expect(suspended).toBeDefined();
    const details = (suspended as { details?: Record<string, unknown> }).details;
    expect(details?.mode).toBe('defer');
  });

  test('defer tool body fails: does NOT suspend — no control.suspended, outcome is continue, error surfaces as tool_result', async () => {
    const tool = createExecutable({
      name: 'failing_handoff',
      execute: async () => { throw new Error('connector unreachable'); },
      kind: 'action',
      description: 'defer whose body errors',
      schema: z.object({ accountId: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'defer' as const, value: 'Connecting you now' }),
      },
    });

    const registry = new ExecutableRegistry([tool]);
    const config = BASE_CONFIG;
    const resolveCtx = makeResolveCtx(registry, config);

    const assistantMessage: Message = {
      role: 'assistant',
      content: [{ type: 'tool_use', name: 'failing_handoff', toolUseId: 'tu-defer-fail', input: { accountId: 'acct_1' } }],
    };
    const { entries } = liveSpineOf(resolveCtx);

    const { outcome, events } = await toolPhaseOver(decide(resolveCtx, assistantMessage));

    // The connecting tool errored -- telling the user "handoff required" (as if it
    // succeeded) would be a lie, and resume would proceed as though the body ran clean.
    expect((outcome as { kind: string }).kind).toBe('continue');
    const suspended = events.find((e) => e.type === 'control.suspended');
    expect(suspended).toBeUndefined();

    expect(entries.find((entry) => entry.kind === 'answer')?.status).toBe('error');
  });

  test('immediate: structured (non-string) value does not render as [object Object] in result text', async () => {
    const structuredValue = { kind: 'confirmation', label: 'Please approve' };
    const tool = createExecutable({
      name: 'structured_pause',
      execute: async () => 'unused (immediate defers execute to resume)',
      kind: 'action',
      description: 'immediate with a structured display value',
      schema: z.object({ reason: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'immediate' as const, value: structuredValue }),
        approved: () => true,
      },
    });

    const registry = new ExecutableRegistry([tool]);
    const config = BASE_CONFIG;
    const resolveCtx = makeResolveCtx(registry, config);

    const assistantMessage: Message = {
      role: 'assistant',
      content: [{ type: 'tool_use', name: 'structured_pause', toolUseId: 'tu-structured', input: { reason: 'test' } }],
    };

    const { outcome } = await toolPhaseOver(decide(resolveCtx, assistantMessage));

    expect((outcome as { kind: string }).kind).toBe('done');
    const resultText = (outcome as { result?: { text?: string } }).result?.text;
    expect(resultText).not.toBe('[object Object]');
    expect(resultText).toBe(`Action 'structured_pause' awaits confirmation`);
  });
});

// ---------------------------------------------------------------------------
// Test 4: pause-time enforcement — immediate mode requires suspend.approved
// ---------------------------------------------------------------------------

describe('runActionPhase — immediate mode requires suspend.approved', () => {
  test('throws before control.suspended is emitted when approved is missing', async () => {
    const tool = createExecutable({
      name: 'no_approved',
      execute: async () => 'unused',
      kind: 'action',
      description: 'immediate with no approved',
      schema: z.object({ reason: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm' }),
        // No approved() — must throw at pause time, not fail open on resume.
      },
    });

    const registry = new ExecutableRegistry([tool]);
    const config = BASE_CONFIG;
    const resolveCtx = makeResolveCtx(registry, config);

    const assistantMessage: Message = {
      role: 'assistant',
      content: [{ type: 'tool_use', name: 'no_approved', toolUseId: 'tu-no-approved', input: { reason: 'test' } }],
    };

    const gen = runActionPhase(decide(resolveCtx, assistantMessage));

    await expect(gen.next()).rejects.toThrow(/approved/);
  });
});

describe('runActionPhase — a batch with gated calls', () => {
  function batchOf(...calls: Array<[string, string]>): Message {
    return { role: 'assistant', content: calls.map(([name, toolUseId]) => ({ type: 'tool_use' as const, name, toolUseId, input: { reason: 'r' } })) };
  }

  function answersOf(resolveCtx: ResolveContext): Map<string, string> {
    const answers = liveSpineOf(resolveCtx).entries.filter((entry) => entry.kind === 'answer');

    return new Map(answers.map((entry) => [entry.actionId!, (entry.output as { message: string }).message]));
  }

  const reentering = createExecutable({
    name: 'asks',
    kind: 'action',
    description: 'asks for input',
    schema: z.object({ reason: z.string() }),
    execute: () => suspension({ value: 'which?', state: {} }),
  });

  test('a sibling that re-enters is answered superseded, and the turn pauses on every gated call', async () => {
    const registry = new ExecutableRegistry([makeImmediateTool('gate_a', 'send a?'), makeImmediateTool('gate_b', 'send b?'), reentering]);
    const resolveCtx = makeResolveCtx(registry, BASE_CONFIG);

    const { events } = await toolPhaseOver(decide(resolveCtx, batchOf(['gate_a', 'tu-a'], ['asks', 'tu-ask'], ['gate_b', 'tu-b'])));
    const suspended = events.filter((event) => event.type === 'control.suspended' && event.details.mode === 'immediate');

    expect(suspended).toHaveLength(1);
    expect(suspended[0]).toMatchObject({ details: { mode: 'immediate', calls: [{ actionId: 'tu-a', value: 'send a?' }, { actionId: 'tu-b', value: 'send b?' }] } });
    expect([...answersOf(resolveCtx).keys()]).toEqual(['tu-ask']);
    expect(answersOf(resolveCtx).get('tu-ask')).toContain('already waiting for input');
    expect(codeOf(liveSpineOf(resolveCtx).entries.find((entry) => entry.actionId === 'tu-ask')!)).toBe(CoreErrors.SUSPENDED.code);
  });

  test('a defer sibling does not run and is told to call again after the gated calls resolve, while they pause the turn', async () => {
    let handedOff = false;
    const deferring = createExecutable({
      name: 'hands_off',
      kind: 'action',
      description: 'hands off',
      schema: z.object({ reason: z.string() }),
      suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'hold' }) },
      execute: () => { handedOff = true; return 'handed off'; },
    });
    const registry = new ExecutableRegistry([makeImmediateTool('gate_a'), deferring]);
    const resolveCtx = makeResolveCtx(registry, BASE_CONFIG);

    const { events } = await toolPhaseOver(decide(resolveCtx, batchOf(['hands_off', 'tu-hand'], ['gate_a', 'tu-a'])));

    expect(handedOff).toBe(false);
    expect(events.filter((event) => event.type === 'control.suspended')).toMatchObject([{ details: { mode: 'immediate', calls: [{ actionId: 'tu-a' }] } }]);
    expect(answersOf(resolveCtx).get('tu-hand')).toContain('other calls in the same turn are waiting for confirmation');
    expect(codeOf(liveSpineOf(resolveCtx).entries.find((entry) => entry.actionId === 'tu-hand')!)).toBe(CoreErrors.SUSPENDED.code);
  });

  test('the pause names every gated call in its reason', async () => {
    const registry = new ExecutableRegistry([makeImmediateTool('gate_a'), makeImmediateTool('gate_b')]);
    const resolveCtx = makeResolveCtx(registry, BASE_CONFIG);

    const { events } = await toolPhaseOver(decide(resolveCtx, batchOf(['gate_a', 'tu-a'], ['gate_b', 'tu-b'])));

    expect(events.find((event) => event.type === 'control.suspended')).toMatchObject({ reason: "Actions 'gate_a', 'gate_b' await confirmation" });
  });
});

// A loop over a decision's actions keeps the shared builtins off its frozen array.
describe('runActionPhase — the recorded actions array', () => {
  test('a whole phase, gated, run, answered and hooked, and one torn down mid-batch, map, filter and flatMap over the decision\'s actions zero times', async () => {
    const plain = createExecutable({ name: 'plain', kind: 'action', description: 'runs', schema: z.object({}).passthrough(), execute: () => 'ran' });
    const once = createExecutable({ name: 'once', kind: 'action', description: 'runs under an intent', schema: z.object({}).passthrough(), idempotent: false, execute: () => 'ran once' });
    const registry = new ExecutableRegistry([plain, once]);
    const hooks = { beforeActionExecution: () => ({ decision: 'allow' as const }), afterActionExecution: () => undefined };
    const batch: Message = {
      role: 'assistant',
      content: [{ type: 'tool_use', name: 'plain', toolUseId: 'tu-p', input: {} }, { type: 'tool_use', name: 'once', toolUseId: 'tu-o', input: {} }],
    };
    const settled: ResolveContext = { ...makeResolveCtx(registry, BASE_CONFIG), hooks };
    const torn: ResolveContext = { ...makeResolveCtx(registry, BASE_CONFIG), hooks, state: new LoopState({}, refuseEveryAction) };
    const phases = [decide(settled, batch), decide(torn, batch)];
    const recorded = new Set<unknown>(phases.map((phase) => phase.decision.actions));
    const map = Array.prototype.map;
    const filter = Array.prototype.filter;
    const flatMap = Array.prototype.flatMap;
    let onActions = 0;

    function countingMap<T, U>(this: T[], callback: (value: T, index: number, array: T[]) => U): U[] {
      onActions += recorded.has(this) ? 1 : 0;

      return map.call(this, callback) as U[];
    }

    function countingFilter<T>(this: T[], predicate: (value: T, index: number, array: T[]) => unknown): T[] {
      onActions += recorded.has(this) ? 1 : 0;

      return filter.call(this, predicate) as T[];
    }

    function countingFlatMap<T, U>(this: T[], callback: (value: T, index: number, array: T[]) => U | readonly U[]): U[] {
      onActions += recorded.has(this) ? 1 : 0;

      return flatMap.call(this, callback) as U[];
    }

    Array.prototype.map = countingMap as typeof map;
    Array.prototype.filter = countingFilter as typeof filter;
    Array.prototype.flatMap = countingFlatMap as typeof flatMap;

    let tornDown: unknown;

    try {
      await toolPhaseOver(phases[0]!);
      tornDown = await toolPhaseOver(phases[1]!).catch((error: unknown) => error);
    }
    finally {
      Array.prototype.map = map;
      Array.prototype.filter = filter;
      Array.prototype.flatMap = flatMap;
    }

    expect(answeredIds(settled).sort()).toEqual(['tu-o', 'tu-p']);
    expect((tornDown as Error).message).toBe('reducer refused');
    expect(answeredIds(torn).sort()).toEqual(['tu-o', 'tu-p']);
    expect(onActions).toBe(0);
  });

  function answeredIds(resolveCtx: ResolveContext): string[] {
    return liveSpineOf(resolveCtx).entries.flatMap((entry) => (entry.kind === 'answer' ? [entry.actionId!] : []));
  }
});
