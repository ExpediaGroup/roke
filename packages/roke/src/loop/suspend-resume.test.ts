/**
 * Tests for the suspend-and-resume paths:
 *
 * `immediate` (approve-before-execute): the gated tool does NOT run at pause time; a
 * valid resume seeds it to run through the canonical loop machinery (schema validation,
 * hooks, timeout, event emission) — never a bespoke raw execute().
 *
 * `defer` (handoff): the tool runs at pause time (e.g. connect to a live agent), then the
 * loop suspends; the resume payload becomes the deferred tool_result.
 *
 * Coverage:
 * 1. immediate → tool does NOT execute at pause time.
 * 2. Valid resume payload → executeSeededTool runs; execute body fires; afterActionExecution fires.
 * 3. Invalid resume payload with onInvalidResume → deterministic decline, execute never runs.
 * 4. Invalid resume payload WITHOUT onInvalidResume → payload handed to model, execute never runs.
 * 5. defer → tool executes at pause time; control.suspended after; resume injects payload as tool_result.
 */

import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import { SessionLog, memoryStore } from '../session/index.js';
import { createExecutable } from '../runtime/index.js';
import type { OnConfig, Model } from '../core/index.js';
import type { ModelStreamEvent, StreamResult } from '../chat/index.js';
import { runToResult, resumeToResult, resumeStreamWithSession } from './pipeline.fixtures.js';
import type { PipelineConfig } from './pipeline.js';
import { ExecutableRegistry } from './executable-registry.js';
import type { LoopConfig } from './loop-types.js';
import { chatProcess, scriptedModel } from './test-helpers.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';

const LOOP_CONFIG: LoopConfig = {
  budget: { maxIterations: 10, maxDurationMs: 60_000 },
  stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
};

/** Model that calls the gated tool on its first turn, then answers with text. */
function createToolThenAnswerModel(): Model {
  let calls = 0;
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    calls += 1;
    if (calls === 1) {
      yield { type: 'content_block_start', contentType: 'tool_use', name: 'delete_file', toolUseId: 'tu-del-1' };
      yield { type: 'tool_use_input_delta', input: '{"path":"/original"}' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'tool_use' };
      return {
        message: { role: 'assistant', content: [{ type: 'tool_use', name: 'delete_file', toolUseId: 'tu-del-1', input: { path: '/original' } }] },
        stopReason: 'tool_use',
      };
    }
    yield { type: 'content_block_start', contentType: 'text' };
    yield { type: 'text_delta', text: 'Done deleting' };
    yield { type: 'content_block_stop' };
    yield { type: 'message_stop', stopReason: 'end_turn' };
    return {
      message: { role: 'assistant', content: [{ type: 'text', text: 'Done deleting' }] },
      stopReason: 'end_turn',
    };
  });
}

function makeConfig(registry: ExecutableRegistry, on?: OnConfig, loopConfig: LoopConfig = LOOP_CONFIG): PipelineConfig {
  return {
    model: createToolThenAnswerModel(),
    sessionLog: new SessionLog(memoryStore()),
    registry,
    loopConfig,
    on,
  };
}

interface Harness {
  config: PipelineConfig;
  executed: { value: boolean; input?: { path: string } };
  afterHookFired: { value: boolean };
}

function makeHarness(on?: OnConfig): Harness {
  const executed: { value: boolean; input?: { path: string } } = { value: false };
  const afterHookFired = { value: false };

  const deleteFile = createExecutable<{ path: string }>({
    name: 'delete_file',
    kind: 'action',
    description: 'Delete a file (gated behind approval).',
    schema: z.object({ path: z.string() }),
    suspend: {
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Please confirm file deletion' }),
      resumeSchema: z.object({ decision: z.literal('approve') }),
      approved: (payload) => (payload as { decision: string }).decision === 'approve',
    },
    execute: function (input) {
      executed.value = true;
      executed.input = input;
      return `deleted ${input.path}`;
    },
  });

  const config = makeConfig(new ExecutableRegistry([deleteFile]), on ?? {
    afterActionExecution: function () {
      afterHookFired.value = true;
      return undefined;
    },
  });

  return { config, executed, afterHookFired };
}

async function pauseAtApproval(config: PipelineConfig): Promise<string> {
  const result = await runToResult(config, { input: 'delete the file' });
  expect(result.outcome).toBe('suspended');
  return result.sessionId;
}

describe('immediate — approve-before-execute, pause and resume', () => {
  test('immediate suspends BEFORE execution — tool body never runs at pause time', async () => {
    const h = makeHarness();
    await pauseAtApproval(h.config);
    expect(h.executed.value).toBe(false);
  });

  test('valid resume payload → executeSeededTool runs; execute body fires; afterActionExecution fires', async () => {
    const h = makeHarness();
    const sessionId = await pauseAtApproval(h.config);

    const result = await resumeToResult(h.config, sessionId, { decision: 'approve' });

    expect(h.executed.value).toBe(true);
    expect(h.executed.input).toEqual({ path: '/original' });
    expect(h.afterHookFired.value).toBe(true);
    expect(result.outcome).toBe('success');
    expect(result.text).toBe('Done deleting');
  });

  test('valid resume emits tool execution events on the resume stream', async () => {
    const h = makeHarness();
    const sessionId = await pauseAtApproval(h.config);

    const events = await collect(resumeStreamWithSession(h.config, sessionId, { decision: 'approve' }));

    const toolEvents = events.filter((e) => e.producer.kind === 'action' && e.producer.name === 'delete_file');
    expect(toolEvents.some((e) => e.type === 'execution.started')).toBe(true);
    expect(toolEvents.some((e) => e.type === 'execution.completed')).toBe(true);
  });

  test('invalid resume payload with onInvalidResume → deterministic decline, execute never runs', async () => {
    const executed = { value: false };
    const tool = createExecutable<{ path: string }>({
      name: 'delete_file',
      kind: 'action',
      description: 'Delete a file.',
      schema: z.object({ path: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm deletion' }),
        resumeSchema: z.object({ decision: z.literal('approve') }),
        onInvalidResume: () => 'Action declined — invalid approval format',
        approved: () => true,
      },
      execute: function () {
        executed.value = true;
        return 'deleted';
      },
    });

    const config = makeConfig(new ExecutableRegistry([tool]));
    const sessionId = await runToResult(config, { input: 'delete' })
      .then((r) => r.sessionId);

    // Resume with invalid payload (not { decision: 'approve' })
    const result = await resumeToResult(config, sessionId, { decision: 'reject' });

    expect(executed.value).toBe(false);
    // Loop continues after the deterministic decline
    expect(result.outcome).toBe('success');
  });

  test('invalid resume payload without onInvalidResume → deterministic "did not run" result, execute never runs', async () => {
    const executed = { value: false };
    const tool = createExecutable<{ path: string }>({
      name: 'delete_file',
      kind: 'action',
      description: 'Delete a file.',
      schema: z.object({ path: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm deletion' }),
        resumeSchema: z.object({ decision: z.literal('approve') }),
        // No onInvalidResume — an immediate pause produces the deterministic
        // "did not run" error result, never the raw payload.
        approved: () => true,
      },
      execute: function () {
        executed.value = true;
        return 'deleted';
      },
    });

    const config = makeConfig(new ExecutableRegistry([tool]));
    const sessionId = await runToResult(config, { input: 'delete' })
      .then((r) => r.sessionId);

    const result = await resumeToResult(config, sessionId, { decision: 'reject' });

    expect(executed.value).toBe(false);
    // The tool did not run and the loop continues to a real answer.
    expect(result.outcome).toBe('success');
  });

  test('immediate tool enforces the tool timeout on seeded execution', async () => {
    const tool = createExecutable<{ path: string }>({
      name: 'delete_file',
      kind: 'action',
      description: 'Slow file delete.',
      schema: z.object({ path: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm' }),
        resumeSchema: z.object({ decision: z.literal('approve') }),
        approved: () => true,
      },
      execute: async function () {
        await new Promise((resolve) => setTimeout(resolve, 200));
        return 'deleted';
      },
    });
    const config = makeConfig(new ExecutableRegistry([tool]), undefined, {
      budget: { maxIterations: 10, maxDurationMs: 60_000 },
      stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
      actionTimeoutMs: 20,
    });
    const sessionId = await runToResult(config, { input: 'delete' })
      .then((r) => r.sessionId);

    const events = await collect(resumeStreamWithSession(config, sessionId, { decision: 'approve' }));

    const failed = events.find((e) => e.type === 'execution.failed' && e.producer.name === 'delete_file');
    expect(failed).toBeDefined();
    expect((failed as { error?: { code?: string } }).error?.code).toBe('ACTION_TIMEOUT');
  });

  // The resume path must count the deferred tool execution as an iteration so
  // beforeActionExecution hooks see iterations >= 1.
  test('seeded tool on resume sees a live iteration count, not the pre-loop snapshot', async () => {
    const tool = createExecutable<{ path: string }>({
      name: 'delete_file',
      kind: 'action',
      description: 'd',
      schema: z.object({ path: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm' }),
        resumeSchema: z.object({ decision: z.literal('approve') }),
        approved: () => true,
      },
      execute: function () { return 'deleted'; },
    });
    const iterationsSeen: number[] = [];
    const config = makeConfig(new ExecutableRegistry([tool]), {
      beforeActionExecution: function (hookCtx) {
        iterationsSeen.push(hookCtx.iterations);
        return { decision: 'allow' };
      },
    });
    const sessionId = await runToResult(config, { input: 'delete' })
      .then((r) => r.sessionId);

    await resumeToResult(config, sessionId, { decision: 'approve' });

    // beforeActionExecution fires at initial resolve (before pause) and again on resume-execute.
    expect(iterationsSeen.length).toBe(2);
    expect(iterationsSeen[1]).toBeGreaterThanOrEqual(1);
  });
});

// ---------------------------------------------------------------------------
// defer — handoff: execute THEN suspend, resume injects payload as tool_result
// ---------------------------------------------------------------------------

describe('defer — handoff: execute then suspend', () => {
  test('defer → tool executes at pause time; resume injects payload as tool_result', async () => {
    const executed = { value: false };

    const handoffTool = createExecutable({
      name: 'needs_human',
      kind: 'action',
      description: 'Human handoff.',
      schema: z.object({ reason: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'defer' as const, value: 'Connecting you to a live agent' }),
      },
      execute: async () => {
        executed.value = true;
        return 'Connecting you to a live agent';
      },
    });

    let callCount = 0;
    const model: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      callCount += 1;
      if (callCount === 1) {
        yield { type: 'content_block_start', contentType: 'tool_use', name: 'needs_human', toolUseId: 'tu-nh-1' };
        yield { type: 'tool_use_input_delta', input: '{"reason":"user needs help"}' };
        yield { type: 'content_block_stop' };
        yield { type: 'message_stop', stopReason: 'tool_use' };
        return {
          message: { role: 'assistant', content: [{ type: 'tool_use', name: 'needs_human', toolUseId: 'tu-nh-1', input: { reason: 'user needs help' } }] },
          stopReason: 'tool_use',
        };
      }
      yield { type: 'text_delta', text: 'Resumed' };
      yield { type: 'message_stop', stopReason: 'end_turn' };
      return {
        message: { role: 'assistant', content: [{ type: 'text', text: 'Resumed' }] },
        stopReason: 'end_turn',
      };
    });

    const config: PipelineConfig = {
      model,
      sessionLog: new SessionLog(memoryStore()),
      registry: new ExecutableRegistry([handoffTool]),
      loopConfig: LOOP_CONFIG,
    };

    const paused = await runToResult(config, { input: 'help me' });
    expect(paused.outcome).toBe('suspended');
    // Tool ran at pause time
    expect(executed.value).toBe(true);

    // Resume injects the response as a tool_result for the model
    const resumed = await resumeToResult(config, paused.sessionId, 'Live agent handled it');
    expect(resumed.outcome).toBe('success');
    expect(resumed.text).toBe('Resumed');
  });

  function handoffConfig(): PipelineConfig {
    const handoffTool = createExecutable({
      name: 'needs_human',
      kind: 'action',
      description: 'Human handoff.',
      schema: z.object({ reason: z.string() }),
      suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'Connecting you' }) },
      execute: async () => 'Connecting you',
    });

    return {
      model: scriptedModel([[{ name: 'needs_human', toolUseId: 'tu-nh-1', input: { reason: 'help' } }], 'Resumed']),
      sessionLog: new SessionLog(memoryStore()),
      registry: new ExecutableRegistry([handoffTool]),
      loopConfig: LOOP_CONFIG,
    };
  }

  test('a resume\'s object payload is the answer\'s value, not its text', async () => {
    const config = handoffConfig();
    const paused = await runToResult(config, { input: 'help me' });
    const payload = { handledBy: 'ops', at: new Date(0) };

    expect((await resumeToResult(config, paused.sessionId, payload)).outcome).toBe('success');

    const answer = (await config.sessionLog.inspect(paused.sessionId))!.entries.find((entry) => entry.kind === 'answer')!;

    expect(answer).toMatchObject({ actionId: 'tu-nh-1', status: 'success', output: { handledBy: 'ops', at: '1970-01-01T00:00:00.000Z' } });
  });

  test('a resume payload with no JSON form is refused with VALIDATION_FAILED before the pause is claimed', async () => {
    const config = handoffConfig();
    const paused = await runToResult(config, { input: 'help me' });

    const refused = await resumeToResult(config, paused.sessionId, 10n);
    const after = (await config.sessionLog.inspect(paused.sessionId))!;

    expect(refused).toMatchObject({ outcome: 'failure', error: { code: 'VALIDATION_FAILED' } });
    expect(after.state?.pause).toMatchObject({ reason: 'defer' });
    expect(after.entries.filter((entry) => entry.kind === 'answer')).toEqual([]);
  });
});
