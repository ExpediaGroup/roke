// What only a tool-raised `immediate` pause shows: its own approver, payload rendering, `toInput`
// routing and the claim's place. The resume rules shared with a hook-raised pause live in
// `hook-approval.test.ts`.

import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type { ZodType } from 'zod';
import { SessionLog, memoryStore } from '../session/index.js';
import { compactTranscript } from '../chat/compaction.js';
import { MESSAGE_COST } from '../chat/compaction.fixtures.js';
import { unchanged, messageOf, messagesOf } from '../chat/index.js';
import type { CompactionStrategy, Transcript } from '../chat/index.js';
import { createExecutable } from '../runtime/index.js';
import type { RuntimeEvent, SuspendDirective, Model, JsonObject, JsonValue, SpineEntry } from '../core/index.js';
import type { ModelStreamEvent, StreamResult, Message, ToolResultBlock } from '../chat/index.js';
import { runToResult, streamWithSession, resumeToResult, resumeStreamWithSession } from './pipeline.fixtures.js';
import type { PipelineConfig } from './pipeline.js';
import { ExecutableRegistry } from './executable-registry.js';
import type { LoopConfig } from './loop-types.js';
import { chatProcess } from './test-helpers.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';

const LOOP_CONFIG: LoopConfig = {
  budget: { maxIterations: 10, maxDurationMs: 60_000 },
  stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
};

/** Records every set of messages the model was called with, and how many calls fired. */
function createRecordingModel(finalText = 'Done'): { model: Model<JsonObject, Transcript>; callCount: () => number; messagesAt: (i: number) => Message[] } {
  let calls = 0;
  const seen: Message[][] = [];

  const model = chatProcess(async function* (input): AsyncGenerator<ModelStreamEvent, StreamResult> {
    calls += 1;
    seen.push(structuredClone([...input.messages]));

    if (calls === 1) {
      yield { type: 'content_block_start', contentType: 'tool_use', name: 'close_account', toolUseId: 'tu-close-1' };
      yield { type: 'tool_use_input_delta', input: '{"accountId":"acct_123"}' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'tool_use' };
      return {
        message: { role: 'assistant', content: [{ type: 'tool_use', name: 'close_account', toolUseId: 'tu-close-1', input: { accountId: 'acct_123' } }] },
        stopReason: 'tool_use',
      };
    }

    yield { type: 'content_block_start', contentType: 'text' };
    yield { type: 'text_delta', text: finalText };
    yield { type: 'content_block_stop' };
    yield { type: 'message_stop', stopReason: 'end_turn' };
    return {
      message: { role: 'assistant', content: [{ type: 'text', text: finalText }] },
      stopReason: 'end_turn',
    };
  });

  return { model, callCount: () => calls, messagesAt: (i) => seen[i]! };
}

function makeConfig(model: Model, registry: ExecutableRegistry, options?: { sessionLog?: SessionLog }): PipelineConfig {
  return {
    model,
    sessionLog: options?.sessionLog ?? new SessionLog(memoryStore()),
    registry,
    loopConfig: LOOP_CONFIG,
  };
}

function makeCloseAccountTool(suspend: SuspendDirective) {
  const executed: { value: boolean; count: number } = { value: false, count: 0 };
  const tool = createExecutable<{ accountId: string }>({
    name: 'close_account',
    kind: 'action',
    description: 'Close an account. Requires approval.',
    schema: z.object({ accountId: z.string() }),
    suspend,
    execute: function () {
      executed.value = true;
      executed.count += 1;
      return 'account closed';
    },
  });
  return { tool, executed };
}

async function pause(config: PipelineConfig): Promise<string> {
  const result = await runToResult(config, { input: 'Close the account' });
  expect(result.outcome).toBe('suspended');
  return result.sessionId;
}

/** Extracts the tool_result and text blocks from the trailing message of a message list. */
function trailingBlocks(messages: Message[]): { toolResult?: ToolResultBlock; texts: string[] } {
  const last = messages[messages.length - 1]!;
  const toolResult = last.content.find((b) => b.type === 'tool_result') as ToolResultBlock | undefined;
  const texts = last.content.filter((b) => b.type === 'text').map((b) => (b as { text: string }).text);
  return { toolResult, texts };
}

describe('approved() gates consent — refusal blocks the tool', () => {
  test('an immediate suspend with no resumeSchema refuses when its own approved() returns false', async () => {
    const { tool, executed } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
      approved: () => false,
    });
    const { model } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));
    const sessionId = await pause(config);

    const result = await resumeToResult(config, sessionId, 'no');

    expect(executed.value).toBe(false);
    expect(result.outcome).toBe('success');
  });
});

describe('willSuspend → immediate with no approved() throws at pause time', () => {
  test('fails the turn before control.suspended is emitted — pauseMetadata is never persisted', async () => {
    const { tool } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
    });
    const { model } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));

    const result = await runToResult(config, { input: 'Close the account' });

    expect(result.outcome).toBe('failure');
    expect(result.terminationReason).toMatch(/approved/);

    const session = await config.sessionLog.get(result.sessionId);
    expect(session!.pauseMetadata).toBeUndefined();
  });

  test('the failure is attributable — SUSPEND_DIRECTIVE_INVALID, not an anonymous UNHANDLED', async () => {
    const { tool } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
    });
    const { model } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));

    const events = await collect(streamWithSession(config, { input: 'Close the account' }));

    const failed = events.find((e) => e.type === 'execution.failed') as { error?: { code?: string } } | undefined;
    expect(failed?.error?.code).toBe('SUSPEND_DIRECTIVE_INVALID');
  });

  test('the assistant message staged before the throw is kept with an error answer, and no compaction is written', async () => {
    const { tool, executed } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
    });
    const { model, messagesAt } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));

    const events: Array<RuntimeEvent & { sessionId: string }> = await collect(streamWithSession(config, { input: 'Close the account' }));

    expect((await config.sessionLog.store.read(events[0]!.sessionId))!.rows.map((row) => row.kind)).not.toContain('compaction');
    expect(executed.value).toBe(false);
    expect(messagesOf((await config.sessionLog.inspect(events[0]!.sessionId))!.entries)).toEqual([
      ...messagesAt(0),
      { role: 'assistant', content: [{ type: 'tool_use', name: 'close_account', toolUseId: 'tu-close-1', input: { accountId: 'acct_123' } }] },
      { role: 'user', content: [{ type: 'tool_result', toolUseId: 'tu-close-1', status: 'error', content: [{ type: 'text', text: 'Action "close_account" was not run: the turn failed or was closed before this call started.' }] }] },
    ]);
  });

  // Staying paused keeps the session resumable once the tool declares an approver again.
  test('resuming a pause whose tool has no approved() fails and leaves the session paused', async () => {
    const { tool } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
      approved: () => true,
    });
    const { model } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));
    const sessionId = await pause(config);

    const { tool: toolWithoutApproved, executed } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
    });
    const staleConfig = { ...config, registry: new ExecutableRegistry([toolWithoutApproved]) };

    expect((await resumeToResult(staleConfig, sessionId, { decision: 'approve' })).error).toMatchObject({ code: 'SUSPEND_DIRECTIVE_INVALID' });

    expect(executed.value).toBe(false);
    const session = await config.sessionLog.get(sessionId);
    expect(session!.pauseMetadata?.reason).toBe('immediate');
  });
});

describe('payload rendering is a boundary — resume accepts unknown', () => {
  // `defer` is the mode that renders the payload as text.
  function makeDeferTool() {
    return createExecutable<{ accountId: string }>({
      name: 'close_account',
      kind: 'action',
      description: 'Notify an operator, then wait for their reply.',
      schema: z.object({ accountId: z.string() }),
      suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'waiting' }) },
      execute: function () {
        return 'operator notified';
      },
    });
  }

  test('a payload JSON cannot represent fails with a uniform error, not a raw TypeError', async () => {
    const { model } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([makeDeferTool()]));
    const first = await runToResult(config, { input: 'Close the account' });
    expect(first.outcome).toBe('suspended');

    const circular: Record<string, unknown> = { note: 'ok' };
    circular.self = circular;

    expect((await resumeToResult(config, first.sessionId, circular)).error).toMatchObject({ code: 'VALIDATION_FAILED' });
    const session = await config.sessionLog.get(first.sessionId);
    expect(session!.pauseMetadata?.reason).toBe('defer');
  });

  test('a payload JSON.stringify renders as undefined is rejected, never wired into the transcript', async () => {
    const { model } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([makeDeferTool()]));
    const first = await runToResult(config, { input: 'Close the account' });

    expect((await resumeToResult(config, first.sessionId, function reply() {})).error).toMatchObject({ code: 'VALIDATION_FAILED' });
  });
});

describe('toInput() routes the human\'s words to the model', () => {
  test('an approved resume delivers both the tool_result and the human text in ONE user turn, with no extra model call', async () => {
    const { tool, executed } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
      approved: (payload) => (payload as { decision: string }).decision === 'approve',
      toInput: (payload) => (payload as { note?: string }).note,
    });
    const { model, callCount, messagesAt } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));
    const sessionId = await pause(config);

    const result = await resumeToResult(config, sessionId, {
      decision: 'approve',
      note: 'Yes, and afterwards tell me which subscriptions were cancelled.',
    });

    expect(executed.value).toBe(true);
    expect(result.outcome).toBe('success');
    expect(callCount()).toBe(2);

    const secondCallMessages = messagesAt(1);
    const { toolResult, texts } = trailingBlocks(secondCallMessages);
    expect(toolResult).toBeDefined();
    expect(toolResult!.status).toBe('success');
    expect(texts.some((t) => t.includes('subscriptions were cancelled'))).toBe(true);
    expect(secondCallMessages[secondCallMessages.length - 1]!.role).toBe('user');
  });

  test('a refused resume also delivers the human text alongside the error tool_result', async () => {
    const { tool, executed } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
      approved: (payload) => (payload as { decision: string }).decision === 'approve',
      toInput: (payload) => (payload as { note?: string }).note,
    });
    const { model, messagesAt } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));
    const sessionId = await pause(config);

    await resumeToResult(config, sessionId, {
      decision: 'reject',
      note: 'No, cancel that request entirely.',
    });

    expect(executed.value).toBe(false);
    const secondCallMessages = messagesAt(1);
    const { toolResult, texts } = trailingBlocks(secondCallMessages);
    expect(toolResult?.status).toBe('error');
    expect(texts.some((t) => t.includes('cancel that request entirely'))).toBe(true);
  });

  for (const decision of ['approve', 'reject'] as const) {
    test(`a resume that ${decision}s with human text writes the text as its own opening after the answer, with no compaction, and the model sees the two joined`, async () => {
      const { tool } = makeCloseAccountTool({
        willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
        approved: (payload) => (payload as { decision: string }).decision === 'approve',
        toInput: (payload) => (payload as { note?: string }).note,
      });
      const { model, messagesAt } = createRecordingModel();
      const config = makeConfig(model, new ExecutableRegistry([tool]));
      const sessionId = await pause(config);

      await collect(resumeStreamWithSession(config, sessionId, { decision, note: 'Said by the human.' }, { requestId: 'resume-1' }));

      const stored = (await config.sessionLog.inspect(sessionId))!.entries;
      const [answer, reply] = stored.slice(-3, -1);

      expect((await config.sessionLog.store.read(sessionId))!.rows.map((row) => row.kind)).not.toContain('compaction');
      expect(answer!.kind).toBe('answer');
      expect(messageOf(answer!)!.content.map((block) => block.type)).toEqual(['tool_result']);
      expect(reply).toMatchObject({ kind: 'opening', requestId: 'resume-1', input: 'Said by the human.' });
      expect(messagesAt(1).at(-1)!.content).toEqual([...messageOf(answer!)!.content, ...messageOf(reply!)!.content]);
    });
  }

  test('an undefined toInput adds no text and emits no warning', async () => {
    const { tool } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
      approved: () => true,
      toInput: () => undefined,
    });
    const { model, messagesAt } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));
    const sessionId = await pause(config);

    const events = await collect(resumeStreamWithSession(config, sessionId, 'approve'));

    const secondCallMessages = messagesAt(1);
    const { texts } = trailingBlocks(secondCallMessages);
    expect(texts).toHaveLength(0);
    const warning = events.find((e) => e.type === 'execution.progress' && (e as { message?: string }).message === 'hook error');
    expect(warning).toBeUndefined();
  });

  test('a structured payload with no toInput projection never leaks raw JSON into the transcript', async () => {
    const { tool } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
      approved: (payload) => (payload as { decision: string }).decision === 'approve',
    });
    const { model, messagesAt } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));
    const sessionId = await pause(config);

    await resumeToResult(config, sessionId, { decision: 'approve', secret: 'do-not-leak' });

    const secondCallMessages = messagesAt(1);
    const { texts } = trailingBlocks(secondCallMessages);
    expect(texts).toHaveLength(0);
    expect(JSON.stringify(secondCallMessages)).not.toContain('do-not-leak');
  });

  test('toInput throwing is contained: resume completes, no text added, hook-error event, consent unaffected', async () => {
    const { tool, executed } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
      approved: () => true,
      toInput: () => { throw new Error('projection exploded'); },
    });
    const { model, messagesAt } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));
    const sessionId = await pause(config);

    const events = await collect(resumeStreamWithSession(config, sessionId, 'approve'));

    expect(executed.value).toBe(true);
    const secondCallMessages = messagesAt(1);
    const { texts } = trailingBlocks(secondCallMessages);
    expect(texts).toHaveLength(0);
    const hookError = events.find(
      (e) => e.type === 'execution.progress' && (e as { details?: Record<string, unknown> }).details?.hookPoint === 'toInput',
    );
    expect(hookError).toBeDefined();
  });

  async function resumeOpenings(toInput: () => unknown): Promise<{ openings: SpineEntry[]; hookErrors: number }> {
    const { tool } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
      approved: () => true,
      toInput: toInput as () => JsonValue,
    });
    const { model } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));
    const sessionId = await pause(config);
    const events = await collect(resumeStreamWithSession(config, sessionId, 'approve'));
    const openings = (await config.sessionLog.inspect(sessionId))!.entries.filter((entry) => entry.kind === 'opening' && entry.resume);
    const hookErrors = events.filter((e) => e.type === 'execution.progress' && (e as { details?: Record<string, unknown> }).details?.hookPoint === 'toInput').length;

    return { openings, hookErrors };
  }

  test('a value toInput returns is recorded as the resume\'s opening, as itself', async () => {
    const { openings, hookErrors } = await resumeOpenings(() => ({ note: 'only alice', cc: ['ops'] }));

    expect(openings.map((entry) => entry.input)).toEqual([{ note: 'only alice', cc: ['ops'] }]);
    expect(hookErrors).toBe(0);
  });

  test('an empty string from toInput is an input like any other, and is recorded', async () => {
    const { openings } = await resumeOpenings(() => '');

    expect(openings.map((entry) => entry.input)).toEqual(['']);
  });

  test('a toInput return with no JSON form is contained as the hook\'s failure: one hook error, no opening', async () => {
    const { openings, hookErrors } = await resumeOpenings(() => ({ at: 10n }));

    expect(openings).toEqual([]);
    expect(hookErrors).toBe(1);
  });

  test('toInput output reaches the model as written', async () => {
    const { tool } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
      approved: () => true,
      toInput: () => 'Only send to alice@',
    });
    const { model, messagesAt } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));
    const sessionId = await pause(config);

    await resumeToResult(config, sessionId, 'approve');

    const { texts } = trailingBlocks(messagesAt(1));
    expect(texts).toEqual(['Only send to alice@']);
  });
});

describe('defer resume renders the schema-parsed value, not the raw payload', () => {
  function makeDeferToolWithSchema(schema: ZodType) {
    return createExecutable<{ accountId: string }>({
      name: 'close_account',
      kind: 'action',
      description: 'Notify an operator, then wait for their reply.',
      schema: z.object({ accountId: z.string() }),
      suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'waiting' }), resumeSchema: schema },
      execute: function () { return 'operator notified'; },
    });
  }

  test('a resumeSchema.transform() result reaches the tool_result, not the raw payload', async () => {
    const schema = z.string().transform((s) => s.toUpperCase());
    const { model, messagesAt } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([makeDeferToolWithSchema(schema)]));
    const first = await runToResult(config, { input: 'Close the account' });
    expect(first.outcome).toBe('suspended');

    await resumeToResult(config, first.sessionId, 'done');

    const { toolResult } = trailingBlocks(messagesAt(1));
    expect(toolResult?.content[0]?.type).toBe('text');
    expect((toolResult!.content[0] as { text: string }).text).toBe('DONE');
  });

  test('a resumeSchema field default() applies when the payload omits it', async () => {
    const schema = z.object({ note: z.string().default('no reply provided') }).transform((v) => v.note);
    const { model, messagesAt } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([makeDeferToolWithSchema(schema)]));
    const first = await runToResult(config, { input: 'Close the account' });

    // `{}` passes the payload-required check and omits `note`, so the default fills it; payloadToText({}) would render "{}".
    await resumeToResult(config, first.sessionId, {});

    const { toolResult } = trailingBlocks(messagesAt(1));
    expect(toolResult?.content[0]?.type).toBe('text');
    expect((toolResult!.content[0] as { text: string }).text).toContain('no reply provided');
  });
});

describe('a resume claims its pause after everything that can fail and before it compacts', () => {
  test('a compaction cut off by the resume deadline fails the claimed resume, and the next turn runs the approved call once', async () => {
    const { tool, executed } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
      approved: () => true,
    });
    const { model: recording } = createRecordingModel();
    let fail = false;
    const compaction: CompactionStrategy = {
      compact: (ctx) => (fail ? new Promise(() => {}) : unchanged(ctx)),
    };
    const model: Model<JsonObject, Transcript> = {
      ...recording,
      compact(ask, ctx) {
        return compactTranscript({ strategy: compaction }, MESSAGE_COST, ask, ctx);
      },
    };
    const config = makeConfig(model, new ExecutableRegistry([tool]));
    const sessionId = await pause(config);
    fail = true;
    const shortDeadline = { ...config, loopConfig: { ...LOOP_CONFIG, budget: { ...LOOP_CONFIG.budget, maxDurationMs: 30 }, hookTimeoutMs: 10_000 } };

    expect((await resumeToResult(shortDeadline, sessionId, 'approve')).error).toMatchObject({ code: 'DEADLINE_EXCEEDED' });
    expect(executed.value).toBe(false);

    expect((await config.sessionLog.inspect(sessionId))!.actionExecution.kind).toBe('outstanding');

    fail = false;
    const result = await runToResult(config, { input: 'go on', sessionId });
    expect(result.outcome).toBe('success');
    expect(executed.value).toBe(true);
  });

  test('a resume retried after its claim committed and its attempt died continues and runs the approved call once', async () => {
    const { tool, executed } = makeCloseAccountTool({
      willSuspend: () => ({ mode: 'immediate' as const, value: 'Confirm?' }),
      approved: () => true,
    });
    const { model } = createRecordingModel();
    const config = makeConfig(model, new ExecutableRegistry([tool]));
    const sessionId = await pause(config);
    await config.sessionLog.admit(sessionId, { requestId: 'resume-1', input: { kind: 'resume', payload: 'approve' } });
    expect(await config.sessionLog.claimResume(sessionId, { requestId: 'resume-1', decisions: [{ actionId: 'tu-close-1', kind: 'allow' }] })).toBe(true);
    await config.sessionLog.attempt(sessionId, 'resume-1');
    config.sessionLog.evict(sessionId);

    const result = await resumeToResult(config, sessionId, 'approve', { requestId: 'resume-1' });

    expect(result.outcome).toBe('success');
    expect(executed.count).toBe(1);
  });
});
