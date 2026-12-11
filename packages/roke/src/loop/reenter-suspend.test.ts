/**
 * Tests for the `'reenter'` suspend mode: a tool's own `execute` returns a `suspension()`,
 * the loop pauses and persists its `value` and `state`, and on resume the same tool runs
 * again from the top with `ctx.resume = { payload, state }`.
 */

import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import { SessionLog, memoryStore } from '../session/index.js';
import { createExecutable, foldSessionRecords, LoopState, runChild, suspension } from '../runtime/index.js';
import type { ExecutableContext } from '../runtime/index.js';
import { CoreErrors, SESSION_RECORD_VERSION, parseSessionRecord } from '../core/index.js';
import type { JsonValue, RuntimeEvent, Model } from '../core/index.js';
import type { Message, ToolResultBlock } from '../chat/index.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { runToResult, resumeToResult, resumeStreamWithSession, streamWithSession } from './pipeline.fixtures.js';
import { streamTurn } from './pipeline.js';
import type { PipelineConfig } from './pipeline.js';
import { createLoop } from './turn-loop.js';
import { ExecutableRegistry } from './executable-registry.js';
import type { LoopConfig } from './loop-types.js';
import { bodiesOf, messagesIn, scriptedModel, spineOf, toolResultsIn, testRequest, testSession } from './test-helpers.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';

const LOOP_CONFIG: LoopConfig = {
  budget: { maxIterations: 10, maxDurationMs: 60_000 },
  stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
};

function makeConfig(model: Model, tools: ExecutableRegistry, loopConfig: LoopConfig = LOOP_CONFIG): PipelineConfig {
  return {
    model,
    sessionLog: new SessionLog(memoryStore()),
    registry: tools,
    loopConfig,
  };
}

function textOf(result: ToolResultBlock): string {
  return result.content.map((block) => (block.type === 'text' ? block.text : '')).join('');
}

const ASK_CALL: ToolCall = { name: 'ask', toolUseId: 'tu-ask', input: { topic: 'city' } };

interface AskLog {
  runs: Array<{ resume: unknown }>;
}

/** Asks for input on first entry; on re-entry answers with the resume payload and the state it left. */
function makeAskTool(log: AskLog) {
  return createExecutable<{ topic: string }>({
    name: 'ask',
    kind: 'action',
    description: 'Asks the user a question mid-work.',
    schema: z.object({ topic: z.string() }),
    execute: function (input, ctx) {
      log.runs.push({ resume: ctx.resume });

      if (!ctx.resume) {
        return suspension({ value: `Which ${input.topic}?`, state: { asked: input.topic } });
      }

      return `${(ctx.resume.state as { asked: string }).asked}=${String(ctx.resume.payload)}`;
    },
  });
}

describe('reenter — pause', () => {
  test('a tool that returns a suspension pauses the session with reason reenter, its value and its state', async () => {
    const log: AskLog = { runs: [] };
    const config = makeConfig(scriptedModel([[ASK_CALL], 'unused'], []), new ExecutableRegistry([makeAskTool(log)]));

    const result = await runToResult(config, { input: 'plan a trip' });
    const sessionId = result.sessionId;
    const session = await config.sessionLog.get(sessionId);

    expect(result.outcome).toBe('suspended');
    expect(result.text).toBe('Which city?');
    expect(session?.pauseMetadata).toMatchObject({
      reason: 'reenter',
      actionId: 'tu-ask',
      actionName: 'ask',
      actionInput: { topic: 'city' },
      value: 'Which city?',
      state: { asked: 'city' },
    });
  });

  test('the suspending tool_use stays unanswered in the persisted transcript', async () => {
    const log: AskLog = { runs: [] };
    const config = makeConfig(scriptedModel([[ASK_CALL], 'unused'], []), new ExecutableRegistry([makeAskTool(log)]));

    const sessionId = (await runToResult(config, { input: 'plan a trip' })).sessionId;
    const session = await config.sessionLog.get(sessionId);

    expect(toolResultsIn(messagesIn(session?.spine ?? []))).toHaveLength(0);
  });

  test('resuming a reenter pause without a payload is rejected', async () => {
    const log: AskLog = { runs: [] };
    const config = makeConfig(scriptedModel([[ASK_CALL], 'unused'], []), new ExecutableRegistry([makeAskTool(log)]));

    const sessionId = (await runToResult(config, { input: 'plan a trip' })).sessionId;

    expect((await resumeToResult(config, sessionId, undefined)).error?.message).toContain("Payload is required when resuming a 'reenter' pause");
  });
});

describe('reenter — persisted pause matches the model\'s call', () => {
  test('a schema default does not leak into the persisted actionInput: the pause folds against the model\'s raw call and resumes', async () => {
    const seenInputs: Array<{ topic: string; n: number }> = [];
    const defaulted = createExecutable<{ topic: string; n: number }>({
      name: 'ask',
      kind: 'action',
      description: 'Asks with a defaulted parameter.',
      schema: z.object({ topic: z.string(), n: z.number().default(3) }),
      execute: function (input, ctx) {
        seenInputs.push(input);

        return ctx.resume ? `${input.topic}=${String(ctx.resume.payload)}` : suspension({ value: 'Which?', state: {} });
      },
    });
    const config = makeConfig(scriptedModel([[{ name: 'ask', toolUseId: 'tu-ask', input: { topic: 'c' } }], 'Booked'], []), new ExecutableRegistry([defaulted]));

    const sessionId = (await runToResult(config, { input: 'plan a trip' })).sessionId;
    const session = await config.sessionLog.get(sessionId);
    const pause = session?.pauseMetadata;

    expect(pause).toMatchObject({ reason: 'reenter', actionInput: { topic: 'c' } });
    expect(pause?.reason === 'reenter' ? pause.actionInput : undefined).not.toHaveProperty('n');

    // Parsed through the store's read path: the in-memory pause and messages are looser than what a record persists.
    const bodies = [
      ...messagesIn(session?.spine ?? []).flatMap((message) => bodiesOf(message)),
      { kind: 'state', state: { sessionState: {}, retainedFromSeq: 1, pause }, pin: 'none' },
    ];
    const records = bodies.map((body, i) => parseSessionRecord(JSON.parse(JSON.stringify({ v: SESSION_RECORD_VERSION, seq: i + 1, epoch: 1, at: 1_700_000_000_000 + i, ...body }))));
    const folded = foldSessionRecords({ records, head: records.length, retainedFromSeq: 1, sessionId });

    expect(folded.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['tu-ask'] });

    const result = await resumeToResult(config, sessionId, 'Paris');

    expect(result.text).toBe('Booked');
    expect(seenInputs.map((input) => input.n)).toEqual([3, 3]);
  });
});

describe('reenter — resume', () => {
  test('resume re-executes the same tool with ctx.resume = { payload, state } and its return reaches the model as the tool_result', async () => {
    const log: AskLog = { runs: [] };
    const seen: Message[][] = [];
    const config = makeConfig(scriptedModel([[ASK_CALL], 'Booked'], seen), new ExecutableRegistry([makeAskTool(log)]));

    const sessionId = (await runToResult(config, { input: 'plan a trip' })).sessionId;
    const result = await resumeToResult(config, sessionId, 'Paris');

    expect(log.runs).toEqual([{ resume: undefined }, { resume: { payload: 'Paris', state: { asked: 'city' } } }]);
    expect(result.outcome).toBe('success');
    expect(result.text).toBe('Booked');

    const results = toolResultsIn(seen[1] ?? []);
    expect(results).toHaveLength(1);
    expect(results[0]).toMatchObject({ toolUseId: 'tu-ask', status: 'success' });
    expect(textOf(results[0]!)).toBe('city=Paris');
  });

  test('the re-entered call runs as a tool execution on the resume stream', async () => {
    const log: AskLog = { runs: [] };
    const config = makeConfig(scriptedModel([[ASK_CALL], 'Booked'], []), new ExecutableRegistry([makeAskTool(log)]));

    const sessionId = (await runToResult(config, { input: 'plan a trip' })).sessionId;
    const events: RuntimeEvent[] = [];

    for await (const event of resumeStreamWithSession(config, sessionId, 'Paris')) {
      events.push(event);
    }

    const toolEvents = events.filter((event) => event.producer.kind === 'action' && event.producer.name === 'ask');
    expect(toolEvents.map((event) => event.type)).toEqual(['execution.started', 'execution.completed']);
  });

  test('a re-entered tool may suspend again: suspend, resume, suspend, resume, complete', async () => {
    const seen: Message[][] = [];
    const rounds: unknown[] = [];
    const twoStep = createExecutable<{ topic: string }>({
      name: 'ask',
      kind: 'action',
      description: 'Asks twice.',
      schema: z.object({ topic: z.string() }),
      execute: function (_input, ctx) {
        rounds.push(ctx.resume);

        if (!ctx.resume) {
          return suspension({ value: 'first?', state: { step: 1 } });
        }

        const { step } = ctx.resume.state as { step: number };

        if (step === 1) {
          return suspension({ value: 'second?', state: { step: 2, first: String(ctx.resume.payload) } });
        }

        return `${(ctx.resume.state as { first: string }).first}+${String(ctx.resume.payload)}`;
      },
    });
    const config = makeConfig(scriptedModel([[ASK_CALL], 'All set'], seen), new ExecutableRegistry([twoStep]));

    const first = await runToResult(config, { input: 'go' });
    const sessionId = first.sessionId;
    const second = await resumeToResult(config, sessionId, 'A');
    const paused = structuredClone(await config.sessionLog.get(sessionId));
    const third = await resumeToResult(config, sessionId, 'B');

    expect([first.outcome, first.text]).toEqual(['suspended', 'first?']);
    expect([second.outcome, second.text]).toEqual(['suspended', 'second?']);
    expect(paused?.pauseMetadata).toMatchObject({ reason: 'reenter', value: 'second?', state: { step: 2, first: 'A' } });
    expect([third.outcome, third.text]).toEqual(['success', 'All set']);
    expect(rounds).toEqual([
      undefined,
      { payload: 'A', state: { step: 1 } },
      { payload: 'B', state: { step: 2, first: 'A' } },
    ]);
    expect(textOf(toolResultsIn(seen[1] ?? [])[0]!)).toBe('A+B');
  });

  test('an approved immediate-gated tool may suspend again from its body: approve, ask, answer, and the result reaches the model', async () => {
    const seen: Message[][] = [];
    const entries: unknown[] = [];
    const gated = createExecutable<{ topic: string }>({
      name: 'ask',
      kind: 'action',
      description: 'Needs approval, then asks.',
      schema: z.object({ topic: z.string() }),
      suspend: {
        willSuspend: () => ({ mode: 'immediate' as const, value: 'Approve?' }),
        approved: () => true,
      },
      execute: function (input, ctx) {
        entries.push(ctx.resume);

        if ((ctx.resume?.state as { asked?: string } | undefined)?.asked === undefined) {
          return suspension({ value: `Which ${input.topic}?`, state: { asked: input.topic } });
        }

        return `${(ctx.resume!.state as { asked: string }).asked}=${String(ctx.resume!.payload)}`;
      },
    });
    const config = makeConfig(scriptedModel([[ASK_CALL], 'Booked'], seen), new ExecutableRegistry([gated]));

    const first = await runToResult(config, { input: 'go' });
    const approved = await resumeToResult(config, first.sessionId, 'yes');
    const paused = structuredClone(await config.sessionLog.get(first.sessionId));
    const answered = await resumeToResult(config, first.sessionId, 'Paris');

    expect(first.outcome).toBe('suspended');
    expect(approved.outcome).toBe('suspended');
    expect(paused?.pauseMetadata).toMatchObject({ reason: 'reenter', value: 'Which city?', state: { asked: 'city' } });
    expect(entries[entries.length - 1]).toEqual({ payload: 'Paris', state: { asked: 'city' } });
    expect(answered.outcome).toBe('success');
    expect(textOf(toolResultsIn(seen[1] ?? [])[0]!)).toBe('city=Paris');
  });

  test('a resume claims the pause: a second resume of the same session is rejected', async () => {
    const log: AskLog = { runs: [] };
    const config = makeConfig(scriptedModel([[ASK_CALL], 'Booked'], []), new ExecutableRegistry([makeAskTool(log)]));

    const sessionId = (await runToResult(config, { input: 'plan a trip' })).sessionId;
    await resumeToResult(config, sessionId, 'Paris');

    expect((await resumeToResult(config, sessionId, 'Rome')).error?.message).toContain('is not paused');
    expect(log.runs).toHaveLength(2);
  });

  test('a beforeActionExecution deny on resume blocks re-entry: the tool does not run again and the model sees the denial', async () => {
    const log: AskLog = { runs: [] };
    const seen: Message[][] = [];
    const config = makeConfig(scriptedModel([[ASK_CALL], 'Understood'], seen), new ExecutableRegistry([makeAskTool(log)]));
    const denying: PipelineConfig = {
      ...config,
      on: { beforeActionExecution: (_ctx, { action }) => (action.name === 'ask' ? { decision: 'deny', message: 'ask is closed' } : { decision: 'allow' }) },
    };

    const sessionId = (await runToResult(config, { input: 'plan a trip' })).sessionId;
    await resumeToResult(denying, sessionId, 'Paris');

    expect(log.runs).toHaveLength(1);
    const results = toolResultsIn(seen[1] ?? []);
    expect(results[0]).toMatchObject({ toolUseId: 'tu-ask', status: 'error' });
    expect(textOf(results[0]!)).toContain('ask is closed');
  });
});

describe('reenter — stream integrity', () => {
  test('every execution.started has a terminal; the tool ends on its own control.suspended and the root on the loop-level one', async () => {
    const log: AskLog = { runs: [] };
    const afterHook: string[] = [];
    const config: PipelineConfig = {
      ...makeConfig(scriptedModel([[ASK_CALL], 'unused'], []), new ExecutableRegistry([makeAskTool(log)])),
      on: { afterActionExecution: (_ctx, { action }) => { afterHook.push(action.name); } },
    };

    const events: RuntimeEvent[] = [];

    for await (const event of streamWithSession(config, { input: 'go' })) {
      events.push(event);
    }

    const terminalIds = new Set(events.filter((event) => ['execution.completed', 'execution.failed', 'control.suspended', 'control.terminated'].includes(event.type)).map((event) => event.executionId));
    const unclosed = events.filter((event) => event.type === 'execution.started' && !terminalIds.has(event.executionId));
    const suspended = events.filter((event) => event.type === 'control.suspended');

    expect(unclosed).toEqual([]);
    expect(events.some((event) => event.type === 'execution.failed' && event.producer.name === 'ask')).toBe(false);
    expect(suspended.map((event) => event.producer.kind)).toEqual(['action', 'turn']);
    expect(suspended[0]).toMatchObject({ producer: { name: 'ask' }, details: { mode: 'reenter', actionId: 'tu-ask', actionInput: { topic: 'city' } } });
    expect(events.at(-1)).toBe(suspended[1]);
    expect(afterHook).toEqual([]);
  });
});

describe('reenter — a state the record refuses', () => {
  test('a suspension whose state is not JSON ends the turn failed with VALIDATION_FAILED, never a throw out of events', async () => {
    const mapState = createExecutable<{ topic: string }>({
      name: 'ask',
      kind: 'action',
      description: 'Asks, leaving a Map as its state.',
      schema: z.object({ topic: z.string() }),
      // The type refuses a Map; the cast is the one way to show what the write boundary does with one.
      execute: () => suspension({ value: 'Which?', state: new Map([['asked', 'city']]) as unknown as JsonValue }),
    });
    const turn = streamTurn(makeConfig(scriptedModel([[ASK_CALL], 'unused'], []), new ExecutableRegistry([mapState])), { mode: 'new', request: { input: 'go' } });

    const events = await collect(turn.events);
    const result = await turn.result;

    expect(events.map((event) => `${event.type}:${event.producer.kind}`).slice(-2)).toEqual(['control.suspended:action', 'execution.failed:turn']);
    expect(events.at(-1)).toMatchObject({ error: { code: CoreErrors.VALIDATION_FAILED.code, details: { path: 'state.pause.state' } } });
    expect(result.outcome).toBe('failure');
    expect(result.error).toMatchObject({ code: CoreErrors.VALIDATION_FAILED.code, details: { path: 'state.pause.state' } });
  });
});

describe('reenter — unsupported path', () => {
  test('a suspension from a tool under a defer directive fails only that call: an error tool_result and a control.warning, and the loop continues', async () => {
    const tool = createExecutable<{ topic: string }>({
      name: 'ask',
      kind: 'action',
      description: 'Defers and suspends.',
      schema: z.object({ topic: z.string() }),
      suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'handoff' }) },
      execute: () => suspension({ value: 'q' }),
    });
    const seen: Message[][] = [];
    const config = makeConfig(scriptedModel([[ASK_CALL], 'recovered'], seen), new ExecutableRegistry([tool]));

    const events: RuntimeEvent[] = [];

    for await (const event of streamWithSession(config, { input: 'go' })) {
      events.push(event);
    }

    const result = toolResultsIn(seen[1]!).find((block) => block.toolUseId === 'tu-ask');

    expect(events.some((event) => event.type === 'control.suspended' && event.producer.kind === 'turn')).toBe(false);
    expect(events.some((event) => event.type === 'execution.failed' && event.producer.kind === 'turn')).toBe(false);
    expect(events.some((event) => event.type === 'control.warning' && event.guardName === 'deferSuspension' && event.details?.actionName === 'ask')).toBe(true);
    expect(result?.status).toBe('error');
    expect(textOf(result!)).toContain('asked for input under a defer directive, which is not supported');
    expect(events.at(-1)).toMatchObject({ type: 'execution.completed', producer: { kind: 'turn' } });
  });
});

describe('reenter — batches', () => {
  const ECHO_CALL: ToolCall = { name: 'echo', toolUseId: 'tu-echo', input: {} };

  function makeEcho(counter: { runs: number }) {
    return createExecutable({
      name: 'echo',
      kind: 'action',
      description: 'Echo.',
      schema: z.object({}),
      execute: function () {
        counter.runs += 1;

        return 'echoed';
      },
    });
  }

  test('a sibling in the same batch keeps its result and is not run again on resume', async () => {
    const log: AskLog = { runs: [] };
    const counter = { runs: 0 };
    const seen: Message[][] = [];
    const config = makeConfig(
      scriptedModel([[ASK_CALL, ECHO_CALL], 'Done'], seen),
      new ExecutableRegistry([makeAskTool(log), makeEcho(counter)]),
    );

    const sessionId = (await runToResult(config, { input: 'go' })).sessionId;
    const paused = await config.sessionLog.get(sessionId);

    expect(toolResultsIn(messagesIn(paused?.spine ?? [])).map((result) => result.toolUseId)).toEqual(['tu-echo']);

    await resumeToResult(config, sessionId, 'Paris');

    expect(counter.runs).toBe(1);
    expect(toolResultsIn(seen[1] ?? []).map((result) => result.toolUseId).sort()).toEqual(['tu-ask', 'tu-echo']);
  });

  test('when two tools ask for input in one batch the first pauses and the second gets a retry error result', async () => {
    const log: AskLog = { runs: [] };
    const seen: Message[][] = [];
    const second: ToolCall = { name: 'ask', toolUseId: 'tu-ask-2', input: { topic: 'date' } };
    const config = makeConfig(scriptedModel([[ASK_CALL, second], 'Done'], seen), new ExecutableRegistry([makeAskTool(log)]));

    const result = await runToResult(config, { input: 'go' });
    const sessionId = result.sessionId;
    const paused = await config.sessionLog.get(sessionId);

    expect(result.text).toBe('Which city?');
    expect(paused?.pauseMetadata).toMatchObject({ reason: 'reenter', actionId: 'tu-ask' });
    const answered = toolResultsIn(messagesIn(paused?.spine ?? []));
    expect(answered).toHaveLength(1);
    expect(answered[0]).toMatchObject({ toolUseId: 'tu-ask-2', status: 'error' });
    expect(textOf(answered[0]!)).toContain('Call it again');

    await resumeToResult(config, sessionId, 'Paris');

    expect(toolResultsIn(seen[1] ?? []).map((r) => r.toolUseId).sort()).toEqual(['tu-ask', 'tu-ask-2']);
  });
});

describe('reenter — context isolation', () => {
  test('ctx.resume is on the re-entered tool only: neither ctx.child() nor a nested executable sees it', async () => {
    const observed: { own?: unknown; child?: unknown; nested?: unknown } = {};
    const inner = createExecutable({
      name: 'inner',
      kind: 'action',
      description: 'Nested.',
      execute: function (_input, ctx) {
        observed.nested = ctx.resume ?? 'absent';

        return 'inner-done';
      },
    });
    const outer = createExecutable<{ topic: string }>({
      name: 'ask',
      kind: 'action',
      description: 'Asks, then runs a nested tool.',
      schema: z.object({ topic: z.string() }),
      async execute(_input, ctx) {
        if (!ctx.resume) {
          return suspension({ value: 'q?' });
        }

        observed.own = ctx.resume;
        observed.child = ctx.child().resume ?? 'absent';
        const nested = ctx.child();

        for await (const _event of runChild(inner, undefined, nested, { id: 'action:inner', kind: 'action', name: 'inner' })) {
          // drain
        }

        return 'outer-done';
      },
    });
    const config = makeConfig(scriptedModel([[ASK_CALL], 'Done'], []), new ExecutableRegistry([outer]));

    const sessionId = (await runToResult(config, { input: 'go' })).sessionId;
    await resumeToResult(config, sessionId, 'Paris');

    expect(observed).toEqual({ own: { payload: 'Paris', state: undefined }, child: 'absent', nested: 'absent' });
  });
});

describe('reenter — inside a hand-built agent-as-tool', () => {
  const INNER_CALL: ToolCall = { name: 'ask', toolUseId: 'tu-inner', input: { topic: 'city' } };

  function makeResearchTool(log: AskLog) {
    const delegateLoop = createLoop('research-sub-agent');

    return createExecutable({
      name: 'research',
      kind: 'action',
      description: 'research sub-agent',
      schema: z.object({ query: z.string() }),
      stream: async function* (input: unknown, ctx: ExecutableContext) {
        yield* delegateLoop.execute({
          model: scriptedModel([[INNER_CALL], 'inner done'], []),
          spine: spineOf([{ role: 'user', content: [{ type: 'text', text: JSON.stringify(input) }] }]),
          registry: new ExecutableRegistry([makeAskTool(log)]),
          config: LOOP_CONFIG,
          state: new LoopState({}),
          session: testSession,
          request: testRequest,
        }, ctx);
      },
    });
  }

  test('a raw sub-agent loop whose inner tool re-enters cannot be resumed: the parent keeps running and the call gets an error result', async () => {
    const log: AskLog = { runs: [] };
    const seen: Message[][] = [];
    const config = makeConfig(
      scriptedModel([[{ name: 'research', toolUseId: 'tu-research', input: { query: 'q' } }], 'parent done'], seen),
      new ExecutableRegistry([makeResearchTool(log)]),
    );

    const result = await runToResult(config, { input: 'go' });
    const session = await config.sessionLog.get(result.sessionId);
    const researchResult = toolResultsIn(seen[1] ?? []).find((block) => block.toolUseId === 'tu-research');

    expect(result.outcome).toBe('success');
    expect(session?.pauseMetadata).toBeUndefined();
    expect(researchResult?.status).toBe('error');
    expect(textOf(researchResult!)).toContain('cannot be resumed');
    expect(log.runs).toEqual([{ resume: undefined }]);
  });

  test('the failure that replaces an unresumable nested pause carries the outer call\'s action id, not the inner one', async () => {
    const log: AskLog = { runs: [] };
    const config = makeConfig(
      scriptedModel([[{ name: 'research', toolUseId: 'tu-research', input: { query: 'q' } }], 'parent done'], []),
      new ExecutableRegistry([makeResearchTool(log)]),
    );
    const events: RuntimeEvent[] = [];

    for await (const event of streamWithSession(config, { input: 'go' })) {
      events.push(event);
    }

    const replaced = events.filter((event) => event.type === 'execution.failed' && event.error.kind === 'interrupted' && event.error.reason === 'unresumable');

    expect(replaced).toHaveLength(1);
    expect(replaced[0]).toMatchObject({ actionId: 'tu-research' });
  });
});
