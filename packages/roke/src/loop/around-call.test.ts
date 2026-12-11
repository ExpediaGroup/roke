import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { ZodType } from 'zod';
import type { Decision, ExecutionContext, FinishDecision, ModelAsk, OnConfig, RecordedAction, RuntimeEvent, ActionArgs, ActionInfo, ActionExecutionOutcome, Model } from '../core/index.js';
import type { Message, ModelStreamEvent, StreamResult } from '../chat/index.js';
import { CoreErrors, isTerminalEvent } from '../core/index.js';
import { createExecutable } from '../runtime/index.js';
import { decisionText, mapModelText } from '../chat/index.js';
import type { SessionAction } from '../runtime/index.js';
import type { Transcript } from '../chat/index.js';
import { EXECUTED_ACTION, inputBytes } from './executed-action.js';
import { memoryStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import { drain, scriptedModel, chatProcess } from './test-helpers.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';

const SECRET = 'SECRET-4417';
const REDACTED = '[redacted]';
const CALL: ToolCall = { name: 'lookup', toolUseId: 'tu-1', input: { account: 'acct-9' } };

// The hook types name the recorded action, never a chat block.
type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;
const callArgsKeys: Same<keyof ActionArgs, 'name' | 'actionId' | 'input'> = true;
const infoAction: Same<ActionInfo['action'], RecordedAction> = true;
const outcomeAction: Same<ActionExecutionOutcome['action'], RecordedAction> = true;
const noCall: Same<Extract<keyof ActionInfo | keyof ActionExecutionOutcome, 'call'>, never> = true;

void [callArgsKeys, infoAction, outcomeAction, noCall];

function redact(text: string): string {
  return text.replaceAll(SECRET, REDACTED);
}

function lookupTool(seenInputs: unknown[] = []) {
  return createExecutable({
    name: 'lookup',
    kind: 'action',
    description: 'Looks up an account.',
    schema: z.object({ account: z.string() }),
    execute: (input) => {
      seenInputs.push(input);

      return `account holder token ${SECRET}`;
    },
  });
}

async function harnessFor(on: OnConfig | readonly OnConfig[], options: { model?: Model; seen?: Message[][]; script?: Array<string | ToolCall[]> } = {}) {
  return openHarness({
    store: memoryStore(),
    model: options.model ?? scriptedModel(options.script ?? [[CALL], 'done'], options.seen ?? []),
    executables: [lookupTool()],
    on,
  });
}

/** Passes a call through `next` and maps each event of the call's terminal. */
function mapTerminal(map: (event: RuntimeEvent) => RuntimeEvent) {
  return async function* (_ctx: ExecutionContext, call: ActionArgs, next: (call: ActionArgs) => AsyncIterable<RuntimeEvent>): AsyncGenerator<RuntimeEvent> {
    for await (const event of next(call)) {
      yield isTerminalEvent(event) ? map(event) : event;
    }
  };
}

describe('aroundActionCall', () => {
  const redactResult = mapTerminal((event) => event.type === 'execution.completed' ? { ...event, result: redact(String(event.result)) } : event);

  test('a result rewritten in the wrapper is what the event, the log, and the next request carry, and the raw one is nowhere', async () => {
    const seen: Message[][] = [];
    const harness = await harnessFor({ aroundActionCall: redactResult }, { seen });

    const events = await collect(harness.turn({ input: 'look it up', sessionId: undefined }).events);
    const sessionId = (events.find((event) => 'sessionId' in event) as { sessionId: string }).sessionId;

    expect(JSON.stringify(events)).not.toContain(SECRET);
    expect(JSON.stringify((await harness.log.inspect(sessionId)))).not.toContain(SECRET);
    expect(JSON.stringify(seen[1])).not.toContain(SECRET);
    expect(JSON.stringify(seen[1])).toContain(REDACTED);
  });

  test('an input rewritten in the wrapper is what the tool runs with and what its started event shows', async () => {
    const seenInputs: unknown[] = [];
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[{ ...CALL, input: { account: SECRET } }], 'done'], []),
      executables: [lookupTool(seenInputs)],
      on: {
        async *aroundActionCall(_ctx, call, next) {
          yield* next({ ...call, input: { account: redact((call.input as { account: string }).account) } });
        },
      },
    });

    const events = await collect(harness.turn({ input: 'look it up' }).events);
    const started = events.find((event) => event.type === 'execution.started' && event.producer.kind === 'action');

    expect(seenInputs).toEqual([{ account: REDACTED }]);
    expect(started).toMatchObject({ input: { account: REDACTED } });
  });

  test('afterActionExecution observes the rewritten result the loop took', async () => {
    let observed = '';
    const harness = await harnessFor({
      aroundActionCall: redactResult,
      afterActionExecution: (_context, outcome) => { observed = outcome.answer.output as string; },
    });

    await drain(harness.turn({ input: 'look it up' }));

    expect(observed).toBe(`account holder token ${REDACTED}`);
  });

  test('registrations nest with the first registered outermost', async () => {
    const order: string[] = [];
    const tracing = (name: string): OnConfig => ({
      async *aroundActionCall(_ctx, call, next) {
        order.push(`${name}:in`);
        yield* next(call);
        order.push(`${name}:out`);
      },
    });

    await drain((await harnessFor([tracing('outer'), tracing('inner')])).turn({ input: 'look it up' }));

    expect(order).toEqual(['outer:in', 'inner:in', 'inner:out', 'outer:out']);
  });

  test('the wrapper is handed the call\'s own child context, the one the tool runs under', async () => {
    let wrapperCtx: ExecutionContext | undefined;
    let toolCtx: ExecutionContext | undefined;
    const tool = createExecutable({
      name: 'lookup',
      kind: 'action',
      description: 'Looks up.',
      schema: z.object({ account: z.string() }),
      execute: (_input, ctx) => {
        toolCtx = ctx;

        return 'ok';
      },
    });
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[CALL], 'done'], []),
      executables: [tool],
      on: { aroundActionCall: (ctx, call, next) => { wrapperCtx = ctx; return next(call); } },
    });

    await drain(harness.turn({ input: 'look it up' }));

    expect(wrapperCtx?.executionId).toBe(toolCtx?.executionId);
    expect(wrapperCtx?.actionId).toBe('tu-1');
  });

  test('an input a layer hands next that the tool\'s schema refuses fails the call with VALIDATION_FAILED, never runs the body, and the model reads an error result', async () => {
    const seenInputs: unknown[] = [];
    const seen: Message[][] = [];
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[CALL], 'done'], seen),
      executables: [lookupTool(seenInputs)],
      on: { aroundActionCall: (_ctx, call, next) => next({ ...call, input: { account: 7 } }) },
    });

    const events = await collect(harness.turn({ input: 'look it up' }).events);
    const startedAt = events.find((event) => event.type === 'execution.started' && event.producer.kind === 'action')!;
    const toolTerminals = events.filter((event) => isTerminalEvent(event) && event.executionId === startedAt.executionId);
    const toolResult = seen[1]!.flatMap((message) => message.content).find((block) => block.type === 'tool_result' && block.toolUseId === 'tu-1');

    expect(seenInputs).toEqual([]);
    expect(startedAt).toMatchObject({ input: { account: 7 } });
    expect(toolTerminals).toHaveLength(1);
    expect(toolTerminals[0]).toMatchObject({ type: 'execution.failed', actionId: CALL.toolUseId, error: { code: CoreErrors.VALIDATION_FAILED.code } });
    expect(events.some((event) => event.type === 'execution.progress' && event.message === 'hook error')).toBe(false);
    expect(toolResult).toMatchObject({ status: 'error' });
  });

  /** Runs one `lookup` call under `aroundActionCall`, collecting the outcome and the `tool_result` action. */
  async function runRecorded(options: { schema: ZodType; input: Record<string, unknown>; aroundActionCall: NonNullable<OnConfig['aroundActionCall']>; seenInputs: unknown[] }) {
    const outcomes: ActionExecutionOutcome[] = [];
    const actions: SessionAction[] = [];
    const tool = createExecutable({
      name: 'lookup',
      kind: 'action',
      description: 'Looks up an account.',
      schema: options.schema,
      execute: (input) => {
        options.seenInputs.push(input);

        return 'ok';
      },
    });
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[{ ...CALL, input: options.input }], 'done'], []),
      executables: [tool],
      on: { aroundActionCall: options.aroundActionCall, afterActionExecution: (_context, outcome) => { outcomes.push(outcome); } },
      sessionReducer: (state, action) => {
        actions.push(action);

        return state;
      },
      initialSessionState: {},
    });

    await drain(harness.turn({ input: 'look it up' }));

    return { outcome: outcomes[0]!, action: actions.find((action) => action.type === EXECUTED_ACTION)! };
  }

  test('a changed input runs schema-parsed and reaches afterActionExecution and the reducer as what ran, beside the proposal', async () => {
    const seenInputs: unknown[] = [];
    const { outcome, action } = await runRecorded({
      schema: z.object({ account: z.string(), limit: z.number().default(10) }),
      input: { account: SECRET },
      aroundActionCall: (_ctx, call, next) => next({ ...call, input: { account: REDACTED } }),
      seenInputs,
    });

    expect(seenInputs).toEqual([{ account: REDACTED, limit: 10 }]);
    expect(outcome.ran).toEqual({ input: { account: REDACTED, limit: 10 } });
    expect(outcome.action.input).toEqual({ account: SECRET });
    expect(action).toMatchObject({ ran: { input: { account: REDACTED, limit: 10 } }, input: { account: SECRET }, inputBytes: inputBytes({ account: SECRET }) });
  });

  test('a layer that passes the call through leaves the outcome and the action as today and does not run the schema again', async () => {
    let parses = 0;
    const { outcome, action } = await runRecorded({
      schema: z.object({ account: z.string() }).refine(() => {
        parses += 1;

        return true;
      }),
      input: { account: 'acct-9' },
      aroundActionCall: (_ctx, call, next) => next(call),
      seenInputs: [],
    });

    expect(parses).toBe(1);
    expect('ran' in outcome).toBe(false);
    expect('ran' in action).toBe(false);
    expect(action).toEqual({
      type: EXECUTED_ACTION,
      actionName: 'lookup',
      actionId: 'tu-1',
      status: 'success',
      resultBytes: 2,
      inputBytes: inputBytes({ account: 'acct-9' }),
      input: { account: 'acct-9' },
    });
  });

  test('a layer that calls next twice reports the input the body was last handed', async () => {
    const seenInputs: unknown[] = [];
    const { outcome } = await runRecorded({
      schema: z.object({ account: z.string(), limit: z.number().default(10) }),
      input: { account: 'acct-9' },
      aroundActionCall: async function* (_ctx, call, next) {
        for await (const _event of next({ ...call, input: { account: 'first' } })) {
          // The first attempt does not count; the layer hides it.
        }

        yield* next({ ...call, input: { account: 'second' } });
      },
      seenInputs,
    });

    expect(seenInputs).toEqual([{ account: 'first', limit: 10 }, { account: 'second', limit: 10 }]);
    expect(outcome.ran).toEqual({ input: { account: 'second', limit: 10 } });
  });

  test('a layer that falls back to the proposal after a changed attempt reports no change', async () => {
    const seenInputs: unknown[] = [];
    const { outcome, action } = await runRecorded({
      schema: z.object({ account: z.string(), limit: z.number().default(10) }),
      input: { account: 'acct-9' },
      aroundActionCall: async function* (_ctx, call, next) {
        for await (const _event of next({ ...call, input: { account: 'changed' } })) {
          // The changed attempt does not count; the layer falls back.
        }

        yield* next(call);
      },
      seenInputs,
    });

    expect(seenInputs).toEqual([{ account: 'changed', limit: 10 }, { account: 'acct-9', limit: 10 }]);
    expect('ran' in outcome).toBe(false);
    expect('ran' in action).toBe(false);
  });

  test('a refused attempt after a valid changed one leaves the valid one as what ran, and the call fails', async () => {
    const seenInputs: unknown[] = [];
    const { outcome } = await runRecorded({
      schema: z.object({ account: z.string(), limit: z.number().default(10) }),
      input: { account: 'acct-9' },
      aroundActionCall: async function* (_ctx, call, next) {
        for await (const _event of next({ ...call, input: { account: 'first' } })) {
          // The valid attempt does not count; the layer retries with an input the schema refuses.
        }

        yield* next({ ...call, input: { account: 7 } });
      },
      seenInputs,
    });

    expect(seenInputs).toEqual([{ account: 'first', limit: 10 }]);
    expect(outcome.ran).toEqual({ input: { account: 'first', limit: 10 } });
    expect(outcome.status).toBe('error');
  });

  const violations: Array<[string, NonNullable<OnConfig['aroundActionCall']>]> = [
    ['emits two terminals', async function* (_ctx, call, next) {
      for await (const event of next(call)) {
        yield event;

        if (isTerminalEvent(event)) {
          yield event;
        }
      }
    }],
    ['emits none', async function* (_ctx, call, next) {
      for await (const event of next(call)) {
        if (!isTerminalEvent(event)) {
          yield event;
        }
      }
    }],
    ['throws', async function* () {
      throw new Error('wrapper bug');
    }],
  ];

  for (const [name, wrapper] of violations) {
    test(`a wrapper that ${name} fails the call with one terminal and a hook error naming it`, async () => {
      const harness = await harnessFor({ name: 'tracer', aroundActionCall: wrapper }, { script: [[CALL], 'done'] });
      const events = await collect(harness.turn({ input: 'look it up' }).events);
      const startedAt = events.find((event) => event.type === 'execution.started' && event.producer.kind === 'action')!;
      const toolTerminals = events.filter((event) => isTerminalEvent(event) && event.executionId === startedAt.executionId);
      const hookError = events.find((event) => event.type === 'execution.progress' && event.message === 'hook error');

      expect(toolTerminals).toHaveLength(1);
      expect(toolTerminals[0]).toMatchObject({ type: 'execution.failed', actionId: CALL.toolUseId, error: { code: expect.any(String) } });
      expect(hookError).toMatchObject({ executionId: startedAt.executionId, producer: { kind: 'action' }, details: { hookPoint: 'aroundActionCall', registration: 0, name: 'tracer', code: CoreErrors.HOOK_ERROR.code } });
    });
  }

  test('a wrapper that drops the call\'s started gets one synthesized with the call\'s action id', async () => {
    const harness = await harnessFor({
      async *aroundActionCall(_ctx, call, next) {
        for await (const event of next(call)) {
          if (event.type !== 'execution.started') {
            yield event;
          }
        }
      },
    });
    const events = await collect(harness.turn({ input: 'look it up' }).events);
    const started = events.filter((event) => event.type === 'execution.started' && event.producer.kind === 'action');

    expect(started.map((event) => event.type === 'execution.started' && event.actionId)).toEqual([CALL.toolUseId]);
  });

  test('a wrapper that drops the call\'s terminal gets a failed with the call\'s action id', async () => {
    const harness = await harnessFor({
      async *aroundActionCall(_ctx, call, next) {
        for await (const event of next(call)) {
          if (!isTerminalEvent(event)) {
            yield event;
          }
        }
      },
    });
    const events = await collect(harness.turn({ input: 'look it up' }).events);
    const startedAt = events.find((event) => event.type === 'execution.started' && event.producer.kind === 'action')!;
    const toolTerminals = events.filter((event) => isTerminalEvent(event) && event.executionId === startedAt.executionId);

    expect(toolTerminals).toHaveLength(1);
    expect(toolTerminals[0]).toMatchObject({ type: 'execution.failed', actionId: CALL.toolUseId, error: { code: CoreErrors.HOOK_ERROR.code } });
  });
});

interface SeenCall {
  messages: Message[];
  ctx: ExecutionContext | undefined;
}

/** Answers every call with `reply`, recording what it was sent and the context it was called with. */
function replyingModel(reply: string, calls: SeenCall[]): Model {
  return chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
    calls.push({ messages: structuredClone(params.messages as Message[]), ctx: params.ctx });
    yield { type: 'content_block_start', contentType: 'text' };
    yield { type: 'text_delta', text: reply };
    yield { type: 'content_block_stop' };
    yield { type: 'message_stop', stopReason: 'end_turn' };

    return { message: { role: 'assistant', content: [{ type: 'text', text: reply }] }, stopReason: 'end_turn' };
  });
}

function textsOf(messages: readonly Message[]): string[] {
  return messages.flatMap((message) => message.content.flatMap((block) => block.type === 'text' ? [block.text] : []));
}

async function modelHarness(model: Model, on: OnConfig | readonly OnConfig[]) {
  return openHarness({
    store: memoryStore(),
    model,
    executables: [],
    on,
  });
}

const redactCompleted: NonNullable<OnConfig['aroundModelCall']> = async function* (_ctx, call, next) {
  for await (const event of next(call)) {
    if (event.type === 'execution.completed' && event.producer.kind === 'model') {
      const result = event.result as FinishDecision;
      yield { ...event, result: { ...result, text: redact(result.text!) } };
      continue;
    }

    yield event;
  }
};

describe('aroundModelCall', () => {
  test('a response rewritten in the wrapper is what the event, the result, the log, and the next request carry, and the raw one is nowhere', async () => {
    const calls: SeenCall[] = [];
    const harness = await modelHarness(replyingModel(`your token is ${SECRET}`, calls), { aroundModelCall: redactCompleted });

    const first = await collect(harness.turn({ input: 'what is my token' }).events);
    const sessionId = (first.find((event) => 'sessionId' in event) as { sessionId: string }).sessionId;
    const result = await drain(harness.turn({ input: 'and again', sessionId }));

    const completed = first.find((event) => event.type === 'execution.completed' && event.producer.kind === 'model') as { result: Decision };

    expect(decisionText(completed.result)).toBe(`your token is ${REDACTED}`);
    expect(JSON.stringify((await harness.log.inspect(sessionId)))).not.toContain(SECRET);
    expect(textsOf(calls[1]!.messages).join('|')).toContain(`your token is ${REDACTED}`);
    expect(textsOf(calls[1]!.messages).join('|')).not.toContain(SECRET);
    expect(result.text).not.toContain(SECRET);
  });

  test('a request rewritten in the wrapper is what the model is sent, and the started event carries no text', async () => {
    const calls: SeenCall[] = [];
    const harness = await modelHarness(replyingModel('ok', calls), {
      async *aroundModelCall(_ctx: ExecutionContext, ask: ModelAsk, next) {
        // The wrapper knows the model it wraps: its state is the transcript.
        const state = ask.state as Transcript;
        const messages = state.messages.map((message) => ({ ...message, content: message.content.map((block) => block.type === 'text' ? { ...block, text: redact(block.text) } : block) }));

        yield* next({ ...ask, state: { ...state, messages } });
      },
    });

    const events = await collect(harness.turn({ input: `my token is ${SECRET}` }).events);
    const started = events.find((event) => event.type === 'execution.started' && event.producer.kind === 'model') as { input: unknown };

    expect(textsOf(calls[0]!.messages).join('|')).toContain(REDACTED);
    expect(JSON.stringify(calls[0]!.messages)).not.toContain(SECRET);
    expect(started.input).toEqual({ kind: 'summary', entryCount: 1 });
  });

  test('mapModelText in a wrapper keeps the raw text out of the stream, the result, and the log', async () => {
    const harness = await modelHarness(replyingModel(`your token is ${SECRET}`, []), {
      aroundModelCall: (ctx, call, next) => mapModelText({ message: redact })(next(call), ctx),
    });

    const events = await collect(harness.turn({ input: 'what is my token' }).events);
    const sessionId = (events.find((event) => 'sessionId' in event) as { sessionId: string }).sessionId;
    const streamed = events.flatMap((event) => event.type === 'execution.partial' && event.producer.kind === 'model' ? [event.value] : []);

    expect(streamed).toEqual([`your token is ${REDACTED}`]);
    expect(JSON.stringify(events)).not.toContain(SECRET);
    expect(JSON.stringify((await harness.log.inspect(sessionId)))).not.toContain(SECRET);
  });

  test('afterModelCall observes the rewritten response the loop took', async () => {
    let observed = '';
    const harness = await modelHarness(replyingModel(`token ${SECRET}`, []), {
      aroundModelCall: redactCompleted,
      afterModelCall: (_context, outcome) => { observed = outcome.kind === 'completed' ? decisionText(outcome.decision) : ''; },
    });

    await drain(harness.turn({ input: 'go' }));

    expect(observed).toBe(`token ${REDACTED}`);
  });

  test('registrations nest with the first registered outermost', async () => {
    const order: string[] = [];
    const tracing = (name: string): OnConfig => ({
      async *aroundModelCall(_ctx, call, next) {
        order.push(`${name}:in`);
        yield* next(call);
        order.push(`${name}:out`);
      },
    });

    await drain((await modelHarness(replyingModel('ok', []), [tracing('outer'), tracing('inner')])).turn({ input: 'go' }));

    expect(order).toEqual(['outer:in', 'inner:in', 'inner:out', 'outer:out']);
  });

  test('the wrapper and the model\'s fetch receive the same child context of the call', async () => {
    const calls: SeenCall[] = [];
    let wrapperCtx: ExecutionContext | undefined;
    const harness = await modelHarness(replyingModel('ok', calls), { aroundModelCall: (ctx, call, next) => { wrapperCtx = ctx; return next(call); } });

    const events = await collect(harness.turn({ input: 'go' }).events);
    const root = events.find((event) => event.type === 'execution.started' && event.producer.kind === 'turn')!;
    const started = events.find((event) => event.type === 'execution.started' && event.producer.kind === 'model')!;

    expect(calls[0]!.ctx?.executionId).toBe(wrapperCtx?.executionId);
    expect(calls[0]!.ctx?.executionId).toBe(started.executionId);
    expect(calls[0]!.ctx?.parentExecutionId).toBe(root.executionId);
  });

  const violations: Array<[string, NonNullable<OnConfig['aroundModelCall']>]> = [
    ['emits two terminals', async function* (_ctx, call, next) {
      for await (const event of next(call)) {
        yield event;

        if (isTerminalEvent(event)) {
          yield event;
        }
      }
    }],
    ['emits none', async function* (_ctx, call, next) {
      for await (const event of next(call)) {
        if (!isTerminalEvent(event)) {
          yield event;
        }
      }
    }],
    ['throws', async function* () {
      throw new Error('wrapper bug');
    }],
  ];

  for (const [name, wrapper] of violations) {
    test(`a wrapper that ${name} fails the call with one terminal and a hook error naming it`, async () => {
      const harness = await modelHarness(replyingModel('ok', []), { name: 'tracer', aroundModelCall: wrapper });
      const events = await collect(harness.turn({ input: 'go' }).events);
      const modelStart = events.find((event) => event.type === 'execution.started' && event.producer.kind === 'model')!;
      const terminals = events.filter((event) => isTerminalEvent(event) && event.executionId === modelStart.executionId);
      const hookError = events.find((event) => event.type === 'execution.progress' && event.message === 'hook error');

      expect(terminals).toHaveLength(1);
      expect(terminals[0]).toMatchObject({ type: 'execution.failed' });
      expect(hookError).toMatchObject({ executionId: modelStart.executionId, producer: { kind: 'model' }, details: { hookPoint: 'aroundModelCall', registration: 0, name: 'tracer', code: CoreErrors.HOOK_ERROR.code } });
    });
  }
});
