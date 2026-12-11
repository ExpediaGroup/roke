import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { Decision, ExecutionCompletedEvent, ExecutionContext, ModelAsk, OnConfig, RuntimeEvent, SpineEntry } from '../core/index.js';
import type { Message, StreamResult } from './message.js';
import { RokeError, CoreErrors, eventsFor } from '../core/index.js';
import { createExecutable, createSpine } from '../runtime/index.js';
import type { RetryConfig, Spine } from '../runtime/index.js';
import { groupExchanges } from './exchanges.js';
import { messagesOf, transcript } from './transcript.js';
import type { Transcript } from './transcript.js';
import { memoryStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import type { HarnessConfig } from '../harness/index.js';
import { foldModelState, modelAsk } from '../loop/model-call.js';
import { bodiesOf, drain, spineOf, testAsk, testRequest } from '../loop/test-helpers.fixtures.js';
import type { ToolCall } from '../loop/test-helpers.fixtures.js';
import { chatContent } from './chat-content.js';
import { chatContext, chatGuidance } from './chat-data.js';
import { chatModel, chatProvider } from './chat-model.js';
import type { ChatCall, ChatModelOptions, ChatProvider } from './chat-model.js';
import { SYSTEM, playProvider, scriptedProvider } from './chat.fixtures.js';
import { unchanged } from './compaction.js';
import { structuredOutputMessages } from './chat-model.js';
import type { CompactionStrategy } from './compaction.js';
import type { TokenEstimator } from './token-estimator.js';
import type { MessageProjection, WindowPolicy } from './window.js';

const CONTEXT: Message = { role: 'user', content: [{ type: 'text', text: 'hook context' }] };
const kept = createExecutable({ name: 'kept', kind: 'action', description: 'Kept.', schema: z.object({}), execute: () => 'k' });
const dropped = createExecutable({ name: 'dropped', kind: 'action', description: 'Hidden.', schema: z.object({}), execute: () => 'd' });

function textOf(message: Message): string {
  return message.content.flatMap((block) => (block.type === 'text' ? [block.text] : [])).join('');
}

interface Conversation {
  calls: ChatCall[];
  events: RuntimeEvent[];
  transcript: readonly Message[];
  views: ModelAsk[];
}

/** Runs one turn per message through a chat model over a scripted provider; `events` are the last turn's. */
async function converse(
  turns: Array<string | ToolCall[]>,
  messages: readonly string[],
  options: Partial<Omit<ChatModelOptions, 'provider' | 'capacity'>> & { capacity?: number; harness?: Partial<Omit<HarnessConfig, 'store' | 'model'>>; outputSchema?: z.ZodType } = {},
): Promise<Conversation> {
  const calls: ChatCall[] = [];
  const views: ModelAsk[] = [];
  const watching: OnConfig = {
    aroundModelCall(_ctx, view, next) {
      views.push(view);

      return next(view);
    },
  };
  const { harness: harnessOptions, outputSchema, window, capacity, ...chat } = options;
  const provider = scriptedProvider(turns, [], calls);
  const harness = await openHarness({
    store: memoryStore(),
    model: window ? chatModel({ provider, system: SYSTEM, ...chat, window, capacity }) : chatModel({ provider, system: SYSTEM, ...chat }),
    ...harnessOptions,
    on: [watching, ...[harnessOptions?.on ?? []].flat()],
  });
  const sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;
  const events: RuntimeEvent[] = [];

  for (const message of messages) {
    events.length = 0;

    for await (const event of harness.turn({ input: message, sessionId, ownerId: 'u1', outputSchema }).events) {
      events.push(event);
    }
  }

  return { calls, events, transcript: messagesOf((await harness.log.get(sessionId))!.spine), views };
}

describe('chatModel projects the view into one ChatCall', () => {
  const on: OnConfig = {
    beforeExecutableSelection: (ctx) => ({ executables: ctx.executables.filter((tool) => tool.name === 'kept') }),
    beforeModelCall: () => ({ data: [chatContext([CONTEXT])] }),
  };
  /** Every entry, named newest first: the composition sends them in spine order. */
  const reversed: WindowPolicy = (ask) => [...ask.spine()].reverse();

  test('the provider receives the system prompt, the window\'s selection in spine order then the hook context, and the selected tools', async () => {
    const { calls } = await converse(['first answer', 'second answer'], ['first question', 'second question'], { system: 'You plan trips.', window: reversed, harness: { executables: [kept, dropped], on } });
    const second = calls[1]!;

    expect(second.system).toBe('You plan trips.');
    expect(second.messages.map(textOf)).toEqual(['first question', 'first answer', 'second question', 'hook context']);
    expect(second.tools.map((tool) => tool.name)).toEqual(['kept']);
  });

  test('the provider receives the ask\'s listed tools beside the selected ones, every registered tool in registration order', async () => {
    const { calls, views } = await converse(['answer'], ['question'], { harness: { executables: [dropped, kept], on } });

    expect(calls[0]!.listedTools.map((tool) => tool.name)).toEqual(['dropped', 'kept']);
    expect(calls[0]!.listedTools).toBe(views[0]!.listedExecutables);
    expect(calls[0]!.tools.map((tool) => tool.name)).toEqual(['kept']);
  });

  test('a window selects: the previous exchange\'s opening and final reply and the trailing exchange are always sent, what it leaves out is not', async () => {
    const { calls, events } = await converse(['first answer', 'second answer', 'third answer'], ['first question', 'second question', 'third question'], { window: () => [], harness: { on } });

    expect(calls[2]!.messages.map(textOf)).toEqual(['second question', 'second answer', 'third question', 'hook context']);
    expect(events.find((event) => event.type === 'execution.progress' && event.message === 'window applied')).toMatchObject({ details: { window: { selected: 3, of: 5 } } });
  });

  test('a projection is handed the window\'s selection without the hook context, the provider is sent what it returns, and the log keeps what was recorded', async () => {
    const projected: string[][] = [];
    const shouting: MessageProjection = function (messages) {
      projected.push(messages.map(textOf));

      return messages.map((message) => ({ role: message.role, content: [{ type: 'text', text: textOf(message).toUpperCase() }] }));
    };
    const { calls, transcript } = await converse(['first answer', 'second answer', 'third answer'], ['first question', 'second question', 'third question'], { window: () => [], project: shouting, harness: { on } });

    expect(projected[2]).toEqual(['second question', 'second answer', 'third question']);
    expect(calls[2]!.messages.map(textOf)).toEqual(['SECOND QUESTION', 'SECOND ANSWER', 'THIRD QUESTION', 'hook context']);
    expect(transcript.map(textOf)).toEqual(['first question', 'first answer', 'second question', 'second answer', 'third question', 'third answer']);
  });

  test('sends a string system as given, with no execution-environment preamble anywhere in the call', async () => {
    const { calls } = await converse(['first answer', 'second answer'], ['first question', 'second question'], { system: 'You plan trips. Ask before booking.', harness: { executables: [kept], on } });

    expect(calls.map((call) => call.system)).toEqual(['You plan trips. Ask before booking.', 'You plan trips. Ask before booking.']);
    expect(JSON.stringify(calls)).not.toContain('execution-environment');
  });

  test('sends system blocks as given, the same array on every call', async () => {
    const { calls } = await converse(['first answer', 'second answer'], ['first question', 'second question']);

    expect(calls[0]!.system).toBe(SYSTEM);
    expect(calls[1]!.system).toBe(SYSTEM);
  });

  test('declares the identity a session pins its model to', () => {
    expect(chatModel({ provider: scriptedProvider([], []), system: SYSTEM }).identity).toEqual({ id: 'roke.chat', version: 1 });
  });

  test('with no window the provider receives every message, then the hook context', async () => {
    const { calls } = await converse(['first answer', 'second answer'], ['first question', 'second question'], { harness: { executables: [kept, dropped], on } });

    expect(calls[1]!.messages.map(textOf)).toEqual(['first question', 'first answer', 'second question', 'hook context']);
    expect(calls[1]!.system).toEqual([expect.objectContaining({ type: 'text', cache_control: { type: 'ephemeral' } })]);
  });
});

describe('chatModel lays out the hook context by contextPlacement', () => {
  const GUIDANCE: Message = { role: 'user', content: [{ type: 'text', text: 'tool guidance' }] };
  const SCHEMA = z.object({ answer: z.string() });
  const RETRY = { attempt: 1, error: 'no json' };
  const QUESTION: Message = { role: 'user', content: [{ type: 'text', text: 'question' }] };
  const PICTURE: Message = { role: 'user', content: [{ type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'iVBORw0KGgo=' } }] };

  function toolUse(toolUseId: string): Message {
    return { role: 'assistant', content: [{ type: 'tool_use', name: 'kept', toolUseId, input: {} }] };
  }

  function toolResult(toolUseId: string): Message {
    return { role: 'user', content: [{ type: 'tool_result', toolUseId, status: 'success', content: [{ type: 'text', text: `result ${toolUseId}` }] }] };
  }

  function anchorLost(events: readonly RuntimeEvent[]): RuntimeEvent[] {
    return events.filter((event) => event.type === 'execution.progress' && event.message === 'transient anchor lost');
  }

  /** One call over `ask`: what the provider was sent and the events the call streamed. */
  async function callOver(ask: ModelAsk<Transcript>, contextPlacement?: 'tail' | 'turnStart', window?: WindowPolicy): Promise<{ call: ChatCall; events: RuntimeEvent[] }> {
    const calls: ChatCall[] = [];
    const provider = scriptedProvider(['ok'], [], calls);
    const model = window ? chatModel({ provider, system: SYSTEM, window, contextPlacement }) : chatModel({ provider, system: SYSTEM, contextPlacement });
    const events: RuntimeEvent[] = [];

    for await (const event of model.decide(ask, { executionId: 'call-1' })) {
      events.push(event);
    }

    return { call: calls[0]!, events };
  }

  test('by default and under \'tail\', a call is the transcript, then the guidance, the context, the instruction and the retry', async () => {
    const ask = testAsk([QUESTION, toolUse('t1'), toolResult('t1')], { data: [chatGuidance([GUIDANCE]), chatContext([CONTEXT])], outputSchema: SCHEMA, validation: RETRY });
    const [instruction, retry] = structuredOutputMessages(ask);
    const expected = [...ask.state.messages, GUIDANCE, CONTEXT, instruction!, retry!];

    expect((await callOver(ask)).call.messages).toEqual(expected);
    expect((await callOver(ask, 'tail')).call.messages).toEqual(expected);
  });

  test('under \'turnStart\', the instruction then the context follow the turn\'s last user text, and the guidance and the retry stay at the tail', async () => {
    const ask = testAsk([QUESTION, toolUse('t1'), toolResult('t1')], { data: [chatGuidance([GUIDANCE]), chatContext([CONTEXT])], outputSchema: SCHEMA, validation: RETRY });
    const [instruction, retry] = structuredOutputMessages(ask);
    const [question, decision, answer] = ask.state.messages;
    const { call, events } = await callOver(ask, 'turnStart');

    expect(call.messages).toEqual([question!, instruction!, CONTEXT, decision!, answer!, GUIDANCE, retry!]);
    expect(anchorLost(events)).toEqual([]);
  });

  test('under \'turnStart\', each call of a turn starts with every message of the call before it; under \'tail\' the second does not', async () => {
    const on: OnConfig = { beforeModelCall: () => ({ data: [chatContext([CONTEXT])] }) };
    const turns: Array<string | ToolCall[]> = [[{ name: 'kept', toolUseId: 't1', input: {} }], [{ name: 'kept', toolUseId: 't2', input: {} }], '```json\n{"answer":"ok"}\n```'];
    const turnStart = await converse(turns, ['question'], { contextPlacement: 'turnStart', outputSchema: SCHEMA, harness: { executables: [kept], on } });
    const tail = await converse(turns, ['question'], { outputSchema: SCHEMA, harness: { executables: [kept], on } });

    expect(turnStart.calls).toHaveLength(3);

    for (let i = 1; i < turnStart.calls.length; ++i) {
      const previous = turnStart.calls[i - 1]!.messages;

      expect(turnStart.calls[i]!.messages.slice(0, previous.length)).toEqual([...previous]);
      expect(turnStart.calls[i]!.messages.length).toBeGreaterThan(previous.length);
    }

    expect(tail.calls[1]!.messages.slice(0, tail.calls[0]!.messages.length)).not.toEqual([...tail.calls[0]!.messages]);
  });

  test('a steer mid-turn moves the anchor to the message it joins, after the step\'s results', async () => {
    const calls: ChatCall[] = [];
    const play = scriptedProvider([[{ name: 'kept', toolUseId: 't1', input: {} }], [{ name: 'kept', toolUseId: 't2', input: {} }], 'done'], [], calls);
    let sessionId = '';
    let admitted = false;
    const provider: ChatProvider = async function* (call, ctx) {
      if (!admitted) {
        admitted = true;
        await harness.log.admit(sessionId, { requestId: 's1', input: { kind: 'input', input: 'steer s1' }, deliver: 'steer' });
      }

      return yield* play(call, ctx);
    };
    const harness = await openHarness({
      store: memoryStore(),
      model: chatModel({ provider, system: SYSTEM, contextPlacement: 'turnStart' }),
      executables: [kept],
      on: { beforeModelCall: () => ({ data: [chatContext([CONTEXT])] }) },
    });
    sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;
    await harness.log.admit(sessionId, { requestId: 'own', input: { kind: 'input', input: 'go' } });

    expect((await drain(harness.turn({ input: 'go', sessionId, ownerId: 'u1', requestId: 'own' }))).outcome).toBe('success');

    const third = calls[2]!.messages;

    // A tool result's words are inside its block, so `textOf` reads an answer as ''.
    expect(third.map(textOf)).toEqual(['go', '', 'steer s1', 'hook context', '', '']);
    expect(third[2]!.content.map((block) => block.type)).toEqual(['tool_result', 'text']);
    expect(calls[0]!.messages.map(textOf)).toEqual(['go', 'hook context']);
  });

  test('a user-side compaction summary is an anchor: after a compaction the context follows the summary', async () => {
    const spine = createSpine();

    for (const message of [QUESTION, toolUse('t1'), toolResult('t1')]) {
      for (const body of bodiesOf(message)) {
        spine.append(body);
      }
    }

    const [opening, decision] = spine.entries;

    spine.compaction({ drop: [opening!.id], insert: [{ before: decision!.id, summaries: [{ body: 'earlier, a question' }] }] }, 'test');

    const ask = modelAsk({ state: foldModelState(transcript, testRequest, spine.entries), executables: [], listedExecutables: [], data: [chatContext([CONTEXT])], iteration: 2 });
    const { call, events } = await callOver(ask, 'turnStart');

    expect(call.messages.map(textOf)).toEqual(['earlier, a question', 'hook context', '', '']);
    expect(call.messages.map((message) => message.role)).toEqual(['user', 'user', 'assistant', 'user']);
    expect(anchorLost(events)).toEqual([]);
  });

  test('a call with no user text is built as \'tail\' and carries one \'transient anchor lost\' among its prefix events, beside the window\'s', async () => {
    const messages = [PICTURE, toolUse('t1'), toolResult('t1')];
    const ask = testAsk(messages, { data: [chatGuidance([GUIDANCE]), chatContext([CONTEXT])] });
    const windowedAsk: ModelAsk<Transcript> = { ...ask, spine: () => spineOf(messages).entries };
    const unwindowed = await callOver(ask, 'turnStart');
    const windowed = await callOver(windowedAsk, 'turnStart', (current) => current.spine());
    const callEvents = (events: readonly RuntimeEvent[]) => events.filter((event) => event.executionId === 'call-1').map((event) => (event.type === 'execution.progress' ? event.message : event.type));

    expect(unwindowed.call.messages).toEqual([...ask.state.messages, GUIDANCE, CONTEXT]);
    expect(windowed.call.messages).toEqual(unwindowed.call.messages);
    expect(anchorLost(unwindowed.events)).toEqual([expect.objectContaining({ producer: expect.objectContaining({ kind: 'model', name: 'chat' }) })]);
    expect(callEvents(unwindowed.events).slice(0, 2)).toEqual(['execution.started', 'transient anchor lost']);
    expect(callEvents(windowed.events).slice(0, 3)).toEqual(['execution.started', 'window applied', 'transient anchor lost']);
    expect(anchorLost((await callOver(ask, 'tail')).events)).toEqual([]);

    const anchoredMessages = [QUESTION, toolUse('t1'), toolResult('t1')];
    const anchored: ModelAsk<Transcript> = { ...testAsk(anchoredMessages, { data: [chatContext([CONTEXT])] }), spine: () => spineOf(anchoredMessages).entries };

    expect(anchorLost((await callOver(anchored, 'turnStart', (current) => current.spine())).events)).toEqual([]);
  });
});

describe('chatModel\'s stream', () => {
  test('a consumer that stops early closes the provider\'s stream, with a window set', async () => {
    let closed = false;
    const provider: ChatProvider = async function* (_call, ctx) {
      const emit = eventsFor(ctx.executionId, { id: 'model:raw', kind: 'model', name: 'raw' });

      try {
        yield emit.started();

        for (let i = 0; i < 3; ++i) {
          yield emit.partial(`token ${i}`);
        }

        yield emit.completed({ kind: 'finish', text: 'done' } satisfies Decision);
      }
      finally {
        closed = true;
      }
    };
    const model = chatModel({ provider, system: SYSTEM, window: () => [] });
    const seen: string[] = [];

    for await (const event of model.decide(testAsk([{ role: 'user', content: [{ type: 'text', text: 'hi' }] }]), { executionId: 'call-1' })) {
      seen.push(event.type);

      if (event.type === 'execution.partial') {
        break;
      }
    }

    expect(seen).toEqual(['execution.started', 'execution.progress', 'execution.partial']);
    expect(closed).toBe(true);
  });
});

describe('chatModel\'s input', () => {
  test('a tagged input holding a block chat cannot send is refused before the turn records anything', async () => {
    const calls: ChatCall[] = [];
    const harness = await openHarness({ store: memoryStore(), model: chatModel({ provider: scriptedProvider(['never'], [], calls), system: SYSTEM }) });

    const result = await drain(harness.turn({ input: { kind: 'chat.content', blocks: [{ type: 'video', source: 'x' }] }, ownerId: 'u1' }));

    expect(result.error?.code).toBe(CoreErrors.INPUT_SCHEMA_INVALID.code);
    expect(calls).toEqual([]);
    expect((await harness.log.listByOwner('u1')).sessions).toEqual([]);
  });
});

describe('chatModel\'s decision body', () => {
  test('a provider\'s decision whose body is not chat\'s layout fails the call, and nothing of it is recorded', async () => {
    const provider: ChatProvider = async function* (_call, ctx) {
      const emit = eventsFor(ctx.executionId, { id: 'model:raw', kind: 'model', name: 'raw' });

      yield emit.started();
      yield emit.completed({ kind: 'finish', text: 'done', body: { tenant: 'acme' } as never } satisfies Decision);
    };
    const harness = await openHarness({ store: memoryStore(), model: chatModel({ provider, system: SYSTEM }) });

    const result = await drain(harness.turn({ input: 'go', ownerId: 'u1' }));

    expect(result.error?.code).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
    expect((await harness.log.inspect(result.sessionId))!.entries.map((entry) => entry.kind)).toEqual(['opening']);
  });
});

describe('chatModel under a retry', () => {
  /** A provider whose first call fails retryably right after its start, and whose later calls answer. */
  function failsOnce(): { provider: ChatProvider; calls: () => number } {
    let calls = 0;
    const provider = playProvider(async function* (): AsyncGenerator<never, StreamResult> {
      if (++calls === 1) {
        throw new RokeError('503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
      }

      return { message: { role: 'assistant', content: [{ type: 'text', text: 'ok' }] }, stopReason: 'end_turn' };
    });

    return { provider, calls: () => calls };
  }

  async function turnEvents(provider: ChatProvider, retry?: RetryConfig): Promise<RuntimeEvent[]> {
    const harness = await openHarness({ store: memoryStore(), model: chatModel({ provider, system: SYSTEM, window: () => [] }), ...(retry ? { loopConfig: { retry } } : {}) });
    const sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;
    const events: RuntimeEvent[] = [];

    for await (const event of harness.turn({ input: 'hello', sessionId, ownerId: 'u1' }).events) {
      events.push(event);
    }

    return events;
  }

  test('a call whose first attempt fails retryably after the window is retried, and the stream shows the window once, from the attempt that counted', async () => {
    const { provider, calls } = failsOnce();
    const events = await turnEvents(provider, { maxRetries: 1, baseDelayMs: 1, jitter: false });
    const applied = events.filter((event) => event.type === 'execution.progress' && event.message === 'window applied');

    expect(calls()).toBe(2);
    expect(applied).toHaveLength(1);
    expect(events.some((event) => event.type === 'execution.completed' && event.executionId === applied[0]!.executionId)).toBe(true);
  });

  test('with no retries, a call that fails retryably right after its start shows its window progress before the failure', async () => {
    const { provider } = failsOnce();
    const events = await turnEvents(provider);
    const appliedId = events.find((event) => event.type === 'execution.progress' && event.message === 'window applied')?.executionId;
    const types = events.filter((event) => event.executionId === appliedId).map((event) => event.type);

    expect(types).toEqual(['execution.started', 'execution.progress', 'execution.failed']);
  });

  test('a call whose retries run out ends in a failed terminal that names its source\'s provider', async () => {
    const provider = chatProvider({
      modelId: 'scripted-1',
      provider: 'p',
      async *streamChat(): AsyncGenerator<never, StreamResult> {
        throw new RokeError('503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
      },
    });
    const events = await turnEvents(provider, { maxRetries: 1, baseDelayMs: 1, jitter: false });
    const failed = events.filter((event) => event.type === 'execution.failed' && event.producer.kind === 'model');

    expect(failed).toHaveLength(1);
    expect(failed[0]!.producer).toMatchObject({ name: 'scripted-1', provider: 'p' });
  });
});

describe('chatModel under an output schema', () => {
  const schema = z.object({ answer: z.string() });
  const valid = '```json\n{"answer":"ok"}\n```';

  test('a text finish holding fenced JSON settles with that value as structured', async () => {
    const harness = await openHarness({ store: memoryStore(), model: chatModel({ provider: scriptedProvider([valid], []), system: SYSTEM }) });
    const turn = harness.turn({ input: 'go', ownerId: 'u1', outputSchema: schema });

    for await (const event of turn.events) {
      void event;
    }

    expect(await turn.result).toMatchObject({ outcome: 'success', structured: { answer: 'ok' } });
  });

  test('an invalid reply is retried: the event fires, the next view and call carry the failure, and the transcript holds neither the attempt nor any instruction', async () => {
    const { calls, events, transcript, views } = await converse(['```json\n{"answer":1}\n```', valid], ['go'], { outputSchema: schema });
    const [first, second] = calls as [ChatCall, ChatCall];

    expect(events.filter((event) => event.type === 'execution.progress' && event.message === 'structured output validation failed')).toHaveLength(1);
    expect(views[1]!.validation).toEqual({ attempt: 1, error: expect.stringContaining('answer') });
    expect(first.messages.map(textOf)).toEqual(['go', expect.stringContaining('Respond with valid JSON matching this schema')]);
    expect(second.messages.map(textOf)).toEqual(['go', expect.stringContaining('Respond with valid JSON matching this schema'), expect.stringContaining('Structured output validation failed: ')]);
    expect(transcript.map(textOf)).toEqual(['go', valid]);
  });

  test('a reply with no JSON in it carries no structured, and the kernel asks again', async () => {
    const { calls, views } = await converse(['no json here', valid], ['go'], { outputSchema: schema });

    expect(calls).toHaveLength(2);
    expect(views[1]!.validation?.error).toBe('No structured output found in the response');
  });

  test('an unclosed fence before a long run of whitespace is no structured output, found in linear time', async () => {
    const { calls, views } = await converse([`\`\`\`json${' '.repeat(200 * 1024)}`, valid], ['go'], { outputSchema: schema });

    expect(calls).toHaveLength(2);
    expect(views[1]!.validation?.error).toBe('No structured output found in the response');
  });

  test('the first json fence is the one read, up to the next closing fence', async () => {
    const { calls } = await converse(['Here:\n```json\n{"answer":"ok"}\n```\nand ```json\n{"answer":2}\n```'], ['go'], { outputSchema: schema });

    expect(calls).toHaveLength(1);
  });
});

describe('chatModel counts what a call carries beside the transcript', () => {
  const on: OnConfig = { beforeModelCall: () => ({ data: [chatContext([CONTEXT])] }) };
  const perMessage: TokenEstimator = (messages) => messages.length * 100;

  test('two calls count the system once, at construction, each tool spec and the instruction once, and the hook context on each call', async () => {
    const handed: string[] = [];
    const counting: TokenEstimator = (messages) => {
      handed.push(...messages.map(textOf));

      return messages.length;
    };
    const model = chatModel({ provider: scriptedProvider([[{ name: 'kept', toolUseId: 't1', input: {} }], '```json\n{"answer":"ok"}\n```'], []), system: 'You plan trips.', window: () => [], capacity: 1_000_000, estimateTokens: counting });

    expect(handed).toEqual(['You plan trips.']);

    const harness = await openHarness({ store: memoryStore(), model, executables: [kept, dropped], on });
    const result = await drain(harness.turn({ input: 'go', ownerId: 'u1', outputSchema: z.object({ answer: z.string() }) }));
    const counted = (prefix: string) => handed.filter((text) => text.startsWith(prefix)).length;

    expect(result.outcome).toBe('success');
    expect(counted('You plan trips.')).toBe(1);
    expect(counted('kept\n')).toBe(1);
    expect(counted('dropped\n')).toBe(1);
    expect(counted('Respond with valid JSON')).toBe(1);
    expect(counted('hook context')).toBe(2);
  });

  test('compaction\'s estimate counts the system at a fresh transcript, and within a turn the last call\'s tools and hook context, never carried to the next turn', async () => {
    const seen: Array<{ trigger: string; current: number }> = [];
    const observing: CompactionStrategy = {
      compact(context) {
        seen.push({ trigger: context.trigger, current: context.occupancy.current });

        return unchanged(context);
      },
    };
    const model = chatModel({ provider: scriptedProvider([[{ name: 'kept', toolUseId: 't1', input: {} }], 'first answer', 'second answer'], []), system: 'You plan trips.', compaction: { strategy: observing }, estimateTokens: perMessage });
    const harness = await openHarness({ store: memoryStore(), model, executables: [kept, dropped], on });
    const sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;

    await drain(harness.turn({ input: 'first question', sessionId, ownerId: 'u1' }));
    await drain(harness.turn({ input: 'second question', sessionId, ownerId: 'u1' }));

    // 100 a message; the system 100; once a call is built over the transcript, its two tools 200 and its hook context 100.
    expect(seen).toEqual([
      { trigger: 'turn-entry', current: 100 * 0 + 100 },
      { trigger: 'in-loop', current: 100 * 1 + 100 },
      { trigger: 'in-loop', current: 100 * 3 + 100 + 200 + 100 },
      { trigger: 'turn-entry', current: 100 * 4 + 100 },
      { trigger: 'in-loop', current: 100 * 5 + 100 },
    ]);
  });

  test('compaction\'s occupancy is the same whether the context sits at the tail or after the turn\'s last user text', async () => {
    const guiding = createExecutable({ name: 'guiding', kind: 'action', description: 'Guides.', schema: z.object({}), transientData: [chatGuidance([{ role: 'user', content: [{ type: 'text', text: 'tool guidance' }] }])], execute: () => 'g' });

    async function occupancyUnder(contextPlacement: 'tail' | 'turnStart'): Promise<number[]> {
      const seen: number[] = [];
      const observing: CompactionStrategy = {
        compact(context) {
          seen.push(context.occupancy.current);

          return unchanged(context);
        },
      };
      const provider = scriptedProvider([[{ name: 'guiding', toolUseId: 't1', input: {} }], [{ name: 'guiding', toolUseId: 't2', input: {} }], '```json\n{"answer":"ok"}\n```'], []);
      const model = chatModel({ provider, system: 'You plan trips.', compaction: { strategy: observing }, estimateTokens: perMessage, contextPlacement });
      const harness = await openHarness({ store: memoryStore(), model, executables: [guiding], on });

      await drain(harness.turn({ input: 'go', ownerId: 'u1', outputSchema: z.object({ answer: z.string() }) }));

      return seen;
    }

    const tail = await occupancyUnder('tail');

    expect(tail).toHaveLength(4);
    expect(await occupancyUnder('turnStart')).toEqual(tail);
  });
});

describe('chatModel and beforeModelCall data', () => {
  test('a call is the same with and without hook data: the provider is sent the same call, the window is handed the same budget, compaction sees the same occupancy', async () => {
    const perMessage: TokenEstimator = (messages) => messages.length * 100;

    async function run(on: OnConfig) {
      const calls: ChatCall[] = [];
      const budgets: number[] = [];
      const occupancy: number[] = [];
      const observing: CompactionStrategy = {
        compact(context) {
          occupancy.push(context.occupancy.current);

          return unchanged(context);
        },
      };
      const window: WindowPolicy = function (ask, _ctx, budget) {
        budgets.push(budget!.remaining);

        return ask.spine();
      };
      const provider = scriptedProvider([[{ name: 'kept', toolUseId: 't1', input: {} }], 'answer'], [], calls);
      const model = chatModel({ provider, system: 'You plan trips.', window, capacity: 10_000, compaction: { strategy: observing }, estimateTokens: perMessage });
      const harness = await openHarness({ store: memoryStore(), model, executables: [kept], on });

      await drain(harness.turn({ input: 'go', ownerId: 'u1' }));

      return { calls, budgets, occupancy };
    }

    const without = await run({ beforeModelCall: () => ({ data: [chatContext([CONTEXT])] }) });
    const withData = await run({ beforeModelCall: () => ({ data: [chatContext([CONTEXT]), { kind: 'note', text: 'never sent' }, 'or counted'] }) });

    expect(without.calls).toHaveLength(2);
    expect(without.budgets).toHaveLength(2);
    expect(without.occupancy.length).toBeGreaterThan(0);
    expect(withData).toEqual(without);
  });
});

describe('chatModel compacts mid-turn', () => {
  test('a strategy that keeps the turn\'s opening and the last exchanges of one long tool-calling turn is applied at each call, and the window stays bounded', async () => {
    const step = createExecutable({ name: 'step', kind: 'action', description: 'Steps.', schema: z.object({ i: z.number() }), execute: () => 'stepped' });
    const keepOpening: CompactionStrategy = {
      compact(context) {
        const exchanges = groupExchanges(context.messages);

        return exchanges.length > 3 ? { messages: [context.messages[0]!, ...exchanges.slice(-2).flat()] } : unchanged(context);
      },
    };
    const calls: ChatCall[] = [];
    const steps = Array.from({ length: 12 }, (_, i): ToolCall[] => [{ name: 'step', toolUseId: `t${i}`, input: { i } }]);
    const model = chatModel({ provider: scriptedProvider([...steps, 'done'], [], calls), system: SYSTEM, compaction: { strategy: keepOpening } });
    const harness = await openHarness({ store: memoryStore(), model, executables: [step] });
    const turn = harness.turn({ input: 'go', ownerId: 'u1' });
    const statuses: string[] = [];

    for await (const event of turn.events) {
      if (event.type === 'execution.progress' && event.details?.kind === 'compaction' && event.details.trigger === 'in-loop') {
        statuses.push(String(event.details.status));
      }
    }

    expect((await turn.result).outcome).toBe('success');
    expect(statuses).toEqual([...Array<string>(4).fill('declined'), ...Array<string>(9).fill('applied')]);
    expect(calls.map((call) => call.messages.length)).toEqual([1, 3, 5, 7, ...Array<number>(9).fill(7)]);
    expect(calls.every((call) => call.messages[0]!.content[0]!.type === 'text' && textOf(call.messages[0]!) === 'go')).toBe(true);
  });
});

describe('chatProvider', () => {
  test('hands streamChat the call and its context as they are, and names the model on the completed event', async () => {
    const message: Message = { role: 'assistant', content: [{ type: 'text', text: 'hello' }] };
    const reply: StreamResult = { message, stopReason: 'end_turn' };
    let seen: unknown;
    let seenCtx: ExecutionContext | undefined;
    const provider = chatProvider({
      modelId: 'scripted-1',
      async *streamChat(call, ctx) {
        seen = call;
        seenCtx = ctx;
        yield { type: 'message_stop', stopReason: 'end_turn' };

        return reply;
      },
    });
    const tools = [{ name: 't', description: 'd', inputSchema: {} }];
    const call: ChatCall = { system: 'be brief', messages: [message], tools, listedTools: tools };
    const callCtx: ExecutionContext = { executionId: 'call-9', parentExecutionId: 'loop-9' };
    const events: RuntimeEvent[] = [];

    for await (const event of provider(call, callCtx)) {
      events.push(event);
    }

    const completed = events.find((event) => event.type === 'execution.completed') as ExecutionCompletedEvent;

    expect(seen).toBe(call);
    expect(seenCtx).toBe(callCtx);
    expect(completed.metadata?.modelId).toBe('scripted-1');
    expect(completed.producer.name).toBe('scripted-1');
  });

  test('a source\'s provider is on the producer of every event of its call', async () => {
    const provider = chatProvider({
      modelId: 'scripted-1',
      provider: 'p',
      async *streamChat() {
        yield { type: 'text_delta', text: 'hi' };

        return { message: { role: 'assistant', content: [{ type: 'text', text: 'hi' }] }, stopReason: 'end_turn' };
      },
    });
    const events: RuntimeEvent[] = [];

    for await (const event of provider({ system: 'be brief', messages: [], tools: [], listedTools: [] }, { executionId: 'call-1' })) {
      events.push(event);
    }

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.partial', 'execution.completed']);
    expect(events.map((event) => event.producer.provider)).toEqual(['p', 'p', 'p']);
  });
});

describe('chatModel sends a session as these messages', () => {
  const PNG = { type: 'base64', media_type: 'image/png', data: 'iVBORw0KGgo=' } as const;

  function session(): Spine {
    const spine = createSpine();
    const earlier = spine.append({ kind: 'entry', entry: 'opening', input: 'earlier question' });
    const earlierAnswer = spine.append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'earlier answer' });
    const opening = spine.append({ kind: 'entry', entry: 'opening', input: chatContent([{ type: 'text', text: 'look at this' }, { type: 'image', source: PNG }]) });

    spine.append({
      kind: 'entry',
      entry: 'decision',
      op: 'act',
      actions: [{ id: 'a', name: 'kept', input: { q: 'a' } }, { id: 'b', name: 'kept', input: { q: 'b' } }],
      body: {
        kind: 'chat.layout',
        blocks: [
          { type: 'thinking', text: 'two lookups' },
          { type: 'text', text: 'first' },
          { type: 'action', index: 0 },
          { type: 'text', text: 'then' },
          { type: 'action', index: 1 },
        ],
      },
    });
    spine.answer({ actionId: 'a', status: 'success', output: 'result a' });
    spine.answer({ actionId: 'b', status: 'success', output: chatContent([{ type: 'text', text: 'result b' }, { type: 'image', source: PNG }]) });
    spine.append({ kind: 'entry', entry: 'opening', steer: true, input: 'steer here' });
    spine.append({ kind: 'entry', entry: 'decision', op: 'act', actions: [{ id: 'c', name: 'gated', input: {} }] });
    spine.answer({ actionId: 'c', status: 'error', output: { code: 'RESUME_REJECTED', message: 'denied' } });
    spine.append({ kind: 'entry', entry: 'opening', resume: true, input: 'approved after all' });
    spine.append({ kind: 'entry', entry: 'decision', op: 'finish', structured: { done: true } });
    spine.compaction({
      drop: [earlier.id, earlierAnswer.id],
      insert: [{
        before: opening.id,
        summaries: [
          { body: { kind: 'chat.summary', side: 'user', blocks: [{ type: 'text', text: 'asked earlier' }], metadata: { strategy: 'golden' } } },
          { body: { kind: 'chat.summary', side: 'assistant', blocks: [{ type: 'text', text: 'answered earlier' }] } },
        ],
      }],
    }, 'golden');
    spine.append({ kind: 'entry', entry: 'opening', input: 'last question' });
    spine.append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'last answer' });

    return spine;
  }

  async function sent(entries: readonly SpineEntry[]): Promise<{ messages: readonly Message[]; state: Transcript }> {
    const calls: ChatCall[] = [];
    const model = chatModel({ provider: scriptedProvider(['ok'], [], calls), system: SYSTEM });
    const state = foldModelState(model, testRequest, entries);
    const ask = modelAsk({ state, executables: [], listedExecutables: [], data: [], iteration: 1 });

    for await (const _event of model.decide(ask, { executionId: 'call-1' })) {
      // The call is what the provider was sent; its events are not this test's.
    }

    return { messages: calls[0]!.messages, state };
  }

  // Written from what the chat model sent before the records stopped holding chat blocks. A change
  // to the records rewrites `session`'s bodies and leaves this alone.
  const GOLDEN: Message[] = [
    { role: 'user', content: [{ type: 'text', text: 'asked earlier' }], metadata: { strategy: 'golden' } },
    { role: 'assistant', content: [{ type: 'text', text: 'answered earlier' }] },
    { role: 'user', content: [{ type: 'text', text: 'look at this' }, { type: 'image', source: PNG }] },
    {
      role: 'assistant',
      content: [
        { type: 'thinking', text: 'two lookups' },
        { type: 'text', text: 'first' },
        { type: 'tool_use', name: 'kept', toolUseId: 'a', input: { q: 'a' } },
        { type: 'text', text: 'then' },
        { type: 'tool_use', name: 'kept', toolUseId: 'b', input: { q: 'b' } },
      ],
    },
    {
      role: 'user',
      content: [
        { type: 'tool_result', toolUseId: 'a', status: 'success', content: [{ type: 'text', text: 'result a' }] },
        { type: 'tool_result', toolUseId: 'b', status: 'success', content: [{ type: 'text', text: 'result b' }, { type: 'image', source: PNG }] },
        { type: 'text', text: 'steer here' },
      ],
    },
    { role: 'assistant', content: [{ type: 'tool_use', name: 'gated', toolUseId: 'c', input: {} }] },
    {
      role: 'user',
      content: [
        { type: 'tool_result', toolUseId: 'c', status: 'error', content: [{ type: 'text', text: 'denied' }] },
        { type: 'text', text: 'approved after all' },
      ],
    },
    { role: 'user', content: [{ type: 'text', text: 'last question' }] },
    { role: 'assistant', content: [{ type: 'text', text: 'last answer' }] },
  ];

  test('a session with thinking, interleaved calls, media, a steer, a resume, a wordless finish and summaries', async () => {
    const { entries } = session();
    const first = await sent(entries);
    const second = await sent(entries);

    expect(first.messages).toEqual(GOLDEN);
    expect(first.state.messages).toHaveLength(GOLDEN.length);
    first.state.messages.forEach((message, i) => {
      expect(second.messages[i]).toBe(message);
    });
  });
});

describe('chatModel shaped stream lifecycle', () => {
  test('emits prefix events even when the provider stream closes immediately with no non-started event', async () => {
    const provider: ChatProvider = async function* (_call, ctx) {
      yield { type: 'execution.started', executionId: ctx.executionId, timestamp: 0, producer: { id: 'model:empty', kind: 'model', name: 'empty' } };
    };
    const model = chatModel({
      provider,
      system: SYSTEM,
      window: () => [],
      capacity: 100,
    });
    const state = foldModelState(model, testRequest, spineOf([{ role: 'user', content: [{ type: 'text', text: 'hi' }] }]).entries);
    const ask = modelAsk({ state, executables: [], listedExecutables: [], data: [], iteration: 1 });
    const events: RuntimeEvent[] = [];

    for await (const event of model.decide(ask, { executionId: 'call-1' })) {
      events.push(event);
    }

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.progress']);
  });

  test('return() clears queued prefix events so subsequent next() returns done', async () => {
    const provider: ChatProvider = async function* (_call, ctx) {
      const producer = { id: 'model:early', kind: 'model' as const, name: 'early' };
      yield { type: 'execution.started', executionId: ctx.executionId, timestamp: 0, producer };
      yield { type: 'execution.partial', executionId: ctx.executionId, timestamp: 0, producer, value: 'hello' };
    };
    const model = chatModel({
      provider,
      system: SYSTEM,
      window: () => [],
      capacity: 100,
      contextPlacement: 'turnStart',
    });
    const state = foldModelState(model, testRequest, spineOf([{ role: 'user', content: [{ type: 'text', text: 'hi' }] }]).entries);
    const ask = modelAsk({ state, executables: [], listedExecutables: [], data: [chatContext([CONTEXT])], iteration: 1 });
    const iterator = model.decide(ask, { executionId: 'call-1' })[Symbol.asyncIterator]();

    // First pull yields execution.started; second yields first prefix event and queues the second prefix event + partial.
    const first = await iterator.next();
    expect(first.done).toBe(false);
    const second = await iterator.next();
    expect(second.done).toBe(false);
    expect(second.value.type).toBe('execution.progress');

    await iterator.return?.();
    const afterReturn = await iterator.next();
    expect(afterReturn.done).toBe(true);
  });
});
