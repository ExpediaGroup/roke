import { z } from 'zod';
import { createExecutable, createSpine } from '../runtime/index.js';
import type { DecisionBody, EntryBody, Spine } from '../runtime/index.js';
import { CoreErrors, eventsFor } from '../core/index.js';
import type { TurnResult, Answer, Decision, Executable, ExecutionContext, ExecutionMetadata, JsonObject, JsonValue, ModelAsk, Process, ProducerRef, RuntimeEvent, SpineEntry, ExecutableSpec, Model, TurnOpening } from '../core/index.js';
import type { ContentBlock, ImageBlock, Message, ModelStreamEvent, StreamResult, TextBlock, ToolResultBlock } from '../chat/index.js';
import type { AppendedRecords, OpenSession, SavedSession, SessionLog, TurnSave } from '../session/index.js';
import { modelAsk } from './model-call.js';
import { foldModelState } from './model-call.js';
import type { AskSource } from './model-call.js';
import { ExecutableRegistry } from './executable-registry.js';
import type { StreamingTurn } from './pipeline.js';
import { adaptModelStream, carriedMessages, chatContent, transcript } from '../chat/index.js';
import { laidOut } from '../chat/layout.js';
import type { ChatCompactionOptions, ChatContentBlock, Transcript } from '../chat/index.js';
import { messageOf, roleOf } from '../chat/transcript.js';
import { compactTranscript } from '../chat/compaction.js';
import type { CompactionCost } from '../chat/compaction.js';
import { MESSAGE_COST } from '../chat/compaction.fixtures.js';

/** Drains a turn's stream and returns its result: what a caller that wants only the result does. */
export async function drain<T, TDetail extends JsonObject>(turn: StreamingTurn<T, TDetail>): Promise<TurnResult<T, TDetail>> {
  for await (const event of turn.events) {
    void event;
  }

  return turn.result;
}

/**
 * Builds a ExecutableRegistry with a `needs_human` handoff tool registered (defer mode:
 * the body runs, then the loop suspends and the resume reply becomes the result).
 * Pass `extra` to include additional mock tools alongside it.
 */
export function createNeedsHumanRegistry(
  extra?: MockTool[],
): ExecutableRegistry {
  const needsHuman = createExecutable({
    name: 'needs_human',
    kind: 'action',
    description: 'Pause and hand off to a human operator.',
    schema: z.object({
      reason: z.string(),
      userMessage: z.string().optional(),
      context: z.string().optional(),
    }),
    suspend: {
      willSuspend(input: unknown) {
        const userMessage = (input as { userMessage?: string }).userMessage
          ?? (input as { reason?: string }).reason
          ?? 'Connecting you to a human';
        return { mode: 'defer' as const, value: userMessage };
      },
    },
    execute: async (_input: unknown) => {
      return (_input as { userMessage?: string }).userMessage ?? (_input as { reason?: string }).reason ?? 'Connecting you to a human';
    },
  });
  return new ExecutableRegistry([needsHuman, ...(extra ?? []).map(mockTool)]);
}

interface MockTool {
  name: string;
  handler: (input: unknown) => unknown;
}

function mockTool(tool: MockTool): Executable {
  return createExecutable({
    name: tool.name,
    kind: 'action',
    description: `Mock ${tool.name}`,
    schema: z.object({}).passthrough(),
    execute: tool.handler,
  });
}

/** Builds a ExecutableRegistry of mock tools, each passing any input to its handler. */
export function createMockRegistry(tools?: MockTool[]): ExecutableRegistry {
  return new ExecutableRegistry((tools ?? []).map(mockTool));
}

export interface ToolCall {
  name: string;
  toolUseId: string;
  input: Record<string, unknown>;
}

/**
 * What a test's chat generator is handed: the transcript followed by the ask's guidance and context,
 * the ask's tools, the ask itself, and the context it runs under (`ctx.signal` aborts it).
 */
export interface ChatParams {
  messages: Message[];
  tools: readonly ExecutableSpec[];
  ask: ModelAsk<Transcript>;
  ctx: ExecutionContext;
}

/** Runs a test's raw chat generator as a transcript model, the way `adaptModelStream` runs a provider's. */
export function chatProcess(play: (params: ChatParams) => AsyncGenerator<ModelStreamEvent, StreamResult>): Model<JsonObject, Transcript> {
  return {
    ...transcript,
    decide(ask, ctx) {
      const carried = carriedMessages(ask.data);
      const chat = play({ messages: [...ask.state.messages, ...carried.guidance, ...carried.context], tools: ask.executables, ask, ctx });

      return adaptModelStream(chat, ctx, { modelName: 'model', modelId: 'model' });
    },
  };
}

/** A chat generator that plays one scripted turn per call: tool calls, or a final text answer. Records the messages each call saw. */
export function scriptedPlay(turns: Array<string | ToolCall[]>, seen: Message[][] = []): (call: { messages: readonly Message[] }) => AsyncGenerator<ModelStreamEvent, StreamResult> {
  let calls = 0;

  return async function* play(call) {
    seen.push(structuredClone([...call.messages]));
    const turn = turns[calls++] ?? 'done';

    if (typeof turn === 'string') {
      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: turn };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: turn }] }, stopReason: 'end_turn' };
    }

    for (const toolCall of turn) {
      yield { type: 'content_block_start', contentType: 'tool_use', name: toolCall.name, toolUseId: toolCall.toolUseId };
      yield { type: 'tool_use_input_delta', input: JSON.stringify(toolCall.input) };
      yield { type: 'content_block_stop' };
    }

    yield { type: 'message_stop', stopReason: 'tool_use' };

    return {
      message: { role: 'assistant', content: turn.map((toolCall) => ({ type: 'tool_use' as const, ...toolCall })) },
      stopReason: 'tool_use',
    };
  };
}

/** A transcript model whose decide is `decide`: the shape a test's hand-written process takes in the model slot. */
export function transcriptModel(decide: Process<ModelAsk<Transcript>, Decision>): Model<JsonObject, Transcript> {
  return { ...transcript, decide };
}

/** Plays one scripted turn per model call over the transcript and the ask's guidance and context. Records what each call saw. */
export function scriptedModel(turns: Array<string | ToolCall[]>, seen: Message[][] = []): Model<JsonObject, Transcript> {
  return chatProcess(scriptedPlay(turns, seen));
}

/** What `chatModel({ compaction })` does for a model whose state is the transcript: the strategy sees the transcript, the kernel gets an op. */
export function withCompaction(model: Model<JsonObject, Transcript>, compaction: ChatCompactionOptions, cost: CompactionCost = MESSAGE_COST): Model<JsonObject, Transcript> {
  return {
    ...model,
    compact(ask, ctx) {
      return compactTranscript(compaction, cost, ask, ctx);
    },
  };
}

export interface DecisionProcessOptions {
  /** Overrides the producer the process labels itself with; the loop stamps kind and parent regardless. */
  producer?: Partial<ProducerRef>;
  metadata?: ExecutionMetadata;
}

/**
 * A hand-written transcript model with no chat in it: one start and one terminal whose result is
 * the `Decision` `decide` returns for the call (counted from 0). Records nothing and keeps no
 * lifecycle beyond that pair, so a test can make it lie about its own identity.
 */
export function decisionProcess(decide: (call: number, ask: ModelAsk<Transcript>) => Decision, options: DecisionProcessOptions = {}): Model<JsonObject, Transcript> {
  let calls = 0;

  return {
    ...transcript,
    async *decide(ask, ctx) {
      const emit = eventsFor(ctx.executionId, { id: 'model:raw', kind: 'model', name: 'raw', parentExecutionId: ctx.parentExecutionId, ...options.producer });

      yield emit.started();
      yield emit.completed(decide(calls++, ask), options.metadata);
    },
  };
}

/** The answer a chat result stands for: one text item is a string output (an error's a coded one), anything else chat's content. */
export function answerOf(block: ToolResultBlock): Answer {
  const [only] = block.content;
  const actionId = block.toolUseId;

  if (block.content.length !== 1 || only!.type !== 'text') {
    return { actionId, status: block.status, output: chatContent(block.content) };
  }

  return { actionId, status: block.status, output: block.status === 'error' ? { code: CoreErrors.UNHANDLED.code, message: only!.text } : only!.text };
}

/** The `code` of an answer the kernel authored. */
export function codeOf(entry: Pick<SpineEntry, 'output'> | Answer): string | undefined {
  const output = entry.output;

  return typeof output === 'object' && output !== null && !Array.isArray(output) && typeof output.code === 'string' ? output.code : undefined;
}

/** What a chat consumer would have sent for `words`: one plain text block as its string, anything else as tagged content. */
export function inputOf(words: readonly (TextBlock | ImageBlock)[]): JsonValue {
  const [only] = words;

  if (words.length === 1 && only!.type === 'text' && only!.provider === undefined) {
    return only!.text;
  }

  return chatContent(words as ChatContentBlock[]);
}

/** A reply's blocks as the loop records them through chat's adapter: its op is whether it holds a call. */
export function decisionBodyOf(content: readonly ContentBlock[]): DecisionBody {
  if (content.some((block) => block.type === 'tool_use')) {
    const { actions, body } = laidOut(content, 'act');

    return { kind: 'entry', entry: 'decision', op: 'act', actions: actions.map((action) => ({ id: action.id!, name: action.name, input: action.input as JsonObject })), ...(body ? { body } : {}) };
  }

  const { text, body } = laidOut(content, 'finish');

  return { kind: 'entry', entry: 'decision', op: 'finish', ...(text ? { text } : {}), ...(body ? { body } : {}) };
}

/**
 * The entries a chat message stands for, as the loop records them: an assistant message is one
 * decision, and a user message one answer per result and then an opening for any words.
 */
export function bodiesOf(message: Message, requestId?: string): EntryBody[] {
  if (message.role === 'assistant') {
    return [decisionBodyOf(message.content)];
  }

  const answers: EntryBody[] = message.content.flatMap((block) => (block.type === 'tool_result' ? [{ kind: 'entry' as const, entry: 'answer' as const, ...answerOf(block) }] : []));
  const words = message.content.filter((block): block is TextBlock | ImageBlock => block.type === 'text' || block.type === 'image');

  return words.length === 0 && answers.length > 0 ? answers : [...answers, { kind: 'entry', entry: 'opening', ...(requestId === undefined ? {} : { requestId }), input: inputOf(words) }];
}

/** A first call's ask over `messages` for a transcript model, with no session log, tools or data. */
export function testAsk(messages: readonly Message[], overrides: Partial<AskSource<Transcript>> = {}): ModelAsk<Transcript> {
  return modelAsk({ state: foldModelState(transcript, testRequest, spineOf(messages).entries), executables: [], listedExecutables: overrides.executables ?? [], data: [], iteration: 1, ...overrides });
}

/** Reads a turn's events until the model starts streaming, which leaves the turn running. */
export async function untilStreaming(events: AsyncIterable<RuntimeEvent>): Promise<void> {
  for await (const event of events) {
    if (event.type === 'execution.partial') {
      return;
    }
  }
}

/** Polls until `condition` holds, failing past `ms` rather than hanging the test. */
export async function until(condition: () => boolean | Promise<boolean>, ms = 3_000): Promise<void> {
  const deadline = performance.now() + ms;

  while (!(await condition())) {
    if (performance.now() > deadline) {
      throw new Error('condition not reached');
    }

    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

/** A bare loop's spine holding `messages`, each appended as the loop would. */
export function spineOf(messages: readonly Message[]): Spine {
  const spine = createSpine();

  for (const message of messages) {
    for (const body of bodiesOf(message)) {
      spine.append(body);
    }
  }

  return spine;
}

/** Appends `messages` through an open, then saves `session` with `options`, as a turn does: a save carries control state, never messages. */
export async function saveWith(log: SessionLog, session: SavedSession, messages: readonly Message[], options?: TurnSave): Promise<AppendedRecords> {
  const open = (await log.open(session.sessionId))!;

  try {
    for (const message of messages) {
      for (const body of bodiesOf(message)) {
        open.writer().append(body);
      }
    }

    return await open.save(session, options);
  }
  finally {
    await open.release();
  }
}

/** The text of every user message's text blocks, in order. */
export function userTexts(messages: readonly Message[]): string[] {
  return messages.flatMap((message) => (message.role === 'user' ? message.content.flatMap((block) => (block.type === 'text' ? [block.text] : [])) : []));
}

export interface Gate {
  /** Settles once `open` is called. */
  readonly opened: Promise<void>;
  open(): void;
}

/** A latch a test's fake waits on until the test opens it. */
export function gate(): Gate {
  let open!: () => void;
  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });

  return { opened, open };
}

export function toolResultsIn(messages: readonly Pick<Message, 'content'>[]): ToolResultBlock[] {
  return messages.flatMap((message) => message.content.filter((block): block is ToolResultBlock => block.type === 'tool_result'));
}

/** Each entry's chat message: what a test that reads a spine as a transcript compares. */
export function messagesIn(entries: readonly SpineEntry[]): Message[] {
  return entries.map((entry) => messageOf(entry) ?? { role: roleOf(entry), content: [] });
}


export interface InterruptedTurnOptions {
  /** The calls the assistant made, in order. */
  calls: ToolCall[];
  /** Calls covered by a `action-intent`: they may have run. The rest never started. */
  intent?: string[];
  /** Calls whose result landed before the crash. */
  settled?: string[];
  /** Tags the user's message as this request's opening, as a turn run for it does. */
  requestId?: string;
}

/**
 * Writes the log a turn leaves when the process dies mid-tool: the user's message, the assistant's
 * calls, an intent for the calls that may have run, and a result for the ones that settled. Returns
 * the assistant message, so a test can assert against the very blocks the loop will anchor on.
 */
export async function writeInterruptedTurn(log: SessionLog, sessionId: string, options: InterruptedTurnOptions): Promise<Message> {
  const user: Message = { role: 'user', content: [{ type: 'text', text: 'go' }] };
  const assistant: Message = { role: 'assistant', content: options.calls.map((call) => ({ type: 'tool_use' as const, ...call })) };
  const open = (await log.open(sessionId))!;
  const writer = open.writer();

  writer.append(bodiesOf(user, options.requestId)[0]!);
  const decision = writer.append(bodiesOf(assistant)[0]!);

  if (options.intent && options.intent.length > 0) {
    writer.actionIntent(decision.id, options.intent);
  }

  for (const toolUseId of options.settled ?? []) {
    writer.answer({ actionId: toolUseId, status: 'success', output: 'settled before the crash' });
  }

  await writer.flush('commit');
  await open.release();
  log.evict(sessionId);

  return assistant;
}

export interface ContinuationOptions {
  /** Calls the resumed turn answered before it died. */
  results: string[];
  /** The calls its next round made, none of them started. */
  calls: ToolCall[];
  /** A user text that opens a new exchange between the results and the calls, tagged with this request. */
  opening?: string;
}

/**
 * Writes what a resumed turn leaves when it dies after its next round committed: a results message,
 * optionally a new exchange's opening, and a new assistant message with calls that never started.
 */
export async function writeContinuation(log: SessionLog, sessionId: string, options: ContinuationOptions): Promise<Message> {
  const open = (await log.open(sessionId))!;
  const writer = open.writer();
  const results: Message = { role: 'user', content: options.results.map((toolUseId) => ({ type: 'tool_result' as const, toolUseId, status: 'success' as const, content: [{ type: 'text' as const, text: 'approved and ran' }] })) };
  const opening = options.opening === undefined ? [] : bodiesOf({ role: 'user', content: [{ type: 'text', text: 'next' }] }, options.opening);
  const assistant: Message = { role: 'assistant', content: options.calls.map((call) => ({ type: 'tool_use' as const, ...call })) };

  for (const body of [...bodiesOf(results), ...opening, ...bodiesOf(assistant)]) {
    writer.append(body);
  }

  await writer.flush('commit');
  await open.release();
  log.evict(sessionId);

  return assistant;
}

/**
 * Routes the save of every open `log` hands out from now through `save`, which is given the open's
 * own: a turn saves through its open, so this is where a test fails, stalls or counts a commit.
 */
export function onTurnSave(log: SessionLog, save: (session: SavedSession, options: TurnSave | undefined, own: OpenSession['save']) => Promise<AppendedRecords>): void {
  const open = log.open.bind(log);
  const openNew = log.openNew.bind(log);

  function routed(opened: OpenSession): OpenSession {
    return { ...opened, save: (session, options) => save(session, options, opened.save) };
  }

  log.open = async (sessionId, options) => {
    const opened = await open(sessionId, options);

    return opened && routed(opened);
  };
  log.openNew = async (harnessId, ownerId, options) => routed(await openNew(harnessId, ownerId, options));
}

export const testSession = { sessionId: 'test-session', ownerId: 'test-user', harnessId: 'test-agent' } as const;

/** The request a loop run in a test opens on. */
export const testRequest: TurnOpening = { kind: 'request', input: null };

