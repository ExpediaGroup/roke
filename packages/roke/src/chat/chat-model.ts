/**
 * Copyright 2026 Expedia, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { z } from 'zod';
import type { ZodType } from 'zod';
import type {
  Decision,
  ExecutionContext,
  JsonObject,
  Model,
  ModelAsk,
  ModelIdentity,
  Process,
  ProducerRef,
  RuntimeEvent,
  ExecutableSpec,
} from '../core/index.js';
import type { Message, StreamResult, SystemContentBlock } from './message.js';
import type { ModelStreamEvent } from './stream-event.js';
import { eventsFor } from '../core/index.js';
import { chatInput, textBlock } from './chat-content.js';
import { carriedMessages } from './chat-data.js';
import type { CarriedMessages } from './chat-data.js';
import { chatBody, decisionText } from './layout.js';
import type { ChatLayout } from './layout.js';
import { adaptModelStream } from './model-adapter.js';
import type { ChatDetail } from './model-adapter.js';
import { compactTranscript, noteCall, notePrompt } from './compaction.js';
import type { ChatCompactionOptions, CompactionCost } from './compaction.js';
import { estimateMessageTokens } from './token-estimator.js';
import type { TokenEstimator } from './token-estimator.js';
import { chatIndex, transcript } from './transcript.js';
import type { Transcript } from './transcript.js';
import { projectWindow } from './window.js';
import type { MessageProjection, WindowPolicy, WindowSizing } from './window.js';

const JSON_FENCE_OPEN = '```json';
const FENCE_CLOSE = '```';

// A scan, not a regex: a lazy match after `\s*` is quadratic on an unclosed fence, and the text is
// the model's, which a prompt injection can steer.
function fencedJson(text: string): string | undefined {
  const open = text.indexOf(JSON_FENCE_OPEN);

  if (open === -1) {
    return undefined;
  }

  const start = open + JSON_FENCE_OPEN.length;
  const close = text.indexOf(FENCE_CLOSE, start);

  return close === -1 ? undefined : text.slice(start, close);
}

function extractJson(text: string): unknown | undefined {
  const fenced = fencedJson(text);

  if (fenced !== undefined) {
    try {
      return JSON.parse(fenced);
    }
    catch {
      // A fence that does not parse falls through to the whole text.
    }
  }

  try {
    return JSON.parse(text.trim());
  }
  catch {
    return undefined;
  }
}

function userText(text: string): Message {
  return { role: 'user', content: [textBlock(text)] };
}

// Rendering a schema as JSON Schema is costly, and a turn asks with it on every call.
const instructions = new WeakMap<ZodType, Message>();

function schemaInstruction(schema: ZodType): Message {
  let instruction = instructions.get(schema);

  if (!instruction) {
    instruction = userText(`Respond with valid JSON matching this schema:\n\`\`\`json\n${JSON.stringify(z.toJSONSchema(schema), null, 2)}\n\`\`\`\nWrap your JSON response in a \`\`\`json code fence.`);
    instructions.set(schema, instruction);
  }

  return instruction;
}

export function structuredOutputMessages(ask: Pick<ModelAsk, 'outputSchema' | 'validation'>): Message[] {
  if (!ask.outputSchema) {
    return [];
  }

  const instruction = schemaInstruction(ask.outputSchema);

  if (!ask.validation) {
    return [instruction];
  }

  return [instruction, userText(`Structured output validation failed: ${ask.validation.error}. Please fix your response and try again.`)];
}

export interface ChatCall {
  readonly system: string | SystemContentBlock[];
  readonly messages: readonly Message[];
  /** What the model may call this call: `ModelAsk.executables`. */
  readonly tools: readonly ExecutableSpec[];
  /**
   * `ModelAsk.listedExecutables`: every registered executable, the same array on every call, so a source that
   * sends it as the wire tools and names `tools` as the allowed subset keeps its prompt prefix
   * stable. The window counts `tools` only, so a source that sends this sizes `capacity` for the
   * full list.
   */
  readonly listedTools: readonly ExecutableSpec[];
}

/** A decision's `body` is chat's layout: `chatModel` refuses any other with `invalid-decision`. */
export type ChatProvider<D extends JsonObject = JsonObject> = Process<ChatCall, Decision<D, ChatLayout>>;

/** The call's arrays are the chat model's, read-only: a source that needs to edit one copies it. */
export interface ChatSource {
  readonly modelId: string;
  /** Who serves `modelId`, as you name it: on the producer of every event of each call. Unset, the producer names none. */
  readonly provider?: string;
  /** `ctx.signal` is the one way the call is aborted. */
  streamChat(call: ChatCall, ctx: ExecutionContext): AsyncGenerator<ModelStreamEvent, StreamResult>;
}

/** Classifying a thrown error as retryable stays in the source; this knows no provider and does no I/O. */
export function chatProvider(source: ChatSource): ChatProvider<ChatDetail> {
  return function (call, ctx) {
    return adaptModelStream(source.streamChat(call, ctx), ctx, { modelName: source.modelId, modelId: source.modelId, provider: source.provider });
  };
}

interface ChatModelBase<D extends JsonObject = JsonObject> {
  readonly provider: ChatProvider<D>;
  /** Sent on every call as given. `systemPrompt(text)` is Roke's default, your text after its preamble; any string or blocks is yours. */
  readonly system: ChatCall['system'];
  /** Applied to the transcript a call sends, after the window and before the call's guidance and context (`chatGuidance`, `chatContext` on `ask.data`). */
  readonly project?: MessageProjection;
  /**
   * Where the call's context (`chatContext` on `ask.data`) and the output-schema instruction sit.
   * `'tail'`, the default: after the transcript and the guidance (`chatGuidance`). `'turnStart'`: right after the anchor, the last user message of the
   * projected transcript holding text, so each call of a turn starts with the previous call's
   * messages up to its guidance and any retry, and a provider's prefix cache keeps hitting;
   * the guidance and a validation retry's message stay at the tail. A call with no anchor is built as `'tail'` and carries a
   * `'transient anchor lost'` progress event. A hook whose context changes per call (a clock) loses
   * the cache from the anchor on under `'turnStart'`, and costs only its own bytes under `'tail'`.
   */
  readonly contextPlacement?: ContextPlacement;
  /** Unset, the model never compacts. */
  readonly compaction?: ChatCompactionOptions;
  /**
   * The one measure this model counts tokens by: the window's budget and compaction's occupancy.
   * Default `estimateMessageTokens`, which over-counts so a limit fires early rather than late.
   * Unread with neither `capacity` nor `compaction`.
   */
  readonly estimateTokens?: TokenEstimator;
}

type ContextPlacement = 'tail' | 'turnStart';

/** `capacity` is the window's: the policy is what spends it, so it needs `window`. */
export type ChatModelOptions<D extends JsonObject = JsonObject> = ChatModelBase<D> & (
  | {
    /**
     * Picks, on each call, which spine entries it sends; the composition adds what a valid call needs
     * (see `WindowPolicy`), and `'window applied'` counts the entries it could not resolve (`unknown`)
     * and the user messages it added (`added`). A policy that throws fails the call. Compaction changes
     * what is persisted; the window only what is sent.
     */
    readonly window: WindowPolicy;
    /**
     * Input tokens one call may hold: the provider's context window less your `max_tokens`. The
     * policy is handed what is left of it as `WindowBudget`; a call estimated over it is sent and
     * warned. The policy is what spends it, so it needs `window`.
     */
    readonly capacity?: number;
  }
  | { readonly window?: undefined; readonly capacity?: undefined }
);

function withStructured(event: RuntimeEvent, executionId: string): RuntimeEvent {
  if (event.type !== 'execution.completed' || event.executionId !== executionId) {
    return event;
  }

  const decision = event.result as Decision;

  if (decision.kind !== 'finish' || decision.partial || decision.structured !== undefined) {
    return event;
  }

  const structured = extractJson(decisionText(decision));

  return structured === undefined ? event : { ...event, result: { ...decision, structured } };
}

interface Projected {
  readonly events: AsyncIterable<RuntimeEvent>;
  /** The window's and the layout's events, placed after the call's start and ahead of its first other event. */
  readonly prefix: readonly RuntimeEvent[];
}

interface Shaping {
  readonly executionId: string;
  readonly structured: boolean;
  /** The transcript the call was asked over, whose prompt its reported usage measures. */
  readonly measured?: Transcript;
}

function measure(event: RuntimeEvent, executionId: string, state: Transcript): void {
  const usage = event.type === 'execution.completed' && event.executionId === executionId ? event.metadata?.usage : undefined;

  if (usage) {
    notePrompt(state, usage);
  }
}

/**
 * The projection runs on the first pull, so a call never pulled opens no provider.
 * Hand-written rather than a generator because every streamed token passes it.
 */
function shaped(open: () => Projected | Promise<Projected>, shaping: Shaping): AsyncIterableIterator<RuntimeEvent> {
  const { executionId, structured, measured } = shaping;
  let source: AsyncIterator<RuntimeEvent> | undefined;
  let prefix: readonly RuntimeEvent[] = [];
  let queued: RuntimeEvent[] = [];
  let placed = false;
  let closed = false;

  function mapped(result: IteratorResult<RuntimeEvent>): IteratorResult<RuntimeEvent> {
    if (result.done) {
      return result;
    }

    if (measured) {
      measure(result.value, executionId, measured);
    }

    return structured ? { done: false, value: withStructured(result.value, executionId) } : result;
  }

  function pull(from: AsyncIterator<RuntimeEvent>): Promise<IteratorResult<RuntimeEvent>> {
    return structured || measured ? from.next().then(mapped) : from.next();
  }

  async function place(): Promise<IteratorResult<RuntimeEvent>> {
    if (!source) {
      const projected = await open();
      source = projected.events[Symbol.asyncIterator]();
      prefix = projected.prefix;
      placed = prefix.length === 0;
    }

    const result = await pull(source);

    if (result.done) {
      if (!placed && prefix.length > 0) {
        placed = true;
        closed = true;
        queued = prefix.slice(1);

        return { done: false, value: prefix[0]! };
      }

      closed = true;

      return result;
    }

    if (placed || result.value.executionId !== executionId || result.value.type === 'execution.started') {
      return result;
    }

    placed = true;
    queued = [...prefix.slice(1), result.value];

    return { done: false, value: prefix[0]! };
  }

  return {
    next() {
      if (queued.length > 0) {
        return Promise.resolve({ done: false, value: queued.shift()! });
      }

      if (closed) {
        return Promise.resolve({ done: true, value: undefined });
      }

      return placed && source ? pull(source) : place();
    },
    return(value?: unknown) {
      queued.length = 0;
      prefix = [];
      placed = true;
      closed = true;

      return source?.return ? source.return(value) : Promise.resolve({ done: true, value });
    },
    throw(error?: unknown) {
      queued.length = 0;
      prefix = [];
      placed = true;
      closed = true;

      return source?.throw ? source.throw(error) : Promise.reject(error);
    },
    [Symbol.asyncIterator]() {
      return this;
    },
  };
}

const CHAT_REF: ProducerRef = { id: 'model:chat', kind: 'model', name: 'chat' };

/** The call and what its layout reports, placed among the call's prefix events. */
interface LaidOut {
  readonly call: ChatCall;
  readonly events: readonly RuntimeEvent[];
}

// Tool results alone are not an anchor: the context would land between a step's answers.
function anchorOf(messages: readonly Message[]): number | undefined {
  for (let i = messages.length - 1; i >= 0; --i) {
    const message = messages[i]!;

    if (message.role === 'user' && message.content.some((block) => block.type === 'text')) {
      return i;
    }
  }

  return undefined;
}

function tailMessages(messages: readonly Message[], carried: CarriedMessages, structuredOutput: readonly Message[]): Message[] {
  return [...messages, ...carried.guidance, ...carried.context, ...structuredOutput];
}

// The instruction moves with the context: it sits on every call of a structured turn. The retry
// and the guidance are one call's, so at the anchor they would break the next call's prefix.
function turnStartMessages(messages: readonly Message[], anchor: number, carried: CarriedMessages, structuredOutput: readonly Message[]): Message[] {
  const result: Message[] = [];

  for (let i = 0; i <= anchor; ++i) {
    result.push(messages[i]!);
  }

  if (structuredOutput.length > 0) {
    result.push(structuredOutput[0]!);
  }

  for (let i = 0; i < carried.context.length; ++i) {
    result.push(carried.context[i]!);
  }

  for (let i = anchor + 1; i < messages.length; ++i) {
    result.push(messages[i]!);
  }

  for (let i = 0; i < carried.guidance.length; ++i) {
    result.push(carried.guidance[i]!);
  }

  for (let i = 1; i < structuredOutput.length; ++i) {
    result.push(structuredOutput[i]!);
  }

  return result;
}

// A copy: the transcript grows in place after the call, and a provider may keep what it was sent.
// Of `ask.data` only the values chat tagged are sent and counted; the rest is another model's.
function chatCall(system: ChatCall['system'], messages: readonly Message[], ask: ModelAsk, carried: CarriedMessages, structuredOutput: readonly Message[], placement: ContextPlacement, ctx: ExecutionContext): LaidOut {
  function call(sent: Message[]): ChatCall {
    return { system, messages: sent, tools: ask.executables, listedTools: ask.listedExecutables };
  }

  if (placement === 'tail') {
    return { call: call(tailMessages(messages, carried, structuredOutput)), events: [] };
  }

  const anchor = anchorOf(messages);

  if (anchor === undefined) {
    return { call: call(tailMessages(messages, carried, structuredOutput)), events: [eventsFor(ctx.executionId, CHAT_REF).progress('transient anchor lost')] };
  }

  return { call: call(turnStartMessages(messages, anchor, carried, structuredOutput)), events: [] };
}

// Rendered as messages so a consumer's estimator counts them by its own heuristic.
function systemMessage(system: ChatCall['system']): Message {
  return typeof system === 'string' ? userText(system) : { role: 'user', content: system.map((block) => textBlock(block.text)) };
}

function toolMessage(spec: ExecutableSpec): Message {
  return userText(`${spec.name}\n${spec.description}\n${JSON.stringify(spec.inputSchema)}`);
}

/**
 * The system, the tools, the guidance, the context and the structured-output messages of the call,
 * wherever `contextPlacement` puts them.
 */
type CallCost = (tools: readonly ExecutableSpec[], carried: CarriedMessages, structuredOutput: readonly Message[]) => number;

/**
 * Counted once per model: the system by `chatModel`, each tool spec and each schema's instruction
 * here on first sight. The registry keeps its spec objects and the schema memo its instruction, so after a
 * model's first call every lookup hits; the keys are weak, so a model serving every session holds
 * none of them.
 */
function callCost(estimate: TokenEstimator, system: number): CallCost {
  const counted = new WeakMap<ExecutableSpec | Message, number>();

  // A thunk, so a hit renders nothing.
  function countedOnce(key: ExecutableSpec | Message, message: () => Message): number {
    let tokens = counted.get(key);

    if (tokens === undefined) {
      tokens = estimate([message()]);
      counted.set(key, tokens);
    }

    return tokens;
  }

  return function (tools, carried, structuredOutput) {
    let total = system;

    for (const spec of tools) {
      total += countedOnce(spec, () => toolMessage(spec));
    }

    if (carried.guidance.length > 0) {
      total += estimate(carried.guidance);
    }

    if (carried.context.length > 0) {
      total += estimate(carried.context);
    }

    const [instruction, retry] = structuredOutput;

    if (instruction) {
      total += countedOnce(instruction, () => instruction);
    }

    if (retry) {
      total += estimate([retry]);
    }

    return total;
  };
}

function unprojected(messages: readonly Message[]): readonly Message[] {
  return messages;
}

/** What a chat session records is read back by any chat model, whatever its provider. */
const CHAT_IDENTITY: ModelIdentity = { id: 'roke.chat', version: 1 };

export function chatModel<D extends JsonObject = JsonObject>(options: ChatModelOptions<D>): Model<D, Transcript, ChatLayout> {
  const { provider, system, window, capacity, compaction } = options;
  const placement = options.contextPlacement ?? 'tail';
  const project = options.project ?? unprojected;
  const estimate = options.estimateTokens ?? estimateMessageTokens;
  // Counted only for a reader, so a model with neither never calls the estimator.
  const systemTokens = capacity !== undefined || compaction ? estimate([systemMessage(system)]) : 0;
  const fixedOf = callCost(estimate, systemTokens);

  /**
   * Counts what the call carries beside its transcript once, for its readers: noted where the call is
   * built over `ask.state`, so the next consult over that transcript adds it, and returned as the
   * window's sizing when the call is sized over a spine. With neither reader, nothing is counted.
   */
  function noteAndSizeCall(ask: ModelAsk<Transcript>, carried: CarriedMessages, structuredOutput: readonly Message[]): WindowSizing | undefined {
    // Without a spine the window is skipped, and sizes nothing.
    const sized = capacity !== undefined && ask.spine !== undefined;

    if (!sized && !compaction) {
      return undefined;
    }

    const fixed = fixedOf(ask.executables, carried, structuredOutput);

    if (compaction) {
      noteCall(ask.state, fixed);
    }

    return sized ? { capacity, fixed, estimate } : undefined;
  }

  async function windowed(policy: WindowPolicy, ask: ModelAsk<Transcript>, ctx: ExecutionContext): Promise<Projected> {
    const structuredOutput = structuredOutputMessages(ask);
    const carried = carriedMessages(ask.data);
    const selection = await projectWindow(policy, ask, ctx, { project, sizing: noteAndSizeCall(ask, carried, structuredOutput) });
    const laidOut = chatCall(system, selection.messages, ask, carried, structuredOutput, placement, ctx);

    return { events: provider(laidOut.call, ctx), prefix: [...selection.events, ...laidOut.events] };
  }

  const model: Model<D, Transcript, ChatLayout> = {
    identity: CHAT_IDENTITY,
    input: chatInput,
    body: chatBody,
    init: transcript.init,
    evolve: transcript.evolve,
    index: chatIndex,
    decide(ask, ctx) {
      const shaping: Shaping = { executionId: ctx.executionId, structured: ask.outputSchema !== undefined, ...(compaction ? { measured: ask.state } : {}) };

      if (window) {
        return shaped(() => windowed(window, ask, ctx), shaping);
      }

      const structuredOutput = structuredOutputMessages(ask);
      const carried = carriedMessages(ask.data);

      noteAndSizeCall(ask, carried, structuredOutput);

      const laidOut = chatCall(system, project(ask.state.messages), ask, carried, structuredOutput, placement, ctx);
      const events = provider(laidOut.call, ctx);

      if (laidOut.events.length > 0 || shaping.structured || shaping.measured) {
        return shaped(() => ({ events, prefix: laidOut.events }), shaping);
      }

      return events;
    },
  };

  if (!compaction) {
    return model;
  }

  const compactionCost: CompactionCost = { estimate, system: systemTokens };

  return {
    ...model,
    compact(ask, ctx) {
      return compactTranscript(compaction, compactionCost, ask, ctx);
    },
  };
}
