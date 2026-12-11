import type {
  ChatCall,
  Message,
  StreamResult,
  ModelStreamEvent,
  ModelWarningEvent,
  ContentBlock,
  ThinkingBlock,
  StreamStopReason,
  Usage,
  ExecutionContext,
} from '@expediagroup/roke';
import { CoreErrors } from '@expediagroup/roke';
import { buildUsage } from '../utils/usage.js';
import { throwIfNotOk, postModelJson } from '../utils/http-error.js';
import { normalizeSystemPrompt } from '../utils/system-prompt.js';
import { parseToolArgs } from '../utils/tool-args.js';
import { finalizeStream } from '../utils/stream-lifecycle.js';
import { ModelsErrors } from '../errors.js';
import { readSSEMessages, parseSSEData } from '../utils/sse-reader.js';
import { convertMessages, sanitizeToolName } from './serialize.js';
import type { ResponseInputItem } from './serialize.js';
import type { ResponseObject, ResponseToolChoice, ResponseToolDef, ResponseReasoningItem } from './types.js';
import type { FetchFunction } from '../utils/fetch.js';
import { classifyingFetch } from '../utils/fetch.js';
import type { ReasoningConfig } from '../reasoning.js';

/** `provider` carries the opaque `id` and `encrypted_content` that thread the block back under `store:false`. */
function reasoningItemToThinkingBlock(item: ResponseReasoningItem): ThinkingBlock {
  const provider: Record<string, unknown> = { id: item.id };

  if (item.encrypted_content !== undefined) {
    provider.encrypted_content = item.encrypted_content;
  }

  return {
    type: 'thinking',
    text: item.summary?.map((s) => s.text).join('') ?? '',
    provider,
  };
}

export interface ResponsesModelConfig {
  modelId: string;
  /** Who serves the model, named on each call's producer. Unset, none: this adapter serves more than one. */
  provider?: string;
  fetch?: FetchFunction;
  endpoint?: string;
  maxTokens?: number;
  temperature?: number;
  streaming?: boolean;
  reasoning?: ReasoningConfig;
  /**
   * Unset leaves the provider's default. `reasoning` forces `false`, since encrypted reasoning
   * content is only returned then, and rejects an explicit `true`.
   */
  store?: boolean;
  /**
   * Sends `call.listedTools`, every registered tool, on every call and names `call.tools` in
   * `tool_choice`, so narrowing the tools keeps the cached prompt prefix. Size the chat model's
   * `capacity` for the full list: the window counts only `call.tools`.
   */
  sendListedTools?: boolean;
}

interface ResponsesStreamingState {
  contentBlocks: ContentBlock[];
  activeItems: Map<string, { type: 'message' | 'function_call' | 'reasoning'; name?: string; callId?: string; argChunks: string[] }>;
  currentTextParts: string[];
  hasOpenTextBlock: boolean;
  messageStarted: boolean;
  stopReason: StreamStopReason;
  usage: Usage | undefined;
  terminalReason: string | undefined;
}

function resolveStopReason(
  status: string | undefined,
  output: Array<{ type: string }> | undefined,
  incompleteReason: string | undefined,
): StreamStopReason {
  if (status === 'completed') {
    const hasFunctionCall = output?.some((item) => item.type === 'function_call') ?? false;

    if (hasFunctionCall) {
      return 'tool_use';
    }

    return 'end_turn';
  }

  if (status === 'incomplete' && incompleteReason === 'max_output_tokens') {
    return 'max_tokens';
  }

  return 'end_turn';
}

/** An `incomplete` turn other than `max_output_tokens` is authoritative: a tool call it emitted was cut off. */
function incompleteTerminalReason(status: string | undefined, incompleteReason: string | undefined): string | undefined {
  if (status === 'incomplete' && incompleteReason !== 'max_output_tokens') {
    return incompleteReason ?? 'incomplete';
  }

  return undefined;
}

function responseFailedError(error: { code?: string; message?: string } | null | undefined): Error {
  return CoreErrors.MODEL_REQUEST_FAILED.create(
    `Responses API error: ${error?.code ?? 'unknown'} - ${error?.message ?? 'Unknown error'}`,
  );
}

function toolChoiceOf(call: ChatCall): ResponseToolChoice | undefined {
  if (call.tools.length === call.listedTools.length) {
    return undefined;
  }

  // An empty allowed list is no choice the API takes; `none` is what an empty selection means.
  if (call.tools.length === 0) {
    return 'none';
  }

  return { type: 'allowed_tools', mode: 'auto', tools: call.tools.map((tool) => ({ type: 'function', name: sanitizeToolName(tool.name) })) };
}

function mapResponseUsage(usage?: ResponseObject['usage']): Usage | undefined {
  if (!usage) {
    return undefined;
  }

  // `input_tokens` counts the cached prefix; `Usage.inputTokens` does not, so the two are split.
  const cached = usage.input_tokens_details?.cached_tokens ?? 0;

  return buildUsage({
    inputTokens: usage.input_tokens - cached,
    outputTokens: usage.output_tokens,
    cacheReadInputTokens: cached,
  });
}

export class ResponsesModel {
  readonly modelId: string;
  readonly provider: string | undefined;
  private readonly maxTokens: number;
  private readonly temperature: number | undefined;
  private readonly fetchFn: FetchFunction;
  private readonly endpoint: string;
  private readonly hasCustomFetch: boolean;
  private readonly streaming: boolean;
  private readonly reasoning: ReasoningConfig | undefined;
  private readonly store: boolean | undefined;
  private readonly sendListedTools: boolean;
  // Per model lifetime, so media in the history warns once, not every turn.
  private readonly _warnedMessages = new WeakSet<object>();
  // History is append-only, so identity-keyed caching is safe.
  private readonly _convertedCache = new WeakMap<Message, { items: ResponseInputItem[]; warnings: ModelWarningEvent[] }>();

  constructor(config: ResponsesModelConfig) {
    this.modelId = config.modelId;
    this.provider = config.provider;
    this.maxTokens = config.maxTokens ?? 4096;
    this.temperature = config.temperature;
    this.hasCustomFetch = !!config.fetch;
    this.fetchFn = classifyingFetch(config.fetch ?? globalThis.fetch.bind(globalThis));
    this.endpoint = config.endpoint ?? 'https://api.openai.com/v1';
    this.streaming = config.streaming ?? false;
    this.reasoning = config.reasoning?.enabled ? config.reasoning : undefined;
    this.store = config.store;
    this.sendListedTools = config.sendListedTools ?? false;

    if (this.reasoning !== undefined && this.store === true) {
      throw ModelsErrors.MODEL_CONFIG_ERROR.create(
        '[ResponsesModel] `store: true` is incompatible with reasoning — reasoning requires store:false so the API returns encrypted_content for multi-turn continuity',
      );
    }
  }

  async *streamChat(call: ChatCall, ctx: ExecutionContext): AsyncGenerator<ModelStreamEvent, StreamResult> {
    const { body, toolNameMap, serializationWarnings } = this.buildRequestBody(call);

    for (const w of serializationWarnings) {
      yield w;
    }

    if (this.streaming) {
      return yield* this.streamingPath(body, toolNameMap, ctx, ctx.signal);
    }

    return yield* this.nonStreamingPath(body, toolNameMap, ctx, ctx.signal);
  }

  private buildRequestBody(call: ChatCall): { body: Record<string, unknown>; toolNameMap: Map<string, string>; serializationWarnings: ModelWarningEvent[] } {
    const instructions = normalizeSystemPrompt(call.system);

    const { items: input, warnings: serializationWarnings } = convertMessages(call.messages, this._warnedMessages, this._convertedCache);

    const body: Record<string, unknown> = {
      model: this.modelId,
      input,
      instructions,
      max_output_tokens: this.maxTokens,
      stream: this.streaming,
    };

    if (this.temperature !== undefined) {
      body.temperature = this.temperature;
    }

    if (this.reasoning !== undefined) {
      const reasoningParam: Record<string, unknown> = {};

      if (this.reasoning.effort !== undefined) {
        reasoningParam.effort = this.reasoning.effort;
      }

      if (this.reasoning.summary !== undefined) {
        reasoningParam.summary = this.reasoning.summary;
      }

      body.reasoning = reasoningParam;
      body.include = ['reasoning.encrypted_content'];
    }

    const store = this.reasoning !== undefined ? false : this.store;

    if (store !== undefined) {
      body.store = store;
    }

    const toolNameMap = new Map<string, string>();
    const tools = this.sendListedTools ? call.listedTools : call.tools;

    if (tools.length > 0) {
      body.tools = tools.map((t): ResponseToolDef => {
        const safe = sanitizeToolName(t.name);

        if (toolNameMap.has(safe)) {
          throw new Error(
            `[ResponsesModel] Tool name collision: "${t.name}" and "${toolNameMap.get(safe)}" both sanitize to "${safe}"`,
          );
        }
        toolNameMap.set(safe, t.name);

        return {
          type: 'function',
          name: safe,
          description: t.description,
          parameters: t.inputSchema,
        };
      });
    }

    const toolChoice = this.sendListedTools ? toolChoiceOf(call) : undefined;

    if (toolChoice !== undefined) {
      body.tool_choice = toolChoice;
    }

    return { body, toolNameMap, serializationWarnings };
  }

  private async *nonStreamingPath(
    body: Record<string, unknown>,
    toolNameMap: Map<string, string>,
    ctx?: ExecutionContext,
    signal?: AbortSignal,
  ): AsyncGenerator<ModelStreamEvent, StreamResult> {
    const url = this.hasCustomFetch ? 'responses' : `${this.endpoint}/responses`;
    const data = await postModelJson<ResponseObject>(this.fetchFn, url, body, 'Responses', ctx, signal);

    if (data.status === 'failed') {
      throw responseFailedError(data.error);
    }

    const stopReason = resolveStopReason(data.status, data.output, data.incomplete_details?.reason);
    const terminalReason = incompleteTerminalReason(data.status, data.incomplete_details?.reason);
    const usage = mapResponseUsage(data.usage);
    const contentBlocks: ContentBlock[] = [];

    yield { type: 'message_start', role: 'assistant' };

    for (const item of data.output) {
      if (item.type === 'message') {
        for (const part of item.content) {
          if (part.type === 'output_text') {
            const textBlock: ContentBlock = { type: 'text', text: part.text };
            contentBlocks.push(textBlock);

            yield { type: 'content_block_start', contentType: 'text' };
            yield { type: 'text_delta', text: part.text };
            yield { type: 'content_block_stop' };
          }
        }
      }
      else if (item.type === 'function_call') {
        const originalName = toolNameMap.get(item.name) ?? item.name;
        const { input: parsedInput, warning: parseWarning } = parseToolArgs(item.arguments, originalName);
        const toolBlock: ContentBlock = {
          type: 'tool_use',
          name: originalName,
          toolUseId: item.call_id,
          input: parsedInput,
        };
        contentBlocks.push(toolBlock);

        if (parseWarning) {
          yield parseWarning;
        }

        yield {
          type: 'content_block_start',
          contentType: 'tool_use',
          name: originalName,
          toolUseId: item.call_id,
        };
        yield { type: 'tool_use_input_delta', input: item.arguments };
        yield { type: 'content_block_stop' };
      }
      else if (item.type === 'reasoning') {
        const thinkingBlock = reasoningItemToThinkingBlock(item as ResponseReasoningItem);
        contentBlocks.push(thinkingBlock);

        yield { type: 'content_block_start', contentType: 'thinking' };

        if (thinkingBlock.text) {
          yield { type: 'thinking_delta', thinking: thinkingBlock.text };
        }

        yield { type: 'content_block_stop' };
      }
    }

    const state = { contentBlocks, stopReason, usage, terminalReason };

    return yield* finalizeStream(state);
  }

  private async *streamingPath(
    body: Record<string, unknown>,
    toolNameMap: Map<string, string>,
    ctx?: ExecutionContext,
    signal?: AbortSignal,
  ): AsyncGenerator<ModelStreamEvent, StreamResult> {
    const url = this.hasCustomFetch ? 'responses' : `${this.endpoint}/responses`;

    const response = await this.fetchFn(url, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Accept': 'text/event-stream',
      },
      body: JSON.stringify(body),
      signal,
    }, ctx);

    await throwIfNotOk(response, 'Responses', url, signal);

    const state: ResponsesStreamingState = {
      contentBlocks: [],
      activeItems: new Map(),
      currentTextParts: [],
      hasOpenTextBlock: false,
      messageStarted: false,
      stopReason: 'end_turn',
      usage: undefined,
      terminalReason: undefined,
    };

    for await (const sse of readSSEMessages(response, 'Responses', signal)) {
      if (sse.type === 'warning') {
        yield sse.warning;
        continue;
      }

      const { parsed: data, warning } = parseSSEData<unknown>(sse.data);

      if (warning) {
        yield warning;
        continue;
      }

      // LiteLLM's proxy sends frames with no `event:` header; the body's `type` is always present.
      const bodyType = (data as Record<string, unknown> | undefined)?.type;
      const eventType = typeof bodyType === 'string' ? bodyType : sse.event;

      for (const ev of this.processSSEEvent(eventType, data, state, toolNameMap)) {
        yield ev;
      }
    }

    const closeEvents = this.closeStreamingBlocks(state);

    for (const ev of closeEvents) {
      yield ev;
    }

    return yield* finalizeStream(state);
  }

  private processSSEEvent(
    eventType: string,
    data: unknown,
    state: ResponsesStreamingState,
    toolNameMap: Map<string, string>,
  ): ModelStreamEvent[] {
    const events: ModelStreamEvent[] = [];
    const record = data as Record<string, unknown>;

    switch (eventType) {
      case 'response.output_text.delta': {
        this.ensureMessageStarted(state, events);

        if (!state.hasOpenTextBlock) {
          events.push({ type: 'content_block_start', contentType: 'text' });
          state.hasOpenTextBlock = true;
        }

        const delta = record.delta as string;
        state.currentTextParts.push(delta);
        events.push({ type: 'text_delta', text: delta });
        break;
      }

      case 'response.reasoning_summary_text.delta': {
        // The final block is built from output_item.done, not from these deltas.
        this.ensureMessageStarted(state, events);
        const reasoningDelta = record.delta as string;
        events.push({ type: 'thinking_delta', thinking: reasoningDelta });
        break;
      }

      case 'response.function_call_arguments.delta': {
        this.ensureMessageStarted(state, events);

        const itemId = record.item_id as string;
        const argDelta = record.delta as string;
        const item = state.activeItems.get(itemId);

        if (item) {
          item.argChunks.push(argDelta);
          events.push({ type: 'tool_use_input_delta', input: argDelta });
        }

        break;
      }

      case 'response.output_item.added': {
        this.ensureMessageStarted(state, events);

        const addedItem = record.item as Record<string, unknown>;
        const addedItemId = addedItem.id as string;
        const addedItemType = addedItem.type as string;

        if (addedItemType === 'function_call') {
          this.closeOpenTextBlock(state, events);

          const rawName = addedItem.name as string;
          const name = toolNameMap.get(rawName) ?? rawName;
          const callId = addedItem.call_id as string;
          state.activeItems.set(addedItemId, { type: 'function_call', name, callId, argChunks: [] });
          events.push({ type: 'content_block_start', contentType: 'tool_use', name, toolUseId: callId });
        }
        else if (addedItemType === 'message') {
          state.activeItems.set(addedItemId, { type: 'message', argChunks: [] });
        }
        else if (addedItemType === 'reasoning') {
          this.closeOpenTextBlock(state, events);
          state.activeItems.set(addedItemId, { type: 'reasoning', argChunks: [] });
          events.push({ type: 'content_block_start', contentType: 'thinking' });
        }

        break;
      }

      case 'response.output_item.done': {
        const doneItem = record.item as Record<string, unknown>;
        const doneItemId = doneItem.id as string;
        const doneItemType = doneItem.type as string;

        if (doneItemType === 'function_call') {
          const tracked = state.activeItems.get(doneItemId);

          if (tracked) {
            const resolved = this.resolveFunctionCallItem(tracked, doneItem, toolNameMap);
            events.push(...this.finalizeFunctionCall(state, resolved));
            state.activeItems.delete(doneItemId);
          }
        }
        else if (doneItemType === 'message') {
          this.closeOpenTextBlock(state, events);
          state.activeItems.delete(doneItemId);
        }
        else if (doneItemType === 'reasoning') {
          state.contentBlocks.push(reasoningItemToThinkingBlock(doneItem as unknown as ResponseReasoningItem));
          events.push({ type: 'content_block_stop' });
          state.activeItems.delete(doneItemId);
        }

        break;
      }

      case 'response.incomplete':
      case 'response.completed': {
        const response = (record.response as Record<string, unknown> | undefined) ?? record;
        const output = response.output as Array<{ type: string }> | undefined;
        const details = response.incomplete_details as { reason: string } | null | undefined;
        state.stopReason = resolveStopReason(response.status as string, output, details?.reason);
        state.terminalReason = incompleteTerminalReason(response.status as string, details?.reason);

        const usage = mapResponseUsage(response.usage as ResponseObject['usage']);

        if (usage) {
          state.usage = usage;
        }

        break;
      }

      case 'response.failed': {
        const response = (record.response as Record<string, unknown> | undefined) ?? record;
        throw responseFailedError(response.error as { code?: string; message?: string } | undefined);
      }

      default:
        break;
    }

    return events;
  }

  private ensureMessageStarted(state: ResponsesStreamingState, events: ModelStreamEvent[]): void {
    if (!state.messageStarted) {
      events.push({ type: 'message_start', role: 'assistant' });
      state.messageStarted = true;
    }
  }

  private closeOpenTextBlock(state: ResponsesStreamingState, events: ModelStreamEvent[]): void {
    if (state.hasOpenTextBlock) {
      if (state.currentTextParts.length > 0) {
        state.contentBlocks.push({ type: 'text', text: state.currentTextParts.join('') });
        state.currentTextParts.length = 0;
      }

      events.push({ type: 'content_block_stop' });
      state.hasOpenTextBlock = false;
    }
  }

  /** A malformed `output_item.added` can leave `name` or `callId` unset; the complete `done` item recovers them. */
  private resolveFunctionCallItem(
    tracked: { name?: string; callId?: string; argChunks: string[] },
    doneItem: Record<string, unknown>,
    toolNameMap: Map<string, string>,
  ): { name?: string; callId?: string; argChunks: string[] } {
    if (tracked.name && tracked.callId) {
      return tracked;
    }

    const rawName = doneItem.name as string | undefined;

    return {
      name: tracked.name ?? (rawName ? toolNameMap.get(rawName) ?? rawName : undefined),
      callId: tracked.callId ?? (doneItem.call_id as string | undefined),
      argChunks: tracked.argChunks,
    };
  }

  /** A call still missing `name` or `callId` can be neither executed nor answered, so it is dropped with a warning. */
  private finalizeFunctionCall(
    state: ResponsesStreamingState,
    item: { name?: string; callId?: string; argChunks: string[] },
  ): ModelStreamEvent[] {
    const events: ModelStreamEvent[] = [];

    if (!item.name || !item.callId) {
      const missing = [!item.name && 'name', !item.callId && 'call_id'].filter(Boolean).join(', ');
      events.push({
        type: 'warning',
        code: 'MALFORMED_FUNCTION_CALL_ITEM',
        message: `Function-call item is missing ${missing}; the call is dropped.`,
        details: { name: item.name, callId: item.callId },
      });
      events.push({ type: 'content_block_stop' });

      return events;
    }

    const { input: parsedInput, warning: parseWarning } = parseToolArgs(item.argChunks.join(''), item.name);

    state.contentBlocks.push({
      type: 'tool_use',
      name: item.name,
      toolUseId: item.callId,
      input: parsedInput,
    });

    if (parseWarning) {
      events.push(parseWarning);
    }

    events.push({ type: 'content_block_stop' });

    return events;
  }

  private closeStreamingBlocks(state: ResponsesStreamingState): ModelStreamEvent[] {
    const events: ModelStreamEvent[] = [];

    this.closeOpenTextBlock(state, events);

    for (const [id, item] of state.activeItems) {
      if (item.type === 'function_call') {
        events.push(...this.finalizeFunctionCall(state, item));
      }
      else if (item.type === 'reasoning') {
        // Truncated before output_item.done: no summary text or encrypted_content to recover.
        state.contentBlocks.push({ type: 'thinking', text: '' });
        events.push({ type: 'content_block_stop' });
      }

      state.activeItems.delete(id);
    }

    return events;
  }
}
