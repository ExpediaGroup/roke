// Scripted chat providers for the composition's tests: a provider sees the `ChatCall` the chat
// model built, so these record what a real provider would be sent.
import type { ExecutionContext, JsonObject, Model, Summary } from '../core/index.js';
import type { Message, StreamResult } from './message.js';
import type { ModelStreamEvent } from './stream-event.js';
import type { ChatDetail } from './model-adapter.js';
import type { Transcript } from './transcript.js';
import { scriptedPlay } from '../loop/test-helpers.fixtures.js';
import type { ToolCall } from '../loop/test-helpers.fixtures.js';
import { chatModel, chatProvider } from './chat-model.js';
import type { ChatCall, ChatProvider } from './chat-model.js';
import type { ChatCompactionOptions } from './compaction.js';
import type { ChatSummary } from './summary.js';
import { systemPrompt } from './message.js';

export const SYSTEM = systemPrompt('You are terse. Answer.');

export type ProviderParams = ChatCall & { readonly ctx: ExecutionContext };

/** A chat generator as a provider through `chatProvider`: it is handed each `ChatCall`, with the context it runs under. */
export function playProvider(play: (params: ProviderParams) => AsyncGenerator<ModelStreamEvent, StreamResult>): ChatProvider<ChatDetail> {
  return chatProvider({
    modelId: 'model',
    streamChat(call, ctx) {
      return play({ ...call, ctx });
    },
  });
}

/** Plays one scripted turn per call, recording the messages, and the calls whole when `calls` is given. */
export function scriptedProvider(turns: Array<string | ToolCall[]>, seen: Message[][], calls: ChatCall[] = []): ChatProvider<ChatDetail> {
  const play = scriptedPlay(turns, seen);

  return playProvider(function (params) {
    calls.push({ system: params.system, messages: params.messages, tools: params.tools, listedTools: params.listedTools });

    return play(params);
  });
}

/** `scriptedProvider` behind a chat model that compacts with `compaction`. */
export function compactingModel(turns: Array<string | ToolCall[]>, seen: Message[][], compaction: ChatCompactionOptions): Model<JsonObject, Transcript> {
  return chatModel({ provider: scriptedProvider(turns, seen), system: SYSTEM, compaction });
}

/** A summary as chat's compaction records it: one text block on `side`. */
export function chatSummaryOf(side: ChatSummary['side'], text: string, metadata?: JsonObject): Summary & { readonly body: ChatSummary } {
  const body: ChatSummary = { kind: 'chat.summary', side, blocks: [{ type: 'text', text }] };

  return { body: metadata === undefined ? body : { ...body, metadata } };
}
