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

import type { JsonObject, JsonValue } from '../core/index.js';
import type { ContentBlock, ImageBlock, ImageMediaType, TextBlock } from './content-block.js';
import type { Message } from './message.js';
import { inputBlocks, isObject, providerOf, sentBlock, textBlock } from './chat-content.js';
import type { Bag } from './chat-content.js';

const CHAT_SUMMARY = 'chat.summary';

// Type aliases, not interfaces, so a value of them is a `JsonValue`.
/** Words or an image a summary holds; `provider` rides the block a provider is sent. */
export type SummaryBlock =
  | ({ readonly type: 'text'; readonly text: string } & Bag)
  | ({ readonly type: 'image'; readonly source: { readonly type: 'base64'; readonly media_type: ImageMediaType; readonly data: string } } & Bag);

/** What a chat compaction records as a summary's `body`: the message a strategy wrote in place of what it dropped. */
export type ChatSummary = {
  readonly kind: typeof CHAT_SUMMARY;
  readonly side: 'user' | 'assistant';
  readonly blocks: SummaryBlock[];
  readonly metadata?: JsonObject;
};

function isWords(block: ContentBlock): block is TextBlock | ImageBlock {
  return block.type === 'text' || block.type === 'image';
}

/** A strategy's new message as a summary's body; `undefined` when it holds a call, an answer or thinking: a summary is words. */
export function summaryBody(message: Message): ChatSummary | undefined {
  if (!message.content.every(isWords)) {
    return undefined;
  }

  // The message's own blocks: the loop records the body in its JSON form, and refuses one with none.
  const body: ChatSummary = { kind: CHAT_SUMMARY, side: message.role, blocks: message.content as SummaryBlock[] };

  return message.metadata === undefined ? body : { ...body, metadata: message.metadata as JsonObject };
}

/** By its tag: a body the kernel recorded is JSON, so this is all one can be told by. */
export function isChatSummary(body: JsonValue | undefined): body is JsonObject & { readonly blocks: JsonValue[] } {
  return isObject(body) && body.kind === CHAT_SUMMARY && Array.isArray(body.blocks);
}

/** The side a summary is on: a chat summary's own, any other body the user's. */
export function summarySide(body: JsonValue | undefined): Message['role'] {
  return isChatSummary(body) && body.side === 'assistant' ? 'assistant' : 'user';
}

// Through `sentBlock`, as an opening's and an answer's are: a body reaches chat by paths no schema
// saw, so a block carries what a provider is sent, its `provider` bag and nothing a strategy left on
// it. A block that is neither words nor an image is sent as its JSON, so none is lost.
function summaryBlock(block: JsonValue): TextBlock | ImageBlock {
  const sent = sentBlock(block);

  if (sent === undefined || sent.type === 'audio') {
    return Object.freeze(textBlock(JSON.stringify(block)));
  }

  const provider = providerOf(block);

  return Object.freeze(provider === undefined ? sent : { ...sent, provider }) as TextBlock | ImageBlock;
}

/** A summary's body as the blocks a provider is sent: a chat summary's own, any other value as an input is read. */
export function summaryBlocks(body: JsonValue): ContentBlock[] {
  return isChatSummary(body) ? body.blocks.map(summaryBlock) : inputBlocks(body) as ContentBlock[];
}

/** A chat summary's strategy metadata, which rides its message; any other body has none. */
export function summaryMetadata(body: JsonValue | undefined): JsonObject | undefined {
  return isChatSummary(body) && isObject(body.metadata) ? body.metadata : undefined;
}
