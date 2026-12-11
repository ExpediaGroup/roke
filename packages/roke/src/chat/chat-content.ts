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
import type { JsonObject, JsonValue } from '../core/index.js';
import type { AudioMediaType, ImageMediaType, OpeningContent, TextBlock } from './content-block.js';

const CHAT_CONTENT = 'chat.content';

export type Bag = { readonly provider?: JsonObject };

export function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function providerOf(value: unknown): Record<string, unknown> | undefined {
  return isObject(value) && isObject(value.provider) ? value.provider : undefined;
}

export function textBlock(text: string): TextBlock {
  return { type: 'text', text };
}

type Base64Source<MediaType> = { readonly type: 'base64'; readonly media_type: MediaType; readonly data: string };

// Type aliases, not interfaces, so a value of them is a `JsonValue`.
/** Words, an image or audio, as a chat provider is sent them. */
export type ChatContentBlock =
  | { readonly type: 'text'; readonly text: string }
  | { readonly type: 'image'; readonly source: Base64Source<ImageMediaType> }
  | { readonly type: 'audio'; readonly source: Base64Source<AudioMediaType> };

/** Media for a chat model, tagged so chat reads it as blocks and no other model has to guess. */
export type ChatContent = { readonly kind: typeof CHAT_CONTENT; readonly blocks: ChatContentBlock[] };

/**
 * Words and media for a chat model, as a value: what a tool returns for the model to see an image
 * or hear audio, and what a request sends to open a turn with text beside an image,
 * `send({ input: chatContent([text, image]) })`. Any other value is sent as text, a string as
 * itself and anything else as its JSON; an array of blocks sent bare is not read as blocks.
 *
 * @see the package README, "I want to…".
 */
export function chatContent(blocks: readonly ChatContentBlock[]): ChatContent {
  return { kind: CHAT_CONTENT, blocks: [...blocks] };
}

/** By its tag: a value the kernel recorded is JSON, so this is all a hand-built one can be told by. */
export function isChatContent(value: JsonValue | undefined): value is JsonObject & { readonly blocks: JsonValue[] } {
  return isObject(value) && value.kind === CHAT_CONTENT && Array.isArray(value.blocks);
}

function isBase64(source: unknown): source is { type: 'base64'; media_type: string; data: string } {
  return isObject(source) && source.type === 'base64' && typeof source.media_type === 'string' && typeof source.data === 'string';
}

/**
 * One block of a tagged value as a provider is sent it: words keep their `text`, media its base64
 * `source`, and nothing else; `undefined` for a block chat cannot send. Every reader goes through
 * it, because a value reaches chat by paths no schema saw (a tool's return, a caller's own
 * `SteeringSource`, a direct `log.admit`), and one bad block would poison every later call.
 */
export function sentBlock(block: JsonValue): ChatContentBlock | undefined {
  if (!isObject(block)) {
    return undefined;
  }

  if (block.type === 'text' && typeof block.text === 'string') {
    return { type: 'text', text: block.text };
  }

  const source = block.source;

  if ((block.type === 'image' || block.type === 'audio') && isBase64(source)) {
    // The media type is the sender's: a provider refuses one it does not take, as it always did.
    return { type: block.type, source: { type: 'base64', media_type: source.media_type, data: source.data } } as ChatContentBlock;
  }

  return undefined;
}

// An opening sends words and images: anything else is its JSON as words.
function openingBlock(block: JsonValue): OpeningContent {
  const sent = sentBlock(block);

  return sent === undefined || sent.type === 'audio' ? textBlock(JSON.stringify(block)) : sent;
}

/**
 * An input as a chat model reads it: a string is one text block, a value tagged by `chatContent`
 * its blocks (each with only what a provider is sent), any other value its compact JSON as one text
 * block. Built fresh on each call: `messageOf` keeps the one it builds for an entry. Reach for it
 * where a hook, a window policy or a transport wants a request's words:
 * `extractText(inputBlocks(request.input))`.
 *
 * @see the package README, "What a model is".
 */
export function inputBlocks(input: JsonValue): readonly OpeningContent[] {
  if (typeof input === 'string') {
    return [textBlock(input)];
  }

  if (isChatContent(input)) {
    return input.blocks.map(openingBlock);
  }

  return [textBlock(JSON.stringify(input))];
}

// Strict where the kernel's record is opaque: a block a provider does not take is refused before admission.
const inputBlock = z.discriminatedUnion('type', [
  z.strictObject({ type: z.literal('text'), text: z.string() }),
  z.strictObject({
    type: z.literal('image'),
    source: z.strictObject({ type: z.literal('base64'), media_type: z.enum(['image/jpeg', 'image/png', 'image/gif', 'image/webp']), data: z.string() }),
  }),
]);

const taggedInput = z.strictObject({ kind: z.literal(CHAT_CONTENT), blocks: z.array(inputBlock) });

/**
 * What a chat model takes as input: any value, except that one tagged by `chatContent` holds only
 * text and image blocks. `chatModel` declares it; a model built on `transcript` with `asModel`
 * declares it as its `input`, so a malformed block is refused with `INPUT_SCHEMA_INVALID` before
 * anything is recorded.
 *
 * @see the package README, "What a model is".
 */
export const chatInput: ZodType = z.union([
  z.unknown().refine((value) => !isChatContent(value as JsonValue), 'tagged chat content holds only text and image blocks'),
  taggedInput,
]);
