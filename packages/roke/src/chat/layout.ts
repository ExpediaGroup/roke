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
import type { Action, Decision, JsonObject, RecordedAction } from '../core/index.js';
import type { ContentBlock, TextBlock, ThinkingBlock, ToolUseBlock } from './content-block.js';
import { CoreErrors } from '../core/index.js';
import { isObject, providerOf } from './chat-content.js';
import type { Bag } from './chat-content.js';

const CHAT_LAYOUT = 'chat.layout';

// Type aliases, not interfaces, so a value of them is a `JsonValue`.
/** A place in a decision's layout that `actions[index]` fills; `provider` rides the call a provider is sent. */
export type ActionRef = { readonly type: 'action'; readonly index: number } & Bag;

/** A finish's words from where the ref before it ended to `end`, a UTF-16 offset, or to the end of `text`. */
export type TextRef = { readonly type: 'text_ref'; readonly end?: number } & Bag;

/** The order a reply's blocks were produced in. An act's words are held here; a finish's are refs into its `text`. */
export type LayoutBlock =
  | ({ readonly type: 'thinking'; readonly text: string } & Bag)
  | ({ readonly type: 'text'; readonly text: string } & Bag)
  | TextRef
  | ActionRef;

/** What a chat decision records as its `body`. */
export type ChatLayout = { readonly kind: typeof CHAT_LAYOUT; readonly blocks: LayoutBlock[] };

export interface LaidOut {
  readonly actions: Action[];
  /** The text blocks' words, joined as `extractText` joins them. */
  readonly text: string;
  /** Absent when the actions and `text` say everything the reply held. */
  readonly body: ChatLayout | undefined;
}

function withBag<B extends object>(block: B, provider: Record<string, unknown> | undefined): B & Bag {
  return provider === undefined ? block : { ...block, provider: provider as JsonObject };
}

function callInFinish(): Error {
  return CoreErrors.MODEL_REQUEST_FAILED.create('the model returned an invalid decision: a reply that did not stop for tools holds a call', { reason: 'invalid-decision' });
}

/**
 * A reply's blocks as a decision records them: its calls as actions, a finish's words as `text`,
 * and the order, thinking, an act's words and provider bags in a layout. Blocks other than
 * thinking, text and tool_use are skipped. A call in a reply that did not stop for tools fails the
 * model call, as an act with no call does.
 */
export function laidOut(content: readonly ContentBlock[], op: 'act' | 'finish'): LaidOut {
  if (op === 'finish') {
    if (content.length === 0) {
      return { actions: [], text: '', body: undefined };
    }

    if (content.length === 1) {
      const only = content[0]!;

      if (only.type === 'text' && only.provider === undefined && only.text.length > 0) {
        return { actions: [], text: only.text, body: undefined };
      }
    }
  }

  const actions: Action[] = [];
  const blocks: LayoutBlock[] = [];
  let text = '';
  let lastRef: number | undefined;
  let plain = true;

  for (let i = 0; i < content.length; ++i) {
    const block = content[i]!;

    if (block.type === 'tool_use') {
      if (op === 'finish') {
        throw callInFinish();
      }

      if (block.provider !== undefined) {
        plain = false;
      }

      blocks.push(withBag({ type: 'action', index: actions.length }, block.provider));
      actions.push({ name: block.name, input: block.input, id: block.toolUseId });
    }
    else if (block.type === 'thinking') {
      plain = false;
      blocks.push(withBag({ type: 'thinking', text: block.text }, block.provider));
    }
    else if (block.type === 'text') {
      if (op === 'act') {
        plain = false;
        blocks.push(withBag({ type: 'text', text: block.text }, block.provider));
      }
      else {
        if (block.provider !== undefined || block.text.length === 0) {
          plain = false;
        }

        text += block.text;
        lastRef = blocks.length;
        blocks.push(withBag({ type: 'text_ref', end: text.length }, block.provider));
      }
    }
  }

  if (op === 'finish' && blocks.length > 1) {
    plain = false;
  }

  if (plain) {
    return { actions, text, body: undefined };
  }

  // The last ref runs to the end of `text`, so its offset would be a second copy of the length.
  if (lastRef !== undefined) {
    blocks[lastRef] = withBag({ type: 'text_ref' }, blocks[lastRef]!.provider);
  }

  return { actions, text, body: { kind: CHAT_LAYOUT, blocks } };
}

/** By its tag: a body the kernel recorded is JSON, so this is all one can be told by. */
export function isChatLayout(body: unknown): body is ChatLayout {
  return isObject(body) && body.kind === CHAT_LAYOUT && Array.isArray(body.blocks);
}

// Keys in this order: a provider's prompt cache keyed on serialized history sees the bytes it saw before.
function wordsBlock(type: 'text' | 'thinking', text: string, provider: Record<string, unknown> | undefined): TextBlock | ThinkingBlock {
  return Object.freeze(provider === undefined ? { type, text } : { type, text, provider });
}

function callBlock(action: RecordedAction, provider: Record<string, unknown> | undefined): ToolUseBlock {
  if (provider === undefined) {
    return Object.freeze({ type: 'tool_use', name: action.name, toolUseId: action.id, input: action.input });
  }

  return Object.freeze({ type: 'tool_use', name: action.name, toolUseId: action.id, input: action.input, provider });
}

function plainBlocks(actions: readonly RecordedAction[], text: string | undefined): ContentBlock[] {
  if (actions.length === 0) {
    return text ? [wordsBlock('text', text, undefined)] : [];
  }

  if (actions.length === 1 && !text) {
    return [callBlock(actions[0]!, undefined)];
  }

  const blocks: ContentBlock[] = text ? [wordsBlock('text', text, undefined)] : [];

  for (const action of actions) {
    blocks.push(callBlock(action, undefined));
  }

  return blocks;
}

export function refEnd(end: unknown, cursor: number, length: number): number {
  return typeof end === 'number' ? Math.min(Math.max(end, cursor), length) : length;
}

/**
 * A decision as the blocks a provider is sent: its layout's order, else its words and then its
 * actions. Total whatever the body holds, since a body reaches chat by paths no schema saw: every
 * action is sent exactly once and every word of `text` once, so a provider never sees a
 * `tool_result` with no `tool_use`.
 */
export function decisionBlocks(actions: readonly RecordedAction[], text: string | undefined, body: unknown): ContentBlock[] {
  if (!isChatLayout(body)) {
    return plainBlocks(actions, text);
  }

  const words = text ?? '';
  const placed = actions.length > 0 ? new Array<boolean>(actions.length).fill(false) : undefined;
  const blocks: ContentBlock[] = [];
  let cursor = 0;

  for (const block of body.blocks as unknown[]) {
    if (!isObject(block)) {
      continue;
    }

    if ((block.type === 'thinking' || block.type === 'text') && typeof block.text === 'string') {
      blocks.push(wordsBlock(block.type, block.text, providerOf(block)));
    }
    else if (block.type === 'text_ref') {
      const end = refEnd(block.end, cursor, words.length);
      blocks.push(wordsBlock('text', words.slice(cursor, end), providerOf(block)));
      cursor = end;
    }
    else if (placed !== undefined && block.type === 'action' && typeof block.index === 'number' && actions[block.index] !== undefined && !placed[block.index]) {
      placed[block.index] = true;
      blocks.push(callBlock(actions[block.index]!, providerOf(block)));
    }
  }

  if (cursor < words.length) {
    blocks.push(wordsBlock('text', words.slice(cursor), undefined));
  }

  if (placed !== undefined) {
    for (let i = 0; i < actions.length; ++i) {
      if (!placed[i]) {
        blocks.push(callBlock(actions[i]!, undefined));
      }
    }
  }

  return blocks;
}

/** A decision's words: a finish's `text`, an act's the text blocks of its chat layout. */
export function decisionText(decision: Decision): string {
  if (decision.kind === 'finish') {
    return decision.text ?? '';
  }

  if (!isChatLayout(decision.body)) {
    return '';
  }

  let words = '';

  for (const block of decision.body.blocks) {
    if (block.type === 'text') {
      words += block.text;
    }
  }

  return words;
}

const provider = z.record(z.string(), z.unknown()).optional();
const offset = z.number().int().nonnegative();

/** What a chat decision may record as its body: the layout `adaptModelStream` builds. */
export const chatBody: ZodType<ChatLayout> = z.strictObject({
  kind: z.literal(CHAT_LAYOUT),
  blocks: z.array(z.discriminatedUnion('type', [
    z.strictObject({ type: z.literal('thinking'), text: z.string(), provider }),
    z.strictObject({ type: z.literal('text'), text: z.string(), provider }),
    z.strictObject({ type: z.literal('text_ref'), end: offset.optional(), provider }),
    z.strictObject({ type: z.literal('action'), index: offset, provider }),
  ])),
}) as ZodType<ChatLayout>;
