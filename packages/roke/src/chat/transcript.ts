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

import type { AnswerCut, EntryKind, JsonValue, SpineEntry, TurnOpening } from '../core/index.js';
import type { ContentBlock, ToolResultBlock, ToolResultContent } from './content-block.js';
import type { Message } from './message.js';
import { reading } from '../runtime/index.js';
import { inputBlocks, isChatContent, isObject, sentBlock, textBlock } from './chat-content.js';
import { decisionBlocks, isChatLayout } from './layout.js';
import { isChatSummary, summaryBlocks, summaryMetadata, summarySide } from './summary.js';

export interface Transcript {
  readonly messages: readonly Message[];
  readonly request: TurnOpening;
  /** The kind of the last entry that added words: an answer joins the answers before it. */
  lastKind: EntryKind | undefined;
}

/** The side an entry is on: a decision is the assistant's, a summary its body's side, anything else the user's. */
export function roleOf(entry: SpineEntry): Message['role'] {
  if (entry.kind === 'decision') {
    return 'assistant';
  }

  return entry.kind === 'summary' ? summarySide(entry.body) : 'user';
}

/**
 * Whether the entry sends anything: an answer always does, as its tool_result; an opening unless it
 * is tagged content of no blocks; a decision unless it holds no words, no action and no layout
 * block; a chat summary by its blocks, and any other summary as an opening's input is.
 */
export function sends(entry: SpineEntry): boolean {
  if (entry.kind === 'answer') {
    return true;
  }

  if (entry.kind === 'opening') {
    return !(isChatContent(entry.input) && entry.input.blocks.length === 0);
  }

  if (entry.kind === 'decision') {
    // A layout sends at least what it holds, and an empty one nothing.
    return entry.text !== undefined || entry.actions!.length > 0 || (isChatLayout(entry.body) && entry.body.blocks.length > 0);
  }

  if (isChatSummary(entry.body)) {
    return entry.body.blocks.length > 0;
  }

  return !(isChatContent(entry.body) && entry.body.blocks.length === 0);
}

// Kept close to the words a bound once wrote into the output. No byte count: a record cut's is a lower bound.
function cutNote(cut: AnswerCut): string {
  const done = cut.kind === 'clipped' ? 'truncated' : 'dropped';
  const bound = cut.cap === 'result' ? 'maxOutputBytes' : 'the session record cap';

  return `[${done} -- result exceeded ${bound} of ${cut.limit} bytes]`;
}

function resultItem(block: JsonValue): ToolResultContent {
  return sentBlock(block) ?? textBlock(JSON.stringify(block));
}

function isKernelError(output: JsonValue): output is { code: string; message: string } {
  return isObject(output) && typeof output.code === 'string' && typeof output.message === 'string';
}

/** What a chat model is sent for an output: a string as itself, `chatContent` as its blocks, a kernel error as its message, anything else as its JSON. */
function outputContent(status: 'success' | 'error', output: JsonValue | undefined): ToolResultContent[] {
  if (output === undefined) {
    return [];
  }

  if (typeof output === 'string') {
    return [textBlock(output)];
  }

  if (isChatContent(output)) {
    return output.blocks.map(resultItem);
  }

  if (status === 'error' && isKernelError(output)) {
    return [textBlock(output.message)];
  }

  return [textBlock(JSON.stringify(output))];
}

// Built inside the answer's own message, so the block keeps its identity for as long as the entry is
// resident, in that message and in any it joins: compaction tells a kept message by its blocks.
function resultOf(entry: SpineEntry): ToolResultBlock {
  const status = entry.status!;
  const content = outputContent(status, entry.output);

  if (entry.cut !== undefined) {
    content.push(textBlock(cutNote(entry.cut)));
  }

  return Object.freeze({ type: 'tool_result', toolUseId: entry.actionId!, status, content });
}

function contentOf(entry: SpineEntry): ContentBlock[] {
  if (entry.kind === 'answer') {
    return [resultOf(entry)];
  }

  // Built here, once, and kept as long as the message.
  if (entry.kind === 'opening') {
    return inputBlocks(entry.input!) as ContentBlock[];
  }

  if (entry.kind === 'decision') {
    return decisionBlocks(entry.actions!, entry.text, entry.body);
  }

  return summaryBlocks(entry.body!);
}

// A summary's metadata rides its message: a strategy reads it to know its own summaries.
function built(entry: SpineEntry): Message | undefined {
  // Decided here, once, and kept with the message: a turn start asks an entry it has seen nothing more.
  if (!sends(entry)) {
    return undefined;
  }

  const content = contentOf(entry);
  const metadata = entry.kind === 'summary' ? summaryMetadata(entry.body) : undefined;

  if (metadata === undefined) {
    return Object.freeze({ role: roleOf(entry), content });
  }

  return Object.freeze({ role: roleOf(entry), content, metadata });
}

/**
 * The entry as one chat message: the same frozen object on every read, built on the first. An
 * answer is one `tool_result`. `undefined` for an entry that sends nothing: a finish that only gave
 * `structured`, or tagged content of no blocks.
 */
export function messageOf(entry: SpineEntry): Message | undefined {
  // Kept beside the entry, which stays resident across turns: a turn start builds a message only for
  // an entry it has not seen, and a provider's cache keyed on a message's identity keeps hitting.
  return reading(entry, built);
}

function withLine(words: string | undefined, line: string): string {
  return words === undefined ? line : `${words}\n${line}`;
}

function withResult(words: string | undefined, result: ToolResultBlock): string | undefined {
  let joined = words;

  for (const item of result.content) {
    if (item.type === 'text') {
      joined = withLine(joined, item.text);
    }
  }

  return joined;
}

/**
 * The words chat sends for the entry, which a store's search finds it by: its text blocks and its
 * result's text, one per line, a cut answer's note and the JSON of a value chat sends as JSON
 * included. Not thinking, not an action's input, not media. `undefined` when it sends no text.
 */
export function chatIndex(entry: SpineEntry): string | undefined {
  const message = messageOf(entry);

  if (!message) {
    return undefined;
  }

  let words: string | undefined;

  for (const block of message.content) {
    if (block.type === 'text') {
      words = withLine(words, block.text);
    }
    else if (block.type === 'tool_result') {
      words = withResult(words, block);
    }
  }

  return words;
}

interface Joined {
  readonly prev: Message;
  readonly merged: Message;
}

// Keyed by the later entry and hit while the message before it is the same one, so a turn start
// rebuilds no join, and a provider's cache keyed on a message's identity keeps hitting.
const joins = new WeakMap<SpineEntry, Joined>();

function joinedTo(prev: Message, entry: SpineEntry, message: Message): Message {
  const known = joins.get(entry);

  if (known?.prev === prev) {
    return known.merged;
  }

  const merged: Message = { role: 'user', content: [...prev.content, ...message.content] };
  joins.set(entry, { prev, merged });

  return merged;
}

/**
 * One message per entry, except that an answer, or an opening, after an answer joins the user
 * message before it: a provider takes one user turn after its calls. Appends in place: `evolve`
 * runs once per entry at every turn start, and a copy per entry would cost the session's length
 * squared. An entry with no words (a finish that only gave `structured`) sends nothing.
 */
export const transcript = {
  init(request: TurnOpening): Transcript {
    return { messages: [], request, lastKind: undefined };
  },
  evolve(state: Transcript, entry: SpineEntry): Transcript {
    const message = messageOf(entry);

    if (message === undefined) {
      return state;
    }

    const messages = state.messages as Message[];

    if (state.lastKind === 'answer' && (entry.kind === 'answer' || entry.kind === 'opening')) {
      messages[messages.length - 1] = joinedTo(messages[messages.length - 1]!, entry, message);
    }
    else {
      messages.push(message);
    }

    state.lastKind = entry.kind;

    return state;
  },
};

/** The transcript of `entries`, as a chat model is sent it. */
export function messagesOf(entries: readonly SpineEntry[]): Message[] {
  let state = transcript.init({ kind: 'request', input: null });

  for (let i = 0; i < entries.length; ++i) {
    state = transcript.evolve(state, entries[i]!);
  }

  return state.messages as Message[];
}
