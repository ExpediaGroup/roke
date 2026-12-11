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

import type { Message } from './message.js';

const CHAT_CONTEXT = 'chat.context';
const CHAT_GUIDANCE = 'chat.guidance';

/** Messages a chat model sends where its `contextPlacement` says, on each call a hook returns them for. */
export interface ChatContext {
  readonly kind: typeof CHAT_CONTEXT;
  readonly messages: readonly Message[];
}

/** Messages a chat model sends at the tail of one call, after the transcript. */
export interface ChatGuidance {
  readonly kind: typeof CHAT_GUIDANCE;
  readonly messages: readonly Message[];
}

/**
 * What `beforeModelCall` returns in `data` for a chat model to send: `{ data: [chatContext([message])] }`.
 * Reach for it over `chatGuidance` for words that move with `contextPlacement`.
 * @see chatModel's `contextPlacement`
 */
export function chatContext(messages: readonly Message[]): ChatContext {
  return { kind: CHAT_CONTEXT, messages: [...messages] };
}

/**
 * What a tool declares as `transientData` for a chat model to send beside its result:
 * `transientData: [chatGuidance([message])]`. It stays at the tail of the one call after the tool.
 * @see chatContext for words that move with `contextPlacement`
 */
export function chatGuidance(messages: readonly Message[]): ChatGuidance {
  return { kind: CHAT_GUIDANCE, messages: [...messages] };
}

function kindOf(value: unknown): unknown {
  return typeof value === 'object' && value !== null ? (value as { kind?: unknown }).kind : undefined;
}

/** True for a value `chatContext` built, so a hook can rewrite chat's words and pass other data by. */
export function isChatContext(value: unknown): value is ChatContext {
  return kindOf(value) === CHAT_CONTEXT;
}

/** What one call's `ask.data` holds for a chat model. */
export interface CarriedMessages {
  readonly guidance: readonly Message[];
  readonly context: readonly Message[];
}

const NONE: CarriedMessages = Object.freeze({ guidance: Object.freeze([]), context: Object.freeze([]) });

/**
 * Chat's reading of `ask.data`: its own tagged values, in order; every other value is another
 * model's and is left. A tagged value whose `messages` is not an array throws, so a hand-built
 * one fails the call instead of reaching a provider or vanishing.
 */
export function carriedMessages(data: readonly unknown[]): CarriedMessages {
  if (data.length === 0) {
    return NONE;
  }

  const guidance: Message[] = [];
  const context: Message[] = [];

  for (const value of data) {
    const kind = kindOf(value);

    if (kind !== CHAT_CONTEXT && kind !== CHAT_GUIDANCE) {
      continue;
    }

    const { messages } = value as { readonly messages?: unknown };

    if (!Array.isArray(messages)) {
      throw new TypeError(`a ${String(kind)} value's messages must be an array of messages; build it with ${kind === CHAT_CONTEXT ? 'chatContext' : 'chatGuidance'}`);
    }

    (kind === CHAT_CONTEXT ? context : guidance).push(...(messages as readonly Message[]));
  }

  return { guidance, context };
}
