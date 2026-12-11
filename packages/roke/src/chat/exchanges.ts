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

function hasToolUse(msg: Message): boolean {
  return msg.content.some((b) => b.type === 'tool_use');
}

/** The one shape the exchange rule pairs a call's message with. */
export function holdsToolResults(message: { readonly role: Message['role']; readonly content: readonly Message['content'][number][] }): boolean {
  return message.role === 'user' && message.content.some((block) => block.type === 'tool_result');
}

/** The exchange-boundary rule every compaction strategy shares. */
export function groupExchanges(messages: readonly Message[]): Message[][] {
  const exchanges: Message[][] = [];
  let i = 0;

  while (i < messages.length) {
    const msg = messages[i]!;
    const next = messages[i + 1];

    if (msg.role === 'assistant' && hasToolUse(msg) && next && holdsToolResults(next)) {
      exchanges.push([msg, next]);
      i += 2;
      continue;
    }

    exchanges.push([msg]);
    i += 1;
  }

  return exchanges;
}
