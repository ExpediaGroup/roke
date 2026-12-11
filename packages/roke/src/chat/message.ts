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

import type { Usage } from '../core/index.js';
import type { CacheControl, ContentBlock } from './content-block.js';
import type { StreamStopReason } from './stream-event.js';

export interface SystemContentBlock {
  type: 'text';
  text: string;
  cache_control?: CacheControl;
}

export interface Message {
  role: 'user' | 'assistant';
  content: ContentBlock[];
  metadata?: Record<string, unknown>;
}

/** What a chat stream settles to: the message and why it stopped. */
export interface StreamResult {
  message: Message;
  stopReason: StreamStopReason;
  usage?: Usage;
}

export function extractText(content: ReadonlyArray<{ type: string; text?: string }>): string {
  let result = '';

  for (const block of content) {
    if (block.type === 'text' && block.text) {
      result += block.text;
    }
  }

  return result;
}

const EXECUTION_ENVIRONMENT = `<execution-environment>
- When you use multiple tools in a single response, they execute simultaneously. If one tool depends on another's output, call them in separate responses.
- You operate in a loop: after tool results are returned, you run again with the full conversation history.
</execution-environment>`;

/**
 * Roke's default system prompt: a short execution-environment preamble (tools in one response run
 * at once; the model runs in a loop), a blank line, then `text` as given, as one cached block. The
 * text is yours, tags and all: Roke tags and trims none of it. The only place Roke's own words
 * enter a call, and only when a caller asks for them. A string `system` goes without the
 * preamble: use this for any agent whose tools depend on each other's output.
 */
export function systemPrompt(text: string): SystemContentBlock[] {
  return [{ type: 'text', text: `${EXECUTION_ENVIRONMENT}\n\n${text}`, cache_control: { type: 'ephemeral' } }];
}
