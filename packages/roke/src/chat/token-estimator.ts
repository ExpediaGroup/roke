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

import type { ContentBlock, ToolResultContent } from './content-block.js';
import type { Message } from './message.js';

export type TokenEstimator = (messages: readonly Message[]) => number;

// Media gets a fixed high cost, not a guess from its base64 length.
const CHARS_PER_TOKEN = 3;
const PER_MESSAGE_OVERHEAD_TOKENS = 8;
const PER_BLOCK_OVERHEAD_TOKENS = 4;
const IMAGE_BLOCK_TOKENS = 1600;
const AUDIO_BLOCK_TOKENS = 2000;

function textTokens(text: string): number {
  return Math.ceil(text.length / CHARS_PER_TOKEN);
}

function toolResultContentTokens(content: ToolResultContent): number {
  switch (content.type) {
    case 'text':
      return textTokens(content.text);
    case 'image':
      return IMAGE_BLOCK_TOKENS;
    case 'audio':
      return AUDIO_BLOCK_TOKENS;
    default: {
      const _exhaustive: never = content;
      void _exhaustive;
      return 0;
    }
  }
}

const frozenBlockTokens = new WeakMap<ContentBlock, number>();

function computeBlockTokens(block: ContentBlock): number {
  switch (block.type) {
    case 'text':
    case 'thinking':
      return textTokens(block.text);
    case 'tool_use':
      return textTokens(block.name) + textTokens(JSON.stringify(block.input));
    case 'tool_result': {
      let sum = 0;

      for (let i = 0; i < block.content.length; ++i) {
        sum += PER_BLOCK_OVERHEAD_TOKENS + toolResultContentTokens(block.content[i]!);
      }

      return sum;
    }
    case 'image':
      return IMAGE_BLOCK_TOKENS;
    default: {
      const _exhaustive: never = block;
      void _exhaustive;
      return 0;
    }
  }
}

function blockTokens(block: ContentBlock): number {
  const cached = frozenBlockTokens.get(block);

  if (cached !== undefined) {
    return cached;
  }

  const tokens = computeBlockTokens(block);

  if (Object.isFrozen(block)) {
    frozenBlockTokens.set(block, tokens);
  }

  return tokens;
}

/** Over-counts, so an occupancy trigger fires early rather than late. */
export const estimateMessageTokens: TokenEstimator = function (messages: readonly Message[]): number {
  let total = 0;

  for (const message of messages) {
    total += PER_MESSAGE_OVERHEAD_TOKENS;

    for (const block of message.content) {
      total += PER_BLOCK_OVERHEAD_TOKENS + blockTokens(block);
    }
  }

  return total;
};
