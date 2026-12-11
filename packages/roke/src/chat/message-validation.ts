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

export interface ValidationError {
  index: number;
  message: string;
}

export function validateMessageStructure(messages: readonly Message[]): ValidationError[] {
  const errors: ValidationError[] = [];

  if (messages.length === 0) {
    return errors;
  }

  let toolUseIds: Set<string> | undefined;
  let orphanErrors: ValidationError[] | undefined;

  for (let i = 0; i < messages.length; i += 1) {
    const msg = messages[i]!;

    if (i === 0) {
      if (msg.role !== 'user') {
        errors.push({ index: 0, message: 'First message must have role "user"' });
      }
    }
    else {
      const previous = messages[i - 1]!;

      // Consecutive `user` turns are provider-valid and the loop sends them on every `outputSchema`
      // turn. Consecutive `assistant` turns almost always mean a dropped tool_result.
      if (msg.role === 'assistant' && previous.role === 'assistant') {
        errors.push({
          index: i,
          message: `Consecutive ${msg.role} messages at index ${i - 1} and ${i}`,
        });
      }
    }

    const content = msg.content;

    for (let j = 0; j < content.length; j += 1) {
      const block = content[j]!;

      if (block.type === 'tool_use') {
        toolUseIds ??= new Set<string>();
        toolUseIds.add(block.toolUseId);
      }
      else if (block.type === 'tool_result' && !toolUseIds?.has(block.toolUseId)) {
        orphanErrors ??= [];
        orphanErrors.push({
          index: i,
          message: `Orphaned tool_result: toolUseId "${block.toolUseId}" has no matching tool_use before it`,
        });
      }
    }
  }

  if (orphanErrors !== undefined) {
    for (let i = 0; i < orphanErrors.length; i += 1) {
      errors.push(orphanErrors[i]!);
    }
  }

  return errors;
}

