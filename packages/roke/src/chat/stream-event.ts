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

/** The provider's; the kernel's own `StopReason` derives from the `Decision`. */
export type StreamStopReason = 'end_turn' | 'tool_use' | 'max_tokens' | 'stop_sequence';

export interface TextDelta {
  type: 'text_delta';
  text: string;
}

export interface ToolUseInputDelta {
  type: 'tool_use_input_delta';
  input: string;
}

export interface ThinkingDelta {
  type: 'thinking_delta';
  thinking: string;
}

export type ContentBlockStart =
  | { type: 'content_block_start'; contentType: 'text' }
  | { type: 'content_block_start'; contentType: 'tool_use'; name: string; toolUseId: string }
  | { type: 'content_block_start'; contentType: 'thinking' };

export interface ContentBlockStop {
  type: 'content_block_stop';
}

export type ContentBlockDelta = TextDelta | ToolUseInputDelta | ThinkingDelta;

export interface MessageStart {
  type: 'message_start';
  role: 'assistant';
}

export interface MessageStop {
  type: 'message_stop';
  stopReason: StreamStopReason;
}

export interface MetadataEvent {
  type: 'metadata';
  usage?: Usage;
}

/** `code` is open: each adapter owns its own closed set of warning codes. */
export interface ModelWarningEvent {
  type: 'warning';
  code: string;
  message: string;
  details?: Record<string, unknown>;
}

export type ModelStreamEvent =
  | MessageStart
  | ContentBlockStart
  | ContentBlockDelta
  | ContentBlockStop
  | MessageStop
  | MetadataEvent
  | ModelWarningEvent;
