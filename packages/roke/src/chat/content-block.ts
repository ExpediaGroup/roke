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

export interface CacheControl {
  type: 'ephemeral';
}

/** `provider` on any block is the adapter's continuity data, carried in order and verbatim; core never reads it. */
export interface TextBlock {
  type: 'text';
  text: string;
  provider?: Record<string, unknown>;
}

export interface ToolUseBlock {
  type: 'tool_use';
  name: string;
  toolUseId: string;
  input: Record<string, unknown>;
  provider?: Record<string, unknown>;
}

export type ImageMediaType = 'image/jpeg' | 'image/png' | 'image/gif' | 'image/webp';

export interface ImageSource {
  type: 'base64';
  media_type: ImageMediaType;
  data: string;
}

export interface ImageBlock {
  type: 'image';
  source: ImageSource;
  provider?: Record<string, unknown>;
}

export type AudioMediaType = 'audio/mp3' | 'audio/wav' | 'audio/ogg' | 'audio/webm';

export interface AudioSource {
  type: 'base64';
  media_type: AudioMediaType;
  data: string;
}

export interface ToolResultTextContent {
  type: 'text';
  text: string;
}

export interface ToolResultImageContent {
  type: 'image';
  source: ImageSource;
}

/** A provider that cannot render audio degrades it to a text placeholder and an `UNSUPPORTED_AUDIO_TYPE` warning. */
export interface ToolResultAudioContent {
  type: 'audio';
  source: AudioSource;
}

export type ToolResultContent = ToolResultTextContent | ToolResultImageContent | ToolResultAudioContent;

export interface ToolResultBlock {
  type: 'tool_result';
  toolUseId: string;
  status: 'success' | 'error';
  content: ToolResultContent[];
  provider?: Record<string, unknown>;
}

/** Streamed as `execution.partial` with `thinking: true`; consumers that must not expose chain-of-thought gate on it. */
export interface ThinkingBlock {
  type: 'thinking';
  /** Empty for redacted or encrypted-only blocks. */
  text: string;
  provider?: Record<string, unknown>;
}

export type ContentBlock = TextBlock | ToolUseBlock | ToolResultBlock | ImageBlock | ThinkingBlock;

/**
 * The blocks a chat model reads an opening as: text and images. Sent as `chatContent([...])`.
 * Audio and video wait for a consumer.
 * @see the package README, "One way in"
 */
export type OpeningContent = TextBlock | ImageBlock;
