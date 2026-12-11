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

import type {
  Decision,
  ExecutionContext,
  RuntimeEvent,
  Usage,
} from '../core/index.js';
import type { StreamResult } from './message.js';
import type { ModelStreamEvent, StreamStopReason } from './stream-event.js';
import { THINKING_DETAIL_KEY } from '../core/index.js';
import { extractText } from './message.js';
import { CONTENT_DETAIL_KEY, describeInterrupted, driveNotes, modelProducerRef } from '../runtime/index.js';
import type { Note, Outcome } from '../runtime/index.js';
import { laidOut } from './layout.js';
import type { ChatLayout } from './layout.js';

export interface AdaptModelStreamOptions {
  readonly modelName?: string;
  readonly modelId?: string;
  /** Put on the call's producer as `provider`. */
  readonly provider?: string;
}

/** Named so it does not shadow the kernel's `stopReason`. */
export type ChatDetail = { providerStopReason: StreamStopReason };

/**
 * The reply's calls become actions, a finish's words its `text`, and the rest of the reply
 * (thinking, an act's words, the order, provider bags) chat's layout in `body`, recorded only when
 * the actions and words do not already say it all. `max_tokens` is a partial `finish` even when the
 * reply holds partial `tool_use` blocks.
 */
function decide(result: StreamResult): Decision<ChatDetail, ChatLayout> {
  const { message, stopReason } = result;
  const detail: ChatDetail = { providerStopReason: stopReason };

  if (stopReason === 'max_tokens') {
    return { kind: 'finish', partial: true, text: extractText(message.content), detail };
  }

  if (stopReason === 'tool_use') {
    const { actions, body } = laidOut(message.content, 'act');

    return body === undefined ? { kind: 'act', actions, detail } : { kind: 'act', actions, detail, body };
  }

  const { text, body } = laidOut(message.content, 'finish');

  return body === undefined ? { kind: 'finish', text, detail } : { kind: 'finish', text, detail, body };
}

// Reasoning is not value-redacted: consumers that must not expose chain-of-thought filter on the marker.
function noteOf(event: ModelStreamEvent): Note | undefined {
  switch (event.type) {
    case 'text_delta':
      return { type: 'execution.partial', value: event.text };
    case 'thinking_delta':
      return { type: 'execution.partial', value: event.thinking, details: { [THINKING_DETAIL_KEY]: true } };
    case 'content_block_start':
      if (event.contentType !== 'tool_use') {
        return undefined;
      }

      return {
        type: 'execution.progress',
        message: `tool_use: ${event.name}`,
        details: { [CONTENT_DETAIL_KEY]: true, contentType: 'tool_use', name: event.name, toolUseId: event.toolUseId },
      };
    case 'warning':
      return { type: 'execution.progress', message: event.message, details: { warningCode: event.code, ...event.details } };
    default:
      return undefined;
  }
}

export function adaptModelStream(
  modelGen: AsyncGenerator<ModelStreamEvent, StreamResult>,
  ctx: ExecutionContext,
  options?: AdaptModelStreamOptions,
): AsyncGenerator<RuntimeEvent, Outcome<Decision<ChatDetail, ChatLayout>>> {
  let usage: Usage | undefined;

  // A provider's throw reaches the driver as it is: an `RokeError` keeps its code and retryability.
  // Hand-written iterator rather than an async generator: every streamed delta passes through here.
  function chat(): AsyncGenerator<Note, Decision<ChatDetail, ChatLayout>> {
    let closed = false;
    let closePromise: Promise<void> | undefined;

    function close(): Promise<void> {
      if (closePromise !== undefined) {
        return closePromise;
      }

      if (closed) {
        return Promise.resolve();
      }

      closed = true;
      closePromise = modelGen.return ? modelGen.return(undefined as never).then(function () { }) : Promise.resolve();
      return closePromise;
    }

    async function drain(first?: Promise<IteratorResult<ModelStreamEvent, StreamResult>>): Promise<IteratorResult<Note, Decision<ChatDetail, ChatLayout>>> {
      let pending = first;

      try {
        while (true) {
          const result = await (pending ?? modelGen.next());
          pending = undefined;

          if (closed) {
            return { done: true as const, value: undefined as unknown as Decision<ChatDetail, ChatLayout> };
          }

          if (result.done) {
            closed = true;
            usage = result.value.usage;
            return { done: true as const, value: decide(result.value) };
          }

          const note = noteOf(result.value);

          if (note !== undefined) {
            return { done: false, value: note };
          }
        }
      }
      catch (error) {
        try {
          await close();
        }
        catch {
          // Preserve the provider's error over any cleanup failure.
        }

        throw error;
      }
    }

    const gen: AsyncGenerator<Note, Decision<ChatDetail, ChatLayout>> = {
      next() {
        if (closed) {
          return Promise.resolve({ done: true as const, value: undefined as unknown as Decision<ChatDetail, ChatLayout> });
        }

        return drain();
      },
      async return(value) {
        await close();
        return { done: true as const, value: (await value) as Decision<ChatDetail, ChatLayout> };
      },
      throw(error) {
        if (!closed && modelGen.throw) {
          return drain(modelGen.throw(error));
        }

        return close().then(function () {
          return Promise.reject(error);
        });
      },
      [Symbol.asyncIterator]() {
        return gen;
      },
      async [Symbol.asyncDispose]() {
        await gen.return(undefined as unknown as Decision<ChatDetail, ChatLayout>);
      },
    };

    return gen;
  }

  return driveNotes(modelProducerRef(ctx, options), ctx, chat, {
    metadata: () => ({ usage, modelId: options?.modelId }),
    interrupted: describeInterrupted,
  });
}
