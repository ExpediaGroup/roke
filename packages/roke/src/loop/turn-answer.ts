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

import type { RuntimeEvent } from '../core/index.js';
import { THINKING_DETAIL_KEY, rootExecutionIdOf } from '../core/index.js';

/** `thinking` is reasoning, never answer text. */
export interface AnswerDelta {
  readonly kind: 'text' | 'thinking';
  readonly value: string;
}

/**
 * The turn's own model calls are one `parentExecutionId` hop below the first turn execution, so a
 * delegate's, an action's, and a compaction's model calls are never the answer.
 */
export interface TurnAnswer {
  observe(event: RuntimeEvent): { readonly owned: boolean; readonly delta?: AnswerDelta };
  /** The id it was created with, or else known once the first turn event has been observed. */
  rootExecutionId(): string | undefined;
}

const NOT_OWNED: { readonly owned: boolean; readonly delta?: AnswerDelta } = Object.freeze({ owned: false });
const OWNED_NO_DELTA: { readonly owned: boolean; readonly delta?: AnswerDelta } = Object.freeze({ owned: true });

export function isOwnedModelEvent(event: RuntimeEvent, root: string | undefined): boolean {
  return root !== undefined
    && event.producer.kind === 'model'
    && (event.executionId === root || event.producer.parentExecutionId === root);
}

/**
 * Pass `rootExecutionId` on a stream not owned from its start, such as a host subscription (each
 * event's `rootExecutionId`): the first turn event seen there can be a delegate's. Given one, the
 * root is never learned, so make a new answer when an event's `rootExecutionId` changes (the next
 * turn).
 */
export function createTurnAnswer(rootExecutionId?: string): TurnAnswer {
  let root = rootExecutionId;

  return {
    observe(event) {
      root ??= rootExecutionIdOf(event);

      if (!isOwnedModelEvent(event, root)) {
        return NOT_OWNED;
      }

      if (event.type !== 'execution.partial' || typeof event.value !== 'string') {
        return OWNED_NO_DELTA;
      }

      return { owned: true, delta: { kind: event.details?.[THINKING_DETAIL_KEY] === true ? 'thinking' : 'text', value: event.value } };
    },
    rootExecutionId() {
      return root;
    },
  };
}
