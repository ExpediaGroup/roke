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

import type { RuntimeEvent } from '../../core/index.js';
import { closeSource } from './operators.js';

// What a model attempt may hold before its first content event. A count, not bytes: a held event is
// a start, a progress note or a warning, never a partial, and sizing one would serialize it.
export const MAX_HELD_BEFORE_CONTENT = 1000;

/** `overflowed`: more than `limit` events arrived before a commit; the source was closed unread, so there is no `returned`. */
export type HoldUntilCommitResult<A, R> =
  | { readonly kind: 'committed'; readonly held: readonly A[]; readonly returned: R }
  | { readonly kind: 'ended'; readonly held: readonly A[]; readonly returned: R }
  | { readonly kind: 'overflowed'; readonly held: readonly A[]; readonly limit: number };

/** Never auto-flushes an uncommitted buffer, nor one that overflows: the caller decides, since a discarded attempt must yield nothing. */
export async function* holdUntilCommit<A, R>(
  source: AsyncGenerator<A, R>,
  isCommit: (event: A) => boolean,
): AsyncGenerator<A, HoldUntilCommitResult<A, R>> {
  const held: A[] = [];
  let committed = false;

  try {
    let result = await source.next();

    while (!result.done) {
      const event = result.value;

      if (committed) {
        yield event;
      }
      else if (isCommit(event)) {
        committed = true;
        yield* held;
        held.length = 0;
        yield event;
      }
      else if (held.length === MAX_HELD_BEFORE_CONTENT) {
        return { kind: 'overflowed', held, limit: MAX_HELD_BEFORE_CONTENT };
      }
      else {
        held.push(event);
      }

      result = await source.next();
    }

    return committed ? { kind: 'committed', held: [], returned: result.value } : { kind: 'ended', held, returned: result.value };
  }
  finally {
    await closeSource(source);
  }
}

/** On an `execution.progress` note's details: the note is the model's output, so the attempt has committed. */
export const CONTENT_DETAIL_KEY = 'content';

// The one commit rule for a model attempt: a normal call streams live from its first content event,
// and everything before it (a start, progress notes) is held so a discarded attempt yields nothing.
export function isContentEvent(event: RuntimeEvent): boolean {
  if (event.type === 'execution.partial' || event.type === 'execution.completed' || event.type === 'execution.failed') {
    return true;
  }

  return event.type === 'execution.progress' && event.details?.[CONTENT_DETAIL_KEY] === true;
}
