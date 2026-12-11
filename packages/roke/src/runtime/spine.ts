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

import type { RokeError, Answer, CompactionOp, EntryId, SpineEntry } from '../core/index.js';
import { CoreErrors } from '../core/index.js';
import { liveSpine } from './session-fold.js';
import type { AnswerBody, EntryBody } from './session-fold.js';

export { repeatedActionId } from './session-fold.js';

/** A refusal staged nothing and left the spine as it was. */
export type CompactionOutcome =
  | { readonly kind: 'staged'; readonly records: number }
  /** A record no split avoids (one summary over the cap, or unstorable). */
  | { readonly kind: 'refused'; readonly error: RokeError };

/**
 * The live spine a turn appends to, folded by the rules a hydrate folds records by. No entry is
 * edited, and only a compaction rewrites `entries`, in place, so a reference held across one stays live.
 */
export interface Spine {
  readonly entries: readonly SpineEntry[];
  /** Every action id the live entries hold. */
  readonly callIds: ReadonlySet<string>;
  /** Each unanswered call's id, to the decision that made it. */
  readonly open: ReadonlyMap<string, EntryId>;
  /** Each live opening's request id, to the opening. */
  readonly openings: ReadonlyMap<string, EntryId>;
  /** The latest decision on the live spine. */
  final(): SpineEntry | undefined;
  /** Refused, staging nothing, if the body breaks a rule the fold holds every record to. */
  append(body: EntryBody): SpineEntry;
  answer(answer: Answer): SpineEntry;
  /** What no compaction may name: open calls, the final decision and its answers, and the openings of pending requests. */
  pinned(): ReadonlySet<EntryId>;
  /** An inserted summary is `<seq>.<i>`; naming a dead entry throws. `reason` is recorded with the op. */
  compaction(op: CompactionOp, reason: string): CompactionOutcome;
}

export function answerBody(answer: Answer): AnswerBody {
  return { kind: 'entry', entry: 'answer', ...answer };
}

/** With no log behind it, an op naming a dead entry is the caller's mistake, not a corrupt record. */
function assertLive(entries: readonly SpineEntry[], op: CompactionOp): void {
  const live = new Set<EntryId>();

  for (let i = 0; i < entries.length; ++i) {
    live.add(entries[i]!.id);
  }

  let dropped: Set<EntryId> | undefined;

  if (op.drop !== undefined) {
    dropped = new Set<EntryId>();

    for (let i = 0; i < op.drop.length; ++i) {
      const id = op.drop[i]!;

      if (!live.has(id)) {
        throw CoreErrors.VALIDATION_FAILED.create(`compaction drop names "${id}", which is not a live entry`, { id, field: 'drop' });
      }

      dropped.add(id);
    }
  }

  if (op.insert !== undefined) {
    for (let i = 0; i < op.insert.length; ++i) {
      const { before } = op.insert[i]!;

      if (before !== 'end' && (!live.has(before) || dropped?.has(before))) {
        throw CoreErrors.VALIDATION_FAILED.create(`compaction insert anchor names "${before}", which is not a live entry`, { id: before, field: 'insert anchor' });
      }
    }
  }
}

/** For a loop run without a session log: nothing is recorded, so its seqs only number the entries. */
export function createSpine(): Spine {
  const live = liveSpine();
  let seq = 0;

  // Numbered once it is folded, so a refused body leaves no gap.
  function append(body: EntryBody): SpineEntry {
    const entry = live.entry(seq + 1, body);
    seq += 1;

    return entry;
  }

  return {
    entries: live.entries,
    callIds: live.callIds,
    open: live.open,
    openings: live.openings,
    final: live.final,
    append,
    answer(answer) {
      return append(answerBody(answer));
    },
    pinned() {
      return live.pinned([]);
    },
    compaction(op) {
      assertLive(live.entries, op);
      live.compaction([op], seq + 1, 1, live.pinned([]));
      seq += 1;

      return { kind: 'staged', records: 0 };
    },
  };
}
