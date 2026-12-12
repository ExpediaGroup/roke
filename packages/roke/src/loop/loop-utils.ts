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

import type { Answer, EntryId, ModelAsk, RecordedAction, RuntimeEvent, SpineEntry } from '../core/index.js';
import type { ExecutableContext, Spine } from '../runtime/index.js';
import type { AppendedRecords, FlushReason, SessionWriter } from '../session/index.js';
import type { SpineSource } from './loop-types.js';

const EMPTY_IDS: ReadonlySet<string> = new Set();

/** The writer when there is one, so what the loop appends is what the log stages. */
export function liveSpineOf(source: SpineSource): Spine {
  if (source.records) {
    return source.records;
  }

  return source.spine;
}

/** The writer, the bare spine, or neither for a caller that keeps no transcript. */
export function spineOf(source: SpineSource | { readonly spine?: never; readonly records?: never }): Spine | undefined {
  return source.records ?? source.spine;
}

/** Just the source, to hand on: spreading a whole context would carry its other fields along. */
export function sourceOf(source: SpineSource): SpineSource {
  return source.records ? { records: source.records } : { spine: source.spine };
}

export function batchReason(intentSeq: number | undefined): FlushReason {
  return intentSeq === undefined ? 'batch-start' : 'intent';
}

export function answerAll(spine: Pick<Spine, 'answer'>, answers: readonly Answer[]): void {
  for (let i = 0; i < answers.length; ++i) {
    spine.answer(answers[i]!);
  }
}

export interface StagedIntent {
  readonly intentSeq: number | undefined;
  readonly covered: ReadonlySet<string>;
}

/** Collects non-idempotent action ids in one pass and stages an action intent without flushing. */
export function stageBatchIntent<T>(
  anchor: EntryId | undefined,
  items: readonly T[],
  actionIdOf: (item: T) => string,
  isIdempotent: (item: T) => boolean,
  records: SessionWriter | undefined,
): StagedIntent {
  if (anchor === undefined || records === undefined || items.length === 0) {
    return { intentSeq: undefined, covered: EMPTY_IDS };
  }

  const ids: string[] = [];
  const covered = new Set<string>();

  for (let i = 0; i < items.length; ++i) {
    const item = items[i]!;

    if (!isIdempotent(item)) {
      const id = actionIdOf(item);
      ids.push(id);
      covered.add(id);
    }
  }

  if (ids.length === 0) {
    return { intentSeq: undefined, covered: EMPTY_IDS };
  }

  return { intentSeq: records.actionIntent(anchor, ids), covered };
}

/** A hit no longer on the live spine is left out. */
export function spineSearch(records: SessionWriter | undefined): ModelAsk['search'] {
  const search = records?.search;

  if (!records || !search) {
    return undefined;
  }

  return async function (query, options) {
    const hits = await search(query, options);

    if (hits.length === 0) {
      return [];
    }

    const entries = records.entries;
    const wanted = new Set(hits.map((hit) => hit.id));
    const byId = new Map<EntryId, SpineEntry>();

    for (let i = entries.length - 1; i >= 0 && byId.size < wanted.size; --i) {
      const entry = entries[i]!;

      if (wanted.has(entry.id)) {
        byId.set(entry.id, entry);
      }
    }

    return hits.flatMap((hit) => {
      const entry = byId.get(hit.id);

      return entry ? [entry] : [];
    });
  };
}

// A record append is a side effect, so it shows on the stream.
export function* noteRecords(ctx: ExecutableContext, appended: AppendedRecords | undefined): Generator<RuntimeEvent> {
  if (appended) {
    yield ctx.progress('session records appended', { from: appended.from, to: appended.to, kinds: [...appended.kinds], slot: appended.committed.slot, position: appended.committed.position });
  }
}

/** What a pause shows while it waits: each call's own display string, one per line, `''` when none has one. */
export function displayText(values: readonly unknown[]): string {
  return values.filter((value): value is string => typeof value === 'string' && value !== '').join('\n');
}

export function pausedText(values: readonly unknown[], reason: string): string {
  return displayText(values) || reason;
}

/** A decision's actions for the action path, all of them or those `ids` name, in a fresh array. */
export function actionsOf(decision: SpineEntry, ids?: readonly string[]): RecordedAction[] {
  const wanted = ids === undefined ? undefined : new Set(ids);
  // A loop into a fresh array, not `map` or `filter` over the recorded one: calling shared array
  // builtins on a frozen recorded actions array deoptimizes them for later arrays. The action path
  // maps and filters what it is handed.
  const actions: RecordedAction[] = [];

  for (const action of decision.actions!) {
    if (wanted === undefined || wanted.has(action.id)) {
      actions.push(action);
    }
  }

  return actions;
}
