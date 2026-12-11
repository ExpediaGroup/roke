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

import type { RokeError, CompactionAsk, CompactionOp, CompactionProgress, CompactionTrigger, EntryId, Model, ProducerRef, RuntimeEvent, SpineEntry, Summary, TurnOpening, Usage } from '../core/index.js';
import { CoreErrors, eventsFor, isRokeError, recordedValue, toRuntimeError } from '../core/index.js';
import { callerIds, claimsForbidden, exchangeSplitBy, foreignExecution, stamped } from '../runtime/index.js';
import type { ChildIdentity } from '../runtime/index.js';
import { attempt, buildHookError, DEFAULT_HOOK_TIMEOUT_MS } from './hook-runner.js';
import type { SpineSource } from './loop-types.js';
import { liveSpineOf, spineSearch } from './loop-utils.js';

/**
 * Shared by every compaction boundary; whether to compact is always the model's call. Each
 * consultation ends in one outcome event: a model that returns no op has declined, one that throws
 * or times out has failed, and an op the spine cannot take is skipped. None fails the turn.
 */

const COMPACTION_REF: ProducerRef = { id: 'turn:compaction', kind: 'turn', name: 'compaction' };
const STRATEGY_REF: ProducerRef = { id: 'middleware:compaction-strategy', kind: 'middleware', name: 'compaction-strategy' };

interface CompactionStepFields {
  model: Model;
  /** The model's state folded over the spine, handed to `compact` as it is. */
  state: unknown;
  trigger: CompactionTrigger;
  tokenUsage: Usage;
  /** Model calls so far this turn; 0 at turn entry and resume. */
  iteration: number;
  request: TurnOpening;
  signal?: AbortSignal;
  /** Bounds one consultation, like a hook; unset is the hook default, `DEFAULT_HOOK_TIMEOUT_MS`. */
  timeoutMs?: number;
  executionId?: string;
  /** The loop's own parent: a model's compaction must not speak as it either. */
  parentExecutionId?: string;
}

/**
 * A successful apply rewrites the spine through `compaction`: a writer's (`records`), or a bare
 * one's, which offers no `search`. An op naming what the spine pins is skipped, so it stays.
 */
export type CompactionStepOptions = CompactionStepFields & SpineSource;

export interface CompactionStepResult {
  status: CompactionProgress['status'];
  events: RuntimeEvent[];
}

function progressEvent(executionId: string, producer: ProducerRef, details: CompactionProgress): RuntimeEvent {
  return {
    type: 'execution.progress',
    executionId,
    timestamp: Date.now(),
    producer,
    message: `compaction ${details.status}`,
    details,
  };
}

function operationCounts(op: CompactionOp): { dropped: number; inserted: number } {
  return {
    dropped: op.drop?.length ?? 0,
    inserted: (op.insert ?? []).reduce((sum, group) => sum + group.summaries.length, 0),
  };
}

// What the spine holds after the drop: an anchor must be among it, and `'end'` only lands on none of it.
function unknownIds(entries: readonly SpineEntry[], op: CompactionOp): string[] {
  const live = new Set(entries.map((entry) => entry.id));
  const dropped = new Set<EntryId>();
  const unknown: string[] = [];

  for (const id of op.drop ?? []) {
    if (!live.has(id) || dropped.has(id)) {
      unknown.push(id);
    }

    dropped.add(id);
  }

  let filled = entries.length > dropped.size;

  for (const { before, summaries } of op.insert ?? []) {
    const dead = before === 'end' ? filled : !live.has(before) || dropped.has(before);

    if (dead) {
      unknown.push(before);
    }

    filled ||= summaries.length > 0;
  }

  return unknown;
}

type Refusal = { readonly reason: string; readonly [detail: string]: unknown };

// Each is a rule the fold refuses a record by; asked first, so the turn goes on without the op.
function refusalOf(entries: readonly SpineEntry[], pinned: ReadonlySet<EntryId>, op: CompactionOp): Refusal | undefined {
  const named = op.drop ?? [];
  const held = named.filter((id) => pinned.has(id));

  if (held.length > 0) {
    return { reason: 'pinned', ids: held };
  }

  const unknown = unknownIds(entries, op);

  if (unknown.length > 0) {
    return { reason: 'unknown entry', ids: unknown };
  }

  const split = exchangeSplitBy(entries, new Set(named));

  return split === undefined ? undefined : { reason: 'splits an exchange', id: split };
}

// A summary's body is a model field, which no schema walks: taken to its record form here, so
// `evolve` reads the same value live and on refold, and one with no JSON form is not applied.
function recordedSummary(summary: Summary): Summary {
  if (summary.body === undefined) {
    throw CoreErrors.VALIDATION_FAILED.create('a summary holds no body', { field: 'body' });
  }

  return { body: recordedValue(summary.body) };
}

function recordedOp(op: CompactionOp): CompactionOp {
  if (op.insert === undefined) {
    return op;
  }

  return { ...op, insert: op.insert.map(({ before, summaries }) => ({ before, summaries: summaries.map(recordedSummary) })) };
}

// The boundary's details first: a serializer refusal carries its own `reason`, which is not the
// step's, so what it says rides in the boundary's message.
function recordRefused(error: RokeError): Refusal {
  return { ...error.details, reason: 'record refused', code: error.code, error: error.message };
}

export async function runCompactionStep(options: CompactionStepOptions): Promise<CompactionStepResult> {
  const { model, state, trigger, tokenUsage, iteration, request, records, signal, timeoutMs } = options;
  const spine = liveSpineOf(options);
  const executionId = options.executionId ?? '';
  const events: RuntimeEvent[] = [];
  const { entries } = spine;
  const countBefore = entries.length;
  const unchanged = { before: countBefore, after: countBefore };
  const pinned = spine.pinned();
  const search = spineSearch(records);
  const { parentExecutionId } = options;
  const producer: ProducerRef = { ...COMPACTION_REF, ...(parentExecutionId === undefined ? {} : { parentExecutionId }) };
  const ask: CompactionAsk = Object.freeze({ state, entries, pinned, trigger, tokenUsage, iteration, request, ...(search ? { search } : {}) });

  // Held to a child's identity so nothing the model emits here is read as the loop's own model call or answer.
  const strategyRef: ProducerRef = { ...STRATEGY_REF, parentExecutionId: executionId };
  const strategyExecutionId = crypto.randomUUID();
  const forbidden = options.executionId ? callerIds({ executionId: options.executionId, parentExecutionId: options.parentExecutionId }) : new Set<string>();
  const identity: ChildIdentity = { owner: { executionId: strategyExecutionId, producer: strategyRef }, forbidden };
  const lifecycle = eventsFor(strategyExecutionId, strategyRef);
  let forged: string | undefined;
  let settled = false;

  // The events array is returned by reference, so an emit after the model's call settled would land past its terminal.
  function forward(event: RuntimeEvent): void {
    if (settled) {
      return;
    }

    if (claimsForbidden(event, identity)) {
      forged ??= foreignExecution(event, identity).message;

      return;
    }

    events.push(stamped(event, identity));
  }

  function notApplied(details: Exclude<CompactionProgress, { status: 'applied' }>): CompactionStepResult {
    events.push(progressEvent(executionId, producer, details));

    return { status: details.status, events };
  }

  function failOpen(error: unknown): CompactionStepResult {
    const failure = buildHookError({ executionId }, 'compaction', error);

    events.push(lifecycle.failed(toRuntimeError(error)));

    return notApplied({ kind: 'compaction', status: 'failed', trigger, entries: unchanged, code: failure.code, error: failure.message });
  }

  function declined(): CompactionStepResult {
    return notApplied({ kind: 'compaction', status: 'declined', trigger, entries: unchanged });
  }

  let op: CompactionOp | undefined;

  events.push(lifecycle.started());

  try {
    op = await attempt(
      async (callSignal) => model.compact?.(ask, { emit: forward, signal: callSignal, parentExecutionId: strategyExecutionId }),
      { timeoutMs: timeoutMs ?? DEFAULT_HOOK_TIMEOUT_MS, signal },
    );
  }
  catch (error) {
    if (signal?.aborted) {
      throw error;
    }

    return failOpen(error);
  }
  finally {
    settled = true;
  }

  // A model that spoke as the loop did not do what it was asked: it fails open, as a throw does.
  if (forged !== undefined) {
    return failOpen(CoreErrors.HOOK_ERROR.create(forged));
  }

  events.push(lifecycle.completed(undefined));

  if (!op) {
    return declined();
  }

  const operation = operationCounts(op);

  // An op that names nothing changes nothing: a decline, so an overflow is not retried on the same prompt.
  if (operation.dropped + operation.inserted === 0) {
    return declined();
  }

  function skipped(refusal: Refusal): CompactionStepResult {
    return notApplied({ ...refusal, kind: 'compaction', status: 'skipped', trigger, entries: unchanged });
  }

  const refusal = refusalOf(entries, pinned, op);

  if (refusal) {
    return skipped(refusal);
  }

  let recorded: CompactionOp;

  try {
    recorded = recordedOp(op);
  }
  catch (error) {
    // The boundary's refusals (no JSON form, too deep, over the cap alone), as a staged record's are.
    if (!isRokeError(error)) {
      throw error;
    }

    return skipped(recordRefused(error));
  }

  const staged = spine.compaction(recorded, `compaction (${trigger})`);

  if (staged.kind === 'refused') {
    return skipped(recordRefused(staged.error));
  }

  events.push(progressEvent(executionId, producer, {
    kind: 'compaction',
    status: 'applied',
    trigger,
    entries: { before: countBefore, after: entries.length },
    ...operation,
    records: staged.records,
  }));

  return { status: 'applied', events };
}
