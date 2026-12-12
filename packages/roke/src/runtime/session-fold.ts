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

// No table stores the recovery graph's edges: only this fold and session/ids.ts' branch digest build it.
import { CoreErrors, creatingSeqOf, entryId, insertedEntryId } from '../core/index.js';
import { withReading } from './entry-reading.js';
import type { RokeError, TurnResult, EphemeralInput, JsonObject, JsonValue, ModelPin, RequestDelivery, RequestInput, RequestRecord, SettlementTrim } from '../core/index.js';
import type {
  Answer,
  CompactionOp,
  EntryId,
  PauseMetadata,
  RecordedAction,
  RecordedDecision,
  ReducedState,
  SessionRecord,
  SpineEntry,
  Summary,
} from '../core/index.js';

/** Per call: a batch can mix a call that never started with one whose outcome is unknown. */
export type ActionExecutionState =
  | { readonly kind: 'idle' }
  /** The pause's calls, in its order: one for a `defer` or `reenter` pause, every gated call of the batch for `immediate`. */
  | { readonly kind: 'awaiting-resume'; readonly actionIds: readonly string[] }
  | {
    readonly kind: 'outstanding';
    /** No `action-intent` covers these: they never ran and are safe to run once. */
    readonly neverStarted: readonly string[];
    /** A `action-intent` covers these: they may have run, so at-most-once applies. */
    readonly outcomeUnknown: readonly string[];
  };

/** The latest `halt` written after the request's admission: whoever holds the session's claim settles the request, never the fold. */
export interface PendingHalt {
  readonly action: 'cancel';
  readonly seq: number;
  readonly reason?: string;
}

export interface PendingRequest {
  readonly requestId: string;
  /** The retention floor never passes it. */
  readonly seq: number;
  /** The admission is the first, each `attempt` record one more. */
  readonly attempts: number;
  readonly input: RequestInput;
  readonly delegation?: JsonValue;
  readonly ephemeral: readonly EphemeralInput[];
  readonly halt?: PendingHalt;
  /** Absent for `queue`, as on the record. */
  readonly deliver?: Exclude<RequestDelivery, 'queue'>;
}

/** What a running turn may take, durability aside: shared so the writer's count and its offer cannot drift. */
export function isSteerable(request: PendingRequest): boolean {
  return request.deliver !== undefined && request.halt === undefined;
}

/** `seq`, `attempt` and `result` are absent when only the ledger remembers it. */
export interface SettledRequest {
  readonly requestId: string;
  readonly seq?: number;
  readonly attempt?: number;
  /** Stamped with the reading session's id and an empty action log, which a settlement does not store. */
  readonly result?: TurnResult;
  readonly trimmed?: readonly SettlementTrim[];
  /** From the `state` a suspended turn's commit wrote just after the settlement. */
  readonly pause?: PauseMetadata;
}

export interface RequestInbox {
  /** In admission order. */
  readonly pending: readonly PendingRequest[];
  readonly settled: ReadonlyMap<string, SettledRequest>;
}

export interface FoldInput {
  /** Records in ascending `seq` order over `[retainedFromSeq, head]`. */
  readonly records: readonly SessionRecord[];
  readonly head: number;
  /** A missing id created below it was pruned; at or above it, the log is corrupt. */
  readonly retainedFromSeq: number;
  /** An `admitted` record addressed elsewhere (a fork's copy) is ignored; a settlement's result answers as this session's. */
  readonly sessionId: string;
}

/**
 * The resume that claimed a pause, and the seq of the claim's own record: a newer opening outranks it by that seq.
 * `decisions` is empty for a claim that decided no calls (an untagged one, or a `defer`, `reenter` or budget pause).
 */
export interface ResumeClaim {
  readonly requestId?: string;
  readonly seq: number;
  readonly decisions: readonly RecordedDecision[];
}

export interface FoldResult {
  readonly entries: readonly SpineEntry[];
  /** The latest decision on the live spine. */
  readonly finalDecision: SpineEntry | undefined;
  /**
   * The latest control state, including any later answer's reducer checkpoint.
   * Absent until the first state or checkpoint. See `resumed` for the latest resume claim.
   */
  readonly state: ReducedState | undefined;
  /** The latest resume claim in range, kept across later `state` records; only a newer claim replaces it. */
  readonly resumed: ResumeClaim | undefined;
  readonly actionExecution: ActionExecutionState;
  /** Keyed by {@link intentKey}, for {@link actionExecutionOf} to classify the spine again as it grows. */
  readonly intents: ReadonlySet<string>;
  /** The floor the next `state` record should carry. */
  readonly retainedFromSeq: number;
  readonly requests: RequestInbox;
  /** The model the latest `state` record was written under; `undefined` with no `state` record. */
  readonly pin: ModelPin | undefined;
}

export type SessionLogCorruptReason =
  | 'records-out-of-order'
  | 'range-incomplete'
  | 'record-out-of-range'
  | 'unknown-entry-id'
  | 'intent-anchor-invalid'
  | 'unanswered-mid-spine'
  | 'duplicate-action-id'
  | 'orphan-answer'
  | 'compaction-names-pinned'
  | 'compaction-splits-exchange'
  | 'pin-changed'
  | 'pause-call-mismatch'
  | 'resume-decision-unowned'
  | 'paused-call-has-intent'
  | 'pause-without-gated-call'
  | 'request-admitted-twice'
  | 'request-attempt-without-admission'
  | 'request-attempt-out-of-order'
  | 'request-settled-twice';

function corrupt(reason: SessionLogCorruptReason, message: string, details: Record<string, unknown> = {}): RokeError {
  return CoreErrors.SESSION_LOG_CORRUPT.create(message, { reason, ...details });
}

// Below the floor the reference is known-pruned and the operation a no-op; at or above it, the log is corrupt.
function requireKnownPruned(kind: string, id: EntryId, floor: number, seq: number, field: string): void {
  if (creatingSeqOf(id) < floor) {
    return;
  }

  throw corrupt('unknown-entry-id', `${kind} at seq ${seq}: ${field} names unknown live entry "${id}"`, { id, seq, field });
}

/** Bound to the decision, so a marker cannot cover another decision's call of the same id. */
export function intentKey(anchor: EntryId, actionId: string): string {
  return `${anchor}\u0000${actionId}`;
}

/** Inverts `intentKey`, so a floor drops a key by its anchor's creating seq. Every key comes from `intentKey`, so it holds the separator. */
function intentAnchor(key: string): EntryId {
  return key.slice(0, key.indexOf('\u0000'));
}

/** An entry record's body as the fold reads it, in the runtime's types. */
export interface OpeningBody {
  readonly kind: 'entry';
  readonly entry: 'opening';
  /** The request whose input this is: a redelivery finds its exchange by it. */
  readonly requestId?: string;
  /** Taken by a running turn, not opening one. */
  readonly steer?: true;
  /** What a person sent with a resume, inside the turn it resumes; never with `steer`. */
  readonly resume?: true;
  readonly input: JsonValue;
}

export interface DecisionBody {
  readonly kind: 'entry';
  readonly entry: 'decision';
  readonly op: 'act' | 'finish';
  readonly actions?: RecordedAction[];
  readonly text?: string;
  readonly structured?: JsonValue;
  readonly body?: JsonValue;
}

export type AnswerBody = { readonly kind: 'entry'; readonly entry: 'answer'; readonly sessionState?: JsonObject } & Answer;

export type SummaryBody = { readonly kind: 'entry'; readonly entry: 'summary' } & Summary;

export type EntryBody = OpeningBody | DecisionBody | AnswerBody | SummaryBody;

const NO_ACTIONS: readonly RecordedAction[] = Object.freeze([]);
const EMPTY_STRINGS: readonly string[] = Object.freeze([]);

// Each action, not its array: JSC moves a frozen array into a larger storage form, so the array
// stays readonly by type. An action's `input`, an answer's `output`, an
// opening's `input` and a `body` are the record's own values and are not frozen.
function freezeBody(body: EntryBody): void {
  if (body.entry === 'decision' && body.actions !== undefined) {
    for (const action of body.actions) {
      Object.freeze(action);
    }
  }
  else if (body.entry === 'answer' && body.cut !== undefined) {
    Object.freeze(body.cut);
  }
}

// Every field set, absent ones undefined: one object shape for every entry keeps the turn-start reads monomorphic.
// Frozen as it is folded, so a hook is handed the live spine and never a copy of it.
function entryOf(id: EntryId, seq: number, body: EntryBody): SpineEntry {
  const decision = body.entry === 'decision' ? body : undefined;
  const opening = body.entry === 'opening' ? body : undefined;
  const summary = body.entry === 'summary' ? body : undefined;
  const answer = body.entry === 'answer' ? body : undefined;

  freezeBody(body);

  return Object.freeze(withReading({
    id,
    seq,
    kind: body.entry,
    op: decision?.op,
    actions: decision ? (decision.actions ?? NO_ACTIONS) : undefined,
    text: decision?.text,
    structured: decision?.structured,
    body: decision !== undefined ? decision.body : summary?.body,
    actionId: answer?.actionId,
    status: answer?.status,
    output: answer?.output,
    cut: answer?.cut,
    input: opening?.input,
    requestId: opening?.requestId,
    steer: opening?.steer,
    resume: opening?.resume,
  }));
}

/** The fold's rules over the live spine, numbered by the caller: a fold by the records it folds, a bare spine by a count. */
export interface LiveSpine {
  /** The lowest live sequence, even when a newer summary precedes it. */
  oldest(): SpineEntry | undefined;
  readonly entries: readonly SpineEntry[];
  /** Every action id the live entries hold. */
  readonly callIds: ReadonlySet<string>;
  /** Each unanswered call's id, to the decision that made it: only the final decision's calls can be open. */
  readonly open: ReadonlyMap<string, EntryId>;
  /** Each answered call's id, to its answer. */
  readonly answerOf: ReadonlyMap<string, EntryId>;
  /** Each live opening's request id, to the opening. */
  readonly openings: ReadonlyMap<string, EntryId>;
  /** The latest decision on the live spine. */
  final(): SpineEntry | undefined;
  /** Refused, leaving the spine as it was, if the body breaks a rule. */
  entry(seq: number, body: EntryBody): SpineEntry;
  /** What no compaction may name: open calls, the final decision and its answers, and the openings of `pending` requests. */
  pinned(pending: Iterable<string>): ReadonlySet<EntryId>;
  /** Each op in turn, the i-th as the record at `seq + i`, then swapped in: an op the fold refuses throws and leaves the spine as it was. */
  compaction(ops: readonly CompactionOp[], seq: number, floor: number, pinned: ReadonlySet<EntryId>): void;
}

/** The fold's duplicate rule for a decision about to be appended: also catches an id it holds twice. */
export function repeatedActionId(held: ReadonlySet<string>, actions: readonly RecordedAction[] | undefined): string | undefined {
  if (actions === undefined) {
    return undefined;
  }

  // Index scan for common small batches so hot turns allocate nothing; Set fallback keeps large batches O(N).
  if (actions.length <= 8) {
    for (let i = 0; i < actions.length; ++i) {
      const actionId = actions[i]!.id;

      if (held.has(actionId)) {
        return actionId;
      }

      for (let j = 0; j < i; ++j) {
        if (actions[j]!.id === actionId) {
          return actionId;
        }
      }
    }

    return undefined;
  }

  const own = new Set<string>();

  for (let i = 0; i < actions.length; ++i) {
    const actionId = actions[i]!.id;

    if (held.has(actionId) || own.has(actionId)) {
      return actionId;
    }

    own.add(actionId);
  }

  return undefined;
}

function assertFreshCalls(actions: readonly RecordedAction[], callIds: ReadonlySet<string>, id: EntryId): void {
  const repeated = repeatedActionId(callIds, actions);

  if (repeated !== undefined) {
    throw corrupt('duplicate-action-id', `action id "${repeated}" appears more than once in the live spine (again at entry "${id}")`, { actionId: repeated, id });
  }
}

// A call is answered right after its decision, before anything else opens or is decided.
function assertNoOpenCalls(open: ReadonlyMap<string, EntryId>, id: EntryId, kind: SpineEntry['kind']): void {
  if (open.size === 0) {
    return;
  }

  const unanswered = [...open.keys()];

  throw corrupt('unanswered-mid-spine', `${kind} "${id}" follows unanswered action ${unanswered.join(', ')}`, { id, unanswered });
}

interface Dropped {
  readonly next: SpineEntry[];
  readonly dropped: SpineEntry[];
}

/**
 * The first entry `named` drops while it keeps a live partner: a decision whose answer stays, or an
 * answer whose decision stays. Either leaves a call or a result a provider refuses alone.
 */
export function exchangeSplitBy(entries: readonly SpineEntry[], named: ReadonlySet<EntryId>): EntryId | undefined {
  const decisionOf = new Map<string, EntryId>();
  const answerOf = new Map<string, EntryId>();

  for (let i = 0; i < entries.length; ++i) {
    const entry = entries[i]!;
    const { actions } = entry;

    if (actions !== undefined) {
      for (let j = 0; j < actions.length; ++j) {
        decisionOf.set(actions[j]!.id, entry.id);
      }
    }

    if (entry.actionId !== undefined) {
      answerOf.set(entry.actionId, entry.id);
    }
  }

  for (let i = 0; i < entries.length; ++i) {
    const entry = entries[i]!;

    if (!named.has(entry.id)) {
      continue;
    }

    if (entry.actionId !== undefined) {
      const decision = decisionOf.get(entry.actionId);

      if (decision !== undefined && !named.has(decision)) {
        return entry.id;
      }
    }

    const { actions } = entry;

    if (actions !== undefined) {
      for (let j = 0; j < actions.length; ++j) {
        const answer = answerOf.get(actions[j]!.id);

        if (answer !== undefined && !named.has(answer)) {
          return entry.id;
        }
      }
    }
  }

  return undefined;
}

// One pass for every id, not a scan and a splice each, which made a large compaction quadratic.
function dropEntries(entries: readonly SpineEntry[], op: CompactionOp, seq: number, floor: number, pinned: ReadonlySet<EntryId>): Dropped {
  if (op.drop === undefined || op.drop.length === 0) {
    return { next: [...entries], dropped: [] };
  }

  const named = new Set(op.drop);

  for (const id of named) {
    if (pinned.has(id)) {
      throw corrupt('compaction-names-pinned', `compaction at seq ${seq} drops entry "${id}", which a call, its answer or a pending request still needs`, { id, seq });
    }
  }

  const split = exchangeSplitBy(entries, named);

  if (split !== undefined) {
    throw corrupt('compaction-splits-exchange', `compaction at seq ${seq} drops entry "${split}" and keeps the call or the answer it pairs with`, { id: split, seq });
  }

  const next: SpineEntry[] = [];
  const dropped: SpineEntry[] = [];
  // As a splice per id would find them: an id named again was gone after its first naming.
  const found = new Set<EntryId>();

  for (let i = 0; i < entries.length; ++i) {
    const entry = entries[i]!;

    if (named.has(entry.id)) {
      dropped.push(entry);
      found.add(entry.id);
    }
    else {
      next.push(entry);
    }
  }

  for (const id of op.drop) {
    if (!found.delete(id)) {
      requireKnownPruned('compaction', id, floor, seq, 'drop');
    }
  }

  return { next, dropped };
}

function indexOfEntry(entries: readonly SpineEntry[], id: EntryId): number {
  for (let index = entries.length - 1; index >= 0; --index) {
    if (entries[index]!.id === id) {
      return index;
    }
  }

  return -1;
}

/**
 * Where a read places a summary whose anchor the floor has passed. The anchor was live when its
 * compaction was written and was dropped since, so it stood before every entry the read holds but
 * those placed before such an anchor: the summary goes into that run at the head, after every entry
 * of it whose anchor came no later. An appended entry stands where its seq says, so anchors order by
 * their creating seq; a summary used as an anchor is ordered by its compaction's, the one place
 * this can differ from the spine the records were written over.
 */
function headPlace(entries: readonly SpineEntry[], head: ReadonlyMap<EntryId, number>, key: number): number {
  let at = 0;

  while (at < entries.length && (head.get(entries[at]!.id) ?? Number.POSITIVE_INFINITY) <= key) {
    at += 1;
  }

  return at;
}

function insertSummaries(entries: SpineEntry[], op: CompactionOp, seq: number, floor: number, head: Map<EntryId, number>): void {
  // Anchors are ids, so an earlier group's splice cannot invalidate a later one's position. The id
  // counter spans groups so two groups in one record cannot mint the same id.
  let insertedCount = 0;

  for (const { before, summaries } of op.insert ?? []) {
    // At the end only of an empty spine: anywhere else it would land after the calls a turn still owes.
    if (before === 'end' && entries.length > 0) {
      throw corrupt('unknown-entry-id', `compaction at seq ${seq}: an insert at the end needs an empty spine, and this one holds ${entries.length} entries`, { anchor: before, seq });
    }

    const found = before === 'end' ? 0 : indexOfEntry(entries, before);
    const pruned = found === -1 && creatingSeqOf(before) < floor;

    if (found === -1 && !pruned) {
      throw corrupt('unknown-entry-id', `compaction at seq ${seq}: insert anchor "${before}" is not a live entry`, { anchor: before, seq, floor });
    }

    // A summary placed before one at the head is at the head too, under the same anchor.
    const key = pruned ? creatingSeqOf(before) : before === 'end' ? undefined : head.get(before);
    const at = pruned ? headPlace(entries, head, key!) : found;
    const inserted = summaries.map((summary) => entryOf(insertedEntryId(seq, insertedCount++), seq, { kind: 'entry', entry: 'summary', body: summary.body }));

    if (key !== undefined) {
      for (const entry of inserted) {
        head.set(entry.id, key);
      }
    }

    entries.splice(at, 0, ...inserted);
  }
}

export function liveSpine(): LiveSpine {
  const entries: SpineEntry[] = [];
  const callIds = new Set<string>();
  const open = new Map<string, EntryId>();
  const answerOf = new Map<string, EntryId>();
  const openings = new Map<string, EntryId>();
  const head = new Map<EntryId, number>();
  let finalDecision: SpineEntry | undefined;
  let oldest: SpineEntry | undefined;

  function keep(entry: SpineEntry): void {
    entries.push(entry);

    if (!oldest || entry.seq < oldest.seq) {
      oldest = entry;
    }
  }

  function admit(entry: SpineEntry): void {
    if (entry.kind === 'decision') {
      assertNoOpenCalls(open, entry.id, entry.kind);
      assertFreshCalls(entry.actions!, callIds, entry.id);

      for (const action of entry.actions!) {
        callIds.add(action.id);
        open.set(action.id, entry.id);
      }

      finalDecision = entry;
    }
    else if (entry.kind === 'answer') {
      const actionId = entry.actionId!;

      if (!open.has(actionId)) {
        throw corrupt('orphan-answer', `answer "${entry.id}" answers "${actionId}", which no open call holds`, { id: entry.id, actionId });
      }

      open.delete(actionId);
      answerOf.set(actionId, entry.id);
    }
    else {
      assertNoOpenCalls(open, entry.id, entry.kind);

      if (entry.requestId !== undefined) {
        openings.set(entry.requestId, entry.id);
      }
    }

    keep(entry);
  }

  function forget(entry: SpineEntry): void {
    head.delete(entry.id);

    if (entry.kind === 'decision') {
      for (const action of entry.actions!) {
        callIds.delete(action.id);
      }
    }
    else if (entry.kind === 'answer') {
      answerOf.delete(entry.actionId!);
    }
    else if (entry.requestId !== undefined && openings.get(entry.requestId) === entry.id) {
      openings.delete(entry.requestId);
    }
  }

  return {
    entries,
    callIds,
    open,
    answerOf,
    openings,
    oldest() {
      return oldest;
    },
    final() {
      return finalDecision;
    },
    entry(seq, body) {
      const entry = entryOf(entryId(seq), seq, body);
      admit(entry);

      return entry;
    },
    pinned(pending) {
      const pinned = new Set<EntryId>(open.values());

      if (finalDecision) {
        pinned.add(finalDecision.id);

        for (const action of finalDecision.actions!) {
          const answer = answerOf.get(action.id);

          if (answer !== undefined) {
            pinned.add(answer);
          }
        }
      }

      for (const requestId of pending) {
        const opening = openings.get(requestId);

        if (opening !== undefined) {
          pinned.add(opening);
        }
      }

      return pinned;
    },
    compaction(ops, seq, floor, pinned) {
      if (ops.length === 0) {
        return;
      }

      let next: SpineEntry[] = entries;
      const dropped: SpineEntry[] = [];
      const nextHead = new Map(head);

      for (let i = 0; i < ops.length; ++i) {
        const step = dropEntries(next, ops[i]!, seq + i, floor, pinned);
        insertSummaries(step.next, ops[i]!, seq + i, floor, nextHead);
        next = step.next;
        dropped.push(...step.dropped);
      }

      for (const [id, key] of nextHead) {
        head.set(id, key);
      }

      for (const entry of dropped) {
        forget(entry);
      }

      // In place, so a reference held across a compaction stays live.
      entries.length = 0;
      oldest = undefined;

      for (let i = 0; i < next.length; ++i) {
        keep(next[i]!);
      }
    },
  };
}

function jsonEqual(a: unknown, b: unknown): boolean {
  if (a === b) {
    return true;
  }

  if (typeof a !== 'object' || typeof b !== 'object' || a === null || b === null || Array.isArray(a) !== Array.isArray(b)) {
    return false;
  }

  if (Array.isArray(a) && Array.isArray(b)) {
    return a.length === b.length && a.every((item, i) => jsonEqual(item, b[i]));
  }

  const left = Object.entries(a);
  const right = b as Record<string, unknown>;

  return left.length === Object.keys(right).length
    && left.every(([key, value]) => Object.hasOwn(right, key) && jsonEqual(value, right[key]));
}

interface PausedCall {
  readonly actionId: string;
  readonly actionName: string;
  readonly actionInput: JsonObject;
}

type CallPause = Exclude<PauseMetadata, { reason: 'budget_exhausted' }>;

function pausedCallsOf(pause: CallPause): readonly PausedCall[] {
  return pause.reason === 'immediate' ? pause.calls : [pause];
}

// Hydration runs the executable the pause names with the input it carries, so both must match the model's call.
function assertPauseMatchesCall(final: SpineEntry, paused: PausedCall): void {
  const action = final.actions!.find((candidate) => candidate.id === paused.actionId);

  if (!action) {
    return;
  }

  if (action.name !== paused.actionName) {
    throw corrupt(
      'pause-call-mismatch',
      `paused on "${paused.actionId}" as action "${paused.actionName}", but the model called "${action.name}"`,
      { pausedActionId: paused.actionId, field: 'actionName', expected: action.name, found: paused.actionName },
    );
  }

  if (!jsonEqual(action.input, paused.actionInput)) {
    throw corrupt(
      'pause-call-mismatch',
      `paused on "${paused.actionId}" with an input that differs from the model's call`,
      { pausedActionId: paused.actionId, field: 'actionInput', expected: action.input, found: paused.actionInput },
    );
  }
}

/** A pause holds exactly its calls: the unanswered calls of a paused spine are the pause's, no more and no fewer. */
function holdsExactly(paused: readonly PausedCall[], unsatisfied: readonly string[]): boolean {
  const pausedIds = new Set(paused.map((call) => call.actionId));

  return pausedIds.size === paused.length && pausedIds.size === unsatisfied.length && unsatisfied.every((id) => pausedIds.has(id));
}

/**
 * The fold's verdict on unanswered calls. Only the final decision's calls can be open, and they are
 * listed in the decision's order.
 */
export function actionExecutionOf(
  final: SpineEntry | undefined,
  open: ReadonlyMap<string, EntryId>,
  intents: ReadonlySet<string>,
  pause: PauseMetadata | undefined,
): ActionExecutionState {
  const unsatisfied: string[] = [];

  if (final && open.size > 0) {
    for (const action of final.actions!) {
      if (open.has(action.id)) {
        unsatisfied.push(action.id);
      }
    }
  }

  if (pause && pause.reason !== 'budget_exhausted') {
    const paused = pausedCallsOf(pause);

    if (final && holdsExactly(paused, unsatisfied)) {
      for (const call of paused) {
        // Only an immediate pause's body has not run; a defer or re-entering body has, so carries an intent.
        if (pause.reason === 'immediate' && intents.has(intentKey(final.id, call.actionId))) {
          throw corrupt(
            'paused-call-has-intent',
            `paused call "${call.actionId}" is covered by an action-intent, which §5.3 forbids for an immediate suspension`,
            { pausedActionId: call.actionId, anchor: final.id },
          );
        }

        assertPauseMatchesCall(final, call);
      }

      return { kind: 'awaiting-resume', actionIds: paused.map((call) => call.actionId) };
    }

    const pausedIds = paused.map((call) => call.actionId);

    throw corrupt(
      'pause-call-mismatch',
      `paused on ${pausedIds.map((id) => `"${id}"`).join(', ')} but the spine has ${unsatisfied.length} unanswered call(s): ${unsatisfied.join(', ') || 'none'}`,
      { pausedActionIds: pausedIds, unsatisfied },
    );
  }

  if (pause && unsatisfied.length > 0) {
    // No resume rule covers a pause with no gated call over unanswered calls, so refuse rather than guess.
    throw corrupt(
      'pause-without-gated-call',
      `pause reason "${pause.reason}" carries no gated call, but ${unsatisfied.length} action(s) are unanswered`,
      { pauseReason: pause.reason, unsatisfied },
    );
  }

  if (unsatisfied.length === 0) {
    return { kind: 'idle' };
  }

  // `unsatisfied` is non-empty only when `final` is defined.
  function covered(id: string): boolean {
    return intents.has(intentKey(final!.id, id));
  }

  return {
    kind: 'outstanding',
    neverStarted: unsatisfied.filter((id) => !covered(id)),
    outcomeUnknown: unsatisfied.filter(covered),
  };
}

/**
 * Shared by the fold and the writer, so the floor a turn writes is the floor its fold computes. A
 * foreign admission holds the floor while an attempt of its request is in range: a fold from above
 * it would read that attempt as one with no admission.
 */
export function nextRetentionFloor(
  entries: readonly Pick<SpineEntry, 'seq'>[],
  head: number,
  pending: readonly Pick<PendingRequest, 'seq'>[],
  foreign: ReadonlyMap<string, ForeignAdmission>,
): number {
  if (entries.length === 0 && pending.length === 0) {
    return head + 1;
  }

  let floor = Number.POSITIVE_INFINITY;

  for (const entry of entries) {
    floor = Math.min(floor, entry.seq);
  }

  for (const request of pending) {
    floor = Math.min(floor, request.seq);
  }

  return heldByForeign(floor, foreign);
}

/** Lowering the floor to one admission can bring another's attempt into range, so it repeats until none does. */
function heldByForeign(base: number, foreign: ReadonlyMap<string, ForeignAdmission>): number {
  // Only a fork holds foreign admissions; every other commit skips the walk and its iterator.
  if (foreign.size === 0) {
    return base;
  }

  let floor = base;
  let lowered = true;

  while (lowered) {
    lowered = false;

    for (const admission of foreign.values()) {
      if (admission.seq < floor && admission.lastAttemptSeq !== undefined && admission.lastAttemptSeq >= floor) {
        floor = admission.seq;
        lowered = true;
      }
    }
  }

  return floor;
}

/** A request admitted to another session, at the seq of its first admission and its last attempt. */
export interface ForeignAdmission {
  readonly seq: number;
  readonly lastAttemptSeq?: number;
}

/** The inbox as the fold keeps it. */
export interface InboxFold {
  /** In admission order. */
  readonly pending: PendingRequest[];
  readonly settled: Map<string, SettledRequest>;
  /** Admitted to another session (a fork's copy): their attempts are that session's too. */
  readonly foreign: Map<string, ForeignAdmission>;
  /**
   * At the seq of the first. The floor keeps a pending admission but not a settled one, so an attempt
   * can outlive its admission only when its request settles in range.
   */
  readonly orphanAttempts: Map<string, number>;
}

type AdmittedBody = Pick<Extract<RequestRecord, { op: 'admitted' }>, 'requestId' | 'input' | 'delegation' | 'ephemeral' | 'deliver'>;
type SettledBody = Pick<Extract<RequestRecord, { op: 'settled' }>, 'requestId' | 'attempt' | 'result' | 'trimmed'>;
type HaltBody = Pick<Extract<RequestRecord, { op: 'halt' }>, 'action' | 'reason'>;

function pendingOf(admitted: AdmittedBody, seq: number): PendingRequest {
  return {
    requestId: admitted.requestId,
    seq,
    attempts: 1,
    input: admitted.input,
    ...(admitted.delegation === undefined ? {} : { delegation: admitted.delegation }),
    ephemeral: admitted.ephemeral ?? [],
    ...(admitted.deliver === undefined ? {} : { deliver: admitted.deliver }),
  };
}

/** Rebuilt as `sessionId`'s: a fork reads its parent's settlements, and a retry sent to it answers as the fork. */
function settledOf(settled: SettledBody, seq: number, sessionId: string): SettledRequest {
  const { result } = settled;

  return {
    requestId: settled.requestId,
    seq,
    attempt: settled.attempt,
    result: { ...result, sessionId, metadata: { ...result.metadata, actionLog: [] } },
    ...(settled.trimmed === undefined ? {} : { trimmed: settled.trimmed }),
  };
}

/** Every pending request was admitted before the halt, so each is covered; a halt over none is a no-op, as when it lands beside a turn's commit. */
function haltPending(pending: PendingRequest[], halted: HaltBody, seq: number): void {
  const halt: PendingHalt = { action: halted.action, seq, ...(halted.reason === undefined ? {} : { reason: halted.reason }) };

  for (let index = 0; index < pending.length; ++index) {
    pending[index] = { ...pending[index]!, halt };
  }
}

/**
 * Moves `settled` from one `state` record's ledger to the next: ids `next` lacks are forgotten and
 * its ids are settled with no result. A settlement in range wins over the ledger, on the add and
 * on the delete.
 */
function applyLedger(
  settled: Map<string, SettledRequest>,
  previous: readonly string[] | undefined,
  next: readonly string[] | undefined,
  kept: ReadonlySet<string>,
): void {
  if (previous !== undefined) {
    for (let i = 0; i < previous.length; ++i) {
      const requestId = previous[i]!;

      if (!kept.has(requestId) && settled.get(requestId)?.seq === undefined) {
        settled.delete(requestId);
      }
    }
  }

  if (next !== undefined) {
    for (let i = 0; i < next.length; ++i) {
      const requestId = next[i]!;

      if (!settled.has(requestId)) {
        settled.set(requestId, { requestId });
      }
    }
  }
}

function admit(inbox: InboxFold, record: Extract<FoldedRequest, { op: 'admitted' }>, seq: number, sessionId: string): void {
  if (record.sessionId !== sessionId) {
    if (!inbox.foreign.has(record.requestId)) {
      inbox.foreign.set(record.requestId, { seq });
    }

    return;
  }

  // Settled first by a writer that did not admit (the bare harness): the request already ran.
  if (inbox.settled.has(record.requestId)) {
    return;
  }

  if (inbox.pending.some((request) => request.requestId === record.requestId)) {
    throw corrupt('request-admitted-twice', `request "${record.requestId}" is admitted again at seq ${seq} while pending`, { requestId: record.requestId, seq });
  }

  inbox.pending.push(pendingOf(record, seq));
}

function attemptWithoutAdmission(requestId: string, seq: number): RokeError {
  return corrupt('request-attempt-without-admission', `the attempt of request "${requestId}" at seq ${seq} names no pending request`, { requestId, seq });
}

function assertOrphansSettled(inbox: InboxFold): void {
  for (const [requestId, seq] of inbox.orphanAttempts) {
    if (!inbox.settled.has(requestId)) {
      throw attemptWithoutAdmission(requestId, seq);
    }
  }
}

function recordAttempt(inbox: InboxFold, record: Extract<FoldedRequest, { op: 'attempt' }>, seq: number): void {
  const index = inbox.pending.findIndex((request) => request.requestId === record.requestId);

  if (index === -1) {
    if (inbox.settled.has(record.requestId)) {
      throw attemptWithoutAdmission(record.requestId, seq);
    }

    const foreign = inbox.foreign.get(record.requestId);

    if (foreign) {
      inbox.foreign.set(record.requestId, { ...foreign, lastAttemptSeq: seq });
      return;
    }

    if (!inbox.orphanAttempts.has(record.requestId)) {
      inbox.orphanAttempts.set(record.requestId, seq);
    }

    return;
  }

  const request = inbox.pending[index]!;

  if (record.attempt !== request.attempts + 1) {
    throw corrupt('request-attempt-out-of-order', `request "${record.requestId}" records attempt ${record.attempt} at seq ${seq} after ${request.attempts}`, { requestId: record.requestId, seq, attempt: record.attempt, attempts: request.attempts });
  }

  inbox.pending[index] = { ...request, attempts: record.attempt };
}

function settle(inbox: InboxFold, record: Extract<FoldedRequest, { op: 'settled' }>, seq: number, sessionId: string): void {
  if (inbox.settled.has(record.requestId)) {
    throw corrupt('request-settled-twice', `request "${record.requestId}" is settled again at seq ${seq}`, { requestId: record.requestId, seq });
  }

  const index = inbox.pending.findIndex((request) => request.requestId === record.requestId);

  if (index !== -1) {
    inbox.pending.splice(index, 1);
  }

  inbox.orphanAttempts.delete(record.requestId);
  inbox.settled.set(record.requestId, settledOf(record, seq, sessionId));
}

function foldRequest(inbox: InboxFold, record: FoldedRequest, seq: number, sessionId: string): void {
  switch (record.op) {
    case 'admitted':
      admit(inbox, record, seq, sessionId);
      break;
    case 'attempt':
      recordAttempt(inbox, record, seq);
      break;
    case 'settled':
      settle(inbox, record, seq, sessionId);
      break;
    case 'halt':
      haltPending(inbox.pending, record, seq);
      break;
    default: {
      const unhandled: never = record;
      throw new Error(`Unhandled request operation: ${JSON.stringify(unhandled)}`);
    }
  }
}

// A suspended turn commits its settlement and then its `state`, whose pause is the one a retry replays.
function keepSuspendedPause(inbox: InboxFold, settled: SettledRequest | undefined, state: ReducedState): void {
  if (settled?.result?.outcome !== 'suspended' || state.pause === undefined) {
    return;
  }

  inbox.settled.set(settled.requestId, { ...settled, pause: state.pause });
}

type Envelope = 'v' | 'epoch' | 'at';
type FoldedRequest = RequestRecord extends infer Stored ? (Stored extends unknown ? Omit<Stored, Envelope | 'seq'> : never) : never;

/**
 * A record's body as the fold reads it, in the runtime's types, so a stored record and a body the
 * writer stages both fold as they are, with no copy to carry the seq.
 */
export type FoldedRecord =
  | EntryBody
  | ({ readonly kind: 'compaction' } & CompactionOp)
  | { readonly kind: 'state'; readonly state: ReducedState; readonly pin: ModelPin }
  | { readonly kind: 'action-intent'; readonly anchor: EntryId; readonly actionIds: readonly string[] }
  | FoldedRequest;

/**
 * One session's fold, kept current a record at a time: a hydrate drives it over a read and the
 * resident cursor through each record it stages, so the two cannot drift.
 */
export interface SessionFold {
  readonly sessionId: string;
  readonly spine: LiveSpine;
  /** Keyed by {@link intentKey}, so unanswered calls can be classified again as the spine grows. */
  readonly intents: Set<string>;
  readonly requests: InboxFold;
  /** The seq of the last record folded. */
  head: number;
  /** The read's, raised by each `state` that carries a higher one: this is the fold from it, whatever below it a store still keeps. */
  floor: number;
  /** The latest control state including any later answer's reducer checkpoint. */
  state: ReducedState | undefined;
  /** The latest resume claim, kept across later `state` records; only a newer claim, or a floor past its seq, replaces it. */
  resumed: ResumeClaim | undefined;
  /** Set while the last record folded is a settlement: a `state` right after keeps a suspended turn's pause on it. */
  justSettled: SettledRequest | undefined;
  /** The model the session's `state` records name; every one must name the same. */
  pin: ModelPin | undefined;
}

function createSessionFold(sessionId: string, floor: number): SessionFold {
  return {
    sessionId,
    spine: liveSpine(),
    intents: new Set(),
    requests: { pending: [], settled: new Map(), foreign: new Map(), orphanAttempts: new Map() },
    head: floor - 1,
    floor,
    state: undefined,
    resumed: undefined,
    justSettled: undefined,
    pin: undefined,
  };
}

function forgetBelow(seqs: Map<string, number>, floor: number): void {
  for (const [requestId, seq] of seqs) {
    if (seq < floor) {
      seqs.delete(requestId);
    }
  }
}

function forgetForeignBelow(foreign: Map<string, ForeignAdmission>, floor: number): void {
  for (const [requestId, admission] of foreign) {
    if (admission.seq < floor) {
      foreign.delete(requestId);
    }
  }
}

/** A fold from `floor` never reads the records below it, so it forgets what only they held. */
function raiseFloor(fold: SessionFold, floor: number, kept: ReadonlySet<string>): void {
  const { settled } = fold.requests;

  for (const [requestId, request] of settled) {
    if (request.seq === undefined || request.seq >= floor) {
      continue;
    }

    if (kept.has(requestId)) {
      settled.set(requestId, { requestId });
    }
    else {
      settled.delete(requestId);
    }
  }

  // An anchor below the floor is skipped as known-pruned, so its intents are too.
  for (const key of fold.intents) {
    if (creatingSeqOf(intentAnchor(key)) < floor) {
      fold.intents.delete(key);
    }
  }

  forgetForeignBelow(fold.requests.foreign, floor);
  forgetBelow(fold.requests.orphanAttempts, floor);

  if (fold.resumed && fold.resumed.seq < floor) {
    fold.resumed = undefined;
  }

  fold.floor = floor;
}

/** One rule for the fold's `pin-changed` and an open's `MODEL_MISMATCH`. */
export function samePin(a: ModelPin, b: ModelPin): boolean {
  return a === 'none' || b === 'none' ? a === b : a.id === b.id && a.version === b.version;
}

function foldState(fold: SessionFold, seq: number, record: Extract<FoldedRecord, { kind: 'state' }>): void {
  const { state, pin } = record;

  if (fold.pin !== undefined && !samePin(fold.pin, pin)) {
    throw corrupt('pin-changed', `state at seq ${seq} names model ${JSON.stringify(pin)}, but the session is written under ${JSON.stringify(fold.pin)}`, { seq, pin, held: fold.pin });
  }

  const claim = state.resume === undefined ? undefined : claimOf(fold, seq, state.resume);

  fold.pin = pin;
  const previousLedger = fold.state?.settledRequests;
  const floor = Math.min(state.retainedFromSeq, seq);
  fold.state = state;
  // First, so a settlement the floor passes keeps only its id, as a fold from that floor has it.
  keepSuspendedPause(fold.requests, fold.justSettled, state);

  const needsRaise = floor > fold.floor;
  // The same array is the writer carrying its ledger forward unchanged, as it does each turn the floor stands.
  const needsLedger = previousLedger !== state.settledRequests
    && ((previousLedger !== undefined && previousLedger.length > 0) || (state.settledRequests !== undefined && state.settledRequests.length > 0));
  const kept = needsRaise || needsLedger ? new Set(state.settledRequests ?? EMPTY_STRINGS) : undefined;

  // The floor never falls, so one that stands passes nothing the last move did not.
  if (needsRaise) {
    raiseFloor(fold, floor, kept!);
  }

  if (claim) {
    fold.resumed = claim;
  }

  // Per record, not after the fold: the checks against settled ids see the ledger as it stood at each one.
  if (needsLedger) {
    applyLedger(fold.requests.settled, previousLedger, state.settledRequests, kept!);
  }
}

/** Mirrors `foldIntent`: a decision names a call the final decision still holds open, once. */
function claimOf(fold: SessionFold, seq: number, resume: NonNullable<ReducedState['resume']>): ResumeClaim {
  const decisions = resume.decisions ?? [];
  const final = fold.spine.final();
  const seen = new Set<string>();

  for (const { actionId } of decisions) {
    if (final === undefined || fold.spine.open.get(actionId) !== final.id || seen.has(actionId)) {
      throw corrupt('resume-decision-unowned', `claim at seq ${seq} decides "${actionId}", which is not a distinct call open on the final decision`, { seq, actionId });
    }

    seen.add(actionId);
  }

  return { requestId: resume.requestId, seq, decisions };
}

function ownsCall(decision: SpineEntry, actionId: string): boolean {
  for (const action of decision.actions!) {
    if (action.id === actionId) {
      return true;
    }
  }

  return false;
}

/** Only the final decision's calls run, so an intent anchored anywhere else covers nothing that can. */
function foldIntent(fold: SessionFold, seq: number, record: Extract<FoldedRecord, { kind: 'action-intent' }>): void {
  const final = fold.spine.final();

  if (final?.id !== record.anchor) {
    // A pruned anchor cannot be the final decision, so its marker cannot affect a live call.
    if (indexOfEntry(fold.spine.entries, record.anchor) === -1) {
      requireKnownPruned('action-intent', record.anchor, fold.floor, seq, 'anchor');
      return;
    }

    throw corrupt('intent-anchor-invalid', `action-intent at seq ${seq} names entry "${record.anchor}", which is not the final decision`, { seq, anchor: record.anchor });
  }

  const disowned = record.actionIds.filter((id) => !ownsCall(final, id));

  if (disowned.length > 0) {
    throw corrupt('intent-anchor-invalid', `action-intent at seq ${seq} names decision "${record.anchor}", which does not own ${disowned.join(', ')}`, { seq, anchor: record.anchor, disowned });
  }

  for (const actionId of record.actionIds) {
    fold.intents.add(intentKey(record.anchor, actionId));
  }
}

/** Folds the record at `seq`. A record the fold refuses throws `SESSION_LOG_CORRUPT` and leaves the fold as it was. */
export function applyRecord(fold: SessionFold, seq: number, record: FoldedRecord): void {
  let settled: SettledRequest | undefined;

  switch (record.kind) {
    case 'entry':
      fold.spine.entry(seq, record);

      if (record.entry === 'answer' && record.sessionState !== undefined) {
        fold.state = { retainedFromSeq: fold.floor, ...fold.state, sessionState: record.sessionState };
      }

      break;
    case 'compaction':
      fold.spine.compaction([record], seq, fold.floor, pinnedOf(fold));
      break;
    case 'state':
      foldState(fold, seq, record);
      break;
    case 'request':
      foldRequest(fold.requests, record, seq, fold.sessionId);
      settled = record.op === 'settled' ? fold.requests.settled.get(record.requestId) : undefined;
      break;
    case 'action-intent':
      foldIntent(fold, seq, record);
      break;
    default: {
      // An unvalidated value cast in is a programmer error, not a corrupt log.
      const unhandled: never = record;
      throw new Error(`Unhandled session record kind: ${JSON.stringify(unhandled)}`);
    }
  }

  fold.justSettled = settled;
  fold.head = seq;
}

/** What no compaction may name, the openings of the inbox's pending requests among it. */
export function pinnedOf(fold: SessionFold): ReadonlySet<EntryId> {
  const { pending } = fold.requests;

  if (pending.length === 0) {
    return fold.spine.pinned(EMPTY_STRINGS);
  }

  const ids: string[] = [];

  for (let i = 0; i < pending.length; ++i) {
    ids.push(pending[i]!.requestId);
  }

  return fold.spine.pinned(ids);
}

/** The `compaction` records one operation was split into, the first at `seq`, folded all or none. */
export function applyCompactionRecords(fold: SessionFold, records: readonly CompactionOp[], seq: number): void {
  fold.spine.compaction(records, seq, fold.floor, pinnedOf(fold));
  fold.justSettled = undefined;
  fold.head = seq + records.length - 1;
}

/** The verdict on the spine's unanswered calls, which refuses a pause they do not match. */
export function executionOf(fold: SessionFold): ActionExecutionState {
  return actionExecutionOf(fold.spine.final(), fold.spine.open, fold.intents, fold.state?.pause);
}

/** The checked fold of a read and its verdict on unanswered calls. */
function checkedFold(input: FoldInput): { fold: SessionFold; actionExecution: ActionExecutionState } {
  const { records, head, retainedFromSeq, sessionId } = input;
  const fold = createSessionFold(sessionId, retainedFromSeq);

  for (const record of records) {
    if (record.seq < retainedFromSeq || record.seq > head) {
      throw corrupt(
        'record-out-of-range',
        `record at seq ${record.seq} is outside the read range [${retainedFromSeq}, ${head}]`,
        { seq: record.seq, retainedFromSeq, head },
      );
    }

    if (record.seq <= fold.head) {
      throw corrupt('records-out-of-order', `record at seq ${record.seq} follows seq ${fold.head}`, { seq: record.seq, previousSeq: fold.head });
    }

    // Ordering is not contiguity: a gap is a lost record nothing downstream can detect.
    if (record.seq !== fold.head + 1) {
      throw corrupt(
        'range-incomplete',
        `records ${fold.head + 1}..${record.seq - 1} are missing from the range [${retainedFromSeq}, ${head}]`,
        { expected: fold.head + 1, found: record.seq, retainedFromSeq, head },
      );
    }

    applyRecord(fold, record.seq, record);
  }

  // A trailing gap is as lossy as an internal one. An empty range passes only at
  // `head === retainedFromSeq - 1`, where the fold's head starts.
  if (fold.head !== head) {
    // A head under the floor is the caller's fault, not a lost record.
    const message = head < retainedFromSeq - 1
      ? `head ${head} is below the retention floor ${retainedFromSeq}`
      : `range [${retainedFromSeq}, ${head}] ends at seq ${fold.head}; records ${fold.head + 1}..${head} are missing`;

    throw corrupt('range-incomplete', message, { expected: head, found: fold.head, retainedFromSeq, head });
  }

  assertOrphansSettled(fold.requests);

  return { fold, actionExecution: executionOf(fold) };
}

/**
 * The fold of a read, checked whole: the one a resident cursor starts from. Deterministic: no model
 * call, no executable call, no I/O, and no mutation of the input records.
 */
export function foldSession(input: FoldInput): SessionFold {
  return checkedFold(input).fold;
}

/** {@link foldSession}, as a reader sees it. */
export function foldSessionRecords(input: FoldInput): FoldResult {
  const { fold, actionExecution } = checkedFold(input);
  const { spine, requests } = fold;

  return {
    entries: spine.entries,
    finalDecision: spine.final(),
    state: fold.state,
    resumed: fold.resumed,
    actionExecution,
    intents: fold.intents,
    retainedFromSeq: nextRetentionFloor(spine.entries, fold.head, requests.pending, requests.foreign),
    requests: { pending: requests.pending, settled: requests.settled },
    pin: fold.pin,
  };
}
