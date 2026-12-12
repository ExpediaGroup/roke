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

import { clip, CoreErrors, isRokeError, MAX_RECORD_BYTES, parseSessionRecord, prepareRecord, REMEMBERED_SETTLEMENTS, SESSION_RECORD_VERSION, toRuntimeError } from '../core/index.js';
import type { RokeError, TurnResult, Appended, AppendRequest, BranchKind, BranchOrigin, CommitPosition, CompactionOp, EphemeralInput, JsonValue, EntryId, ModelPin, PreparedRecord, PrunedRecords, RecordStore, RecordedDecision, ReducedState, RequestDelivery, RequestInput, RunMetadata, SearchableText, SearchHit, SessionData, SessionListOptions, SessionListResult, SessionMeta, SessionRead, SessionRecord, SessionRecordBody, SettlementTrim, SpineEntry, Steer, SteeringSource, StoredRow, Summary } from '../core/index.js';
import { answerBody, applyCompactionRecords, applyRecord, executionOf, foldSession, foldSessionRecords, isSteerable, nextRetentionFloor, pinnedOf, refusedResult, samePin } from '../runtime/index.js';
import type { CompactionOutcome, EntryBody, FoldedRecord, FoldInput, FoldResult, PendingRequest, RequestInbox, ResumeClaim, SessionFold, SettledRequest, Spine, ActionExecutionState } from '../runtime/index.js';
import { branchSessionId, namedSessionId, newSessionId, slotForOwner, slotOf } from './ids.js';
import { sessionNotFound } from './errors.js';
import type { BlobsBound, Erased, SqliteStore } from './sqlite-store.js';

const DEFAULT_SEARCH_LIMIT = 10;

export interface BranchSummary {
  readonly sessionId: string;
  readonly branch: BranchKind;
  readonly origin: BranchOrigin;
  readonly harnessId: string;
  readonly createdAt: number;
  readonly lastActivity: number;
}

export interface OpenedBranch {
  readonly branch: SessionData;
  readonly created: boolean;
}

export interface CreatedSession {
  readonly session: SessionData;
  /** False when the handle named a session the log already held: nothing was written. */
  readonly created: boolean;
}

export interface CreateSessionOptions {
  /**
   * The caller's name for the session, such as a client's thread id: the id is derived from the
   * owner and the handle, so the same pair always reaches the same session. A session id is
   * routing, not a credential, and a guessable handle makes a guessable id: authorize at the
   * transport, with `ownerOf`.
   */
  readonly handle?: string;
}

export interface OpenBranchOptions {
  readonly origin: Required<BranchOrigin>;
  readonly harnessId: string;
}

function branchSummary(meta: SessionMeta): BranchSummary {
  const { branch, origin } = meta;

  if (!branch || !origin) {
    throw new Error(`${meta.sessionId} is not a branch`);
  }

  return { sessionId: meta.sessionId, branch, origin, harnessId: meta.harnessId, createdAt: meta.createdAt, lastActivity: meta.lastActivity };
}

interface StagedRow {
  seq: number;
  kind: string;
  /** The body alone: the envelope is prepended at flush, once the epoch is known. */
  serialized: string;
  at: number;
  searchable: SearchableText[];
  /** Set only on a `compaction`: entries whose indexed text the store retires on commit. */
  unindex: EntryId[] | undefined;
  /** Set only on a `state` row: records below it are pruned on commit. */
  floor: number | undefined;
}

export interface SearchOptions {
  /** Default 10. A nonpositive limit returns no hits. */
  limit?: number;
}

type EntryIndex = NonNullable<OpenOptions['index']>;

/** The model's words for the entry; checked here, since a non-string would fail at the store's bind inside a flush. */
function indexInto(row: StagedRow, entry: SpineEntry, index: EntryIndex): void {
  const text = index(entry);

  if (text === undefined || text === '') {
    return;
  }

  if (typeof text !== 'string') {
    throw new TypeError(`Model.index must return a string or undefined, got ${typeof text}`);
  }

  row.searchable.push({ id: entry.id, kind: entry.kind, text });
}

/**
 * The session's fold, staged records included: every record is folded as it is staged, so `head`
 * counts staged records, ids are minted at stage time and a flush only makes them durable. A turn's
 * open hands the loop the fold's spine, so nothing is copied or compared.
 */
interface Cursor extends SessionFold {
  /** This log's latest claim on the session; unset until an open or a write claims. */
  epoch: number | undefined;
  /** A claim this log made with no open and has not yet released; set only over a store that releases. */
  unreleased: number | undefined;
  /** The head this log last committed: a claim returning any other head means the cursor is stale. */
  durable: number;
  /** Pending entries a turn may take: steerable and durable. Kept by count, so a boundary asks in O(1). */
  steerable: number;
  /** Steerable admissions staged since the last flush started; counted once their append lands. */
  stagedSteers: number;
  /** Halts staged: a flush that sees this change under it lost its steers to the halt. */
  halts: number;
  pending: StagedRow[];
  /** Number of flushes currently in flight for this cursor; eviction skips it while nonzero. */
  flushing: number;
  /** Monotonic recency counter updated on remember and touch so trim can evict an older released cursor first. */
  touched: number;
  /** Holds on this session, an open's and a claimed write's transient one alike; eviction skips it while nonzero. */
  held: number;
  /** Opens holding this session. Apart from `held` because a claimed write's hold pins a cursor nobody has checked against the store, which is no turn's view. */
  opens: number;
  /** Kept so a resident session is read without the store; unset until first read. */
  meta: CursorMeta | undefined;
  /** The last store call queued, so a session's commits land in the order taken. */
  committing: Promise<void>;
  /** Set when an append through this cursor failed: its head is past the store's, so the open that holds it saves nothing more. */
  refusal: unknown;
}

/** Every folded record is durable. */
function cursorOf(fold: SessionFold, meta: CursorMeta | undefined): Cursor {
  return {
    ...fold,
    epoch: undefined,
    unreleased: undefined,
    durable: fold.head,
    steerable: fold.requests.pending.filter(isSteerable).length,
    stagedSteers: 0,
    halts: 0,
    pending: [],
    flushing: 0,
    touched: 0,
    held: 0,
    opens: 0,
    meta,
    committing: Promise.resolve(),
    refusal: undefined,
  };
}

/** The fold of a session no record has reached yet. */
function freshCursor(sessionId: string): Cursor {
  return cursorOf(foldSession({ records: [], head: 0, retainedFromSeq: 1, sessionId }), undefined);
}

function cursorInbox(inbox: RequestInbox): RequestInbox {
  return { pending: [...inbox.pending], settled: new Map(inbox.settled) };
}

/** The result a turn cancelled before it ran ends with, so a request the halt settles reads as one the loop cancelled. */
function cancelledResult(sessionId: string, reason: string | undefined): TurnResult {
  return refusedResult(sessionId, toRuntimeError(CoreErrors.CANCELLED.create(reason === undefined ? 'Turn cancelled' : `Turn cancelled: ${reason}`)));
}

function knownRequest(cursor: Cursor, requestId: string): KnownRequest | undefined {
  const settled = cursor.requests.settled.get(requestId);

  if (settled) {
    return { kind: 'settled', request: settled };
  }

  const pending = cursor.requests.pending.find((request) => request.requestId === requestId);

  return pending ? { kind: 'pending', request: pending } : undefined;
}

/**
 * Only this log changes the title and last activity, so it keeps them current; the store's head,
 * floor and pending count are left out so nothing reads a stale one off a cursor.
 */
interface CursorMeta {
  readonly sessionId: string;
  readonly ownerId: string;
  readonly harnessId: string;
  readonly createdAt: number;
  readonly branch?: BranchKind;
  readonly origin?: BranchOrigin;
  title?: string;
  lastActivity: number;
}

interface Loaded {
  readonly meta: CursorMeta;
  readonly cursor: Cursor;
}

function cursorMetaOf(meta: SessionMeta): CursorMeta {
  const { sessionId, ownerId, harnessId, createdAt, title, lastActivity, branch, origin } = meta;

  return { sessionId, ownerId, harnessId, createdAt, lastActivity, ...(title === undefined ? {} : { title }), ...(branch ? { branch, origin } : {}) };
}

type RequestBody = Extract<SessionRecordBody, { kind: 'request' }>;

export interface RequestAdmission {
  readonly requestId: string;
  readonly input: RequestInput;
  /** Written verbatim and handed to `replayMetadata` on replay: never a secret. */
  readonly delegation?: JsonValue;
  /** What the live request carried that a replay runs without. */
  readonly ephemeral?: readonly EphemeralInput[];
  /** Default `queue`. A `steer` must carry an input. */
  readonly deliver?: RequestDelivery;
}

/** Covers every request admitted before it. */
export interface RequestHalt {
  readonly action: 'cancel';
  readonly reason?: string;
  /** The request this cancel is for, when the caller never admitted it: the halt settles it cancelled. */
  readonly requestId?: string;
}

/**
 * `idle` wrote nothing: nothing was pending once the log had read the session, and the request the
 * halt named, if any, was already admitted or settled. `settled` is the named request the halt
 * settled because nothing had admitted it; when nothing was pending, `seq` is that settlement's,
 * the cut. `claimed` says the halt wrote through a claim of its own (no open on this log held the
 * session, or the held write was fenced), not under a held turn's epoch. Then this log's resident
 * cursor carries the halt's epoch, so a settlement through this log writes under it and claims
 * nothing, while the cursor stays resident; a session trimmed past `maxResidentSessions` meanwhile
 * is claimed again by the settlement.
 */
export type Halted =
  | { readonly kind: 'written'; readonly claimed: boolean; readonly seq: number; readonly committed: CommitPosition; readonly settled?: string }
  | { readonly kind: 'idle' };

export interface RequestSettlement {
  readonly requestId: string;
  readonly attempt: number;
  readonly result: TurnResult;
}

/** The session id and action log are left out: a reader stamps them. */
type StoredCopy = Omit<TurnResult, 'sessionId' | 'metadata'> & { readonly metadata: Omit<RunMetadata, 'actionLog'> };

interface StoredResult {
  readonly result: StoredCopy;
  readonly trimmed: readonly SettlementTrim[];
}

function storedCopyOf({ sessionId: _sessionId, metadata: { actionLog: _actionLog, ...metadata }, ...result }: TurnResult): StoredCopy {
  return { ...result, metadata };
}

/** Ever smaller copies of a result, whole first; the last is a few hundred bytes, so some copy always fits a record. */
function* storedResults(result: TurnResult): Generator<StoredResult> {
  let smaller = storedCopyOf(result);
  const trimmed: SettlementTrim[] = [];

  yield { result: smaller, trimmed: [] };

  if (smaller.structured !== undefined) {
    smaller = { ...smaller, structured: undefined };
    trimmed.push('structured');
    yield { result: smaller, trimmed: [...trimmed] };
  }

  if (smaller.error && (smaller.error.details !== undefined || smaller.error.suppressed !== undefined)) {
    smaller = { ...smaller, error: { ...smaller.error, details: undefined, suppressed: undefined } };
    // One trim name covers both cuts to the error, so the halving below never reports it twice.
    trimmed.push('error');
    yield { result: smaller, trimmed: [...trimmed] };
  }

  const reason = smaller.terminationReason;
  const error = smaller.error;
  let keep = Math.max(smaller.text.length, reason?.length ?? 0, error?.message.length ?? 0);

  while (keep > 0) {
    keep = Math.floor(keep / 2);
    const cut: SettlementTrim[] = [
      ...(smaller.text.length > keep ? ['text' as const] : []),
      ...(reason !== undefined && reason.length > keep ? ['terminationReason' as const] : []),
      ...(error !== undefined && error.message.length > keep && !trimmed.includes('error') ? ['error' as const] : []),
    ];
    const clipped = { ...smaller, text: clip(smaller.text, keep), terminationReason: reason === undefined ? undefined : clip(reason, keep) };
    yield { result: error ? { ...clipped, error: { ...error, message: clip(error.message, keep) } } : clipped, trimmed: [...trimmed, ...cut] };
  }
}

/** A refusal a smaller copy can avoid: the record cap, or a non-JSON `structured` or error `details`. */
function refusedAsStored(error: unknown): boolean {
  return isRokeError(error) && (error.code === CoreErrors.RECORD_TOO_LARGE.code || error.code === CoreErrors.VALIDATION_FAILED.code);
}

/** The inbox's entry for a request id: settled, or still pending. */
export type KnownRequest =
  | { readonly kind: 'pending'; readonly request: PendingRequest }
  | { readonly kind: 'settled'; readonly request: SettledRequest };

/** `pending` and `settled` wrote nothing: the id was already known. */
export type AdmitResult =
  | { readonly kind: 'admitted'; readonly request: PendingRequest; readonly committed: CommitPosition }
  | KnownRequest;

export interface AppendedRecords {
  readonly from: number;
  readonly to: number;
  readonly kinds: readonly string[];
  readonly committed: CommitPosition;
  readonly pruned?: PrunedRecords;
  /** What a settlement's stored result left out or cut short to fit the record cap. */
  readonly trimmed?: readonly SettlementTrim[];
}

function withTrimmed(appended: AppendedRecords, trimmed: readonly SettlementTrim[]): AppendedRecords {
  return trimmed.length > 0 ? { ...appended, trimmed } : appended;
}

/**
 * The loop names the moment and decides nothing; the {@link CommitPolicy} decides which commit.
 *
 * - `intent`: carries a `action-intent`, so a body unsafe to re-run starts next.
 * - `batch-start`: a batch with no such body is about to run.
 * - `result`: a result settled on its own, outside a batch's settling.
 * - `batch-settled`: every call of a batch has settled.
 * - `commit`: the turn's end, pause or abort.
 */
export type FlushReason = 'intent' | 'batch-start' | 'result' | 'batch-settled' | 'commit';

/**
 * `step` commits at every flush. `turn` commits only at `intent` and `commit`, plus every n-th
 * `batch-settled` with `checkpointEveryRounds`. Any commit carries everything staged, so under
 * `turn` it can carry a partial round, which recovery reads rather than re-runs.
 */
export type CommitPolicy =
  | { readonly at: 'step' }
  | { readonly at: 'turn'; readonly checkpointEveryRounds?: number };


/**
 * The session's live spine: each entry and compaction stages its record as it lands, folded by the
 * fold's own step, and a refused record throws and stages nothing: the fold refuses one with the
 * `SESSION_LOG_CORRUPT` a hydrate of it would. Records are numbered when staged and become durable
 * together at the next flush that commits. A compaction takes as many `compaction` records as the
 * cap needs.
 */
export interface SessionWriter extends Spine {
  readonly sessionId: string;
  /** Absent when the store offers no search. */
  search?(query: string, options?: SearchOptions): Promise<SearchHit[]>;
  /** `anchor` is the final decision's id. Returns the intent's seq, which delegate branch ids derive from. */
  actionIntent(anchor: EntryId, actionIds: readonly string[]): number;
  /** Folded as on disk. A branch an earlier exchange left under a reused action id sits below the anchor and is not it. */
  branchOf(call: { anchorSeq: number; actionId: string }): Promise<{ branch: BranchSummary; fold: FoldResult } | undefined>;
  /** Commits everything staged when the policy commits `reason`; `undefined` when nothing committed. */
  flush(reason: FlushReason): Promise<AppendedRecords | undefined>;
}

/** The open session's inbox as one turn's steering source, collected with the turn. */
export interface InboxSteering extends SteeringSource {
  /**
   * For the turn's commit: pending requests other than its own that it handed out or whose
   * messages its exchange holds, in admission order. Empty, with no walk, when it can owe none.
   */
  absorbed(): readonly Omit<RequestSettlement, 'result'>[];
}

/** The control state a save writes; the entries are the writer's, already staged. */
export type SavedSession = Omit<SessionData, 'spine'>;

/** Held from `SessionLog.open` until `release`: the cursor stays resident, so its spine is the turn's. */
export interface OpenSession {
  /** `spine` is the writer's live array, not a copy. */
  readonly session: SessionData;
  writer(): SessionWriter;
  /**
   * The turn's one save, through the cursor the open holds: never a fresh read, and never a second
   * claim. Once an append through the open has failed (another writer's claim fenced it, say), it
   * throws that refusal, `SESSION_FENCED` for a fence, before staging anything, and calls no store.
   */
  save(session: SavedSession, options?: TurnSave): Promise<AppendedRecords>;
  /** The resident spine's unanswered calls as the fold would classify them; `inspect` reads the store instead. */
  actionExecution(): ActionExecutionState;
  /** The latest resume claim the log holds: the request that continues the exchange the spine ends in, unless a newer opening outranks it. */
  resumed(): ResumeClaim | undefined;
  /** The inbox's entry for the id, settled or pending, staged rows included, read off the held cursor. */
  request(requestId: string): KnownRequest | undefined;
  /**
   * For the turn that runs `own`. `tagged` names the requests whose messages the turn's exchange
   * holds; it is asked only when a steer other than the turn's own is counted, or one was taken.
   */
  steering(own: string | undefined, tagged: () => ReadonlySet<string>): InboxSteering;
  /** Idempotent. On a store with `release`, releases the open's epoch after the turn's last commit. */
  release(): Promise<void>;
}

export interface TurnSave {
  readonly settle?: RequestSettlement;
  readonly steers?: readonly RequestSettlement[];
}

export interface ResumeClaimOptions {
  readonly requestId?: string;
  /** One per gated call of an `immediate` pause, in the pause's order; absent for any other pause. */
  readonly decisions?: readonly RecordedDecision[];
}

export interface SessionLogOptions {
  now?: () => number;
  /** Idle sessions kept resident, least recently used evicted past it; held sessions are not counted. Default 1024. */
  maxResidentSessions?: number;
  /** Default `{ at: 'step' }`, whatever the store. */
  commit?: CommitPolicy;
}

export interface OpenOptions {
  /**
   * The model the turn runs: a session another model wrote is refused with `MODEL_MISMATCH`, and a
   * fresh one is written under it. Unset, the open checks nothing and carries the session's pin forward.
   */
  readonly pin?: ModelPin;
  /**
   * The turn's model's `index`: the words each entry the open records is found by. Unset, or over a
   * store without search, nothing is indexed.
   */
  readonly index?: (entry: SpineEntry) => string | undefined;
}

/** For a caller the type did not stop: a value outside the closed set is refused, never coerced. */
function validCommitPolicy(policy: CommitPolicy): CommitPolicy {
  const { at, checkpointEveryRounds: every } = policy as { readonly at: unknown; readonly checkpointEveryRounds?: unknown };

  if (at !== 'step' && at !== 'turn') {
    throw new RangeError(`commit.at must be step or turn, got ${String(at)}`);
  }

  if (at === 'step' && every !== undefined) {
    throw new RangeError('commit.checkpointEveryRounds applies under turn only: under step every round commits');
  }

  if (at === 'step') {
    return { at };
  }

  if (every === undefined) {
    return { at: 'turn' };
  }

  if (typeof every !== 'number' || !Number.isInteger(every) || every < 1) {
    throw new RangeError(`commit.checkpointEveryRounds must be a positive integer, got ${String(every)}`);
  }

  return { at: 'turn', checkpointEveryRounds: every };
}

interface TurnState {
  settled: number;
  /** Unset over a store without search, which ignores `searchable`: no text is built that nobody stores. */
  readonly index: EntryIndex | undefined;
}

/** Copied, so no caller's object rides an event or a row. */
function validOrigin(origin: Required<BranchOrigin>): Required<BranchOrigin> {
  const { sessionId, seq, actionId } = origin;

  if (!Number.isSafeInteger(seq) || seq < 1) {
    throw new RangeError(`origin.seq must be a positive safe integer, got ${seq}`);
  }

  if (typeof actionId !== 'string' || actionId.length === 0) {
    throw new RangeError('origin.actionId must be a non-empty string');
  }

  return { sessionId, seq, actionId };
}

/** A branch id is a digest of its origin, so a row under it with another link or owner is a defect. */
function isBranchOf(branch: SessionData, origin: Required<BranchOrigin>, ownerId: string): boolean {
  const link = branch.origin;

  return branch.branch === 'delegate' && branch.ownerId === ownerId && link?.sessionId === origin.sessionId && link.seq === origin.seq && link.actionId === origin.actionId;
}

function validHandle(handle: unknown): string {
  if (typeof handle !== 'string' || handle.length === 0) {
    throw CoreErrors.VALIDATION_FAILED.create(`handle must be a non-empty string, got ${typeof handle === 'string' ? 'an empty string' : typeof handle}`, { field: 'handle' });
  }

  return handle;
}

type CompactionItem =
  | { readonly kind: 'drop'; readonly id: EntryId }
  | { readonly kind: 'insert'; readonly before: EntryId | 'end'; readonly summary: Summary };

type CompactionBody = { readonly kind: 'compaction'; readonly reason: string } & CompactionOp;

interface PackedCompaction {
  readonly items: readonly CompactionItem[];
  /** The caller's summaries, which the spine holds; `prepared` is what the store gets. */
  readonly body: CompactionBody;
  readonly prepared: PreparedRecord;
}

/** Room for what item sizes miss; items over-count by their own wrapper, so the estimate errs toward an extra record, never a refused one. */
const COMPACTION_ALLOWANCE_BYTES = 1024;
const INSERT_GROUP_BYTES = 32;

function compactionItems(op: CompactionOp): CompactionItem[] {
  return [
    ...(op.drop ?? []).map((id): CompactionItem => ({ kind: 'drop', id })),
    ...(op.insert ?? []).flatMap(({ before, summaries }) => summaries.map((summary): CompactionItem => ({ kind: 'insert', before, summary }))),
  ];
}

/** Consecutive inserts on one anchor share a group: inserting each immediately before the anchor keeps their order either way. */
function compactionBody(reason: string, items: readonly CompactionItem[]): CompactionBody {
  const drop: EntryId[] = [];
  const insert: { before: EntryId | 'end'; summaries: Summary[] }[] = [];

  for (const item of items) {
    if (item.kind === 'drop') {
      drop.push(item.id);
    }
    else if (insert.at(-1)?.before === item.before) {
      insert.at(-1)!.summaries.push(item.summary);
    }
    else {
      insert.push({ before: item.before, summaries: [item.summary] });
    }
  }

  return { kind: 'compaction', reason, ...(drop.length > 0 ? { drop } : {}), ...(insert.length > 0 ? { insert } : {}) };
}

/** A summary the boundary refuses alone throws here: no split avoids it. */
function summaryBytes(summary: Summary): number {
  return Buffer.byteLength(prepareRecord({ kind: 'entry', entry: 'summary', body: summary.body }).serialized);
}

function itemBytes(item: CompactionItem, anchorChanged: boolean): number {
  if (item.kind === 'drop') {
    return item.id.length + 3;
  }

  return summaryBytes(item.summary) + (anchorChanged ? item.before.length + INSERT_GROUP_BYTES : 0);
}

function preparedUnderCap(body: CompactionBody): PreparedRecord | undefined {
  try {
    return prepareRecord(body);
  }
  catch (error) {
    if (!isRokeError(error) || error.code !== CoreErrors.RECORD_TOO_LARGE.code) {
      throw error;
    }

    return undefined;
  }
}

/** One record is tried first so the common case serializes once; only an operation over the cap is measured and split. */
function packedCompaction(reason: string, items: readonly CompactionItem[]): PackedCompaction[] {
  const whole = compactionBody(reason, items);
  const prepared = preparedUnderCap(whole);

  if (prepared) {
    return [{ items, body: whole, prepared }];
  }

  const budget = MAX_RECORD_BYTES - COMPACTION_ALLOWANCE_BYTES - Buffer.byteLength(reason);
  const groups: CompactionItem[][] = [];
  let current: CompactionItem[] = [];
  let bytes = 0;

  for (const item of items) {
    const previous = current.at(-1);
    const cost = itemBytes(item, item.kind === 'insert' && (previous?.kind !== 'insert' || previous.before !== item.before));

    // Every drop rides the first record, so no record a read folds alone splits an exchange.
    if (current.length > 0 && bytes + cost > budget && item.kind !== 'drop') {
      groups.push(current);
      current = [];
      bytes = 0;
    }

    current.push(item);
    bytes += cost;
  }

  groups.push(current);

  return groups.map((group) => {
    const part = compactionBody(reason, group);

    return { items: group, body: part, prepared: prepareRecord(part) };
  });
}

function refusedByBoundary(error: unknown): error is RokeError {
  return isRokeError(error) && [CoreErrors.RECORD_TOO_LARGE.code, CoreErrors.RECORD_TOO_DEEP.code, CoreErrors.VALIDATION_FAILED.code].includes(error.code);
}

/** The index follows the fold: a drop retires the entry's text. */
function unindexDropped(row: StagedRow, items: readonly CompactionItem[]): void {
  const dropped: EntryId[] = [];

  for (const item of items) {
    if (item.kind === 'drop') {
      dropped.push(item.id);
    }
  }

  row.unindex = dropped.length > 0 ? dropped : undefined;
}

/** An inserted summary carries its compaction record's seq, so the live spine names exactly the new ones, as folded. */
function indexInserted(entries: readonly SpineEntry[], rows: readonly StagedRow[], first: number, index: EntryIndex): void {
  for (const entry of entries) {
    if (entry.kind === 'summary' && entry.seq >= first) {
      indexInto(rows[entry.seq - first]!, entry, index);
    }
  }
}

/** The runtime types are wider than the persisted ones; the append boundary is what narrows them. */
function controlState(session: SavedSession, retainedFromSeq: number): ReducedState {
  return {
    sessionState: session.sessionState ?? {},
    pause: session.pauseMetadata,
    tokenUsage: session.lastTokenUsage,
    retainedFromSeq,
  } as ReducedState;
}

function sessionDataOf(meta: CursorMeta, cursor: Cursor, spine: readonly SpineEntry[]): SessionData {
  return {
    sessionId: meta.sessionId,
    harnessId: meta.harnessId,
    ownerId: meta.ownerId,
    title: meta.title,
    createdAt: meta.createdAt,
    lastActivity: meta.lastActivity,
    spine,
    sessionState: cursor.state?.sessionState,
    pauseMetadata: cursor.state?.pause,
    lastTokenUsage: cursor.state?.tokenUsage,
    ...(meta.branch ? { branch: meta.branch, origin: meta.origin } : {}),
  };
}

function retentionFloor(cursor: Cursor): number {
  const oldest = cursor.spine.oldest();

  return nextRetentionFloor(oldest ? [oldest] : [], cursor.head, cursor.requests.pending, cursor.requests.foreign);
}

/**
 * The ledger the writer carries forward: the previous one plus each settlement a moving floor
 * passes, the most recent `REMEMBERED_SETTLEMENTS`. The floor never falls, so one that stands passes
 * nothing the last move did not.
 */
function withLedger(cursor: Cursor, state: ReducedState): ReducedState {
  const previous = cursor.state?.settledRequests;
  const floor = Math.min(state.retainedFromSeq, cursor.head + 1);
  const passed = floor > cursor.floor
    ? [...cursor.requests.settled.values()]
      .filter((request) => request.seq !== undefined && request.seq < floor)
      .sort((a, b) => a.seq! - b.seq!)
    : [];
  // The same array when nothing passed, so the fold sees the ledger carried forward and does no work.
  const ledger = passed.length === 0 ? previous : [...(previous ?? []), ...passed.map((request) => request.requestId)].slice(-REMEMBERED_SETTLEMENTS);

  return ledger !== undefined && ledger.length > 0 ? { ...state, settledRequests: ledger } : state;
}

/** Folded as the record after the cursor's head. */
function foldStaged(cursor: Cursor, record: FoldedRecord): void {
  try {
    applyRecord(cursor, cursor.head + 1, record);
  }
  catch (error) {
    throw refusedRecord(error);
  }
}

/**
 * The fold's verdict on a record the writer has not written: the same code and reason a hydrate of
 * it would give, worded so nobody reads it as a corrupt store.
 */
function refusedRecord(error: unknown): unknown {
  if (!CoreErrors.SESSION_LOG_CORRUPT.is(error)) {
    return error;
  }

  return CoreErrors.SESSION_LOG_CORRUPT.create(`refused: the record would leave the log unfoldable (${String(error.details.reason)}): ${error.message}`, error.details);
}

function counted(cursor: Cursor, request: PendingRequest): boolean {
  return isSteerable(request) && request.seq <= cursor.durable;
}

// The record schema refuses a steer with any other input.
function steerInput(request: PendingRequest): JsonValue {
  // Unreachable while the record schema refuses a steer with a `resume`; it narrows the input's type.
  if (request.input.kind !== 'input') {
    throw new Error(`request ${request.requestId} steers without an input`);
  }

  return request.input.input;
}

const NO_TAGS: ReadonlySet<string> = new Set();

/**
 * `pending()` compares the cursor's count with what this turn can never take (`fixed`: its own entry
 * and every older one), already holds (`held`, tagged in its exchange) and took (`handedOut`).
 * Nothing settles a pending entry during a turn but the turn's commit, so the two stay exact.
 */
function inboxSteering(cursor: Cursor, own: string | undefined, taggedIn: () => ReadonlySet<string>): InboxSteering {
  const handedOut = new Set<string>();
  let ownSeq: number | undefined;
  let fixed = 0;
  let tagged = NO_TAGS;
  let held = 0;

  function after(): number {
    ownSeq ??= cursor.requests.pending.find((request) => request.requestId === own)?.seq ?? 0;

    return ownSeq;
  }

  // Pending is in admission order, so the entries before the turn's own are the older ones.
  if (cursor.steerable > 0) {
    let seen = 0;

    for (const request of cursor.requests.pending) {
      seen += counted(cursor, request) ? 1 : 0;

      if (request.requestId === own) {
        ownSeq = request.seq;
        fixed = seen;
        break;
      }
    }

    ownSeq ??= 0;
  }

  if (cursor.steerable > fixed) {
    const floor = after();
    tagged = taggedIn();

    for (const request of cursor.requests.pending) {
      held += request.seq > floor && counted(cursor, request) && tagged.has(request.requestId) ? 1 : 0;
    }
  }

  return {
    pending() {
      return cursor.steerable > fixed + held + handedOut.size;
    },
    take() {
      const floor = after();
      const steers: Steer[] = [];

      for (const request of cursor.requests.pending) {
        const { requestId } = request;

        if (request.seq > floor && counted(cursor, request) && !tagged.has(requestId) && !handedOut.has(requestId)) {
          handedOut.add(requestId);
          steers.push({ requestId, input: steerInput(request) });
        }
      }

      return steers;
    },
    absorbed() {
      // A cancel that uncounted a taken steer leaves it handed out, still the turn's to settle.
      if (cursor.steerable <= fixed && handedOut.size === 0) {
        return [];
      }

      const tags = taggedIn();

      return cursor.requests.pending
        .filter((request) => request.requestId !== own && (handedOut.has(request.requestId) || tags.has(request.requestId)))
        .map((request) => ({ requestId: request.requestId, attempt: request.attempts }));
    },
  };
}

const DEFAULT_MAX_RESIDENT_SESSIONS = 1024;

function foldInput(sessionId: string, read: SessionRead): FoldInput {
  const records: SessionRecord[] = read.rows.map((row) => parseSessionRecord(JSON.parse(row.stored)));

  return { records, head: read.head, retainedFromSeq: read.floor, sessionId };
}

function foldRead(sessionId: string, read: SessionRead): FoldResult {
  return foldSessionRecords(foldInput(sessionId, read));
}

/** Spliced in front of the body's first key, so the validated serialization is the stored one. */
function stagedAsStored(row: StagedRow, epoch: number): StoredRow {
  const stored = `{"v":${SESSION_RECORD_VERSION},"seq":${row.seq},"epoch":${epoch},"at":${row.at},${row.serialized.slice(1)}`;

  return row.unindex ? { seq: row.seq, kind: row.kind, stored, searchable: row.searchable, unindex: row.unindex } : { seq: row.seq, kind: row.kind, stored, searchable: row.searchable };
}

function noop(): void { }

const RELEASED: Promise<void> = Promise.resolve();
/** Shared so a flush the policy leaves staged allocates nothing. */
const NOT_COMMITTED: Promise<undefined> = Promise.resolve(undefined);

/** A cursor is a cache of a fold, so dropping one costs a read and never correctness. */
export class SessionLog<S extends RecordStore = RecordStore> {
  readonly store: S;
  /** In recency order, least recently used first. */
  private readonly cursors = new Map<string, Cursor>();
  /** Resident cursors that are currently evictable, in LRU order, so `trim` never walks held or staged cursors. */
  private readonly evictableCursors = new Set<Cursor>();
  private touchSeq = 0;
  private readonly now: () => number;
  private readonly maxResidentSessions: number;
  private readonly policy: CommitPolicy;
  /** The tail of the claim-and-reread in flight per session; it outlives the cursor, which a reread replaces. */
  private readonly claiming = new Map<string, Promise<void>>();
  /** Sessions an open on this log holds, from before its claim until its release. */
  private readonly openTurns = new Set<string>();

  constructor(store: S, options: SessionLogOptions = {}) {
    const maxResidentSessions = options.maxResidentSessions ?? DEFAULT_MAX_RESIDENT_SESSIONS;

    if (!Number.isInteger(maxResidentSessions) || maxResidentSessions < 1) {
      throw new RangeError(`maxResidentSessions must be a positive integer, got ${String(maxResidentSessions)}`);
    }

    this.store = store;
    this.now = options.now ?? Date.now;
    this.maxResidentSessions = maxResidentSessions;
    this.policy = validCommitPolicy(options.commit ?? { at: 'step' });
  }

  get residentCursors(): number {
    return this.cursors.size;
  }

  /**
   * Claims once for the turn before any work; a resident cursor behind the claimed head is reread.
   * Turns on one session are serial: a session this log already holds open is refused with
   * `SESSION_BUSY`, before anything is claimed, since the second turn would append to the first's
   * live spine. The claim and the reread run one at a time per session on this log, an open's and a
   * write's alike.
   */
  async open(sessionId: string, options: OpenOptions = {}): Promise<OpenSession | undefined> {
    // Checked and marked with no await between, so two turns started in one tick cannot both pass.
    if (this.openTurns.has(sessionId)) {
      throw CoreErrors.SESSION_BUSY.create(`Session ${sessionId} is already open on this log: its turns run one at a time`, { sessionId });
    }

    this.openTurns.add(sessionId);
    let claimed: { fresh: Loaded; epoch: number } | undefined;
    let refusal: { error: unknown } | undefined;

    try {
      claimed = await this.exclusively(sessionId, () => this.claimAndReread(sessionId, options.pin));
    }
    catch (error) {
      refusal = { error };
    }

    if (!claimed) {
      this.openTurns.delete(sessionId);

      if (refusal) {
        throw refusal.error;
      }

      return undefined;
    }

    return this.opened(sessionDataOf(claimed.fresh.meta, claimed.fresh.cursor, claimed.fresh.cursor.spine.entries), claimed.fresh.cursor, claimed.epoch, options);
  }

  /** Two claim-and-rereads on one session never run on different cursors, so neither's claim fences the other's write. */
  private exclusively<T>(sessionId: string, work: () => Promise<T>): Promise<T> {
    const earlier = this.claiming.get(sessionId);
    const run = earlier ? earlier.then(work) : work();
    const tail = run.then(noop, noop);
    this.claiming.set(sessionId, tail);
    void tail.then(() => {
      if (this.claiming.get(sessionId) === tail) {
        this.claiming.delete(sessionId);
      }
    });

    return run;
  }

  /**
   * One claim, then the session read again if another writer committed since, so the held cursor is
   * current under the claim's epoch. A session another model wrote is refused before claiming, so a
   * refused open fences nobody.
   */
  private async claimAndReread(sessionId: string, pin?: ModelPin): Promise<{ fresh: Loaded; epoch: number } | undefined> {
    const loaded = await this.load(sessionId, { hold: true });

    if (!loaded) {
      return undefined;
    }

    if (pin !== undefined && loaded.cursor.pin !== undefined && !samePin(pin, loaded.cursor.pin)) {
      this.letGo(loaded.cursor);
      throw CoreErrors.MODEL_MISMATCH.create(
        `Session ${sessionId} was written under model ${JSON.stringify(loaded.cursor.pin)}, not ${JSON.stringify(pin)}`,
        { sessionId, written: loaded.cursor.pin, running: pin },
      );
    }

    const claim = await this.claimFor(loaded.cursor);
    const { epoch } = claim;
    let fresh: Loaded | undefined;

    try {
      fresh = claim.current ? loaded : await this.rereadBehind(loaded.cursor, claim);
    }
    catch (error) {
      await this.releaseUnused(loaded.cursor, epoch);
      throw error;
    }

    if (!fresh) {
      await this.releaseUnused(loaded.cursor, epoch);

      return undefined;
    }

    return { fresh, epoch };
  }

  /**
   * The claim took the session and nothing will release it: a store that leases gets it back here,
   * on the cursor the claim queued on. Nothing was written under it, so a release that fails leaves
   * the lease to the store's TTL.
   */
  private releaseUnused(cursor: Cursor, epoch: number): Promise<void> {
    if (!this.store.release) {
      return RELEASED;
    }

    return this.queued(cursor, () => this.store.release!(cursor.sessionId, epoch).then(noop, noop));
  }

  /**
   * A cursor behind the claim's head was installed by a read that began before the claim, so it is
   * read again; every read that begins after the claim returns at least its head, which bounds the loop.
   * One past the head means a later claim committed: it is kept and the write's append is fenced.
   */
  private async rereadBehind(stale: Cursor, claim: { epoch: number; head: number }): Promise<Loaded | undefined> {
    let behind = stale;

    for (;;) {
      this.forget(behind);
      const reread = await this.load(stale.sessionId, { hold: true });

      if (!reread) {
        return undefined;
      }

      if (reread.cursor.durable < claim.head) {
        behind = reread.cursor;
        continue;
      }

      reread.cursor.epoch = Math.max(reread.cursor.epoch ?? 0, claim.epoch);

      return reread;
    }
  }

  /** Held, unlike `create`: the session's id is minted here, never the caller's. */
  async openNew(harnessId: string, ownerId: string, options: OpenOptions = {}): Promise<OpenSession> {
    const created = await this.createSession(harnessId, ownerId, { hold: true });
    // Nobody else has the new id, so no other writer can have committed: the claim's head needs no check.
    const { epoch } = await this.claimFor(created.cursor);
    this.openTurns.add(created.session.sessionId);

    return this.opened(created.session, created.cursor, epoch, options);
  }

  /**
   * The owner the session was created for, read off the metadata: no fold, no resident cursor. The
   * kernel authorizes no caller; this is the read a transport authorizes with, comparing it with its
   * authenticated principal before it calls the host or the log.
   */
  async ownerOf(sessionId: string): Promise<string | undefined> {
    return (await this.store.meta(sessionId))?.ownerId;
  }

  /** Holds nothing, unlike `open`. */
  async get(sessionId: string): Promise<SessionData | undefined> {
    return this.hydrate(sessionId);
  }

  /**
   * Without a handle the id is minted fresh and `created` is always true. With one, a session the
   * log already holds under the derived id is returned as held, its stored harness included, and
   * nothing is written; after a `delete` or an `erase` the same handle creates a fresh session
   * under the same id.
   */
  async create(harnessId: string, ownerId: string, options: CreateSessionOptions = {}): Promise<CreatedSession> {
    if (options.handle === undefined) {
      return { session: (await this.createSession(harnessId, ownerId, { hold: false })).session, created: true };
    }

    return this.createNamed(harnessId, ownerId, validHandle(options.handle));
  }

  private hydrateCreated(sessionId: string, meta: SessionMeta): SessionData {
    const cursorMeta = cursorMetaOf(meta);
    const cursor = freshCursor(sessionId);
    cursor.meta = cursorMeta;
    this.remember(cursor);

    return sessionDataOf(cursorMeta, cursor, []);
  }

  private async createNamed(harnessId: string, ownerId: string, handle: string): Promise<CreatedSession> {
    const sessionId = namedSessionId(ownerId, handle, this.store.slots);
    const { meta, created } = await this.store.create({ sessionId, harnessId, ownerId, createdAt: this.now() });
    const session = created ? this.hydrateCreated(sessionId, meta) : (await this.hydrate(sessionId))!;

    // The owner is in the digest, so a held row under the id with another owner is a defect, not a caller's claim.
    if (session.ownerId !== ownerId) {
      this.evict(sessionId);
      throw new Error(`session ${sessionId} is not the session ${ownerId} named with its handle`);
    }

    return { session, created };
  }

  private async createSession(harnessId: string, ownerId: string, options: { hold: boolean }): Promise<{ session: SessionData; cursor: Cursor }> {
    const sessionId = newSessionId(ownerId, this.store.slots);
    const at = this.now();
    await this.store.create({ sessionId, harnessId, ownerId, createdAt: at });
    const cursor = this.remember(freshCursor(sessionId), options);

    return { session: { sessionId, harnessId, ownerId, spine: cursor.spine.entries, createdAt: at, lastActivity: at }, cursor };
  }

  private opened(session: SessionData, cursor: Cursor, epoch: number, { pin, index }: OpenOptions): OpenSession {
    let released: Promise<void> | undefined;
    const turn: TurnState = { settled: 0, index: this.store.search ? index : undefined };
    cursor.opens += 1;

    return {
      session,
      writer: () => this.writerOf(cursor, turn),
      save: (saved, options) => this.saveOn(cursor, saved, options, pin),
      actionExecution: () => executionOf(cursor),
      resumed: () => cursor.resumed,
      request: (requestId) => knownRequest(cursor, requestId),
      steering: (own, tagged) => inboxSteering(cursor, own, tagged),
      release: () => {
        released ??= this.endOpen(cursor, epoch);

        return released;
      },
    };
  }

  /**
   * Claims after any commit already queued. `current` also needs the cursor still resident: a
   * queued commit that failed dropped it. A refused claim lets the open's hold go.
   */
  private async claimFor(cursor: Cursor): Promise<{ epoch: number; head: number; current: boolean }> {
    const claim = this.queued(cursor, async () => {
      const { epoch, head } = await this.store.claim(cursor.sessionId);
      const current = head === cursor.durable && this.cursors.get(cursor.sessionId) === cursor;

      // Only a cursor the claim keeps takes its epoch: a stale one that did would commit at its stale head under it.
      if (current) {
        cursor.epoch = Math.max(cursor.epoch ?? 0, epoch);
      }

      return { epoch, head, current };
    });

    try {
      return await claim;
    }
    catch (error) {
      this.letGo(cursor);
      throw error;
    }
  }

  private endOpen(cursor: Cursor, epoch: number): Promise<void> {
    this.openTurns.delete(cursor.sessionId);
    cursor.opens -= 1;
    this.letGo(cursor);

    if (!this.store.release) {
      return RELEASED;
    }

    return this.queued(cursor, () => this.store.release!(cursor.sessionId, epoch));
  }

  /**
   * Only the epoch the no-open write claimed: the cursor's own may by now be an open's, claimed
   * before its open counts. The cursor keeps the epoch, so the next write appends under it and
   * claims only if fenced.
   */
  private releaseNoOpen(cursor: Cursor): Promise<void> {
    const epoch = cursor.unreleased;

    if (epoch === undefined) {
      return RELEASED;
    }

    cursor.unreleased = undefined;

    // The write already committed or was refused on its own: a release that fails leaves the lease to the store's TTL.
    return this.store.release!(cursor.sessionId, epoch).then(noop, noop);
  }

  /** Serializes a cursor's store calls. The queue swallows outcomes so one failure does not refuse every later write. */
  private queued<T>(cursor: Cursor, work: () => Promise<T>): Promise<T> {
    const run = cursor.committing.then(work);
    cursor.committing = run.then(noop, noop);

    return run;
  }

  private letGo(cursor: Cursor): void {
    this.unhold(cursor);
    this.trim(undefined, cursor);
  }

  /** For a caller with no open; a turn saves through its {@link OpenSession}. */
  async save(session: SavedSession, options?: TurnSave): Promise<AppendedRecords> {
    return this.saveOn(this.cursors.get(session.sessionId) ?? await this.cursorToSave(session), session, options, undefined);
  }

  /**
   * One append. The cursor keeps the live objects and nothing is read back. `settle` lands in the
   * same append, so a crash cannot leave a committed turn with its request still owed.
   */
  private async saveOn(cursor: Cursor, session: SavedSession, options: TurnSave | undefined, pin: ModelPin | undefined): Promise<AppendedRecords> {
    // Before staging: a dead cursor's turn end is wasted work, and a staging error would hide the fence.
    if (cursor.refusal !== undefined) {
      throw cursor.refusal;
    }

    const trimmed = this.stageTurnEnd(cursor, session, options?.settle, options?.steers ?? [], pin);
    const flushed = (await this.flushWithTime(cursor))!;
    const appended = withTrimmed(flushed.appended, trimmed);
    session.lastActivity = flushed.at;
    this.trim();

    return appended;
  }

  /** A session the store lacks (a restored branch) gets its row first. */
  private async cursorToSave(session: SavedSession): Promise<Cursor> {
    const resident = await this.load(session.sessionId);

    if (resident) {
      return resident.cursor;
    }

    await this.store.create({ sessionId: session.sessionId, harnessId: session.harnessId, ownerId: session.ownerId, createdAt: session.createdAt });

    return this.remember(freshCursor(session.sessionId));
  }

  /**
   * A refusal part way would leave half a turn for the next flush to commit, so the cursor is dropped
   * instead. A pause attaches to the settlement staged just before the state, so that is the turn's
   * own; with none, the steers settle after the state and the pause attaches to nothing.
   */
  private stageTurnEnd(cursor: Cursor, session: SavedSession, settle: RequestSettlement | undefined, steers: readonly RequestSettlement[], pin: ModelPin | undefined): readonly SettlementTrim[] {
    try {
      if (settle) {
        this.stageSettlements(cursor, steers);
      }

      const trimmed = settle ? this.stageSettlement(cursor, settle) : [];
      this.stageState(cursor, controlState(session, retentionFloor(cursor)), pin);

      if (!settle) {
        this.stageSettlements(cursor, steers);
      }

      // The fold refuses a pause over the wrong calls; asking the cursor fails the turn here, with nothing read back.
      executionOf(cursor);

      return trimmed;
    }
    catch (error) {
      this.forget(cursor);
      throw error;
    }
  }

  /** Commits with anything already staged: the sequence is one, so the admission cannot land past rows not yet in. */
  async admit(sessionId: string, admission: RequestAdmission): Promise<AdmitResult> {
    if (admission.deliver === 'steer' && admission.input.kind !== 'input') {
      throw CoreErrors.VALIDATION_FAILED.create(`request ${admission.requestId} cannot steer: a steer carries an input, not a resume`, { requestId: admission.requestId });
    }

    const cursor = await this.cursorFor(sessionId);
    const known = knownRequest(cursor, admission.requestId);

    if (known?.kind === 'settled') {
      return known;
    }

    return this.outsideOpen(cursor, known !== undefined, (on) => this.admitOn(on, admission));
  }

  private async admitOn(cursor: Cursor, admission: RequestAdmission): Promise<AdmitResult> {
    const { sessionId } = cursor;
    const known = knownRequest(cursor, admission.requestId);

    if (known) {
      return known;
    }

    this.stageRequest(cursor, {
      kind: 'request',
      op: 'admitted',
      requestId: admission.requestId,
      sessionId,
      input: admission.input,
      delegation: admission.delegation,
      ephemeral: admission.ephemeral && admission.ephemeral.length > 0 ? [...admission.ephemeral] : undefined,
      deliver: admission.deliver === 'queue' ? undefined : admission.deliver,
    });
    // Unknown to the inbox and addressed to this session, so the fold appended it.
    const request = cursor.requests.pending.at(-1)!;

    if (isSteerable(request)) {
      cursor.stagedSteers += 1;
    }

    return { kind: 'admitted', request, committed: (await this.flush(cursor))!.committed };
  }

  /** Attempt n+1 may run once this resolves. */
  async attempt(sessionId: string, requestId: string): Promise<{ attempts: number; committed: CommitPosition }> {
    const cursor = await this.cursorFor(sessionId);
    const missing = !cursor.requests.pending.some((request) => request.requestId === requestId);

    return this.outsideOpen(cursor, missing, (on) => this.attemptOn(on, requestId));
  }

  private async attemptOn(cursor: Cursor, requestId: string): Promise<{ attempts: number; committed: CommitPosition }> {
    const { sessionId } = cursor;
    const index = cursor.requests.pending.findIndex((request) => request.requestId === requestId);

    if (index === -1) {
      throw new Error(`request ${requestId} is not pending in ${sessionId}`);
    }

    const attempts = cursor.requests.pending[index]!.attempts + 1;
    this.stageRequest(cursor, { kind: 'request', op: 'attempt', requestId, attempt: attempts });

    return { attempts, committed: (await this.flush(cursor))!.committed };
  }

  /**
   * Flags what is pending. A session an open on this log holds is halted under that open's claim,
   * with anything it staged; any other is claimed and read fresh first, so the cut fences whoever
   * else was writing, and a halt over nothing pending writes nothing. A halt that names a
   * `requestId` the log holds neither admitted nor settled also settles that request `CANCELLED`
   * in the same append, so a later turn for it is refused `DUPLICATE_REQUEST`; a pending one is
   * only flagged, and its claim holder settles it.
   */
  async halt(sessionId: string, halt: RequestHalt): Promise<Halted> {
    // Looked up as every write is, so a halt lands after an admission asked for before it.
    const resident = await this.cursorFor(sessionId);

    if (resident.opens > 0) {
      try {
        return await this.haltOn(resident, halt, false);
      }
      catch (error) {
        // The open this rode no longer owns the session: whoever fenced it is cut by a claim of our own.
        if (!CoreErrors.SESSION_FENCED.is(error)) {
          throw error;
        }
      }
    }

    return this.writeClaimed(sessionId, (cursor) => this.haltOn(cursor, halt, true));
  }

  /**
   * A write outside an open. An open here holds the cursor: its view is the turn's, so the write
   * rides the turn's epoch and any refusal propagates. Otherwise the write claims and reads fresh
   * when the view cannot answer (`needsFresh`) or no epoch is held, and appends first under a held
   * epoch, claiming only if the store fenced it.
   */
  private async outsideOpen<T>(cursor: Cursor, needsFresh: boolean, op: (cursor: Cursor) => Promise<T>): Promise<T> {
    if (cursor.opens > 0) {
      return op(cursor);
    }

    if (needsFresh || cursor.epoch === undefined) {
      return this.writeClaimed(cursor.sessionId, op);
    }

    try {
      return await op(cursor);
    }
    catch (error) {
      if (!CoreErrors.SESSION_FENCED.is(error)) {
        throw error;
      }

      return this.writeClaimed(cursor.sessionId, op);
    }
  }

  /** The open's claim and reread; the operation runs on the cursor that results and the hold is let go before this returns. */
  private async writeClaimed<T>(sessionId: string, op: (cursor: Cursor) => Promise<T>): Promise<T> {
    const claimed = await this.exclusively(sessionId, () => this.claimAndReread(sessionId));

    if (!claimed) {
      throw sessionNotFound(sessionId, `this log does not hold session ${sessionId}`);
    }

    const { cursor } = claimed.fresh;

    if (this.store.release) {
      cursor.unreleased = claimed.epoch;
    }

    try {
      return await op(cursor);
    }
    finally {
      // A write releases inside its own commit; this is the claim that wrote nothing. Before the hold
      // goes, so the release queues on the cursor a later claim here would queue on.
      if (cursor.unreleased !== undefined) {
        await this.queued(cursor, () => this.releaseNoOpen(cursor));
      }

      this.letGo(cursor);
    }
  }

  private async haltOn(cursor: Cursor, halt: RequestHalt, claimed: boolean): Promise<Halted> {
    const unadmitted = halt.requestId !== undefined && knownRequest(cursor, halt.requestId) === undefined ? halt.requestId : undefined;
    const hasPending = cursor.requests.pending.length > 0;

    if (!hasPending && unadmitted === undefined) {
      return { kind: 'idle' };
    }

    const haltSeq = hasPending ? this.stageHalt(cursor, halt) : undefined;

    if (unadmitted !== undefined) {
      this.stageSettlement(cursor, { requestId: unadmitted, attempt: 1, result: cancelledResult(cursor.sessionId, halt.reason) });
    }

    // With nothing pending to flag, the settlement is the cut.
    const seq = haltSeq ?? cursor.head;
    const { committed } = (await this.flush(cursor))!;

    return { kind: 'written', claimed, seq, committed, ...(unadmitted === undefined ? {} : { settled: unadmitted }) };
  }

  private stageHalt(cursor: Cursor, halt: RequestHalt): number {
    const seq = this.stageRequest(cursor, { kind: 'request', op: 'halt', action: halt.action, reason: halt.reason });
    // Every pending entry is flagged, staged ones included.
    cursor.steerable = 0;
    cursor.stagedSteers = 0;
    cursor.halts += 1;

    return seq;
  }

  /** For a turn that ended without committing, or one a stop cancelled. */
  async settle(sessionId: string, settlement: RequestSettlement): Promise<AppendedRecords> {
    const cursor = await this.cursorFor(sessionId);

    // A settlement under a held epoch is never reclaimed: whoever holds the claim settles.
    if (cursor.opens > 0 || cursor.epoch !== undefined || cursor.requests.settled.has(settlement.requestId)) {
      return this.settleOn(cursor, settlement);
    }

    return this.writeClaimed(sessionId, (on) => this.settleOn(on, settlement));
  }

  private async settleOn(cursor: Cursor, settlement: RequestSettlement): Promise<AppendedRecords> {
    const trimmed = this.stageSettlement(cursor, settlement);

    return withTrimmed((await this.flush(cursor))!, trimmed);
  }

  /** Staged rows included; a settled result only while the log retains it. */
  async requests(sessionId: string): Promise<RequestInbox> {
    return cursorInbox((await this.cursorFor(sessionId)).requests);
  }

  /** One lookup, where `requests` copies the inbox; staged rows included. */
  async settlementOf(sessionId: string, requestId: string): Promise<SettledRequest | undefined> {
    return (await this.cursorFor(sessionId)).requests.settled.get(requestId);
  }

  private writerOf(cursor: Cursor, turn: TurnState): SessionWriter {
    const { sessionId } = cursor;

    return {
      sessionId,
      entries: cursor.spine.entries,
      callIds: cursor.spine.callIds,
      open: cursor.spine.open,
      openings: cursor.spine.openings,
      final: cursor.spine.final,
      append: (body) => this.stageEntry(cursor, body, turn.index),
      answer: (result) => this.stageEntry(cursor, answerBody(result), turn.index),
      pinned: () => pinnedOf(cursor),
      compaction: (op, reason) => this.stageCompaction(cursor, op, reason, turn.index),
      ...(this.store.search ? { search: (query: string, options?: SearchOptions) => this.search(sessionId, query, options) } : {}),
      actionIntent: (anchor, actionIds) => this.stage(cursor, { kind: 'action-intent', anchor, actionIds: [...actionIds] }).seq,
      branchOf: (call) => this.branchOf(sessionId, call),
      flush: (reason) => this.flushAt(cursor, reason, turn),
    };
  }

  private flushAt(cursor: Cursor, reason: FlushReason, turn: TurnState): Promise<AppendedRecords | undefined> {
    if (reason === 'batch-settled') {
      turn.settled += 1;
    }

    return this.commits(reason, turn.settled) ? this.flush(cursor) : NOT_COMMITTED;
  }

  private commits(reason: FlushReason, settled: number): boolean {
    const { policy } = this;

    if (policy.at === 'step' || reason === 'intent' || reason === 'commit') {
      return true;
    }

    return reason === 'batch-settled' && policy.checkpointEveryRounds !== undefined && settled % policy.checkpointEveryRounds === 0;
  }

  private async branchOf(sessionId: string, call: { anchorSeq: number; actionId: string }): Promise<{ branch: BranchSummary; fold: FoldResult } | undefined> {
    let latest: SessionMeta | undefined;

    for (const meta of await this.store.branches(sessionId)) {
      const { origin } = meta;
      const named = meta.branch === 'delegate' && origin?.actionId === call.actionId && origin.seq > call.anchorSeq;

      if (named && (!latest || origin.seq > latest.origin!.seq)) {
        latest = meta;
      }
    }

    const read = latest ? await this.store.read(latest.sessionId) : undefined;

    return latest && read ? { branch: branchSummary(latest), fold: foldRead(latest.sessionId, read) } : undefined;
  }

  /** What recovery would see: the store's fold, nothing staged. */
  async inspect(sessionId: string): Promise<FoldResult | undefined> {
    const read = await this.store.read(sessionId);

    return read ? foldRead(sessionId, read) : undefined;
  }

  /** Over the live spine only: a compacted entry is never returned, and a staged record is not indexed yet. */
  async search(sessionId: string, query: string, options: SearchOptions = {}): Promise<SearchHit[]> {
    if (!this.store.search) {
      throw new Error('this log\'s store offers no search');
    }

    const limit = options.limit ?? DEFAULT_SEARCH_LIMIT;

    if (limit <= 0) {
      return [];
    }

    const live = (await this.cursorFor(sessionId)).spine.entries.map((entry) => entry.id);
    const rows = await this.store.search(sessionId, query, live, limit);
    const seen = new Set<EntryId>();
    const hits: SearchHit[] = [];

    // A store may hold more than one row for an entry; it counts once, at its best rank.
    for (const row of rows) {
      if (!seen.has(row.id)) {
        seen.add(row.id);
        hits.push(row);
      }
    }

    return hits;
  }

  async delete(sessionId: string): Promise<void> {
    for (const deleted of await this.store.delete(sessionId)) {
      this.drop(deleted);
    }

    this.drop(sessionId);
  }

  /** A store-level erase alone would leave the erased cursors resident, and `get` would serve them. */
  async erase(this: SessionLog<SqliteStore>, ownerId: string, bound?: BlobsBound): Promise<Erased> {
    try {
      const erased = await this.store.erase(ownerId, bound);

      for (const sessionId of erased.sessions) {
        this.drop(sessionId);
      }

      return erased;
    }
    catch (error) {
      // A failed image or prune may follow a committed erase, whose ids a retry no longer returns.
      await this.dropGone(slotForOwner(ownerId, this.store.slots));
      throw error;
    }
  }

  private async dropGone(slot: number): Promise<void> {
    const inSlot = [...this.cursors.keys()].filter((sessionId) => slotOf(sessionId, this.store.slots) === slot);

    for (const sessionId of inSlot) {
      if (!await this.store.meta(sessionId)) {
        this.drop(sessionId);
      }
    }
  }

  /**
   * Check and clear are one synchronous step on the cursor, so two resumes through this log never
   * both win; a second log loses on the append's `expectedHead`.
   */
  async claimResume(sessionId: string, options: ResumeClaimOptions = {}): Promise<boolean> {
    const { requestId, decisions } = options;
    const stored = await this.store.meta(sessionId);

    if (!stored) {
      return false;
    }

    const cursor = await this.cursorFor(sessionId, stored);
    const state = cursor.state;

    if (!state?.pause) {
      return false;
    }

    this.stageState(cursor, {
      sessionState: state.sessionState,
      tokenUsage: state.tokenUsage,
      retainedFromSeq: retentionFloor(cursor),
      // The runtime decision is wider than the persisted one; the append boundary narrows it.
      resume: { ...(requestId === undefined ? {} : { requestId }), ...(decisions === undefined ? {} : { decisions: [...decisions] }) } as ReducedState['resume'],
    }, undefined);
    await this.flush(cursor);

    return true;
  }

  async listByOwner(ownerId: string, options: SessionListOptions = {}): Promise<SessionListResult> {
    const limit = options.limit ?? 50;
    const before = options.cursor ? Number(options.cursor) : Number.MAX_SAFE_INTEGER;
    const rows = await this.store.list(ownerId, { before, limit: limit + 1, delegates: options.delegates === true });

    const page = rows.slice(0, limit);
    const last = page[page.length - 1];

    return {
      sessions: page.map((row) => ({ sessionId: row.sessionId, title: row.title, createdAt: row.createdAt, lastActivity: row.lastActivity, ...(row.branch ? { branch: row.branch, origin: row.origin } : {}) })),
      cursor: rows.length > limit && last ? String(last.lastActivity) : undefined,
    };
  }

  async updateTitle(sessionId: string, title: string): Promise<void> {
    await this.store.title(sessionId, title);
    const meta = this.cursors.get(sessionId)?.meta;

    if (meta) {
      meta.title = title;
    }
  }

  /** Skips a session a turn holds open or that has uncommitted staged/flushing records. */
  evict(sessionId: string): void {
    const cursor = this.cursors.get(sessionId);

    if (cursor && this.evictable(cursor)) {
      this.evictableCursors.delete(cursor);
      this.cursors.delete(sessionId);
    }
  }

  evictAll(): void {
    for (const sessionId of [...this.cursors.keys()]) {
      this.evict(sessionId);
    }
  }

  async fork(sessionId: string, throughSeq: number): Promise<string> {
    const source = await this.store.meta(sessionId);

    if (!source) {
      throw sessionNotFound(sessionId, `cannot fork ${sessionId}: this log does not hold it`);
    }

    const forkId = newSessionId(source.ownerId, this.store.slots);
    await this.store.fork(sessionId, throughSeq, forkId);

    return forkId;
  }

  /**
   * Idempotent: the id is {@link branchSessionId} of the call, so the same call always opens the same
   * branch. The branch is minted under the parent's stored owner.
   */
  async openBranch(options: OpenBranchOptions): Promise<OpenedBranch> {
    const { harnessId } = options;
    const origin = validOrigin(options.origin);
    const parent = await this.store.meta(origin.sessionId);

    if (!parent) {
      throw sessionNotFound(origin.sessionId, `cannot branch from ${origin.sessionId}: this log does not hold it`);
    }

    const { ownerId } = parent;
    const sessionId = branchSessionId(origin, this.store.slots);
    const { meta, created } = await this.store.create({ sessionId, harnessId, ownerId, createdAt: this.now(), branch: 'delegate', origin });
    const branch = created ? this.hydrateCreated(sessionId, meta) : (await this.hydrate(sessionId))!;

    // Hydrating installed the cursor; a refusal leaves none behind.
    if (!isBranchOf(branch, origin, ownerId)) {
      this.evict(sessionId);
      throw new Error(`session ${sessionId} is not the delegate branch of ${origin.sessionId} at seq ${origin.seq} for ${origin.actionId}`);
    }

    return { branch, created };
  }

  /** Direct branches only, forks and delegates alike, oldest first. */
  async branches(sessionId: string): Promise<BranchSummary[]> {
    return (await this.store.branches(sessionId)).map(branchSummary);
  }

  private async cursorFor(sessionId: string, knownMeta?: SessionMeta): Promise<Cursor> {
    const loaded = await this.load(sessionId, { hold: false }, knownMeta);

    if (!loaded) {
      throw sessionNotFound(sessionId, `this log does not hold session ${sessionId}`);
    }

    return loaded.cursor;
  }

  private touch(cursor: Cursor): void {
    cursor.touched = ++this.touchSeq;
    this.cursors.delete(cursor.sessionId);
    this.cursors.set(cursor.sessionId, cursor);

    if (this.evictableCursors.has(cursor)) {
      this.evictableCursors.delete(cursor);
      this.evictableCursors.add(cursor);
    }
  }

  /** The hold is taken in the same step, before anything can trim the cursor away. */
  private remember(cursor: Cursor, options: { hold: boolean } = { hold: false }): Cursor {
    const previous = this.cursors.get(cursor.sessionId);

    if (previous !== undefined) {
      this.evictableCursors.delete(previous);
    }

    cursor.touched = ++this.touchSeq;
    this.cursors.set(cursor.sessionId, cursor);

    if (options.hold) {
      this.hold(cursor);
    }
    else {
      this.syncEvictable(cursor);
    }

    this.trim(cursor);

    return cursor;
  }

  /** A cursor with staged rows, a flush in flight, or a hold is never evicted: that would lose records or the spine a turn appends to. */
  private trim(keep?: Cursor, released?: Cursor): void {
    if (this.evictableCursors.size <= this.maxResidentSessions) {
      return;
    }

    if (released !== undefined && released !== keep && this.evictableCursors.has(released)) {
      const oldest = this.evictableCursors.values().next().value;

      if (oldest !== undefined && oldest !== released && released.touched < oldest.touched) {
        this.evictableCursors.delete(released);
        this.cursors.delete(released.sessionId);

        if (this.evictableCursors.size <= this.maxResidentSessions) {
          return;
        }
      }
    }

    for (const cursor of this.evictableCursors) {
      if (this.evictableCursors.size <= this.maxResidentSessions) {
        return;
      }

      if (cursor !== keep) {
        this.evictableCursors.delete(cursor);
        this.cursors.delete(cursor.sessionId);
      }
    }
  }

  private evictable(cursor: Cursor): boolean {
    return cursor.held === 0 && cursor.pending.length === 0 && cursor.flushing === 0;
  }

  private syncEvictable(cursor: Cursor): void {
    if (this.cursors.get(cursor.sessionId) === cursor && this.evictable(cursor)) {
      this.evictableCursors.delete(cursor);
      this.evictableCursors.add(cursor);
    }
    else {
      this.evictableCursors.delete(cursor);
    }
  }

  private hold(cursor: Cursor): void {
    cursor.held += 1;
    this.evictableCursors.delete(cursor);
  }

  /** A release of a cursor dropped while held leaves the set alone: `drop` took it out then. */
  private unhold(cursor: Cursor): void {
    cursor.held -= 1;
    this.syncEvictable(cursor);
  }

  private drop(sessionId: string): void {
    const existing = this.cursors.get(sessionId);

    if (existing !== undefined) {
      this.evictableCursors.delete(existing);
    }

    this.cursors.delete(sessionId);
  }

  private forget(cursor: Cursor): void {
    if (this.cursors.get(cursor.sessionId) === cursor) {
      this.drop(cursor.sessionId);
    }
  }

  /**
   * Validated by the boundary, then folded by the fold's own step: a body either refuses throws and
   * leaves the cursor as it was. The spine holds the caller's objects, not the boundary's copies.
   */
  private stage(cursor: Cursor, body: FoldedRecord): StagedRow {
    return this.stageBody(cursor, body, prepareRecord(body));
  }

  /** The inbox folds the boundary's normalized body, not the caller's; it was validated against `op`, so the cast holds. Returns the record's seq. */
  private stageRequest(cursor: Cursor, body: { readonly kind: 'request'; readonly op: RequestBody['op'] } & Record<string, unknown>): number {
    const prepared = prepareRecord(body);

    return this.stageBody(cursor, prepared.body as RequestBody, prepared).seq;
  }

  private stageBody(cursor: Cursor, folded: FoldedRecord, prepared: PreparedRecord): StagedRow {
    foldStaged(cursor, folded);

    return this.stagedRow(cursor, cursor.head, prepared, this.now());
  }

  private stagedRow(cursor: Cursor, seq: number, { body, serialized }: PreparedRecord, at: number): StagedRow {
    const row: StagedRow = { seq, kind: body.kind, serialized, at, searchable: [], unindex: undefined, floor: undefined };
    cursor.pending.push(row);
    this.evictableCursors.delete(cursor);

    return row;
  }

  private async flush(cursor: Cursor): Promise<AppendedRecords | undefined> {
    return (await this.flushWithTime(cursor))?.appended;
  }

  /**
   * A failed flush drops the cursor, whose head is past the store's, and the refusal stays on it, so
   * the open that holds it never writes again: a fenced turn does not claim back what fenced it.
   */
  private async flushWithTime(cursor: Cursor): Promise<{ readonly appended: AppendedRecords; readonly at: number } | undefined> {
    if (cursor.pending.length === 0) {
      return undefined;
    }

    if (cursor.refusal !== undefined) {
      throw cursor.refusal;
    }

    cursor.flushing += 1;
    this.evictableCursors.delete(cursor);
    const rows = cursor.pending;
    cursor.pending = [];
    const steers = cursor.stagedSteers;
    cursor.stagedSteers = 0;
    const halts = cursor.halts;
    let floor: number | undefined;

    for (const row of rows) {
      floor = row.floor ?? floor;
    }

    const expectedHead = rows[0]!.seq - 1;
    const pending = cursor.requests.pending.length;
    const at = this.now();
    const commit = this.queued(cursor, async () => {
      // A save or a resume claim with no open claims here.
      if (cursor.epoch === undefined) {
        cursor.epoch = (await this.store.claim(cursor.sessionId)).epoch;

        if (this.store.release) {
          cursor.unreleased = cursor.epoch;
        }
      }

      const epoch = cursor.epoch;
      const request: AppendRequest = { epoch, expectedHead, rows: rows.map((row) => stagedAsStored(row, epoch)), floor, pending, at };

      try {
        const appended = await this.store.append(cursor.sessionId, request);
        cursor.durable = rows[rows.length - 1]!.seq;

        // Read now, not at the start: a halt staged while the append ran flagged these steers.
        if (steers > 0 && cursor.halts === halts) {
          cursor.steerable += steers;
        }

        return appended;
      }
      finally {
        // In the same queue item, so a claim this log queues behind the write never meets its lease.
        if (cursor.unreleased !== undefined) {
          await this.releaseNoOpen(cursor);
        }
      }
    });
    let appended: Appended;

    try {
      appended = await commit;
    }
    catch (error) {
      cursor.refusal = error;
      this.forget(cursor);
      throw error;
    }
    finally {
      cursor.flushing -= 1;
      this.syncEvictable(cursor);
      this.trim(undefined, cursor);
    }

    if (cursor.meta) {
      cursor.meta.lastActivity = at;
    }

    const summary = { from: rows[0]!.seq, to: rows[rows.length - 1]!.seq, kinds: rows.map((row) => row.kind), committed: appended.committed };

    return { appended: appended.pruned ? { ...summary, pruned: appended.pruned } : summary, at };
  }

  /** A throw from `index` leaves the entry staged and unindexed, as a throw from `evolve` after it would. */
  private stageEntry(cursor: Cursor, body: EntryBody, index: EntryIndex | undefined): SpineEntry {
    const row = this.stage(cursor, body);
    const entry = cursor.spine.entries[cursor.spine.entries.length - 1]!;

    if (index) {
      indexInto(row, entry, index);
    }

    return entry;
  }

  /**
   * Every record is prepared and folded before any is staged, so a refusal leaves the cursor as it
   * was. A throw from `index` comes after: it leaves the compaction staged, with the summaries from
   * the throwing one onward unindexed, and reaches `runCompactionStep`.
   */
  private stageCompaction(cursor: Cursor, op: CompactionOp, reason: string, index: EntryIndex | undefined): CompactionOutcome {
    const items = compactionItems(op);

    if (items.length === 0) {
      return { kind: 'staged', records: 0 };
    }

    let records: PackedCompaction[];

    try {
      records = packedCompaction(reason, items);
    }
    catch (error) {
      if (refusedByBoundary(error)) {
        return { kind: 'refused', error };
      }

      throw error;
    }

    const first = cursor.head + 1;

    try {
      applyCompactionRecords(cursor, records.map((record) => record.body), first);
    }
    catch (error) {
      throw refusedRecord(error);
    }

    const at = this.now();
    const rows = records.map((record, i) => {
      const row = this.stagedRow(cursor, first + i, record.prepared, at);
      unindexDropped(row, record.items);

      return row;
    });

    if (index) {
      indexInserted(cursor.spine.entries, rows, first, index);
    }

    return { kind: 'staged', records: records.length };
  }

  /**
   * The fold forgets what a moving floor passes, as a fold from that floor would lack it. The pin
   * is the session's once one is written, so a writer that names no model never writes `'none'` over it.
   */
  private stageState(cursor: Cursor, state: ReducedState, pin: ModelPin | undefined): void {
    const row = this.stage(cursor, { kind: 'state', state: withLedger(cursor, state), pin: cursor.pin ?? pin ?? 'none' });
    row.floor = Math.min(state.retainedFromSeq, row.seq);
  }

  private stageSettlements(cursor: Cursor, settlements: readonly RequestSettlement[]): void {
    for (const settlement of settlements) {
      this.stageSettlement(cursor, settlement);
    }
  }

  /** Settling twice would make the log unreadable. The stored copy is the largest the boundary accepts. */
  private stageSettlement(cursor: Cursor, settlement: RequestSettlement): readonly SettlementTrim[] {
    if (cursor.requests.settled.has(settlement.requestId)) {
      throw new Error(`request ${settlement.requestId} is already settled in ${cursor.sessionId}`);
    }

    // Read before staging: the settlement takes the request out of pending.
    const owed = cursor.steerable > 0 ? cursor.requests.pending.find((request) => request.requestId === settlement.requestId) : undefined;
    let refusal: unknown;

    for (const { result, trimmed } of storedResults(settlement.result)) {
      try {
        this.stageRequest(cursor, { kind: 'request', op: 'settled', requestId: settlement.requestId, attempt: settlement.attempt, result, trimmed: trimmed.length > 0 ? trimmed : undefined });

        if (owed && counted(cursor, owed)) {
          cursor.steerable -= 1;
        }

        return trimmed;
      }
      catch (error) {
        if (!refusedAsStored(error)) {
          throw error;
        }

        refusal = error;
      }
    }

    throw refusal;
  }

  /** A resident cursor is never replaced by a read: that would drop what it staged. The entries are a copy, since this holds nothing. */
  private async hydrate(sessionId: string): Promise<SessionData | undefined> {
    const loaded = await this.load(sessionId);

    if (!loaded) {
      return undefined;
    }

    return sessionDataOf(loaded.meta, loaded.cursor, [...loaded.cursor.spine.entries]);
  }

  /** The hold is taken in the step that finds or installs the cursor. */
  private async load(sessionId: string, options: { hold: boolean } = { hold: false }, knownMeta?: SessionMeta): Promise<Loaded | undefined> {
    const known = this.cursors.get(sessionId);

    if (known?.meta) {
      return this.adopt(known, known.meta, options);
    }

    const stored = knownMeta ?? await this.store.meta(sessionId);

    if (!stored) {
      return undefined;
    }

    const meta = cursorMetaOf(stored);
    const resident = this.cursors.get(sessionId);

    if (resident) {
      return this.adopt(resident, meta, options);
    }

    const read = await this.store.read(sessionId);

    if (!read) {
      return undefined;
    }

    // Another read of the same session may have installed its cursor while this one waited.
    const raced = this.cursors.get(sessionId);

    if (raced) {
      return this.adopt(raced, meta, options);
    }

    return { meta, cursor: this.remember(cursorOf(foldSession(foldInput(sessionId, read)), meta), options) };
  }

  private adopt(resident: Cursor, meta: CursorMeta, options: { hold: boolean }): Loaded {
    resident.meta ??= meta;
    this.touch(resident);

    if (options.hold) {
      this.hold(resident);
    }

    return { meta: resident.meta, cursor: resident };
  }
}
