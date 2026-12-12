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

// Every request is admitted to the log before `send` acknowledges it, so an idle actor can be dropped and rebuilt from the log.
import type { RokeError, TurnResult, CommitPosition, JsonValue, RuntimeError, SessionData } from '../core/index.js';
import { CoreErrors, eventsFor, isRokeError, parseSessionRecord, toRuntimeError } from '../core/index.js';
import { refusedResult, timeout } from '../runtime/index.js';
import type { PendingRequest, SettledRequest } from '../runtime/index.js';
import { assertOnConfigs, DEFAULT_HOOK_TIMEOUT_MS } from '../loop/index.js';
import type { Harness, HarnessClosed } from '../harness/index.js';
import type { RecordStore } from '../core/index.js';
import type { AdmitResult, BlobsBound, SlotEvent, SlotImageResult } from '../session/index.js';
import { createChannel, createListener, DEFAULT_REPLAY_EVENTS, HOST_REF, refusedListener, requestNotice } from './channel.js';
import type { Channel, HostEvent, Listener, RequestNoticeBody } from './channel.js';
import { ephemeralOf, rejectTurn, requestInputOf, runTurn, settledTurn } from './turn.js';
import type { ReplayNotice, TurnInput, AdmittedRequest } from './turn.js';

export interface HostPolicy {
  idleMs: number;
  /** Every open slot whose head moved since its last image is imaged this often. `Infinity` disables. */
  imageEveryMs: number;
  maxResident: number;
  /** Latest turn's events retained per session for reconnects. Zero keeps live delivery only. */
  maxReplayEvents?: number;
  /** Host-wide. */
  maxInFlight: number;
  /** Replays of requests the log holds pending count toward it. */
  mailboxDepth: number;
  /** Attempts across process deaths before the request settles as `REQUEST_ABANDONED`. */
  maxAttempts: number;
}

/** `refused` wrote nothing. */
export type Admission =
  | { readonly kind: 'admitted'; readonly requestId: string; readonly committed: CommitPosition }
  | { readonly kind: 'repeated'; readonly requestId: string }
  | { readonly kind: 'refused'; readonly requestId: string; readonly error: RuntimeError };

export interface Turn {
  /** A `send` with it again is a retry. */
  readonly requestId: string;
  /** Resolves once the admission is durable. Never rejects. */
  readonly admitted: Promise<Admission>;
  events: AsyncIterable<HostEvent>;
  result: Promise<TurnResult>;
}

/** `idle` wrote nothing: nothing was owed. `not-durable` halted this process only. */
export type Stopped =
  | { readonly kind: 'cancelled'; readonly seq: number; readonly committed: CommitPosition }
  | { readonly kind: 'idle' }
  | { readonly kind: 'not-durable'; readonly error: RuntimeError };

export interface HostStats {
  resident: number;
  inFlight: number;
  queued: number;
}

/** No call on a session names its caller: the host serves whoever holds the session id. Authorize at the transport, with `SessionLog.ownerOf`. */
interface HostCommon<S extends HostStore> {
  /**
   * With `handle`, the caller's name for the session (a client's thread id), the id is derived from
   * the owner and the handle, so every create with the same pair returns the same id. One that finds
   * the session writes nothing, signals nothing and leaves a turn in flight alone; an `harnessId` other
   * than the held one is refused `VALIDATION_FAILED`, and none accepts the held harness. A session id is
   * routing, not a credential, and a guessable handle makes a guessable id. An empty or non-string
   * `handle` is refused `VALIDATION_FAILED`, writing nothing.
   */
  create(options: { ownerId: string; harnessId?: string; handle?: string }): Promise<string>;
  /**
   * Copies the session through `throughSeq`, by default through its latest turn-end `state` record
   * (a resume's claim is skipped: it holds no pause), into a new session of the same owner, resident
   * and idle. It never waits for, stops or fences a turn: a turn in flight is not in the copy unless
   * `throughSeq` reaches into what it has committed. Rejects `SESSION_NOT_FOUND` (also under
   * `retention: 'floor'`, when a commit after the seq moved the floor), `HOST_CLOSED`, and the
   * store's refusal of the seq.
   */
  fork(sessionId: string, options?: { throughSeq?: number }): Promise<string>;
  /** A session the log does not hold is refused `SESSION_NOT_FOUND`, writing nothing. */
  send(sessionId: string, input: TurnInput): Turn;
  /**
   * A session the log does not hold gets one `subscription refused` notice (`details.reason`
   * `session unreadable`, `details.code` `SESSION_NOT_FOUND`, `seq` 0) and no event, as `send`
   * refuses it; a read of the session that fails is the same notice with the read's error code. It
   * never throws.
   */
  subscribe(sessionId: string, options?: { after?: number }): AsyncIterable<HostEvent>;
  /**
   * Writes a `halt` covering every request admitted before it, aborts the in-flight turn, and resolves;
   * the requests queued behind it settle `CANCELLED` without running. `stop` always halts this process
   * now, and the stop survives a crash once it reports `cancelled`. It does not wait for the stopped
   * turn to unwind. A `halt` that cannot be written resolves `not-durable`: the session's queue is
   * held in this process until a later `stop` writes or `close`, and a restart runs what it held. A
   * `send` admitted meanwhile joins the hold: `admitted` resolves, `result` waits for that stop or close.
   * An empty `reason` is the default one. A session no turn here holds is claimed and read fresh
   * before the halt, so a turn another node runs over the same store is fenced at its next commit and
   * this host settles what it covers; nothing pending once read fresh resolves `idle`, as does a
   * session the log does not hold. It never rejects.
   */
  stop(sessionId: string, options?: { reason?: string }): Promise<Stopped>;
  configure(policy: Partial<HostPolicy>): void;
  stats(): HostStats;
  /**
   * Requests still queued end with `HOST_CLOSED` for their callers and stay pending in the log. The
   * channels are closed before the harness's unwind overrun is known; the harness's `observe` sees it live.
   */
  close(): Promise<HarnessClosed<S>>;
}

/** Over a store without slot ownership: one virtual slot, so the boot scan takes no slots and no slot is released. */
interface UnslottedHost {
  /**
   * The boot scan: queues the pending requests of every session the store's `pendingSessions()` names that owes one.
   * A resident session is skipped; one whose log cannot be read lands in `failed` and its next `send` retries it.
   */
  recover(): Promise<Recovered>;
}

interface SlottedHost {
  /**
   * The boot scan: queues the pending requests of every session in `slots` (all when unset) that owes one.
   * A resident session is skipped; one whose log cannot be read lands in `failed` and its next `send` retries it.
   */
  recover(options?: { readonly slots?: readonly number[] }): Promise<Recovered>;
  /**
   * Hands one slot off while the rest of the host keeps serving. Its sessions' `send`, `stop`, `fork`
   * and `create` are refused with `SESSION_FENCED` (`details.scope: 'slot'`) from the call on, writing
   * nothing; its turns drain for the harness's `closeTimeoutMs`, then are interrupted with
   * `HARNESS_CLOSED` and given one more bound. Requests that did not run stay pending in the log for
   * the slot's next owner. Its actors are evicted, its channels closed after `slot released`, and the
   * slot imaged and its handle closed. With `errors` non-empty, a turn still running past the bound
   * may reopen the slot's handle locally; the slot fence keeps its writes off the next owner's image.
   * A second call returns the first's promise. Rejects `HOST_CLOSED` once `close()` has
   * begun and `RangeError` for a slot the store does not have. The slot stays released for the
   * host's lifetime.
   */
  release(slot: number): Promise<SlotReleased>;
}

/** `release(slot)` and `recover({ slots })` exist over a store with slot ownership and no other. */
export type Host<S extends HostStore = HostStore> = HostCommon<S> & (S extends SlotOwned ? SlottedHost : UnslottedHost);

export interface SlotReleased {
  readonly slot: number;
  /** True when every turn on the slot ended inside the drain bound without an interrupt. */
  readonly drained: boolean;
  /** The slot's final image; `undefined` when the store has no blobs or the slot had no open handle. */
  readonly image: SlotImageResult | undefined;
  /** The unwind overrun, and the store's `closeSlot` failure. */
  readonly errors: readonly RuntimeError[];
}

export interface Recovered {
  readonly sessions: number;
  readonly pending: number;
  readonly failed: readonly { readonly sessionId: string; readonly error: RuntimeError }[];
}

export type ReplayMetadataProvider = (
  request: { readonly sessionId: string; readonly ownerId: string; readonly harnessId: string; readonly requestId: string; readonly attempt: number; readonly delegation?: JsonValue },
  signal: AbortSignal,
) => Promise<Readonly<Record<string, unknown>> | undefined>;

/**
 * What a store that partitions sessions across slots offers the host beyond the contract, as one
 * capability: present whole or absent. `sqliteStore` offers it; a store without it is served over one
 * virtual slot.
 */
export interface SlotOwnership {
  slotOf(sessionId: string): number;
  /** The slot a new session of the owner lands in. */
  slotForOwner(ownerId: string): number;
  observe(listener: (event: SlotEvent) => void): () => void;
  /** The contract's `pendingSessions()` narrowed to one slot: the boot scan by slot. */
  pendingSessions(slot: number): Promise<string[]>;
  /** Images (with blobs) and closes one slot's handle; a slot with no open handle resolves `undefined`. */
  closeSlot(slot: number, bound?: BlobsBound): Promise<SlotImageResult | undefined>;
  /** A slot that could not be imaged is a `failed` result, never a rejection. Without it, the host images nothing. */
  imageAll?(bound?: BlobsBound): Promise<SlotImageResult[]>;
}

/** The store the host serves: the contract, plus slot ownership when the store partitions. */
export interface HostStore extends RecordStore {
  readonly slotOwnership?: SlotOwnership;
}

/** A store whose slots the host owns: `release(slot)` and `recover({ slots })` exist over one and no other. */
export type SlotOwned = HostStore & { readonly slotOwnership: SlotOwnership };

export interface CreateHostOptions<S extends HostStore = HostStore> {
  /** The host closes it with itself. */
  harness: Harness<S>;
  policy?: Partial<HostPolicy>;
  /**
   * Metadata for a replayed attempt, from the delegation its caller persisted. Bounded like a hook by
   * `loopConfig.hookTimeoutMs`; a throw or a timeout fails the attempt and settles the request.
   */
  replayMetadata?: ReplayMetadataProvider;
}

const DEFAULT_POLICY: HostPolicy = {
  idleMs: 10 * 60_000,
  imageEveryMs: 60_000,
  maxResident: Infinity,
  maxReplayEvents: DEFAULT_REPLAY_EVENTS,
  maxInFlight: Infinity,
  mailboxDepth: 64,
  maxAttempts: 3,
};

const RECOVERY_CONCURRENCY = 4;
const DEFAULT_HARNESS_ID = 'default';
// A live request's admission is its first attempt's marker, so no attempt record precedes it.
const FIRST_ATTEMPT = 1;
const DEFAULT_STOP_REASON = 'stopped by host';

interface Gate {
  readonly released: Promise<void>;
  readonly release: () => void;
}

type Recovery =
  | { readonly kind: 'recovered'; readonly pending: number }
  | { readonly kind: 'failed'; readonly cause: unknown };

interface Actor {
  tail: Promise<void>;
  /** Each send decides before the next starts, behind the recovery at spawn. */
  intake: Promise<void>;
  ready: Promise<Recovery>;
  /** Undecided admissions, the recovery included: an actor with one is not idle. */
  admitting: number;
  lastActive: number;
  inFlight: AbortController | undefined;
  /**
   * The in-flight turn a stop here reclaimed the session from. Tied to the turn: a later turn has
   * another controller and cannot match a stale one.
   */
  reclaimed: AbortController | undefined;
  ownerId: string | undefined;
  queued: number;
  /** The latest cancel's seq and reason, as the log holds them: a job admitted below it settles cancelled when dequeued. */
  cancelledAt: number;
  cancelReason: string;
  /** Set while a stop's `halt` could not be written: nothing more starts until a later stop writes one. */
  hold: Gate | undefined;
  /** Only until they settle; after that the log answers. */
  requests: Map<string, Promise<TurnResult>>;
}

interface JobBase {
  readonly requestId: string;
  readonly seq: number;
  readonly steer: boolean;
  readonly attempts: number;
  readonly ownerId: string;
}

type Job =
  | (JobBase & { readonly kind: 'live'; readonly request: AdmittedRequest; readonly listener: Listener })
  | (JobBase & { readonly kind: 'replay'; readonly pending: PendingRequest });

function replayJob(pending: PendingRequest, ownerId: string): Extract<Job, { kind: 'replay' }> {
  return {
    kind: 'replay',
    pending,
    requestId: pending.requestId,
    seq: pending.seq,
    steer: pending.deliver !== undefined,
    attempts: pending.attempts,
    ownerId,
  };
}

type Halt = 'closed' | 'released' | 'replaced' | 'stopped';

type HaltWrite =
  | { readonly kind: 'written'; readonly claimed: boolean; readonly seq: number; readonly committed: CommitPosition; readonly owner: string }
  | { readonly kind: 'owed nothing' }
  | { readonly kind: 'failed'; readonly error: RuntimeError };

interface Intake {
  readonly admission: Admission;
  readonly result: Promise<TurnResult>;
}

type Opened =
  | { readonly kind: 'run'; readonly attempt: number; readonly replay?: ReplayNotice; readonly request: AdmittedRequest }
  | { readonly kind: 'ended'; readonly result: TurnResult };

type SettledAnswer =
  | { readonly kind: 'settled'; readonly settled: SettledRequest & { readonly result: TurnResult } }
  | { readonly kind: 'refused'; readonly error: RuntimeError };

type ReplayMetadata =
  | { readonly kind: 'provided'; readonly metadata: Readonly<Record<string, unknown>> }
  | { readonly kind: 'none' }
  | { readonly kind: 'failed'; readonly error: RuntimeError };

const SLOT_EVENT_MESSAGES: Readonly<Record<SlotEvent['kind'], string>> = {
  'claimed': 'slot claimed',
  'restored': 'slot restored',
  'imaged': 'slot imaged',
  'fenced': 'slot fenced',
  'image failed': 'slot image failed',
  'images pruned': 'slot images pruned',
  'branched': 'session branched',
  'change unreadable': 'slot change unreadable',
  'observer dropped': 'slot observer dropped',
};

interface PolicyRule {
  readonly zeroOk?: true;
  readonly integer?: true;
  readonly unboundedOk?: true;
}

const POLICY_RULES: Readonly<Record<keyof HostPolicy, PolicyRule>> = {
  idleMs: { unboundedOk: true },
  imageEveryMs: { unboundedOk: true },
  maxResident: { zeroOk: true, integer: true, unboundedOk: true },
  maxReplayEvents: { zeroOk: true, integer: true },
  maxInFlight: { integer: true, unboundedOk: true },
  mailboxDepth: { integer: true },
  maxAttempts: { integer: true },
};

function validatePolicy(entries: readonly (readonly [string, unknown])[]): void {
  for (const [field, value] of entries) {
    const rule = Object.hasOwn(POLICY_RULES, field) ? POLICY_RULES[field as keyof HostPolicy] : undefined;
    const sound = typeof value === 'number'
      && (value > 0 || (value === 0 && rule?.zeroOk === true))
      && (Number.isFinite(value) || rule?.unboundedOk === true)
      && (rule?.integer !== true || value === Infinity || Number.isInteger(value));

    if (!sound) {
      throw new RangeError(`Invalid host ${field}: ${String(value)}`);
    }
  }
}

// A held actor is never idle, or eviction would end the hold and the next spawn would replay what it held.
function idle(actor: Actor): boolean {
  return actor.inFlight === undefined && actor.queued === 0 && actor.admitting === 0 && actor.hold === undefined;
}

function closedError(): RokeError {
  return CoreErrors.HOST_CLOSED.create('Host is closed');
}

function duplicateError(sessionId: string, requestId: string): RuntimeError {
  return toRuntimeError(CoreErrors.DUPLICATE_REQUEST.create(`Request ${requestId} already ran in session ${sessionId}`, { requestId, sessionId, retained: false }));
}

function answerFor(sessionId: string, cause: RokeError): { readonly error: RuntimeError; readonly result: TurnResult } {
  const error = toRuntimeError(cause);

  return { error, result: refusedResult(sessionId, error) };
}

// A provider's own throw is a hook error; its timeout, or a stop while it ran, keeps the abort's code.
function providerError(error: unknown): RuntimeError {
  if (isRokeError(error) && error.kind === 'interrupted') {
    return toRuntimeError(error);
  }

  const message = error instanceof Error ? error.message : String(error);

  return toRuntimeError(CoreErrors.HOOK_ERROR.create(`replayMetadata failed: ${message}`));
}

async function settlesWithin(pending: () => Promise<void>, ms: number): Promise<boolean> {
  try {
    await timeout(pending, ms, { reason: CoreErrors.CANCELLED.code });
    return true;
  }
  catch {
    return false;
  }
}

// A store without slot ownership is served as one slot.
function oneVirtualSlot(): number {
  return 0;
}

function unwindExceeded(timeoutMs: number): RuntimeError {
  return toRuntimeError(CoreErrors.DEADLINE_EXCEEDED.create(`Turns did not unwind within ${timeoutMs}ms of the interrupt`, { timeoutMs }));
}

/** A held session is served lazily by its next `send`, which recovers its inbox; it gets no second `session created`. */
function heldSession(session: SessionData, harnessId: string | undefined): string {
  const { sessionId } = session;

  if (harnessId !== undefined && harnessId !== session.harnessId) {
    throw CoreErrors.VALIDATION_FAILED.create(`Session ${sessionId} is served by harness ${session.harnessId}, not ${harnessId}`, { sessionId, harnessId: session.harnessId });
  }

  return sessionId;
}

export function createHost<S extends HostStore>(options: CreateHostOptions<S>): Host<S> {
  const { harness } = options;
  const { log } = harness;
  const { store } = log;
  const ownership: SlotOwnership | undefined = store.slotOwnership;
  validatePolicy(Object.entries(options.policy ?? {}));

  if (harness.closed) {
    throw new Error('createHost was given a harness that has stopped taking turns');
  }

  const policy: HostPolicy = { ...DEFAULT_POLICY, ...options.policy };
  const hostExecutionId = crypto.randomUUID();
  const hostEvents = eventsFor(hostExecutionId, HOST_REF);
  const actors = new Map<string, Actor>();
  const channels = new Map<string, Channel>();
  // The highest head of any channel deleted: a recreated channel counts on from it, so a cursor from before the eviction resets.
  let seqBase = 0;
  interface PermitWaiter {
    grant(): void;
    cancel(): void;
  }
  const waiters = new Set<PermitWaiter>();
  let inFlight = 0;
  let totalQueued = 0;
  let closed = false;
  let sweeper: ReturnType<typeof setInterval> | undefined;
  let imager: ReturnType<typeof setInterval> | undefined;
  let imaging: Promise<void> | undefined;
  const releasing = new Map<number, Promise<SlotReleased>>();
  /** Released slots past their drain bound: a job dequeued on one ends without running. */
  const refusingSlots = new Set<number>();
  /** Restored but not yet open: the claim that opens one images it. */
  const restoredSlots = new Set<number>();

  function channelFor(sessionId: string): Channel {
    let channel = channels.get(sessionId);

    if (!channel) {
      channel = createChannel(sessionId, hostExecutionId, seqBase, policy.maxReplayEvents);
      channels.set(sessionId, channel);
    }

    return channel;
  }

  function deleteChannel(sessionId: string, channel: Channel): void {
    seqBase = Math.max(seqBase, channel.head);
    channels.delete(sessionId);
  }

  // A channel outlives its actor only while someone listens.
  function releaseChannel(sessionId: string): void {
    const channel = channels.get(sessionId);

    if (channel && channel.open === 0 && !actors.has(sessionId)) {
      deleteChannel(sessionId, channel);
    }
  }

  const slotOf = ownership === undefined ? oneVirtualSlot : function (sessionId: string): number {
    return ownership.slotOf(sessionId);
  };

  function signal(sessionId: string, message: string, details?: Record<string, unknown>): void {
    channels.get(sessionId)?.publish(hostEvents.progress(message, details));
  }

  function notify(sessionId: string, notice: RequestNoticeBody): void {
    channels.get(sessionId)?.publish(requestNotice(hostEvents, notice));
  }

  // A slot fact concerns every session the slot holds.
  function publishToSlot(slot: number, message: string, details: Record<string, unknown>): void {
    for (const [sessionId, channel] of channels) {
      if (slotOf(sessionId) === slot) {
        channel.publish(hostEvents.progress(message, details));
      }
    }
  }

  function publishSlotEvent(event: SlotEvent): void {
    const { kind, ...details } = event;
    publishToSlot(event.slot, SLOT_EVENT_MESSAGES[kind], details);
    imageIfRestored(event);
  }

  // The pointer must carry this owner's epoch and lineage before an old owner can restart and publish
  // over it. `restored` comes before the handle exists, `claimed` once it does.
  function imageIfRestored(event: SlotEvent): void {
    if (event.kind === 'restored') {
      restoredSlots.add(event.slot);

      return;
    }

    if (event.kind === 'claimed' && restoredSlots.delete(event.slot) && !closed && ownership?.imageAll) {
      startImaging();
    }
  }

  const unobserve = ownership?.observe(publishSlotEvent);

  function reject(sessionId: string, listener: Listener, error: RuntimeError): TurnResult {
    rejectTurn(listener, error, channelFor(sessionId));
    releaseChannel(sessionId);

    return refusedResult(sessionId, error);
  }

  function evict(sessionId: string, reason: string, detail?: string): void {
    const existing = actors.get(sessionId);

    if (existing !== undefined) {
      totalQueued -= existing.queued;
      actors.delete(sessionId);
    }

    log.evict(sessionId);
    signal(sessionId, 'actor evicted', detail === undefined ? { reason } : { reason, detail });
    releaseChannel(sessionId);
  }

  // Keeps `actors` in least-recently-active order, so residency reads its victims from the front.
  function markActive(sessionId: string, actor: Actor): void {
    actor.lastActive = Date.now();

    if (actors.get(sessionId) !== actor) {
      return;
    }

    actors.delete(sessionId);
    actors.set(sessionId, actor);
  }

  function enforceResidency(): void {
    for (const [sessionId, actor] of actors) {
      if (actors.size <= policy.maxResident) {
        return;
      }

      if (idle(actor)) {
        evict(sessionId, 'maxResident');
      }
    }
  }

  function sweepIdle(): void {
    const cutoff = Date.now() - policy.idleMs;

    for (const [sessionId, actor] of actors) {
      if (idle(actor) && actor.lastActive < cutoff) {
        evict(sessionId, 'idle');
      }
    }
  }

  function scheduleSweeper(): void {
    if (sweeper) {
      clearInterval(sweeper);
      sweeper = undefined;
    }

    if (!Number.isFinite(policy.idleMs) || closed) {
      return;
    }

    sweeper = setInterval(sweepIdle, Math.max(10, Math.ceil(policy.idleMs / 2)));
    sweeper.unref();
  }

  // A tick that finds the last one still running is skipped, so a slow sink never stacks them.
  function imageOpenSlots(): void {
    if (imaging || !ownership?.imageAll) {
      return;
    }

    startImaging();
  }

  async function imageNow(): Promise<void> {
    await ownership?.imageAll?.();
  }

  // Chained behind the one running, so close's single await covers a tick and a restore's image alike.
  function startImaging(): void {
    const next: Promise<void> = (imaging ? imaging.then(imageNow) : imageNow()).finally(function () {
      if (imaging === next) {
        imaging = undefined;
      }
    });
    imaging = next;
  }

  function scheduleImager(): void {
    if (imager) {
      clearInterval(imager);
      imager = undefined;
    }

    if (!ownership?.imageAll || !Number.isFinite(policy.imageEveryMs) || closed) {
      return;
    }

    imager = setInterval(imageOpenSlots, policy.imageEveryMs);
    imager.unref();
  }

  // False when `signal` aborted while waiting: the waiter has left the queue and holds no permit.
  async function acquire(signal: AbortSignal): Promise<boolean> {
    if (signal.aborted || harness.closed) {
      return false;
    }

    if (inFlight < policy.maxInFlight && waiters.size === 0) {
      inFlight += 1;

      return true;
    }

    return new Promise<boolean>(function (resolve) {
      function cleanup(): void {
        signal.removeEventListener('abort', onAbort);
      }

      const waiter: PermitWaiter = {
        grant() {
          cleanup();
          resolve(true);
        },
        cancel() {
          cleanup();
          waiters.delete(waiter);
          resolve(false);
        },
      };

      function onAbort(): void {
        waiter.cancel();
      }

      waiters.add(waiter);
      signal.addEventListener('abort', onAbort, { once: true });
    });
  }

  function release(): void {
    inFlight -= 1;
    wakeWaiters();
  }

  function wakeWaiters(): void {
    while (inFlight < policy.maxInFlight && waiters.size > 0) {
      const next = waiters.values().next().value!;
      waiters.delete(next);
      inFlight += 1;
      next.grant();
    }
  }

  function abortInFlightAndWaiters(): void {
    for (const actor of actors.values()) {
      actor.inFlight?.abort(CoreErrors.HARNESS_CLOSED.code);
    }

    for (const waiter of [...waiters]) {
      waiter.cancel();
    }
  }

  harness.signal.addEventListener('abort', abortInFlightAndWaiters, { once: true });

  function spawn(sessionId: string, ownerId: string | undefined): Actor {
    const actor: Actor = {
      tail: Promise.resolve(),
      intake: Promise.resolve(),
      ready: Promise.resolve({ kind: 'recovered', pending: 0 }),
      admitting: 0,
      lastActive: Date.now(),
      inFlight: undefined,
      reclaimed: undefined,
      ownerId,
      queued: 0,
      cancelledAt: 0,
      cancelReason: DEFAULT_STOP_REASON,
      hold: undefined,
      requests: new Map(),
    };
    const existing = actors.get(sessionId);

    if (existing !== undefined) {
      totalQueued -= existing.queued;
    }

    actors.set(sessionId, actor);

    return actor;
  }

  // A turn's end writes a `state`, and so does a resume's claim, before the resumed turn runs. The claim
  // carries `resume` and no pause, so a fork through it would settle the paused calls as not run: the
  // default is the latest `state` that is not a claim, the last point the session was consistent at.
  async function latestStateSeq(sessionId: string): Promise<number> {
    const read = await store.read(sessionId);

    if (!read) {
      throw CoreErrors.SESSION_NOT_FOUND.create(`cannot fork ${sessionId}: this log does not hold it`, { sessionId });
    }

    for (let i = read.rows.length - 1; i >= 0; --i) {
      const row = read.rows[i]!;

      if (row.kind === 'state' && !isResumeClaim(row.stored)) {
        return row.seq;
      }
    }

    return 0;
  }

  function isResumeClaim(stored: string): boolean {
    const record = parseSessionRecord(JSON.parse(stored));

    return record.kind === 'state' && record.state.resume !== undefined;
  }

  function spawnRecovering(sessionId: string): Actor {
    const actor = spawn(sessionId, undefined);
    actor.admitting += 1;
    actor.ready = recoverInbox(sessionId, actor).finally(function () { actor.admitting -= 1; });
    actor.intake = actor.ready.then(function () { });

    return actor;
  }

  // A log that cannot be read drops the actor, so the next send tries again.
  async function recoverInbox(sessionId: string, actor: Actor): Promise<Recovery> {
    let owner: string | undefined;
    let pending: readonly PendingRequest[] = [];

    try {
      owner = await log.ownerOf(sessionId);

      if (closed || isReleased(sessionId) || actors.get(sessionId) !== actor) {
        return { kind: 'recovered', pending: 0 };
      }

      if (owner !== undefined) {
        pending = (await log.requests(sessionId)).pending;
      }
    }
    catch (cause) {
      if (actors.get(sessionId) === actor) {
        evict(sessionId, 'recovery failed', toRuntimeError(cause).message);
      }

      return { kind: 'failed', cause };
    }

    if (closed || isReleased(sessionId) || actors.get(sessionId) !== actor) {
      return { kind: 'recovered', pending: 0 };
    }

    actor.ownerId = owner;

    if (owner === undefined) {
      return { kind: 'recovered', pending: 0 };
    }

    replay(sessionId, actor, pending, owner);

    if (pending.length > 0) {
      signal(sessionId, 'inbox recovered', { pending: pending.length });
    }

    return { kind: 'recovered', pending: pending.length };
  }

  function replay(sessionId: string, actor: Actor, pending: readonly PendingRequest[], owner: string): void {
    for (const request of pending) {
      mirrorCancel(actor, request);
      enqueue(sessionId, actor, replayJob(request, owner));
    }
  }

  // The halt's fresh read may name requests another node admitted or was running; this actor holds the
  // claim now, so it settles them too. Unread, they stay pending for whoever next serves the session.
  async function replayUnheld(sessionId: string, actor: Actor, owner: string): Promise<void> {
    let pending: readonly PendingRequest[];

    try {
      pending = (await log.requests(sessionId)).pending;
    }
    catch (error) {
      const failure = toRuntimeError(error);
      signal(sessionId, 'inbox read failed', { code: failure.code, error: failure.message });

      return;
    }

    replay(sessionId, actor, pending.filter(function (request) { return !actor.requests.has(request.requestId); }), owner);
  }

  // Every request pending below a cancel carries the latest one, so the highest flag is the log's cut.
  function mirrorCancel(actor: Actor, request: PendingRequest): void {
    if (request.halt && request.halt.seq > actor.cancelledAt) {
      actor.cancelledAt = request.halt.seq;
      // Another writer's halt may carry no reason.
      actor.cancelReason = request.halt.reason ?? DEFAULT_STOP_REASON;
    }
  }

  function enqueue(sessionId: string, actor: Actor, job: Job): Promise<TurnResult> {
    actor.queued += 1;

    if (actors.get(sessionId) === actor) {
      totalQueued += 1;
    }

    const result = new Promise<TurnResult>(function (resolve, reject) {
      actor.tail = actor.tail
        .then(function () { return dequeue(sessionId, actor, job, resolve); })
        .then(resolve, reject);
    });
    const { requestId } = job;
    actor.requests.set(requestId, result);
    void result.finally(function () { actor.requests.delete(requestId); });

    return result;
  }

  // A write that fails leaves the request owed, and a retry's admission finds it pending and drains it.
  async function settleOwed(sessionId: string, requestId: string, attempt: number, result: TurnResult): Promise<boolean> {
    try {
      if (!(await log.requests(sessionId)).pending.some(function (request) { return request.requestId === requestId; })) {
        return true;
      }

      const { trimmed } = await log.settle(sessionId, { requestId, attempt, result });
      notify(sessionId, { message: 'request settled', details: { requestId, attempt, outcome: result.outcome, ...(trimmed ? { trimmed } : {}) } });

      return true;
    }
    catch (error) {
      const failure = toRuntimeError(error);
      notify(sessionId, { message: 'request write failed', details: { requestId, op: 'settled', code: failure.code, error: failure.message } });

      return false;
    }
  }

  async function replayMetadataFor(sessionId: string, job: Extract<Job, { kind: 'replay' }>, attempt: number, abort: AbortSignal): Promise<ReplayMetadata> {
    const provider = options.replayMetadata;

    if (!provider) {
      return { kind: 'none' };
    }

    const { requestId, delegation } = job.pending;
    const ms = harness.loopConfig.hookTimeoutMs ?? DEFAULT_HOOK_TIMEOUT_MS;

    try {
      const session = await log.get(sessionId);

      if (!session) {
        throw CoreErrors.SESSION_NOT_FOUND.create(`Session not found: ${sessionId}`, { sessionId });
      }

      const metadata = await timeout(function (bounded) {
        return provider({ sessionId, ownerId: job.ownerId, harnessId: session.harnessId, requestId, attempt, delegation }, bounded);
      }, ms > 0 ? ms : undefined, { signal: abort, reason: CoreErrors.HOOK_TIMEOUT.code });

      return metadata === undefined ? { kind: 'none' } : { kind: 'provided', metadata };
    }
    catch (error) {
      return { kind: 'failed', error: providerError(error) };
    }
  }

  function haltOf(sessionId: string, actor: Actor, job: Job): Halt | undefined {
    if (harness.closed) {
      return 'closed';
    }

    if (refusingSlots.size !== 0 && refusingSlots.has(slotOf(sessionId))) {
      return 'released';
    }

    if (actors.get(sessionId) !== actor) {
      return 'replaced';
    }

    return covered(actor, job) ? 'stopped' : undefined;
  }

  // Every path that hands the actor a pending request mirrors its flag first, so the mirror is the one test.
  function covered(actor: Actor, job: Job): boolean {
    return job.seq < actor.cancelledAt;
  }

  function endUnrun(sessionId: string, actor: Actor, job: Job, error: RuntimeError, reason: string, result: TurnResult): TurnResult {
    actor.inFlight = undefined;
    actor.reclaimed = undefined;

    if (actors.get(sessionId) === actor && idle(actor)) {
      evict(sessionId, reason);
    }

    if (job.kind === 'live') {
      rejectTurn(job.listener, error, channelFor(sessionId));
      releaseChannel(sessionId);
    }

    return result;
  }

  // Behind the size check, so a host that never releases a slot pays nothing for it per call.
  function isReleased(sessionId: string): boolean {
    return releasing.size !== 0 && releasing.has(slotOf(sessionId));
  }

  // The fence code a store gives a session on a slot another owner holds: the slot is that owner's now.
  function releasedError(sessionId: string): RokeError {
    return CoreErrors.SESSION_FENCED.create(`Session ${sessionId} is on a slot this host released`, { sessionId, slot: slotOf(sessionId), scope: 'slot' });
  }

  function notFoundError(sessionId: string): RuntimeError {
    return toRuntimeError(CoreErrors.SESSION_NOT_FOUND.create(`Session not found: ${sessionId}`, { sessionId }));
  }

  // The answer `intake` gives a `send` on a session the log does not hold, so a subscription agrees
  // with it. A resident actor's recovered owner, else the store's meta: answering spawns, claims and
  // replays nothing.
  async function subscriptionRefusal(sessionId: string): Promise<string | undefined> {
    const actor = actors.get(sessionId);

    try {
      const recovery = actor ? await actor.ready : undefined;

      if (recovery?.kind === 'failed') {
        return toRuntimeError(recovery.cause).code;
      }

      const owner = actor ? actor.ownerId : await log.ownerOf(sessionId);

      return owner === undefined ? notFoundError(sessionId).code : undefined;
    }
    catch (cause) {
      return toRuntimeError(cause).code;
    }
  }

  // Hand-built for the listener's reason: a generator's `return()` would wait behind the check. The
  // listener is attached already; a refusal ends it before any of its events is delivered.
  function foundChecked(sessionId: string, events: AsyncIterableIterator<HostEvent>): AsyncIterableIterator<HostEvent> {
    let source: Promise<AsyncIterableIterator<HostEvent>> | undefined;
    let left = false;

    async function checked(): Promise<AsyncIterableIterator<HostEvent>> {
      const code = await subscriptionRefusal(sessionId);

      if (code === undefined) {
        return events;
      }

      await events.return?.();

      return refusedListener(sessionId, hostExecutionId, 0, { reason: 'session unreadable', code }).events;
    }

    const wrapper: AsyncIterableIterator<HostEvent> = {
      [Symbol.asyncIterator]() {
        return wrapper;
      },
      async next() {
        if (left) {
          return { done: true, value: undefined };
        }

        source ??= checked();
        const chosen = await source;

        return left ? { done: true, value: undefined } : chosen.next();
      },
      async return() {
        left = true;
        await events.return?.();

        return { done: true, value: undefined };
      },
    };

    return wrapper;
  }

  function haltAnswer(sessionId: string, actor: Actor, why: Halt): { readonly error: RuntimeError; readonly result: TurnResult } {
    if (why === 'closed') {
      return answerFor(sessionId, closedError());
    }

    if (why === 'released') {
      return answerFor(sessionId, releasedError(sessionId));
    }

    return answerFor(sessionId, CoreErrors.CANCELLED.create(`Turn cancelled: ${actor.cancelReason}`));
  }

  async function settleCancelled(sessionId: string, actor: Actor, job: Job, result: TurnResult): Promise<void> {
    const { requestId, attempts } = job;

    if (!(await settleOwed(sessionId, requestId, attempts, result))) {
      return;
    }

    notify(sessionId, { message: 'request cancelled', details: { requestId, reason: actor.cancelReason } });
  }

  // A stop is about the session, so it settles durably; a close or a release is about this process,
  // and the slot's next owner runs the request; a replaced actor's recovery owns it.
  async function halt(sessionId: string, actor: Actor, job: Job, why: Halt): Promise<TurnResult> {
    const { error, result } = haltAnswer(sessionId, actor, why);

    if (why === 'stopped') {
      await settleCancelled(sessionId, actor, job, result);
    }

    return endUnrun(sessionId, actor, job, error, why === 'closed' || why === 'released' ? why : 'stopped', result);
  }

  async function abandon(sessionId: string, actor: Actor, job: Extract<Job, { kind: 'replay' }>): Promise<TurnResult> {
    const { requestId, attempts } = job.pending;
    const error = toRuntimeError(CoreErrors.REQUEST_ABANDONED.create(`Request ${requestId} was abandoned after ${attempts} attempts`, { requestId, attempts }));
    const result = refusedResult(sessionId, error);
    await settleOwed(sessionId, requestId, attempts, result);
    notify(sessionId, { message: 'request abandoned', details: { requestId, attempts } });

    return endUnrun(sessionId, actor, job, error, 'abandoned', result);
  }

  // The attempt is recorded before it may run, so a crash mid-run counts toward `maxAttempts`.
  async function openReplay(sessionId: string, job: Extract<Job, { kind: 'replay' }>, abort: AbortSignal): Promise<Opened> {
    const { requestId, input, ephemeral } = job.pending;
    let attempt: number;

    try {
      attempt = (await log.attempt(sessionId, requestId)).attempts;
    }
    catch (error) {
      const failure = toRuntimeError(error);
      notify(sessionId, { message: 'request write failed', details: { requestId, op: 'attempt', code: failure.code, error: failure.message } });

      return { kind: 'ended', result: refusedResult(sessionId, failure) };
    }

    const metadata = await replayMetadataFor(sessionId, job, attempt, abort);

    if (metadata.kind === 'failed') {
      const result = refusedResult(sessionId, metadata.error);

      if (metadata.error.code !== CoreErrors.HARNESS_CLOSED.code) {
        await settleOwed(sessionId, requestId, attempt, result);
      }

      return { kind: 'ended', result };
    }

    const replay: ReplayNotice = { metadata: metadata.kind === 'provided' ? 'provider' : 'none', ephemeral };

    return { kind: 'run', attempt, replay, request: { requestId, input, metadata: metadata.kind === 'provided' ? metadata.metadata : undefined } };
  }

  // A claim another writer holds: the request stays pending for it, and this actor goes so a rescan here can retry.
  function letGo(sessionId: string, actor: Actor, reason: 'fenced' | 'busy'): void {
    if (actors.get(sessionId) === actor) {
      evict(sessionId, reason);
    }
  }

  async function runAcquired(sessionId: string, actor: Actor, job: Job, controller: AbortController, settleEarly: (result: TurnResult) => void): Promise<TurnResult> {
    const channel = channelFor(sessionId);
    markActive(sessionId, actor);
    channel.beginTurn();

    if (job.kind === 'live') {
      channel.attach(job.listener);
    }

    const opened: Opened = job.kind === 'live' ? { kind: 'run', attempt: FIRST_ATTEMPT, request: job.request } : await openReplay(sessionId, job, controller.signal);

    if (opened.kind === 'ended') {
      if (opened.result.error?.code === CoreErrors.SESSION_BUSY.code) {
        letGo(sessionId, actor, 'busy');
      }

      return opened.result;
    }

    const { attempt, replay, request } = opened;
    const deliver = job.steer ? 'steer' : 'queue';
    const { result, committed } = await runTurn({ harness, sessionId, request, attempt, deliver, replay, signal: controller.signal, channel, hostEvents }, settleEarly);
    const code = result.error?.code;

    // Another writer's claim fenced the turn: whoever holds it settles the request, and a settlement
    // from here would claim the session back. The queue behind it is that writer's too. Unless a stop
    // here reclaimed the session from this turn: that stop's claim is the one held, so this host settles.
    if (committed === undefined && code === CoreErrors.SESSION_FENCED.code) {
      if (actor.reclaimed === controller && covered(actor, job)) {
        await settleCancelled(sessionId, actor, job, haltAnswer(sessionId, actor, 'stopped').result);

        return result;
      }

      letGo(sessionId, actor, 'fenced');

      return result;
    }

    // Another host holds the lease: it runs the request, and a settlement from here would be refused the same way.
    if (committed === undefined && code === CoreErrors.SESSION_BUSY.code) {
      letGo(sessionId, actor, 'busy');

      return result;
    }

    // A turn the harness's close ended stays owed to the next process; any other uncommitted failure is final.
    if (committed === undefined && code !== CoreErrors.HARNESS_CLOSED.code) {
      await settleOwed(sessionId, request.requestId, attempt, result);
    }

    return result;
  }

  // A running turn may have taken and settled it: nothing marks a job taken, so the log answers.
  async function settledByCarrier(sessionId: string, actor: Actor, job: Job): Promise<TurnResult | undefined> {
    const { requestId } = job;
    let settled: SettledRequest | undefined;

    try {
      settled = await log.settlementOf(sessionId, requestId);
    }
    catch (error) {
      return endSettled(sessionId, actor, job, { kind: 'refused', error: toRuntimeError(error) });
    }

    if (!settled) {
      return undefined;
    }

    const { result } = settled;

    if (result === undefined) {
      return endSettled(sessionId, actor, job, { kind: 'refused', error: duplicateError(sessionId, requestId) });
    }

    return endSettled(sessionId, actor, job, { kind: 'settled', settled: { ...settled, result } });
  }

  function endSettled(sessionId: string, actor: Actor, job: Job, answer: SettledAnswer): TurnResult {
    actor.inFlight = undefined;
    actor.reclaimed = undefined;

    if (answer.kind === 'refused') {
      return job.kind === 'live' ? reject(sessionId, job.listener, answer.error) : refusedResult(sessionId, answer.error);
    }

    if (job.kind === 'live') {
      settledTurn(job.listener, answer.settled, channelFor(sessionId), hostEvents);
      releaseChannel(sessionId);
    }

    return answer.settled.result;
  }

  async function dequeue(sessionId: string, actor: Actor, job: Job, settleEarly: (result: TurnResult) => void): Promise<TurnResult> {
    if (actor.hold) {
      await actor.hold.released;
    }

    // Held from here so the actor never reads as idle while its turn is being opened.
    const controller = new AbortController();
    actor.inFlight = controller;
    actor.queued -= 1;

    if (actors.get(sessionId) === actor) {
      totalQueued -= 1;
    }

    const answered = job.steer ? await settledByCarrier(sessionId, actor, job) : undefined;

    if (answered) {
      return answered;
    }

    const early = haltOf(sessionId, actor, job);

    if (early) {
      return halt(sessionId, actor, job, early);
    }

    if (job.kind === 'replay' && job.pending.attempts >= policy.maxAttempts) {
      return abandon(sessionId, actor, job);
    }

    // A stop (including one whose `halt` failed), forced close, or post-drain slot release aborts `controller`.
    if (!await acquire(controller.signal)) {
      return halt(sessionId, actor, job, haltOf(sessionId, actor, job) ?? 'stopped');
    }

    try {
      const late = haltOf(sessionId, actor, job) ?? (controller.signal.aborted ? 'stopped' : undefined);

      if (late) {
        return await halt(sessionId, actor, job, late);
      }

      return await runAcquired(sessionId, actor, job, controller, settleEarly);
    }
    finally {
      if (job.kind === 'live') {
        channels.get(sessionId)?.detach(job.listener);
        job.listener.close();
      }

      actor.inFlight = undefined;

      if (actor.reclaimed === controller) {
        actor.reclaimed = undefined;
      }

      markActive(sessionId, actor);
      release();

      if (covered(actor, job)) {
        evictStopped(sessionId, actor);
      }

      enforceResidency();
    }
  }

  async function intake(sessionId: string, actor: Actor, requestId: string, input: TurnInput, listener: Listener): Promise<Intake> {
    function refused(error: RuntimeError): Intake {
      return { admission: { kind: 'refused', requestId, error }, result: Promise.resolve(reject(sessionId, listener, error)) };
    }

    function repeated(result: Promise<TurnResult>): Intake {
      listener.close();

      return { admission: { kind: 'repeated', requestId }, result };
    }

    const recovery = await actor.ready;

    if (recovery.kind === 'failed') {
      return refused(toRuntimeError(recovery.cause));
    }

    const owner = actor.ownerId;

    if (owner === undefined) {
      return refused(notFoundError(sessionId));
    }

    const earlier = actor.requests.get(requestId);

    if (earlier) {
      return repeated(earlier);
    }

    if (actor.queued >= policy.mailboxDepth) {
      signal(sessionId, 'mailbox rejected', { depth: actor.queued });

      return refused(toRuntimeError(CoreErrors.MAILBOX_FULL.create(`Mailbox full for session ${sessionId}`, { sessionId, depth: actor.queued })));
    }

    let outcome: AdmitResult;

    try {
      assertOnConfigs(input.on, 'on');
      outcome = await log.admit(sessionId, { requestId, input: requestInputOf(input, harness), delegation: input.delegation, ephemeral: ephemeralOf(input), deliver: input.deliver });
    }
    catch (error) {
      return refused(toRuntimeError(error));
    }

    if (outcome.kind === 'settled') {
      const { result } = outcome.request;

      if (result === undefined) {
        return refused(duplicateError(sessionId, requestId));
      }

      settledTurn(listener, { ...outcome.request, result }, channelFor(sessionId), hostEvents);
      releaseChannel(sessionId);

      return { admission: { kind: 'repeated', requestId }, result: Promise.resolve(result) };
    }

    // Owed in the log but not in hand: another writer's admission, or one whose settlement failed to write.
    if (outcome.kind === 'pending') {
      mirrorCancel(actor, outcome.request);
      return repeated(enqueue(sessionId, actor, replayJob(outcome.request, owner)));
    }

    const { request, committed } = outcome;
    notify(sessionId, { message: 'request admitted', details: { requestId, seq: request.seq, deliver: request.deliver ?? 'queue' } });
    const live: AdmittedRequest = { requestId, input: request.input, metadata: input.metadata, on: input.on, outputSchema: input.outputSchema };
    const result = enqueue(sessionId, actor, {
      kind: 'live',
      requestId,
      seq: request.seq,
      steer: request.deliver !== undefined,
      attempts: FIRST_ATTEMPT,
      ownerId: owner,
      request: live,
      listener,
    });

    return { admission: { kind: 'admitted', requestId, committed }, result };
  }

  function decided(sessionId: string, actor: Actor, admission: Admission): void {
    actor.admitting -= 1;

    if (actors.get(sessionId) !== actor || !idle(actor)) {
      return;
    }

    if (admission.kind === 'refused') {
      evict(sessionId, 'refused');
      return;
    }

    enforceResidency();
  }

  function refusedSend(sessionId: string, requestId: string, listener: Listener, error: RuntimeError): Turn {
    return { requestId, admitted: Promise.resolve({ kind: 'refused', requestId, error }), events: listener.events, result: Promise.resolve(reject(sessionId, listener, error)) };
  }

  function send(sessionId: string, input: TurnInput): Turn {
    const listener: Listener = createListener(sessionId, hostExecutionId, [], function () { channels.get(sessionId)?.detach(listener); });
    const requestId = input.requestId ?? crypto.randomUUID();

    if (closed) {
      return refusedSend(sessionId, requestId, listener, toRuntimeError(closedError()));
    }

    if (isReleased(sessionId)) {
      return refusedSend(sessionId, requestId, listener, toRuntimeError(releasedError(sessionId)));
    }

    const actor = actors.get(sessionId) ?? spawnRecovering(sessionId);
    actor.admitting += 1;

    const outcome = actor.intake.then(function () { return intake(sessionId, actor, requestId, input, listener); });
    actor.intake = outcome.then(function ({ admission }) { decided(sessionId, actor, admission); });

    return {
      requestId,
      admitted: outcome.then(function ({ admission }) { return admission; }),
      events: listener.events,
      result: outcome.then(function ({ result }) { return result; }),
    };
  }

  function evictStopped(sessionId: string, actor: Actor): void {
    if (actors.get(sessionId) === actor && idle(actor)) {
      evict(sessionId, 'stopped', actor.cancelReason);
    }
  }

  function holdQueue(actor: Actor): void {
    if (actor.hold) {
      return;
    }

    let release!: () => void;
    const released = new Promise<void>(function (resolve) { release = resolve; });
    actor.hold = { released, release };
  }

  function releaseQueue(actor: Actor): void {
    actor.hold?.release();
    actor.hold = undefined;
  }

  // Whatever the actor holds or the log owes: the store's count, not a resident cursor another writer may have left behind.
  async function owes(sessionId: string, actor: Actor): Promise<boolean> {
    return actor.inFlight !== undefined || actor.queued > 0 || ((await store.meta(sessionId))?.pending ?? 0) > 0;
  }

  // A store that cannot be read or written is this stop's failure, not the intake chain's.
  async function writeHalt(sessionId: string, actor: Actor, reason: string): Promise<HaltWrite> {
    try {
      const owner = actor.ownerId;

      if (owner === undefined || !await owes(sessionId, actor)) {
        return { kind: 'owed nothing' };
      }

      const halted = await log.halt(sessionId, { action: 'cancel', reason });

      return halted.kind === 'idle' ? { kind: 'owed nothing' } : { ...halted, owner };
    }
    catch (error) {
      return { kind: 'failed', error: toRuntimeError(error) };
    }
  }

  // A fence may have evicted the actor before its own stop's halt landed: the claim is ours now, so a recovering actor settles what the halt covers.
  async function drainHalted(sessionId: string, actor: Actor, owner: string): Promise<void> {
    if (closed) {
      return;
    }

    if (actors.get(sessionId) === actor) {
      return replayUnheld(sessionId, actor, owner);
    }

    if (actors.has(sessionId)) {
      return;
    }

    const recovering = spawnRecovering(sessionId);
    await recovering.ready;
    evictStopped(sessionId, recovering);
  }

  // The write comes first so its seq is the cut; the abort follows whether or not it landed.
  async function cancel(sessionId: string, actor: Actor, reason: string): Promise<Stopped> {
    const recovery = await actor.ready;

    if (recovery.kind === 'failed') {
      return { kind: 'not-durable', error: toRuntimeError(recovery.cause) };
    }

    const written = await writeHalt(sessionId, actor, reason);

    if (written.kind === 'failed') {
      const { error } = written;
      holdQueue(actor);
      actor.inFlight?.abort(reason);
      notify(sessionId, { message: 'request write failed', details: { op: 'halt', code: error.code, error: error.message } });

      return { kind: 'not-durable', error };
    }

    if (written.kind === 'owed nothing') {
      // A turn whose commit landed first may still be running its afterTurn here.
      actor.inFlight?.abort(reason);
      releaseQueue(actor);

      return { kind: 'idle' };
    }

    const { seq, committed, owner, claimed } = written;
    actor.cancelledAt = seq;
    actor.cancelReason = reason;

    if (claimed) {
      actor.reclaimed = actor.inFlight;
    }

    notify(sessionId, { message: 'request halted', details: { action: 'cancel', seq, reason } });
    actor.inFlight?.abort(reason);
    await drainHalted(sessionId, actor, owner);
    releaseQueue(actor);

    return { kind: 'cancelled', seq, committed };
  }

  function actorsOn(slot: number): [string, Actor][] {
    const matched: [string, Actor][] = [];

    for (const entry of actors) {
      if (slotOf(entry[0]) === slot) {
        matched.push(entry);
      }
    }

    return matched;
  }

  function settled(held: readonly (readonly [string, Actor])[]): Promise<void> {
    return Promise.all(held.map(function ([, actor]) { return actor.intake.then(function () { return actor.tail; }); })).then(function () { });
  }

  // As the harness's close: a drain, an interrupt, one more bound. A stop's hold is kept through the
  // drain, so what it held never runs here and the next owner runs it.
  async function releaseSlot(owned: SlotOwnership, slot: number): Promise<SlotReleased> {
    const bound = harness.closeTimeoutMs;
    const errors: RuntimeError[] = [];
    const held = actorsOn(slot);
    const drained = await settlesWithin(function () { return settled(held.filter(function ([, actor]) { return actor.hold === undefined; })); }, bound);
    refusingSlots.add(slot);

    for (const [, actor] of held) {
      releaseQueue(actor);

      if (!drained) {
        actor.inFlight?.abort(CoreErrors.HARNESS_CLOSED.code);
      }
    }

    if (!await settlesWithin(function () { return settled(held); }, bound)) {
      errors.push(unwindExceeded(bound));
    }

    for (const [sessionId] of actorsOn(slot)) {
      evict(sessionId, 'released');
    }

    publishToSlot(slot, 'slot released', { slot, drained });

    for (const [sessionId, channel] of channels) {
      if (slotOf(sessionId) === slot) {
        channel.closeAll();
        deleteChannel(sessionId, channel);
      }
    }

    let image: SlotImageResult | undefined;

    try {
      image = await owned.closeSlot(slot, { timeoutMs: bound });
    }
    catch (error) {
      errors.push(toRuntimeError(error));
    }

    return { slot, drained, image, errors };
  }

  async function recoverSessions(sessionIds: readonly string[]): Promise<Recovered> {
    let sessions = 0;
    let pending = 0;
    const failed: { sessionId: string; error: RuntimeError }[] = [];

    for (const sessionId of sessionIds) {
      if (closed) {
        break;
      }

      if (actors.has(sessionId) || isReleased(sessionId)) {
        continue;
      }

      const recovery = await spawnRecovering(sessionId).ready;

      if (recovery.kind === 'failed') {
        failed.push({ sessionId, error: toRuntimeError(recovery.cause) });
        continue;
      }

      sessions += 1;
      pending += recovery.pending;
    }

    return { sessions, pending, failed };
  }

  async function recoverAll(): Promise<Recovered> {
    if (closed) {
      throw closedError();
    }

    return recoverSessions(await store.pendingSessions());
  }

  async function recoverSlots(owned: SlotOwnership, recoverOptions?: { readonly slots?: readonly number[] }): Promise<Recovered> {
    if (closed) {
      throw closedError();
    }

    const slots = recoverOptions?.slots ?? Array.from({ length: store.slots }, (_, slot) => slot);
    const released = recoverOptions?.slots?.find(function (slot) { return releasing.has(slot); });

    // Skipping it would read as a slot that owed nothing.
    if (released !== undefined) {
      throw CoreErrors.SESSION_FENCED.create(`Slot ${released} was released by this host`, { slot: released, scope: 'slot' });
    }

    const perSlot: string[][] = [];

    for (let i = 0; i < slots.length && !closed; i += RECOVERY_CONCURRENCY) {
      const batch = slots.slice(i, i + RECOVERY_CONCURRENCY).filter((slot) => !releasing.has(slot));
      perSlot.push(...await Promise.all(batch.map((slot) => owned.pendingSessions(slot))));
    }

    return recoverSessions(perSlot.flat());
  }

  function releaseOn(owned: SlotOwnership, slot: number): Promise<SlotReleased> {
    if (closed) {
      return Promise.reject(closedError());
    }

    if (!Number.isInteger(slot) || slot < 0 || slot >= store.slots) {
      return Promise.reject(new RangeError(`Invalid slot: ${String(slot)} (this store has ${store.slots})`));
    }

    const pending = releasing.get(slot);

    if (pending) {
      return pending;
    }

    const run = releaseSlot(owned, slot);
    releasing.set(slot, run);

    return run;
  }

  function registerSession(
    sessionId: string,
    ownerId: string,
    harnessId: string,
    origin?: { readonly sessionId: string; readonly seq: number },
  ): void {
    spawn(sessionId, ownerId);
    channelFor(sessionId);
    signal(sessionId, 'session created', origin === undefined ? { ownerId, harnessId } : { ownerId, harnessId, origin });
    enforceResidency();
  }

  function slotted(owned: SlotOwnership): SlottedHost {
    return {
      recover(recoverOptions) {
        return recoverSlots(owned, recoverOptions);
      },
      release(slot) {
        return releaseOn(owned, slot);
      },
    };
  }

  scheduleSweeper();
  scheduleImager();

  const common: HostCommon<S> = {
    async create({ ownerId, harnessId, handle }) {
      if (closed) {
        throw closedError();
      }

      // Checked before the write, which would reopen the released slot's handle.
      const slot = ownership === undefined || releasing.size === 0 ? undefined : ownership.slotForOwner(ownerId);

      if (slot !== undefined && releasing.has(slot)) {
        throw CoreErrors.SESSION_FENCED.create(`Owner ${ownerId}'s sessions are on a slot this host released`, { slot, scope: 'slot' });
      }

      const { session, created } = await log.create(harnessId ?? DEFAULT_HARNESS_ID, ownerId, { handle });

      if (closed) {
        log.evict(session.sessionId);
        throw closedError();
      }

      if (!created) {
        return heldSession(session, harnessId);
      }

      registerSession(session.sessionId, ownerId, session.harnessId);

      return session.sessionId;
    },

    async fork(sessionId, options) {
      if (closed) {
        throw closedError();
      }

      if (isReleased(sessionId)) {
        throw releasedError(sessionId);
      }

      const throughSeq = options?.throughSeq ?? await latestStateSeq(sessionId);

      if (closed) {
        throw closedError();
      }

      const forkId = await log.fork(sessionId, throughSeq);

      if (closed) {
        log.evict(forkId);
        throw closedError();
      }

      const meta = await store.meta(forkId);

      if (closed) {
        log.evict(forkId);
        throw closedError();
      }

      const { ownerId, harnessId } = meta!;
      registerSession(forkId, ownerId, harnessId, { sessionId, seq: throughSeq });

      return forkId;
    },

    send,

    subscribe(sessionId, options) {
      return {
        // The listener attaches when the iterator is made, so a subscriber counts from then, not from its first pull.
        [Symbol.asyncIterator]() {
          const { events } = channelFor(sessionId).listen(options?.after, function () { releaseChannel(sessionId); });

          return foundChecked(sessionId, events);
        },
      };
    },

    // On the intake chain, so the cut is exact against admissions. The actor stays in the map while the
    // stopped turn unwinds, so a send meanwhile queues behind it: one turn per session, stopped or not.
    stop(sessionId, options) {
      // `||`, not `??`: an empty reason says nothing either.
      const reason = options?.reason || DEFAULT_STOP_REASON;

      if (closed) {
        return Promise.resolve({ kind: 'not-durable', error: toRuntimeError(closedError()) });
      }

      if (isReleased(sessionId)) {
        return Promise.resolve({ kind: 'not-durable', error: toRuntimeError(releasedError(sessionId)) });
      }

      const resident = actors.get(sessionId);
      const actor = resident ?? spawnRecovering(sessionId);
      actor.admitting += 1;

      // A recovering actor's replays wait on the hold until the cancel decides, so none is attempted before it lands.
      if (!resident) {
        holdQueue(actor);
      }

      const outcome = actor.intake.then(function () { return cancel(sessionId, actor, reason); });
      actor.intake = outcome.then(function () {
        actor.admitting -= 1;
        evictStopped(sessionId, actor);
      });

      return outcome;
    },

    configure(next) {
      validatePolicy(Object.entries(next));
      Object.assign(policy, next);

      if (next.maxReplayEvents !== undefined) {
        for (const channel of channels.values()) {
          channel.resizeReplay(next.maxReplayEvents);
        }
      }

      wakeWaiters();
      enforceResidency();
      sweepIdle();
      scheduleSweeper();
      scheduleImager();
    },

    stats() {
      return { resident: actors.size, inFlight, queued: totalQueued };
    },

    async close() {
      closed = true;
      clearInterval(sweeper);
      clearInterval(imager);
      // A tick in flight ends before the store closes its handles under it, and its failures still reach open channels.
      await imaging;
      // A release in flight images and closes its slot before the store closes every handle.
      await Promise.all(releasing.values());

      // Jobs dequeued after this halt with HOST_CLOSED and write nothing, so they need not be waited for.
      const report = await harness.close();
      harness.signal.removeEventListener('abort', abortInFlightAndWaiters);

      // A held job dequeues into `harness.closed` and ends `HOST_CLOSED`, still pending for the next process.
      for (const actor of actors.values()) {
        releaseQueue(actor);
      }

      abortInFlightAndWaiters();

      for (const [sessionId, channel] of [...channels]) {
        channel.closeAll();
        deleteChannel(sessionId, channel);
      }

      actors.clear();
      totalQueued = 0;
      unobserve?.();
      log.evictAll();

      return report;
    },
  };

  const unslotted: UnslottedHost = { recover: recoverAll };

  // The one cast: the arm is decided by `ownership` at runtime and by `S` at the type level.
  return { ...common, ...(ownership === undefined ? unslotted : slotted(ownership)) } as Host<S>;
}
