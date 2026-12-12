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

// Delivery never waits on a listener: one that falls behind loses events and is told so, but never a turn's lifecycle.
import type { EventBuilders, ExecutionProgressEvent, ProducerRef, RequestNotice, RuntimeEvent } from '../core/index.js';
import { eventsFor, isTerminalEvent } from '../core/index.js';

/**
 * `rootExecutionId` is the root execution of the turn whose stream carried the event; absent on
 * host-scope notices and on events ahead of the turn's first turn event. A subscriber that joins
 * mid-turn has missed the root's start, and tells the root's own model events from a delegate's by
 * it (`createTurnAnswer(event.rootExecutionId)`).
 */
export type HostEvent = RuntimeEvent & { sessionId: string; seq: number; rootExecutionId?: string };

export const HOST_REF: ProducerRef = { id: 'host', kind: 'host', name: 'host' };

type NoticeBody<N extends ExecutionProgressEvent> = N extends ExecutionProgressEvent ? Pick<N, 'message' | 'details'> : never;

/** A request notice's message and details, one union member at a time, so the compiler checks the shape a site publishes. */
export type RequestNoticeBody = NoticeBody<RequestNotice>;

export function requestNotice(build: EventBuilders, notice: RequestNoticeBody): ExecutionProgressEvent {
  return build.progress(notice.message, notice.details);
}

/** Each stream notice's `details`, by `message`. */
export type StreamNoticeDetails = {
  /** The listener's queue was full: `dropped` events up to this notice's `seq` never reached it. */
  'events dropped': { readonly dropped: number };
  /** The ring cannot replay from the cursor `after`: nothing before `from` is replayed. */
  'ring reset': { readonly from: number; readonly after: number };
  /** The listener stayed full past the room it keeps for turn starts and ends and is detached: the `queued` events ahead of this notice still arrive, then the stream ends. */
  'subscription dropped': { readonly queued: number };
  /** The only event before the stream ends: the channel is full at `listeners`, or the log does not hold the session or its read failed with `code`. */
  'subscription refused': { readonly reason: 'listener cap'; readonly listeners: number } | { readonly reason: 'session unreadable'; readonly code: string };
};

/**
 * What a session's channel says about its stream itself, narrowed on `message`: what a subscriber
 * missed, and why its subscription ended or never began. Each is from the host (producer kind
 * `host`); `foldRequestView` asks for a reseed on `ring reset` and `events dropped`.
 *
 * @see the package README, "Following a session from one stream".
 */
export type StreamNotice = {
  [M in keyof StreamNoticeDetails]: ExecutionProgressEvent & { readonly message: M; readonly details: StreamNoticeDetails[M] };
}[keyof StreamNoticeDetails];

type StreamNoticeBody = NoticeBody<StreamNotice>;

const STREAM_NOTICES: { readonly [M in keyof StreamNoticeDetails]: true } = {
  'events dropped': true,
  'ring reset': true,
  'subscription dropped': true,
  'subscription refused': true,
};

/**
 * A stream notice from the host, so a model's or an action's progress with the same message is not
 * one. Reach for it for delivery facts about the stream itself: what a subscriber missed, and why
 * its stream ended or never began. For a request's status, `isRequestNotice` narrows its notices
 * and `foldRequestView` folds them.
 *
 * @see the package README, "Following a session from one stream".
 */
export function isStreamNotice(event: RuntimeEvent): event is StreamNotice {
  if (event.type !== 'execution.progress' || event.producer.kind !== 'host') {
    return false;
  }

  return Object.hasOwn(STREAM_NOTICES, event.message);
}

export const DEFAULT_REPLAY_EVENTS = 2048;
const LISTENER_CAP = 1024;
// A turn's start and end, which a full queue still takes (two a turn) before the listener is dropped.
const RESERVED_PAST_CAP = 128;
const MAX_LISTENERS = 256;
// A lagging listener's consumed prefix is spliced away once it is this long and at least half the queue.
const COMPACT_AFTER = 256;

export interface Listener {
  /** Its `return()` detaches at once, before the first pull and while a pull waits. */
  readonly events: AsyncIterableIterator<HostEvent>;
  push(event: HostEvent): void;
  /** Ends `events` once the queue drains. */
  close(): void;
}

// A turn's start and end, read from the event alone: a delegate's name a parent, and a listener
// that kept state would carry a missed or orphaned root across turns. `control.terminated` ends the
// turn from any depth.
function reserved(event: RuntimeEvent): boolean {
  if (event.type === 'control.terminated') {
    return true;
  }

  const topLevel = event.producer.kind === 'turn' && event.producer.parentExecutionId === undefined;

  return topLevel && (event.type === 'execution.started' || isTerminalEvent(event));
}

function notice(sessionId: string, seq: number, executionId: string, body: StreamNoticeBody): HostEvent {
  return { ...eventsFor(executionId, HOST_REF).progress(body.message, body.details), sessionId, seq };
}

export function createListener(sessionId: string, executionId: string, replay: HostEvent[], onDetach: () => void): Listener {
  // Callers hand over a fresh array (or `[]`), so reuse it directly as the backing queue.
  const queue: (HostEvent | undefined)[] = replay.length > 0 ? replay : [];
  let head = 0;
  let gap: { count: number; throughSeq: number } | undefined;
  let closed = false;
  let detached = false;
  // Reserved events enqueued since the queue was last below the cap.
  let pastCap = 0;
  const waiting: ((result: IteratorResult<HostEvent>) => void)[] = [];

  function queuedCount(): number {
    return queue.length - head;
  }

  function dequeue(): HostEvent | undefined {
    if (head >= queue.length) {
      return undefined;
    }

    const item = queue[head]!;
    queue[head] = undefined;
    head += 1;

    if (head === queue.length) {
      head = 0;
      queue.length = 0;
    }
    else if (head >= COMPACT_AFTER && head * 2 >= queue.length) {
      queue.splice(0, head);
      head = 0;
    }

    return item;
  }

  function signal(): void {
    while (waiting.length > 0) {
      if (head < queue.length) {
        const resolve = waiting.shift()!;
        resolve({ done: false, value: dequeue()! });
      }
      else if (closed) {
        const resolve = waiting.shift()!;
        detach();
        resolve({ done: true, value: undefined });
      }
      else {
        break;
      }
    }
  }

  function flushNotice(): void {
    if (!gap) {
      return;
    }

    queue.push(notice(sessionId, gap.throughSeq, executionId, { message: 'events dropped', details: { dropped: gap.count } }));
    gap = undefined;
  }

  function detach(): void {
    if (detached) {
      return;
    }

    detached = true;
    onDetach();
  }

  function end(): void {
    closed = true;
    head = 0;
    queue.length = 0;
    gap = undefined;
    detach();
    signal();
  }

  function drop(event: HostEvent): void {
    flushNotice();
    queue.push(notice(sessionId, event.seq, executionId, { message: 'subscription dropped', details: { queued: queuedCount() } }));
    closed = true;
    detach();
    signal();
  }

  // Hand-written iterator rather than an async generator: when a subscriber is already waiting,
  // `push` resolves its pull directly without touching the queue or resuming a generator.
  const events: AsyncIterableIterator<HostEvent> = {
    [Symbol.asyncIterator]() {
      return events;
    },
    next() {
      if (waiting.length === 0 && head < queue.length) {
        return Promise.resolve({ done: false as const, value: dequeue()! });
      }

      if (waiting.length === 0 && closed) {
        detach();
        return Promise.resolve({ done: true as const, value: undefined });
      }

      return new Promise<IteratorResult<HostEvent>>(function (resolve) {
        waiting.push(resolve);
      });
    },
    return() {
      end();

      return Promise.resolve({ done: true as const, value: undefined });
    },
  };

  return {
    events,
    push(event) {
      if (closed) {
        return;
      }

      // Fast path: subscriber is already waiting, queue is empty, and no gap notice is pending.
      if (waiting.length > 0 && head === queue.length && gap === undefined) {
        pastCap = 0;
        const resolve = waiting.shift()!;
        resolve({ done: false, value: event });
        return;
      }

      const full = queuedCount() >= LISTENER_CAP;

      if (full && !reserved(event)) {
        gap = { count: (gap?.count ?? 0) + 1, throughSeq: event.seq };
        return;
      }

      if (full && pastCap >= RESERVED_PAST_CAP) {
        drop(event);
        return;
      }

      pastCap = full ? pastCap + 1 : 0;

      // The notice sits where the gap was, so the consumer reads it in order.
      flushNotice();
      queue.push(event);
      signal();
    },
    close() {
      if (closed) {
        return;
      }

      flushNotice();
      closed = true;
      signal();
    },
  };
}

/** Attached to no channel: it yields the one `subscription refused` notice and ends. */
export function refusedListener(sessionId: string, executionId: string, seq: number, details: StreamNoticeDetails['subscription refused']): Listener {
  const refused = createListener(sessionId, executionId, [notice(sessionId, seq, executionId, { message: 'subscription refused', details })], function () { });
  refused.close();

  return refused;
}

export interface Channel {
  readonly sessionId: string;
  readonly open: number;
  /** The last sequence this channel issued. */
  readonly head: number;
  /** `rootExecutionId` is set for a turn's events, left out for a host-scope notice. */
  publish(event: RuntimeEvent & { sessionId?: string }, rootExecutionId?: string): HostEvent;
  /** Neither kept nor delivered: a rejected turn's lifecycle is the turn's alone. */
  stamp(event: RuntimeEvent & { sessionId?: string }, rootExecutionId?: string): HostEvent;
  /** Forgets the previous turn's events; seq keeps counting. */
  beginTurn(): void;
  resizeReplay(capacity: number): void;
  listen(after: number | undefined, onDetach: () => void): Listener;
  attach(listener: Listener): void;
  detach(listener: Listener): void;
  closeAll(): void;
}

/** The first event is `base + 1`: a channel recreated above every sequence issued before it puts an old cursor below its start. */
export function createChannel(sessionId: string, executionId: string, base = 0, capacity = DEFAULT_REPLAY_EVENTS): Channel {
  let seq = base;
  // Allocate only for published events, since each session holds its own ring.
  let ring: HostEvent[] = [];
  let start = 0;
  const listeners = new Set<Listener>();

  function detach(listener: Listener): void {
    listeners.delete(listener);
  }

  function stamp(event: RuntimeEvent & { sessionId?: string }, rootExecutionId?: string): HostEvent {
    seq += 1;

    // The key is always written, `undefined` ahead of the root, so the literal keeps one shape.
    if (event.type === 'execution.partial' && event.details === undefined) {
      return { type: 'execution.partial', executionId: event.executionId, timestamp: event.timestamp, producer: event.producer, value: event.value, sessionId, seq, rootExecutionId };
    }

    if (rootExecutionId === undefined) {
      return { ...event, sessionId, seq };
    }

    return { ...event, sessionId, seq, rootExecutionId };
  }

  function canReplayFrom(after: number): boolean {
    // A cursor this channel never issued: one from before a restart, or from another worker. One from before an eviction sits below the base instead.
    if (after > seq) {
      return false;
    }

    if (after === seq) {
      return true;
    }

    const first = ring[start];

    return first !== undefined && first.seq <= after + 1;
  }

  function replayFor(after: number | undefined): HostEvent[] {
    if (after === undefined) {
      return [];
    }

    if (!canReplayFrom(after)) {
      return [notice(sessionId, seq, executionId, { message: 'ring reset', details: { from: seq, after } })];
    }

    if (after === seq) {
      return [];
    }

    const n = ring.length;
    let lo = 0;
    let hi = n;

    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      const idx = start + mid;
      const event = ring[idx < n ? idx : idx - n]!;

      if (event.seq <= after) {
        lo = mid + 1;
      }
      else {
        hi = mid;
      }
    }

    return copyFrom(lo);
  }

  function copyFrom(offset: number): HostEvent[] {
    const replay: HostEvent[] = [];
    const n = ring.length;

    for (let i = offset; i < n; ++i) {
      const idx = start + i;
      replay.push(ring[idx < n ? idx : idx - n]!);
    }

    return replay;
  }

  return {
    sessionId,
    get open() {
      return listeners.size;
    },
    get head() {
      return seq;
    },
    publish(event, rootExecutionId) {
      const stamped = stamp(event, rootExecutionId);

      if (ring.length < capacity) {
        ring.push(stamped);
      }
      else if (capacity > 0) {
        ring[start] = stamped;
        start = (start + 1) % capacity;
      }

      for (const listener of listeners) {
        listener.push(stamped);
      }

      return stamped;
    },
    stamp,
    beginTurn() {
      ring.length = 0;
      start = 0;
    },
    resizeReplay(next) {
      if (next === capacity) {
        return;
      }

      capacity = next;

      if (start !== 0 || ring.length > capacity) {
        ring = copyFrom(Math.max(0, ring.length - capacity));
        start = 0;
      }
    },
    listen(after, onDetach) {
      if (listeners.size >= MAX_LISTENERS) {
        return refusedListener(sessionId, executionId, seq, { reason: 'listener cap', listeners: listeners.size });
      }

      const listener: Listener = createListener(sessionId, executionId, replayFor(after), function () {
        detach(listener);
        onDetach();
      });
      listeners.add(listener);

      return listener;
    },
    attach(listener) {
      listeners.add(listener);
    },
    detach,
    closeAll() {
      for (const listener of listeners) {
        listener.close();
      }
    },
  };
}
