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

import { CoreErrors } from '../../core/index.js';
import type { Exit } from '../kernel/exit.js';
import { interrupted, isInterrupted, succeed } from '../kernel/exit.js';
import type { Scope } from '../kernel/scope.js';
import { rootScope } from '../kernel/scope.js';
import { run } from '../kernel/run.js';

const DEFAULT_MAX_BUFFERED_PER_SOURCE = 1000;

export type MergeOrder<T> =
  | { readonly kind: 'source' }
  | { readonly kind: 'terminals'; readonly isTerminal: (event: T) => boolean };

export interface MergeOptions<T> {
  /** Buffered events hold a slot. At most twice this many sources can wait for ordered delivery. */
  readonly concurrency: number;
  /** `terminals`: events come out live, except each source's terminal, held and released in source order. */
  readonly order: MergeOrder<T>;
  /** On abort, what sources yield while winding down is still delivered, then `merge` completes without throwing. */
  readonly signal?: AbortSignal;
  readonly maxBufferedPerSource?: number;
  /** Once per source. `merge` is payload-agnostic, so a caller that wants a warning event builds it here. */
  readonly onBufferThreshold?: (sourceIndex: number, depth: number) => void;
}

interface Thrown {
  error?: { readonly value: unknown };
}

interface Lane<T> {
  readonly index: number;
  scope: Scope | undefined;
  drive: AsyncGenerator<T, Exit<unknown>> | undefined;
  readonly thrown: Thrown;
  readonly buffer: T[];
  terminal: { readonly value: T } | undefined;
  done: boolean;
  slotFreed: boolean;
  warned: boolean;
  spaceWaiter: (() => void) | undefined;
  drain: Promise<void>;
}

async function* pullSources<T>(
  sources: Iterable<AsyncIterable<T>> | AsyncIterable<AsyncIterable<T>>,
): AsyncGenerator<AsyncIterable<T>> {
  for await (const source of sources) {
    yield source;
  }
}

// `merge` rethrows exactly what the source threw, while `run()` classifies it for the scope.
async function* guarded<T>(source: AsyncIterable<T>, thrown: Thrown): AsyncGenerator<T> {
  try {
    yield* source;
  }
  catch (error) {
    thrown.error = { value: error };
    throw error;
  }
}

/**
 * A source that throws surfaces from `merge` (first throw wins). However `merge` settles, every
 * started source has been interrupted and closed.
 */
export async function* merge<T>(
  sources: Iterable<AsyncIterable<T>> | AsyncIterable<AsyncIterable<T>>,
  options: MergeOptions<T>,
): AsyncGenerator<T> {
  const { concurrency, order, signal } = options;

  if (concurrency !== Infinity && (!Number.isInteger(concurrency) || concurrency < 1)) {
    throw new Error(`concurrency must be a positive integer or Infinity, got ${String(concurrency)}`);
  }

  const cap = options.maxBufferedPerSource ?? DEFAULT_MAX_BUFFERED_PER_SOURCE;

  if (!Number.isInteger(cap) || cap < 1) {
    throw new Error(`maxBufferedPerSource must be a positive integer, got ${String(cap)}`);
  }

  // One extra wave may finish behind a parked head, including sources with no events.
  const window = concurrency + concurrency;
  const root = rootScope({ signal });
  const admissionDrive = run(root, pullSources(sources));
  root.signal.addEventListener('abort', function () { notify(); }, { once: true });
  // Dropped from the front once passed, so a long run of sources does not retain every closed one.
  const lanes: Lane<T>[] = [];
  const arrivals: Lane<T>[] = [];
  let admitted = 0;
  let inFlight = 0;
  let sourceDone = false;
  let failure: { readonly error: unknown } | undefined;
  let backgroundError: { readonly error: unknown } | undefined;
  let admission: Promise<void> | undefined;
  let wake: (() => void) | undefined;
  // Not set by an abort: the consumer is still reading, and a lane's wind-down carries its terminals.
  let closing = false;

  function allLanesDone(): boolean {
    return admission === undefined && lanes.every(function (lane) { return lane.done; });
  }

  function notify(): void {
    const fn = wake;
    wake = undefined;
    fn?.();
  }

  function wakeSpace(lane: Lane<T>): void {
    const fn = lane.spaceWaiter;
    lane.spaceWaiter = undefined;
    fn?.();
  }

  // A held terminal frees its running slot but still counts toward the delivery window.
  function freeSlotIfDrained(lane: Lane<T>): void {
    if (lane.done && lane.buffer.length === 0 && !lane.slotFreed) {
      lane.slotFreed = true;
      --inFlight;
      notify();
    }
  }

  function recordFailure(exit: Exit<unknown>, thrown?: Thrown): void {
    if (exit.ok || isInterrupted(exit) || root.signal.aborted) {
      return;
    }

    failure ??= { error: thrown?.error ? thrown.error.value : exit.error };
  }

  // Not cut by an abort: the consumer is still reading, and a full lane's wind-down would be lost.
  async function waitForSpace(lane: Lane<T>): Promise<void> {
    if (!lane.warned) {
      lane.warned = true;
      options.onBufferThreshold?.(lane.index, lane.buffer.length);
    }

    await new Promise<void>(function (resolve) { lane.spaceWaiter = resolve; });
  }

  async function drain(lane: Lane<T>): Promise<void> {
    let exit: Exit<unknown> = interrupted(CoreErrors.CANCELLED.code, 'local');

    try {
      while (!closing) {
        if (lane.buffer.length >= cap) {
          await waitForSpace(lane);
          continue;
        }

        const result = await lane.drive!.next();

        if (result.done) {
          exit = result.value;
          break;
        }

        if (closing) {
          break;
        }

        if (order.kind === 'terminals' && order.isTerminal(result.value)) {
          lane.terminal = { value: result.value };
          continue;
        }

        lane.buffer.push(result.value);

        if (order.kind === 'terminals') {
          arrivals.push(lane);
        }

        notify();
      }
    }
    catch (error) {
      backgroundError ??= { error };
      root.interrupt(CoreErrors.CANCELLED.code);
    }
    finally {
      const drive = lane.drive;
      const scope = lane.scope;
      lane.drive = undefined;
      lane.scope = undefined;

      try {
        try {
          await drive?.return(undefined as never);
        }
        finally {
          await scope?.close(exit);
        }
      }
      finally {
        recordFailure(exit, lane.thrown);
        lane.done = true;
        wakeSpace(lane);
        freeSlotIfDrained(lane);
        notify();
      }
    }
  }

  function start(source: AsyncIterable<T>): void {
    const scope = root.child();
    const thrown: Thrown = {};
    const lane: Lane<T> = {
      index: admitted++,
      scope,
      drive: run(scope, guarded(source, thrown)),
      thrown,
      buffer: [],
      terminal: undefined,
      done: false,
      slotFreed: false,
      warned: false,
      spaceWaiter: undefined,
      drain: Promise.resolve(),
    };

    lanes.push(lane);
    ++inFlight;
    lane.drain = drain(lane);
  }

  function canAdmit(): boolean {
    return !sourceDone && !root.signal.aborted && inFlight < concurrency && lanes.length < window;
  }

  async function admit(): Promise<void> {
    try {
      while (canAdmit()) {
        const next = await admissionDrive.next();

        if (next.done) {
          sourceDone = true;
          recordFailure(next.value);
          return;
        }

        start(next.value);
        notify();
      }
    }
    catch (error) {
      backgroundError ??= { error };
      root.interrupt(CoreErrors.CANCELLED.code);
    }
    finally {
      admission = undefined;
      notify();
    }
  }

  function ensureAdmitting(): void {
    if (admission || !canAdmit()) {
      return;
    }

    admission = admit();
  }

  function takeFrom(lane: Lane<T>): { readonly value: T } {
    const value = lane.buffer.shift() as T;
    wakeSpace(lane);
    freeSlotIfDrained(lane);
    return { value };
  }

  function takeInSourceOrder(): { readonly value: T } | undefined {
    while (lanes.length > 0) {
      const lane = lanes[0]!;

      if (lane.buffer.length > 0) {
        return takeFrom(lane);
      }

      if (!lane.done) {
        return undefined;
      }

      lanes.shift();
    }

    return undefined;
  }

  function takeLiveThenTerminal(): { readonly value: T } | undefined {
    const lane = arrivals.shift();

    if (lane) {
      return takeFrom(lane);
    }

    while (lanes.length > 0 && lanes[0]!.done) {
      const { terminal } = lanes.shift()!;

      if (terminal) {
        return terminal;
      }
    }

    return undefined;
  }

  try {
    while (true) {
      ensureAdmitting();

      if (backgroundError) {
        throw backgroundError.error;
      }

      if (failure) {
        throw failure.error;
      }

      const item = order.kind === 'source' ? takeInSourceOrder() : takeLiveThenTerminal();

      if (item) {
        yield item.value;
        continue;
      }

      if (root.signal.aborted) {
        if (allLanesDone()) {
          return;
        }

        // Bounded by the lanes' own drains, each of which wakes this loop.
        await new Promise<void>(function (resolve) { wake = resolve; });
        continue;
      }

      // Taking past empty sources can reopen the window without yielding an item.
      ensureAdmitting();

      if (sourceDone && lanes.length === 0) {
        return;
      }

      await new Promise<void>(function (resolve) { wake = resolve; });
    }
  }
  finally {
    closing = true;

    for (const lane of lanes) {
      wakeSpace(lane);
    }

    root.interrupt(CoreErrors.CANCELLED.code);
    await Promise.allSettled([admission, ...lanes.map(function (lane) { return lane.drain; })]);

    try {
      await admissionDrive.return(undefined as never);
    }
    finally {
      await root.close(succeed(undefined));
    }
  }
}
