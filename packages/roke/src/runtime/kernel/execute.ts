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

import type { ErrorCode, RuntimeEvent, TerminalEvent } from '../../core/index.js';
import { CoreErrors, eventsFor, isTerminalEvent } from '../../core/index.js';
import type { ChildIdentity } from './identity.js';
import { claimsForbidden, foreignExecution, stamped } from './identity.js';
import type { Exit } from './exit.js';
import { fail, interrupted, succeed } from './exit.js';
import { delegates, run, watched } from './run.js';
import type { Scope } from './scope.js';

/** A plain `AsyncIterable` body has no return value, so its synthesized success carries `undefined`. */
export type Run<A> = (scope: Scope) => AsyncIterable<RuntimeEvent> | AsyncGenerator<RuntimeEvent, A>;

export interface Envelope<A> {
  /** The id a terminal must carry to count as the body's own. */
  readonly executionId: string;
  /** Only when the body ended without its own terminal. */
  terminal(exit: Exit<A>): readonly RuntimeEvent[];
  /** An event claiming a forbidden id ends the body with a failed terminal; others are {@link stamped}. */
  readonly identity?: ChildIdentity;
  /** Yielded right after the event. Repairs and synthesized terminals are not observed. */
  observe?(event: RuntimeEvent): readonly RuntimeEvent[];
  /** Inclusive early stop evaluated as each event is yielded; closes and ends on the following pull. */
  readonly stopAfter?: (event: RuntimeEvent) => boolean;
}

export interface OrphanCause {
  readonly code: ErrorCode;
  readonly reason: string;
}

/** The body's returned value is not read. */
export function exitOf<A>(terminal: TerminalEvent): Exit<A> {
  if (terminal.type === 'execution.completed') {
    return succeed(terminal.result as A);
  }

  if (terminal.type === 'control.suspended') {
    return interrupted(CoreErrors.SUSPENDED.code, 'local');
  }

  return fail(terminal.error);
}

const PARENT_ENDED: OrphanCause = { code: CoreErrors.CANCELLED.code, reason: 'the parent execution ended' };

function causeOf(exit: Exit<unknown>): OrphanCause {
  if (exit.ok) {
    return PARENT_ENDED;
  }

  if (exit.error.kind === 'interrupted') {
    return { code: exit.error.code, reason: exit.error.code };
  }

  return { code: exit.error.code, reason: 'the parent execution failed' };
}

const EMPTY_EVENTS: readonly RuntimeEvent[] = Object.freeze([]);

/** Claims before returning, so an ancestor repairing meanwhile never repeats one. `executionId` is the caller's. */
export function repairOrphans(scope: Scope, executionId: string, cause: OrphanCause): readonly RuntimeEvent[] {
  const owners = scope.claimOrphans(executionId);

  if (owners.length === 0) {
    return EMPTY_EVENTS;
  }

  const events: RuntimeEvent[] = [];

  for (let i = 0; i < owners.length; ++i) {
    const owner = owners[i]!;
    events.push(eventsFor(owner.executionId, owner.producer, owner.actionId).failed({
      code: cause.code,
      message: `Interrupted: ${cause.reason}`,
      kind: 'interrupted',
      reason: cause.reason,
      // 'all': this execution's own terminal ends everything nested under it.
      scope: 'all',
    }));
  }

  return events;
}

// So a body that throws before it is a generator is classified into the exit, not escaping the close.
// A plain iterator: a generator would cost a resume and a promise per event.
function onFirstPull<A>(scope: Scope, body: Run<A>): AsyncIterator<RuntimeEvent, A> {
  let begun = false;
  let source: AsyncIterator<RuntimeEvent, A> | undefined;
  const iterator: AsyncIterator<RuntimeEvent, A> = {
    next() {
      try {
        if (!begun) {
          begun = true;
          source = body(scope)[Symbol.asyncIterator]();
          delegates(iterator, source);
        }

        return source ? source.next() : Promise.resolve({ done: true, value: undefined as A });
      }
      catch (error) {
        return Promise.reject(error);
      }
    },
    return(value) {
      begun = true;

      if (!source?.return) {
        return Promise.resolve({ done: true, value: value as A });
      }

      return source.return(value);
    },
  };

  return iterator;
}

/** Owns `scope`. Never throws for the body; what the envelope's own hooks throw propagates. */
export function execute<A>(scope: Scope, body: Run<A>, envelope: Envelope<A>): AsyncGenerator<RuntimeEvent, Exit<A>> {
  return watched(driveExecute(scope, body, envelope), scope.signal);
}

// Drives `run()` with identity stamping, orphan repair, observation and scope close as a single
// flat AsyncGenerator so each execution boundary avoids an extra async generator frame while
// sharing `run()`'s interrupt-drain implementation.
function driveExecute<A>(scope: Scope, body: Run<A>, envelope: Envelope<A>): AsyncGenerator<RuntimeEvent, Exit<A>> {
  const runner = run(scope, onFirstPull(scope, body));
  const { identity } = envelope;
  let exit: Exit<A> = interrupted(CoreErrors.CANCELLED.code, 'local');
  let own: TerminalEvent | undefined;
  let started = false;
  let runnerDone = false;
  let closed = false;
  let finalized: Promise<void> | undefined;

  // Queued events emitted before the next pull (orphan repairs, guard reactions, or final terminals).
  let queued: readonly RuntimeEvent[] | undefined;
  let queuedIndex = 0;
  let queuedObserveTarget: RuntimeEvent | undefined;
  let lastYielded: RuntimeEvent | undefined;
  let stopAfterObserve = false;
  let endAfterQueue = false;
  let stopped = false;

  function finalize(): Promise<void> {
    if (finalized) {
      return finalized;
    }

    finalized = (async function () {
      if (!runnerDone) {
        await runner.return(undefined as unknown as Exit<A>);
      }

      exit = await scope.close(own ? exitOf<A>(own) : exit);
    })();

    return finalized;
  }

  function yieldEvent(value: RuntimeEvent): IteratorResult<RuntimeEvent, Exit<A>> | Promise<IteratorResult<RuntimeEvent, Exit<A>>> {
    if (envelope.stopAfter !== undefined) {
      try {
        if (envelope.stopAfter(value)) {
          stopped = true;
        }
      }
      catch (error) {
        queued = undefined;
        lastYielded = undefined;
        queuedObserveTarget = undefined;

        return finalize().then(function () {
          closed = true;
          throw error;
        });
      }
    }

    return { done: false, value };
  }

  async function finalizeAndEnd(): Promise<IteratorResult<RuntimeEvent, Exit<A>>> {
    await finalize();

    if (own) {
      closed = true;
      return { done: true, value: exit };
    }

    const orphans = repairOrphans(scope, envelope.executionId, causeOf(exit));
    const terminals = envelope.terminal(exit);
    const tail = orphans.length === 0
      ? terminals
      : terminals.length === 0
        ? orphans
        : [...orphans, ...terminals];

    if (tail.length === 0) {
      closed = true;
      return { done: true, value: exit };
    }

    queued = tail;
    queuedIndex = 1;
    endAfterQueue = true;

    return yieldEvent(tail[0]!);
  }

  function emitRaw(raw: RuntimeEvent): IteratorResult<RuntimeEvent, Exit<A>> | Promise<IteratorResult<RuntimeEvent, Exit<A>>> {
    if (identity && claimsForbidden(raw, identity)) {
      exit = fail(foreignExecution(raw, identity));
      return finalizeAndEnd();
    }

    const event = identity ? stamped(raw, identity) : raw;
    const mine = isTerminalEvent(event) && event.executionId === envelope.executionId;

    if (mine) {
      own = event;
      stopAfterObserve = true;
      const orphans = repairOrphans(scope, envelope.executionId, causeOf(exitOf(event)));

      if (orphans.length > 0) {
        queued = [...orphans, event];
        queuedIndex = 1;
        queuedObserveTarget = event;
        return yieldEvent(orphans[0]!);
      }

      lastYielded = event;
      return yieldEvent(event);
    }

    lastYielded = event;
    return yieldEvent(event);
  }

  function onRunnerResult(result: IteratorResult<RuntimeEvent, Exit<A>>): IteratorResult<RuntimeEvent, Exit<A>> | Promise<IteratorResult<RuntimeEvent, Exit<A>>> {
    if (result.done) {
      runnerDone = true;
      exit = result.value;
      return finalizeAndEnd();
    }

    return emitRaw(result.value);
  }

  function step(): Promise<IteratorResult<RuntimeEvent, Exit<A>>> {
    if (stopped) {
      stopped = false;
      queued = undefined;
      lastYielded = undefined;
      queuedObserveTarget = undefined;

      return finalize().then(function () {
        closed = true;
        return { done: true as const, value: exit };
      });
    }

    if (queued !== undefined) {
      if (queuedIndex < queued.length) {
        const value = queued[queuedIndex++]!;

        if (queuedIndex === queued.length) {
          queued = undefined;
          if (queuedObserveTarget !== undefined) {
            lastYielded = queuedObserveTarget;
            queuedObserveTarget = undefined;
          }
        }

        return Promise.resolve(yieldEvent(value));
      }

      queued = undefined;
    }

    if (endAfterQueue) {
      closed = true;
      return Promise.resolve({ done: true as const, value: exit });
    }

    if (closed) {
      return Promise.resolve({ done: true as const, value: exit });
    }

    started = true;

    if (lastYielded !== undefined) {
      const prev = lastYielded;
      lastYielded = undefined;

      if (envelope.observe !== undefined) {
        let reaction: readonly RuntimeEvent[] | undefined;

        try {
          reaction = envelope.observe(prev);
        }
        catch (error) {
          return finalize().then(function () {
            closed = true;
            throw error;
          });
        }

        if (reaction !== undefined && reaction.length > 0) {
          if (reaction.length > 1) {
            queued = reaction;
            queuedIndex = 1;
          }

          return Promise.resolve(yieldEvent(reaction[0]!));
        }
      }

      if (stopAfterObserve) {
        return finalizeAndEnd();
      }
    }
    else if (stopAfterObserve) {
      return finalizeAndEnd();
    }

    return runner.next().then(onRunnerResult);
  }

  const gen: AsyncGenerator<RuntimeEvent, Exit<A>> = {
    next: step,
    async return(value?: Exit<A> | PromiseLike<Exit<A>>): Promise<IteratorResult<RuntimeEvent, Exit<A>>> {
      stopped = false;
      queued = undefined;
      lastYielded = undefined;
      queuedObserveTarget = undefined;

      if (started && !closed) {
        await finalize();
      }

      closed = true;
      return { done: true, value: (await value) as Exit<A> };
    },
    async throw(error?: unknown): Promise<IteratorResult<RuntimeEvent, Exit<A>>> {
      stopped = false;
      queued = undefined;
      lastYielded = undefined;
      queuedObserveTarget = undefined;

      if (started && !closed) {
        await finalize();
      }

      closed = true;
      throw error;
    },
    [Symbol.asyncIterator]() {
      return gen;
    },
    async [Symbol.asyncDispose]() {
      await gen.return(undefined as unknown as Exit<A>);
    },
  };

  return gen;
}
