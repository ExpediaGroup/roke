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

import type { ExecutionContext, ExecutionPartialEvent, ExecutionProgressEvent, Process, ProducerRef, RuntimeEvent } from '../../core/index.js';
import { CoreErrors } from '../../core/index.js';
import { interruptError } from '../kernel/scope.js';
import type { Scope } from '../kernel/scope.js';
import { lifecycle } from './lifecycle.js';
import type { LifecycleOptions, Outcome } from './lifecycle.js';
import { wrapStream } from './operators.js';

type WithoutIdentity<E> = E extends unknown ? Omit<E, 'executionId' | 'timestamp' | 'producer'> : never;

/** No identity, so it cannot pass for anyone else's event. */
export type Note = WithoutIdentity<ExecutionPartialEvent | ExecutionProgressEvent>;

export type AsProcessOptions<O> = Pick<LifecycleOptions<O>, 'metadata' | 'interrupted'>;

function stampNote(note: Note, executionId: string, ref: ProducerRef): RuntimeEvent {
  if (note.type === 'execution.partial') {
    if (note.details === undefined) {
      return { type: 'execution.partial', value: note.value, executionId, timestamp: Date.now(), producer: ref };
    }

    return { type: 'execution.partial', value: note.value, details: note.details, executionId, timestamp: Date.now(), producer: ref };
  }

  if (note.type === 'execution.progress') {
    if (note.details === undefined) {
      return { type: 'execution.progress', message: note.message, executionId, timestamp: Date.now(), producer: ref };
    }

    return { type: 'execution.progress', message: note.message, details: note.details, executionId, timestamp: Date.now(), producer: ref };
  }

  throw CoreErrors.UNHANDLED.create(`a note must be an execution.partial or execution.progress, not ${String((note as { type?: unknown }).type)}`);
}

/** Module-internal: lets `asModel` filter and accumulate `UsageNote`s without stacking an extra async generator per token. */
export function driveMappedNotes<I, O>(
  ref: ProducerRef,
  ctx: ExecutionContext,
  body: (ctx: ExecutionContext) => AsyncGenerator<I, O>,
  toNote: (item: I) => Note | undefined,
  options: AsProcessOptions<O> = {},
): AsyncGenerator<RuntimeEvent, Outcome<O>> {
  // Hand-written rather than an async generator: every streamed token of every model passes it.
  function notes(scopedCtx: ExecutionContext, scope: Scope): AsyncGenerator<RuntimeEvent, O> {
    const source = body(scopedCtx);
    let checkAbort = false;

    return wrapStream<I, O, RuntimeEvent, O>(source, {
      beforePull() {
        if (checkAbort) {
          checkAbort = false;

          if (scope.signal.aborted) {
            throw interruptError(scope.interruption!);
          }
        }

        return undefined;
      },
      onNext(result) {
        const note = toNote(result.value);
        checkAbort = true;

        if (note === undefined) {
          return undefined;
        }

        return { done: false, value: stampNote(note, ctx.executionId, ref) };
      },
    });
  }

  return lifecycle(ref, ctx, notes, options);
}

function identityNote(note: Note): Note {
  return note;
}

/**
 * The sole emitter of the execution's start and terminal. A body that ignores its signal stops at
 * its next note. For a model adapter that builds its own producer ref and decision.
 * @see `asModel`, which is this for a model built from parts.
 */
export function driveNotes<O>(
  ref: ProducerRef,
  ctx: ExecutionContext,
  body: (ctx: ExecutionContext) => AsyncGenerator<Note, O>,
  options: AsProcessOptions<O> = {},
): AsyncGenerator<RuntimeEvent, Outcome<O>> {
  return driveMappedNotes(ref, ctx, body, identityNote, options);
}

/** The one path into a process for anything that is not a stream of events: it cannot forge its start or outcome. */
export function asProcess<I, O>(
  body: (input: I, ctx: ExecutionContext) => AsyncGenerator<Note, O>,
  ref: Pick<ProducerRef, 'id' | 'kind' | 'name'>,
  options?: AsProcessOptions<O>,
): Process<I, O> {
  return function (input, ctx) {
    return driveNotes({ ...ref, parentExecutionId: ctx.parentExecutionId }, ctx, (scopedCtx) => body(input, scopedCtx), options);
  };
}
