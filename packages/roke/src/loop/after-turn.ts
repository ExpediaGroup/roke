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

import type { TurnResult, CommitPosition, ProducerRef, RuntimeEvent, SpineEntry, TurnScope } from '../core/index.js';
import { CoreErrors, eventsFor, toRuntimeError } from '../core/index.js';
import { attempt, buildHookError, registrationDetails, registrationsOf } from './hook-runner.js';
import type { HookError } from './hook-runner.js';
import { turnScope } from './turn-loop.js';
import { ownOpeningAt } from './session-hydration.js';
import type { ExchangeStart, InvocationContext, PipelineConfig } from './session-hydration.js';

/** Finite even when `hookTimeoutMs` is unset: nothing above this execution carries a deadline. */
const DEFAULT_AFTER_TURN_TIMEOUT_MS = 30_000;

const AFTER_TURN_REF: ProducerRef = { id: 'middleware:on', kind: 'middleware', name: 'on:afterTurn' };

export function isAfterTurnStart(event: RuntimeEvent): boolean {
  return event.type === 'execution.started' && event.producer.id === AFTER_TURN_REF.id && event.producer.name === AFTER_TURN_REF.name;
}

export interface AfterTurnRun {
  readonly config: PipelineConfig;
  readonly invCtx: InvocationContext;
  readonly opening: ExchangeStart | undefined;
  readonly result: TurnResult;
  /** A turn whose save failed has none and runs no afterTurn. */
  readonly committed: CommitPosition;
  readonly turnExecutionId: string | undefined;
  /** The afterTurn execution's own, minted where the run is built so the hook and `eachEvent` are told one id. */
  readonly executionId: string;
  /** The hold's, under a harness; the entry's own outside one. */
  readonly signal: AbortSignal | undefined;
}

function startOf(invCtx: InvocationContext, opening: ExchangeStart): number {
  const { entries } = invCtx;

  if (opening.kind === 'opening') {
    return ownOpeningAt(entries, invCtx.heldSeq);
  }

  for (let i = entries.length - 1; i >= 0; --i) {
    if (entries[i]!.id === opening.id) {
      return i;
    }
  }

  return -1;
}

function fallbackStart(entries: readonly SpineEntry[], heldSeq: number): number {
  let hasTurnEntry = false;

  for (let i = entries.length - 1; i >= 0; --i) {
    const entry = entries[i]!;

    if (entry.kind !== 'summary' && entry.seq > heldSeq) {
      hasTurnEntry = true;
      break;
    }
  }

  if (!hasTurnEntry) {
    return entries.length;
  }

  for (let i = entries.length - 1; i >= 0; --i) {
    if (entries[i]!.seq <= heldSeq) {
      return i + 1;
    }
  }

  return 0;
}

// The turn's entries from its opening, sliced so a turn that follows outside the host does not grow them under the hook.
function exchangeOf(invCtx: InvocationContext, opening: ExchangeStart | undefined): readonly SpineEntry[] {
  const { entries } = invCtx;
  const start = opening ? startOf(invCtx, opening) : -1;

  if (start >= 0) {
    return Object.freeze(entries.slice(start));
  }

  const from = fallbackStart(entries, invCtx.heldSeq);

  return Object.freeze(from >= entries.length ? [] : entries.slice(from));
}

// A budget-exhausted session is paused, mid-exchange, as a suspended one is.
function turnEnded(result: TurnResult): boolean {
  return result.outcome !== 'suspended' && result.outcome !== 'budget_exhausted';
}

export function afterTurnScope(run: AfterTurnRun): TurnScope {
  return turnScope(run.invCtx.session, { executionId: run.executionId, metadata: run.invCtx.metadata, signal: run.signal });
}

/** Never throws, so the turn's result is untouched by it. */
export async function* runAfterTurn(run: AfterTurnRun): AsyncGenerator<RuntimeEvent> {
  const { config, invCtx, result } = run;
  const registrations = registrationsOf(config.on, invCtx.requestOn).filter((registration) => registration.on.afterTurn);

  // Nothing starts under a signal already aborted: the hook would be cut the moment it began.
  if (registrations.length === 0 || !turnEnded(result) || run.signal?.aborted) {
    return;
  }

  const scope = afterTurnScope(run);
  const { executionId } = scope;
  const build = eventsFor(executionId, { ...AFTER_TURN_REF, parentExecutionId: run.turnExecutionId });
  const spine = exchangeOf(invCtx, run.opening);
  const timeoutMs = config.loopConfig.hookTimeoutMs ?? DEFAULT_AFTER_TURN_TIMEOUT_MS;
  let firstFailure: HookError | undefined;

  yield build.started();

  for (const registration of registrations) {
    const emitted: RuntimeEvent[] = [];
    let open = true;

    try {
      await attempt(async function (signal) {
        await registration.on.afterTurn!({
          ...scope,
          request: invCtx.request,
          result,
          spine,
          committed: run.committed,
          signal,
          emit(event) {
            if (open) {
              emitted.push(event);
            }
          },
        });
      }, { timeoutMs, signal: run.signal });
      open = false;
      yield* emitted;
    }
    catch (error) {
      open = false;
      yield* emitted;

      const hookError = buildHookError({ executionId, signal: run.signal }, 'afterTurn', error, { extraDetails: registrationDetails(registration) });
      yield hookError.event;
      firstFailure ??= hookError;
    }
  }

  if (firstFailure) {
    yield build.failed(firstFailure.code === CoreErrors.HOOK_ERROR.code ? toRuntimeError(CoreErrors.HOOK_ERROR.create(firstFailure.message)) : toRuntimeError(firstFailure.cause));
    return;
  }

  yield build.completed(undefined);
}
