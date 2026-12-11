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

import type { TurnOutcome, PauseMetadata, RuntimeError, RuntimeEvent, SuspendDetails } from '../core/index.js';
import { CoreErrors, rootExecutionIdOf } from '../core/index.js';
import { failedOutcomeOf } from '../runtime/index.js';

export function classifyTermination(event: RuntimeEvent): { outcome: TurnOutcome; reason: string } | undefined {
  if (event.type === 'control.suspended') {
    return { outcome: 'suspended', reason: event.reason };
  }

  if (event.type === 'control.terminated') {
    const code = event.error.code;

    if (code === CoreErrors.ITERATION_LIMIT.code || code === CoreErrors.DURATION_LIMIT.code || code === CoreErrors.TOKEN_BUDGET_HARD.code || code === CoreErrors.DEADLINE_EXCEEDED.code) {
      return { outcome: 'budget_exhausted', reason: event.error.message };
    }

    if (code === CoreErrors.CONSECUTIVE_ERRORS.code || code === CoreErrors.REPEATED_PATTERN.code) {
      return { outcome: 'stuck', reason: event.error.message };
    }

    return { outcome: 'failure', reason: event.error.message };
  }

  if (event.type === 'execution.failed') {
    const outcome = failedOutcomeOf(event.error);

    // A plain failure ends the turn only from its turn: an action's or a model call's is the loop's to handle.
    if (outcome !== 'failure' || event.producer.kind === 'turn') {
      return { outcome, reason: event.error.message };
    }
  }

  return undefined;
}

export function buildPauseMetadata(
  outcome: TurnOutcome,
  terminationReason: string | undefined,
  suspendDetails?: SuspendDetails,
  budgetCode?: string,
): PauseMetadata | undefined {
  if (outcome !== 'suspended' && outcome !== 'budget_exhausted') {
    return undefined;
  }

  const timestamp = Date.now();

  if (outcome === 'suspended') {
    if (!suspendDetails) {
      throw new Error('a suspended outcome carries the pause details of its control.suspended event');
    }

    const terminationMessage = terminationReason || `Turn paused (${suspendDetails.mode})`;

    if (suspendDetails.mode === 'immediate') {
      return { reason: 'immediate', timestamp, calls: suspendDetails.calls, terminationMessage };
    }

    const { mode, ...call } = suspendDetails;

    return { reason: mode, timestamp, ...call, terminationMessage };
  }

  return {
    reason: 'budget_exhausted',
    timestamp,
    terminationMessage: terminationReason ?? 'Budget exhausted',
    code: budgetCode,
  };
}

export interface TerminationResult {
  outcome: TurnOutcome;
  terminationReason?: string;
  /** Absent for success or a pause. */
  error?: RuntimeError;
  pauseMetadata?: PauseMetadata;
}

export interface TerminationTracker {
  observe(event: RuntimeEvent): void;
  isTerminated(): boolean;
  result(): TerminationResult;
  peek(event: RuntimeEvent): TerminationResult;
}

/**
 * Only the root execution's events count, except `control.terminated`: a `scope: 'all'` guard can
 * fire from a nested child.
 */
export function createTerminationTracker(): TerminationTracker {
  let outcome: TurnOutcome = 'success';
  let terminationReason: string | undefined;
  let suspendDetails: SuspendDetails | undefined;
  let error: RuntimeError | undefined;
  let rootExecutionId: string | undefined;

  function snapshot(
    nextOutcome: TurnOutcome,
    nextReason: string | undefined,
    nextSuspend: SuspendDetails | undefined,
    nextError: RuntimeError | undefined,
  ): TerminationResult {
    return {
      outcome: nextOutcome,
      terminationReason: nextReason,
      error: nextError,
      pauseMetadata: buildPauseMetadata(nextOutcome, nextReason, nextSuspend, nextOutcome === 'budget_exhausted' ? nextError?.code : undefined),
    };
  }

  function classifyFor(event: RuntimeEvent, rootId: string | undefined): {
    outcome: TurnOutcome;
    terminationReason: string;
    suspendDetails?: SuspendDetails;
    error?: RuntimeError;
  } | undefined {
    if (outcome !== 'success') {
      return undefined;
    }

    if (event.type !== 'control.terminated' && event.executionId !== rootId) {
      return undefined;
    }

    const classified = classifyTermination(event);

    if (!classified) {
      return undefined;
    }

    return {
      outcome: classified.outcome,
      terminationReason: classified.reason,
      suspendDetails: event.type === 'control.suspended' ? event.details : undefined,
      error: event.type === 'control.terminated' || event.type === 'execution.failed' ? event.error : undefined,
    };
  }

  return {
    observe(event: RuntimeEvent): void {
      rootExecutionId ??= rootExecutionIdOf(event);

      const next = classifyFor(event, rootExecutionId);

      if (next) {
        outcome = next.outcome;
        terminationReason = next.terminationReason;
        suspendDetails = next.suspendDetails;
        error = next.error;
      }
    },
    isTerminated(): boolean {
      return outcome !== 'success';
    },
    result(): TerminationResult {
      return snapshot(outcome, terminationReason, suspendDetails, error);
    },
    peek(event: RuntimeEvent): TerminationResult {
      const next = classifyFor(event, rootExecutionId ?? rootExecutionIdOf(event));

      return next
        ? snapshot(next.outcome, next.terminationReason, next.suspendDetails, next.error)
        : snapshot(outcome, terminationReason, suspendDetails, error);
    },
  };
}
