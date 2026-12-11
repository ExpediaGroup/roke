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

import type { TurnOutcome, TurnResult, RuntimeError } from '../core/index.js';
import { CoreErrors } from '../core/index.js';

/** A retry's replayed failure names the stored outcome, which may be one a fresh `execution.failed` never classifies as. */
function settledOutcomeOf(error: RuntimeError): 'budget_exhausted' | 'stuck' | undefined {
  if (error.code !== CoreErrors.REQUEST_SETTLED.code) {
    return undefined;
  }

  const outcome = error.details?.outcome;

  return outcome === 'budget_exhausted' || outcome === 'stuck' ? outcome : undefined;
}

/** The outcome an `execution.failed` carrying `error` folds to. */
export function failedOutcomeOf(error: RuntimeError): Extract<TurnOutcome, 'failure' | 'budget_exhausted' | 'stuck'> {
  const settled = settledOutcomeOf(error);

  if (settled) {
    return settled;
  }

  return error.code === CoreErrors.DEADLINE_EXCEEDED.code ? 'budget_exhausted' : 'failure';
}

/**
 * What the kernel folds from one started and one failed: the result of a turn that never ran. Here,
 * below the loop, so a log can settle a request no turn ran with the result a turn would have.
 */
export function refusedResult(sessionId: string, error: RuntimeError): TurnResult {
  return {
    sessionId,
    text: '',
    outcome: failedOutcomeOf(error),
    metadata: { iterations: 0, elapsedMs: 0, actionLog: [] },
    terminationReason: error.message,
    error,
  };
}
