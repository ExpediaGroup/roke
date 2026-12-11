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

import type {
  RuntimeEvent,
  GuardPolicy,
  GuardObservationResult,
  Usage,
} from '../../core/index.js';
import { CoreErrors } from '../../core/index.js';

export interface TokenBudgetConfig {
  hardLimit: number;
  warnThreshold?: number;
  /** Counts cache tokens toward the spend total; per-call usage is unaffected either way. */
  countCacheTokens?: boolean;
}

// Reads usage, never rebuilds it. A prompt's occupancy is chat's: cache reads occupy the window
// whatever the spend policy counts.
export function spendTokens(usage: Usage, countCacheTokens: boolean): number {
  if (!countCacheTokens) {
    return usage.totalTokens;
  }

  return usage.totalTokens + usage.cacheReadInputTokens + usage.cacheWriteInputTokens;
}

const cachedResults = new WeakMap<object, GuardObservationResult>();

function keepResult(state: object): GuardObservationResult {
  let result = cachedResults.get(state);

  if (result === undefined) {
    result = { state };
    cachedResults.set(state, result);
  }

  return result;
}

// --- iterationLimit ---

interface IterationLimitState {
  readonly count: number;
}

const ITERATION_OBSERVES: readonly RuntimeEvent['type'][] = Object.freeze(['execution.started']);

const COUNT_RESULTS: readonly GuardObservationResult[] = Array.from({ length: 33 }, (_, count) =>
  Object.freeze({ state: Object.freeze({ count }) }),
);

// 'local': a delegate's iterations do not count against its parent's.
export function iterationLimit(max: number): GuardPolicy {
  return {
    name: 'iterationLimit',
    scope: 'local',
    observes: ITERATION_OBSERVES,
    observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
      if (event.type !== 'execution.started' || event.producer.kind !== 'model') {
        if (state == null) {
          return COUNT_RESULTS[0]!;
        }

        const count = (state as IterationLimitState).count;

        return count >= 0 && count < COUNT_RESULTS.length ? COUNT_RESULTS[count]! : { state };
      }

      const count = (state == null ? 0 : (state as IterationLimitState).count) + 1;

      if (count > max) {
        return {
          state: { count },
          terminate: {
            code: CoreErrors.ITERATION_LIMIT.code,
            message: `Iteration limit exceeded: ${count} > ${max}`,
            kind: 'failure',
          },
        };
      }

      return count < COUNT_RESULTS.length ? COUNT_RESULTS[count]! : { state: { count } };
    },
  };
}

// --- durationLimit ---

interface DurationLimitState {
  readonly startTime: number | null;
}

// 'all': elapsed time is tree-wide, so the root's limit sees every depth.
export function durationLimit(maxMs: number): GuardPolicy {
  return {
    name: 'durationLimit',
    scope: 'all',
    observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
      const prev = state as DurationLimitState | undefined;

      if (prev == null || prev.startTime === null) {
        return keepResult({ startTime: event.timestamp });
      }

      const elapsed = event.timestamp - prev.startTime;

      if (elapsed > maxMs) {
        return {
          state: prev,
          terminate: {
            code: CoreErrors.DURATION_LIMIT.code,
            message: `Duration limit exceeded: ${elapsed}ms > ${maxMs}ms`,
            kind: 'failure',
          },
        };
      }

      return keepResult(prev);
    },
  };
}

// --- consecutiveErrors ---

interface ConsecutiveErrorsState {
  readonly streak: number;
}

const CONSECUTIVE_OBSERVES: readonly RuntimeEvent['type'][] = Object.freeze(['execution.completed', 'execution.failed']);
const ZERO_STATE: ConsecutiveErrorsState = Object.freeze({ streak: 0 });
const ZERO_RESULT: GuardObservationResult = Object.freeze({ state: ZERO_STATE });

// 'local': a delegate's error streak must not trip the parent's threshold.
export function consecutiveErrors(threshold: number): GuardPolicy {
  return {
    name: 'consecutiveErrors',
    scope: 'local',
    observes: CONSECUTIVE_OBSERVES,
    observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
      if (event.producer.kind !== 'model') {
        return state == null ? ZERO_RESULT : (state === ZERO_STATE ? ZERO_RESULT : { state });
      }

      if (event.type === 'execution.completed') {
        return ZERO_RESULT;
      }

      if (event.type === 'execution.failed') {
        const streak = (state == null ? 0 : (state as ConsecutiveErrorsState).streak) + 1;

        if (streak >= threshold) {
          return {
            state: { streak },
            terminate: {
              code: CoreErrors.CONSECUTIVE_ERRORS.code,
              message: `Consecutive error threshold exceeded: ${streak} >= ${threshold}`,
              kind: 'failure',
            },
          };
        }

        return { state: { streak } };
      }

      return state == null ? ZERO_RESULT : (state === ZERO_STATE ? ZERO_RESULT : { state });
    },
  };
}

// --- tokenBudget ---

interface TokenBudgetGuardState {
  readonly total: number;
  readonly warned: boolean;
}

const TOKEN_BUDGET_OBSERVES: readonly RuntimeEvent['type'][] = Object.freeze(['execution.completed']);
const INITIAL_TOKEN_STATE: TokenBudgetGuardState = Object.freeze({ total: 0, warned: false });
const INITIAL_TOKEN_RESULT: GuardObservationResult = Object.freeze({ state: INITIAL_TOKEN_STATE });

function keepTokenState(state: TokenBudgetGuardState): GuardObservationResult {
  if (state === INITIAL_TOKEN_STATE) {
    return INITIAL_TOKEN_RESULT;
  }

  return keepResult(state);
}

// 'all': token spend is tree-wide, so a root budget bounds model calls at every depth.
export function tokenBudget(hardLimit: number, warnThreshold?: number, countCacheTokens = false): GuardPolicy {
  return {
    name: 'tokenBudget',
    scope: 'all',
    observes: TOKEN_BUDGET_OBSERVES,
    observe(event: RuntimeEvent, state: unknown): GuardObservationResult {
      const s = (state ?? INITIAL_TOKEN_STATE) as TokenBudgetGuardState;

      if (event.type !== 'execution.completed' || event.producer.kind !== 'model') {
        return keepTokenState(s);
      }

      const usage = event.metadata?.usage;

      if (!usage) {
        return keepTokenState(s);
      }

      const total = s.total + spendTokens(usage, countCacheTokens);

      if (total >= hardLimit) {
        return {
          state: { total, warned: s.warned },
          terminate: {
            code: CoreErrors.TOKEN_BUDGET_HARD.code,
            message: `Token budget exceeded: ${total} >= ${hardLimit}`,
            kind: 'failure',
          },
        };
      }

      if (warnThreshold && !s.warned && total >= warnThreshold) {
        return {
          state: { total, warned: true },
          emitted: [{
            type: 'control.warning',
            executionId: event.executionId,
            timestamp: Date.now(),
            producer: { id: 'guard:tokenBudget', kind: 'guard', name: 'tokenBudget' },
            guardName: 'tokenBudget',
            message: 'approaching token budget limit',
            details: { currentTokens: total, warnThreshold, hardLimit },
          }],
        };
      }

      if (total === s.total) {
        return keepTokenState(s);
      }

      return keepTokenState({ total, warned: s.warned });
    },
  };
}
