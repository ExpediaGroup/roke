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

import type { ErrorCode } from '../core/index.js';
import { succeed } from './kernel/exit.js';
import { rootScope } from './kernel/scope.js';

/** `attempt` is 0-indexed; `undefined` stops retrying. */
export type Schedule = (attempt: number) => number | undefined;

export interface ExponentialScheduleOptions {
  readonly maxRetries: number;
  readonly baseDelayMs?: number;
  readonly maxDelayMs?: number;
  readonly jitter?: boolean;
}

const DEFAULT_BASE_DELAY_MS = 1000;
const DEFAULT_MAX_DELAY_MS = 30_000;

/** Jitter, on by default, takes off up to half. */
export function exponentialSchedule(options: ExponentialScheduleOptions): Schedule {
  const { maxRetries, baseDelayMs = DEFAULT_BASE_DELAY_MS, maxDelayMs = DEFAULT_MAX_DELAY_MS, jitter = true } = options;

  return function (attempt: number): number | undefined {
    if (attempt >= maxRetries) {
      return undefined;
    }

    const exponential = Math.min(baseDelayMs * 2 ** attempt, maxDelayMs);
    return jitter ? Math.round(exponential * (0.5 + Math.random() * 0.5)) : exponential;
  };
}

/** Rejects with an interrupted `RokeError` whose code is whichever fired first, the timer or the parent. */
export async function timeout<T>(
  fn: (signal: AbortSignal) => Promise<T>,
  ms: number | undefined,
  options: { readonly signal?: AbortSignal; readonly reason: ErrorCode },
): Promise<T> {
  const scope = ms === undefined
    ? rootScope({ signal: options.signal })
    : rootScope({ signal: options.signal, timeoutMs: ms, reason: options.reason });

  try {
    return await scope.await(fn(scope.signal));
  }
  finally {
    await scope.close(succeed(undefined));
  }
}
