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

import type { ZodType } from 'zod';
import type { OnConfig } from './hooks.js';
import type { StopReason } from './model.js';
import type { ActionLogEntry, RuntimeError, Usage } from './execution.js';
import type { JsonObject, JsonValue } from '../session-record/session-record.js';

export type TurnOutcome = 'success' | 'failure' | 'suspended' | 'budget_exhausted' | 'stuck';

/** An input the running turn takes before its next model call. */
export interface Steer {
  readonly requestId: string;
  readonly input: JsonValue;
}

/** Synchronous: the loop asks at every boundary and every batch, so both are memory reads. */
export interface SteeringSource {
  /** True iff `take()` would return a steer. */
  pending(): boolean;
  /** Everything pending, in admission order; a taken steer is not offered again by this source. */
  take(): readonly Steer[];
}

export interface TurnRequest {
  /** What the turn opens with: any JSON value, recorded as its JSON and handed to the model as that. A model that declares `input` refuses one that fails it. */
  input: JsonValue;
  sessionId?: string;
  harnessId?: string;
  /** The owner of the session this turn creates. Read only when `sessionId` is unset; an existing session's owner is the log's. */
  ownerId?: string;
  /** A retry of an id the retained transcript holds runs nothing and fails with `DUPLICATE_REQUEST`. */
  requestId?: string;
  metadata?: Readonly<Record<string, unknown>>;
  /** Fires in order, after the harness's own. */
  on?: OnConfig | readonly OnConfig[];
  outputSchema?: ZodType;
  /** Not persisted: a resume needs its own signal. */
  signal?: AbortSignal;
  /** Not persisted. Unset, a turn over a log steers from the session's inbox. */
  steering?: SteeringSource;
  /**
   * The delegating action's `executionId`, for a delegate. A resume's original parent is gone, so it
   * passes the new one through `ResumeOptions.parentExecutionId`.
   */
  parentExecutionId?: string;
}

export interface RunMetadata {
  readonly iterations: number;
  readonly elapsedMs: number;
  readonly actionLog: readonly ActionLogEntry[];
  readonly tokenUsage?: Readonly<Usage>;
}

export interface TurnResult<T = unknown, TDetail extends JsonObject = JsonObject> {
  sessionId: string;
  text: string;
  /** Absent when the final model call gave no decision: it failed, was stopped, or never started. */
  stopReason?: StopReason;
  /** Absent by the same rule as `stopReason`. */
  detail?: TDetail;
  outcome: TurnOutcome;
  metadata: RunMetadata;
  terminationReason?: string;
  /** A turn that could not open or commit ends here, never by rejecting. Absent on success and on a pause. */
  error?: RuntimeError;
  structured?: T;
}
