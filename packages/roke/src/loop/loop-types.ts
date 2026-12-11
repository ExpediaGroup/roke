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
import type {
  Answer,
  TurnOpening,
  OnConfig,
  ExecutionContext,
  JsonObject,
  RecordedAction,
  ApprovalConfig,
  ApprovalDecision,
  GuardPolicy,
  SessionData,
  Model,
  SteeringSource,
} from '../core/index.js';
import type { TokenBudgetConfig, LoopState, RetryConfig, OpeningBody, Spine } from '../runtime/index.js';
import type { ExecutedAction } from './executed-action.js';
import type { SessionWriter } from '../session/index.js';
import type { ExecutableRegistry } from './executable-registry.js';

export interface LoopConfig {
  budget: {
    maxIterations: number;
    maxDurationMs: number;
  };
  stuckDetection: {
    repeatThreshold: number;
    errorThreshold: number;
  };
  tokenBudget?: TokenBudgetConfig;
  retry?: RetryConfig;
  /** Bytes of one action's output: a string over it is clipped, any other value dropped whole, and the answer's `cut` says which. */
  maxOutputBytes?: number;
  actionTimeoutMs?: number;
  modelTimeoutMs?: number;
  hookTimeoutMs?: number;
  /** Consent for pauses a `beforeActionExecution` hook raises. */
  approval?: ApprovalConfig;
}

/**
 * What a harness may do, as opposed to what it is or where it lives. A delegate runs under
 * `mergeBounds` of its parent's and its own, so a child can only be narrower than its parent.
 */
export interface Bounds {
  /** `approval` included. */
  readonly loopConfig: LoopConfig;
  /** Run beside the built-in guards, over every event of the turn. */
  readonly guards?: GuardPolicy[];
  /**
   * Only `beforeExecutableSelection` and `beforeActionExecution` narrow a delegate; the other points are its own harness's.
   * An inherited gate runs for the delegate's calls with the delegate's `HookContext`, `ctx.executables` and `info.action`,
   * so a gate written as an allow-list of the parent's executable names hides or denies every child executable: write a
   * tree-wide gate as a deny or a predicate over `ExecutableSpec`.
   */
  readonly on?: OnConfig | readonly OnConfig[];
}

/** Runs before the first model call through the normal resolution and execution path, never raw. */
export interface SeededExecution {
  actionName: string;
  actionId: string;
  actionInput: JsonObject;
  resume?: ExecutionContext['resume'];
  intentSeq?: number;
  /** The call already passed the gate that paused it: a hook's `suspend` does not gate it again. */
  admitted?: true;
}

/** Never set beside `seededExecutions`: the fold refuses a paused spine with any other unanswered call. */
export interface OutstandingCalls {
  /** Run once, through the path a live batch uses. */
  neverStarted: RecordedAction[];
  /** Covered by a `action-intent`: answered as interrupted and never re-run. */
  outcomeUnknown: RecordedAction[];
  /** Never started, and the request that made them has settled or been halted: answered as not run. */
  notRun: RecordedAction[];
  /** What the claim of the pause that held these calls decided for them; a call with none is undecided. */
  decisions: ReadonlyMap<string, ApprovalDecision>;
}

/**
 * Where a loop appends: under a session log its writer, whose appends are staged as they land;
 * without one, a bare spine. One field or the other, so a loop never appends to a spine its writer
 * does not hold.
 */
export type SpineSource =
  | { readonly records: SessionWriter; readonly spine?: never }
  | { readonly spine: Spine; readonly records?: never };

interface LoopInputFields {
  model: Model;
  registry: ExecutableRegistry;
  config: LoopConfig;
  state: LoopState<Record<string, unknown>, ExecutedAction>;
  session: Pick<SessionData, 'sessionId' | 'ownerId' | 'harnessId'>;
  outputSchema?: ZodType;
  on?: OnConfig | readonly OnConfig[];
  resumed?: boolean;
  /** Run as one batch, under one intent for its non-idempotent calls. */
  seededExecutions?: readonly SeededExecution[];
  outstanding?: OutstandingCalls;
  /** The resume's own answers, appended after any outstanding call or seeded execution settles. */
  answers?: readonly Answer[];
  /** Appended after `answers`, so it never lands between a call and its result. */
  opening?: OpeningBody;
  request: TurnOpening;
  /** Read before every model call and every batch. */
  steering?: SteeringSource;
}

export type LoopInput = LoopInputFields & SpineSource;

export interface LoopResult {
  text: string;
  structured?: unknown;
}

export type Step<Continue extends object = object> =
  | ({ kind: 'continue' } & Continue)
  | { kind: 'done'; result: LoopResult };
