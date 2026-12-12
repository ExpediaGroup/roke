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

import type { Answer, Decision, ModelAsk, RecordedAction, SpineEntry, TurnOpening } from './model.js';
import type { ActionLogEntry, ExecutableSpec, ExecutionContext, RuntimeError, RuntimeEvent, TurnIdentity, Usage } from './execution.js';
import type { TurnResult } from './api.js';
import type { CommitPosition } from './session.js';
import type { JsonObject, JsonValue } from '../session-record/session-record.js';
import type { ZodType } from 'zod';

/** A loop run outside the pipeline is handed the same ids by its caller. */
export interface TurnScope extends TurnIdentity {
  readonly executionId: string;
  readonly metadata?: Readonly<Record<string, unknown>>;
  readonly signal?: AbortSignal;
}

/**
 * Counters reflect the loop when the hook runs, except for `afterActionExecution`, which
 * sees the snapshot taken when its call settled. Parallel calls can settle out of proposal order.
 */
export interface HookContext extends TurnScope {
  readonly iterations: number;
  readonly elapsedMs: number;
  readonly tokenUsage: Readonly<Usage>;
  readonly actionLog: readonly ActionLogEntry[];
  /** The session's live spine, read-only: each entry is frozen when it lands, so this is never copied. */
  readonly spine: readonly SpineEntry[];
  /**
   * Present when `HarnessConfig.sessionReducer` is configured. `afterActionExecution` sees its own
   * call's result folded in, and every result recorded before it.
   */
  readonly sessionState?: Readonly<Record<string, unknown>>;
  /** The run's own signal (user abort and max-duration deadline); `hookTimeoutMs` bounds the hook regardless. */
  readonly signal?: AbortSignal;
}

export interface ModelCallContext extends HookContext {
  /** Also true for the first call after a resume. */
  readonly firstCallOfTurn: boolean;
  readonly resumed: boolean;
}

export interface BeforeModelCallResult {
  /**
   * On `ask.data`, after earlier registrations'. This call only, never recorded, never read by the
   * kernel: a hook that wants it seen again returns it again.
   */
  data?: readonly unknown[];
}

export type AfterModelCallOutcome =
  | {
    readonly kind: 'completed';
    /** Retaining it retains the model's state, its `spine` and `search` handles, and through them the session's writer. */
    readonly ask: ModelAsk;
    readonly decision: Decision;
    readonly usage?: Usage;
    readonly durationMs: number;
  }
  | { readonly kind: 'failed'; readonly error: RuntimeError; readonly durationMs: number };

export interface BeforeActionExecutionContext extends HookContext {
  /** Every registered executable, so a hook can look up the labels of those whose answers it has read. */
  readonly executables: readonly ExecutableSpec[];
}

export interface ActionInfo {
  /** The action as the model decided it, or as a reviewer edited it on a resume. */
  readonly action: RecordedAction;
  /** Schema-parsed. */
  readonly input: unknown;
  readonly spec?: ExecutableSpec;
}

export type GateDecision = 'allow' | 'approve' | 'deny';

export interface BeforeActionExecutionResult {
  /**
   * `approve` pauses before the executable runs; with neither a harness `approval` nor `suspend.approved`
   * the turn fails rather than pause with nobody to approve. On resume the hook runs again but does
   * not re-raise an approved call. The strictest registration wins; a throw, timeout, or any other
   * value denies.
   */
  decision: GateDecision;
  /** Shown to the approver for `approve`, told to the model for `deny`. */
  message?: string;
  /** Emitted as a `gate audit` progress event. Ids, labels and counts only: input and result text travel on their own events. */
  audit?: Readonly<Record<string, unknown>>;
}

/** What a reviewer decides for one gated call: each kind is a bound on the call, none chooses an action. */
export type ApprovalDecision =
  | { readonly kind: 'allow' }
  | { readonly kind: 'deny'; readonly message?: string }
  /** Runs the call with this input in place of the model's; parsed by the executable's schema as a fresh call is. */
  | { readonly kind: 'edit'; readonly input: JsonObject }
  /** The reviewer answers for the action; the body does not run. */
  | { readonly kind: 'respond'; readonly text: string };

/** What the claim of a pause records for one gated call. */
export type RecordedDecision = { readonly actionId: string } & ApprovalDecision;

/**
 * For pauses a hook raises. When the executable also declares `suspend.approved`, both must consent; when
 * the pause holds only that executable's call, its `resumeSchema` and `toInput` win over these, and a
 * pause that holds several calls uses these alone.
 */
export interface ApprovalConfig {
  /** Once per gated call of the pause, in the pause's order, with the one payload. */
  approved(payload: unknown, action: RecordedAction, ctx: ExecutionContext): ApprovalDecision | Promise<ApprovalDecision>;
  resumeSchema?: ZodType;
  /** One value for the pause; it opens the resumed exchange after the calls' answers, marked `resume`. `undefined` opens nothing. */
  toInput?(payload: unknown, actions: readonly RecordedAction[], ctx: ExecutionContext): JsonValue | undefined | Promise<JsonValue | undefined>;
}

/** `answer` is after any bound: what was recorded and what a model will be handed. */
export interface ActionExecutionOutcome {
  readonly action: RecordedAction;
  readonly answer: Answer;
  readonly status: 'success' | 'error';
  readonly durationMs: number;
  /**
   * Present only when an `aroundActionCall` layer handed `next` an input other than the one it was
   * given: the schema-parsed value the body was last handed. `action` stays the proposal the gate
   * ruled on. Absent means no layer changed the input, or the body never ran.
   */
  readonly ran?: { readonly input: unknown };
}

export interface AfterTurnContext extends TurnScope {
  /** The `afterTurn` execution's own; the `parentExecutionId` for events you `emit`. */
  readonly executionId: string;
  /** What the turn was seeded with. A fresh turn's `requestId` is `spine[0].requestId`. */
  readonly request: TurnOpening;
  readonly result: TurnResult;
  /** From the turn's opening entry to the end of the spine, each entry frozen. */
  readonly spine: readonly SpineEntry[];
  /** The turn's `state` record; its earlier flushes landed at lower positions. */
  readonly committed: CommitPosition;
  /** Aborts on `hookTimeoutMs` (30 s default), the turn's cancellation, and the host's `stop` or forced `close`. */
  readonly signal: AbortSignal;
  /** A no-op once the hook has settled. */
  emit(event: RuntimeEvent): void;
}

export interface BeforeExecutableSelectionContext extends HookContext {
  readonly executables: readonly ExecutableSpec[];
}

export interface BeforeExecutableSelectionResult {
  /** Registrations intersect. An executable left out is not executable either: a call to it is denied. */
  executables: ExecutableSpec[];
}

export interface ActionArgs {
  readonly name: string;
  readonly actionId: string;
  /** Schema-parsed. */
  readonly input: unknown;
}

/** Exactly one `execution.started` first and one terminal last. */
export type CallEvents = AsyncIterable<RuntimeEvent>;

export interface OnConfig {
  /** Defaults to its index in harness-then-request order. */
  name?: string;
  /** Registrations' data concatenates in order. */
  beforeModelCall?(context: ModelCallContext): Promise<BeforeModelCallResult | void> | BeforeModelCallResult | void;
  /**
   * Wraps one model call, retries included. The loop takes the result from the terminal event you
   * return, so what you emit is what is persisted. Breaking the `CallEvents` shape, or throwing,
   * fails the call with a `hook error`. First registered is outermost.
   */
  aroundModelCall?(ctx: ExecutionContext, ask: ModelAsk, next: (ask: ModelAsk) => CallEvents): CallEvents;
  /**
   * Like `aroundModelCall`: the loop takes the action's result from the terminal event you return. A
   * layer changes the input by handing `next` a new value (mutating `call.input` in place is not a
   * change); the gate is not asked again, but the executable's schema parses it before the body runs, and
   * one it refuses fails the call with `VALIDATION_FAILED`.
   */
  aroundActionCall?(ctx: ExecutionContext, call: ActionArgs, next: (call: ActionArgs) => CallEvents): CallEvents;
  /** Runs after the decision is on the spine, on failure too. */
  afterModelCall?(context: HookContext, outcome: AfterModelCallOutcome): Promise<void> | void;
  beforeExecutableSelection?(context: BeforeExecutableSelectionContext): Promise<BeforeExecutableSelectionResult | void> | BeforeExecutableSelectionResult | void;
  /** Fails closed: a registration that throws or times out denies the call. */
  beforeActionExecution?(context: BeforeActionExecutionContext, call: ActionInfo): Promise<BeforeActionExecutionResult> | BeforeActionExecutionResult;
  afterActionExecution?(context: HookContext, outcome: ActionExecutionOutcome): Promise<void> | void;
  /**
   * Runs after a turn commits; `result` never waits on it, a drained `events` does. Skipped when the
   * turn paused, threw, or failed to save. Not replayed after a crash: a projection that must be
   * complete reads the store's `changes` feed from its own cursor. A throw fails only this execution.
   * Under the host the session's next turn waits for it.
   */
  afterTurn?(context: AfterTurnContext): Promise<void> | void;
  /**
   * Sees every event of the turn, a delegate's forwarded ones included, before the consumer does;
   * the turn's terminal only after the commit. Synchronous, with no timeout: a throw is reported as
   * a `hook error` event ahead of the event, which still goes out.
   *
   * `scope` carries the session, owner, harness, `executionId` and `metadata` the phase's other hooks
   * are told, built once per turn, so one listener registered for many sessions keys on
   * `scope.sessionId`. Its `signal` is the turn's own, not a hook's or a guard's. In the loop
   * `executionId` is the turn's root; in the afterTurn phase it is the afterTurn execution's own, as
   * `AfterTurnContext` says, and a throw there is reported under that id.
   * Under a delegate the parent's listener is told the parent's scope; the delegate's own
   * listener, the branch's. A turn settled before its loop starts (a paused session, a turn
   * cancelled before start, a request answered earlier) reaches no `eachEvent`.
   */
  eachEvent?(event: RuntimeEvent, scope: TurnScope): void;
}
