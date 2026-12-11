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
import type { JsonObject, JsonValue } from '../session-record/session-record.js';
import type {
  ErrorCode,
  FailureRuntimeError,
  InterruptedRuntimeError,
  RuntimeError,
  RuntimeErrorKind,
  SdkErrorCode,
} from '../errors.js';

export { SDK_ERROR_CODES } from '../errors.js';
export type {
  ErrorCode,
  FailureRuntimeError,
  InterruptedRuntimeError,
  RuntimeError,
  RuntimeErrorKind,
  SdkErrorCode,
};

export interface ActionLogEntry {
  readonly type: 'action_call' | 'model_call';
  readonly timestamp: number;
  readonly name?: string;
  readonly durationMs?: number;
  readonly status?: 'success' | 'error';
}

export interface ExecutableSpec {
  readonly name: string;
  readonly description: string;
  readonly inputSchema: Record<string, unknown>;
  readonly labels?: Readonly<Record<string, string>>;
}

export type ProducerKind =
  | 'model'
  | 'action'
  | 'turn'
  | 'guard'
  | 'middleware'
  | 'iteration'
  | 'runtime'
  | 'host'
  | 'harness'
  | (string & {});

export interface ProducerRef {
  readonly id: string;
  readonly kind: ProducerKind;
  readonly name: string;
  readonly parentExecutionId?: string;
  /** Who serves the model, as the model's source names it; the kernel never reads it. */
  readonly provider?: string;
}

/** `ownerId` is the session's owner, read from the log; never the caller of this turn. */
export interface TurnIdentity {
  readonly sessionId: string;
  readonly ownerId: string;
  readonly harnessId: string;
}

/**
 * Identity is set where a pipeline opens a turn and copied unchanged to every child. It is absent
 * only where no session exists: a bare `Executable` run, a compaction summarizer's model calls.
 */
export interface ExecutionContext extends Partial<TurnIdentity> {
  readonly executionId: string;
  readonly parentExecutionId?: string;
  readonly signal?: AbortSignal;
  readonly metadata?: Readonly<Record<string, unknown>>;
  /** The id of the action this execution runs. With `sessionId` and `intentSeq`, the call's idempotency key; recovery reuses it on purpose for a never-started call. */
  readonly actionId?: string;
  /**
   * The seq of the record that declared this non-idempotent call in a logged turn. Delegate
   * branch ids derive from it because an action id can repeat across compaction. Not inherited.
   */
  readonly intentSeq?: number;
  /** Set only on a re-entered action's own execution. Not inherited. */
  readonly resume?: { readonly payload: unknown; readonly state?: JsonValue };
}

interface EventHead<T extends string> {
  readonly type: T;
  readonly executionId: string;
  readonly timestamp: number;
  readonly producer: ProducerRef;
}

export interface ExecutionStartedEvent extends EventHead<'execution.started'> {
  readonly input?: unknown;
  /** The id of the action this execution runs, the one its answer, its suspension and the spine carry; its `completed` and `failed` carry it too; absent on any other execution. */
  readonly actionId?: string;
}

/** The `details` key that marks an `execution.partial` as a reasoning delta. */
export const THINKING_DETAIL_KEY = 'thinking';

export interface ExecutionPartialEvent extends EventHead<'execution.partial'> {
  readonly value: unknown;
  /** `{ thinking: true }` marks a reasoning delta; consumers that must not expose chain-of-thought gate on it. */
  readonly details?: Readonly<Record<string, unknown>>;
}

export interface ExecutionProgressEvent extends EventHead<'execution.progress'> {
  readonly message: string;
  readonly details?: Readonly<Record<string, unknown>>;
}

/** `inputTokens` and `totalTokens` exclude cache reads and writes, counted apart: what a call put in the window is all three input counts. */
export interface Usage {
  inputTokens: number;
  outputTokens: number;
  totalTokens: number;
  cacheReadInputTokens: number;
  cacheWriteInputTokens: number;
}

export interface ExecutionMetadata {
  readonly usage?: Usage;
  readonly durationMs?: number;
  readonly modelId?: string;
}

export interface ExecutionCompletedEvent extends EventHead<'execution.completed'> {
  readonly result: unknown;
  readonly metadata?: ExecutionMetadata;
  /** As on `ExecutionStartedEvent`. */
  readonly actionId?: string;
}

export interface ExecutionFailedEvent extends EventHead<'execution.failed'> {
  readonly error: RuntimeError;
  /** As on `ExecutionStartedEvent`. */
  readonly actionId?: string;
}

export interface ControlWarningEvent extends EventHead<'control.warning'> {
  readonly guardName: string;
  readonly message: string;
  readonly details?: Readonly<Record<string, unknown>>;
}

export interface ControlTerminatedEvent extends EventHead<'control.terminated'> {
  readonly guardName: string;
  readonly error: RuntimeError;
}

/**
 * `'immediate'` suspends before `execute`, which runs on resume. `'defer'` runs `execute`, then
 * suspends. `'reenter'` is `execute` unwinding mid-work, re-run from the top with `ctx.resume`.
 */
export type SuspendMode = 'immediate' | 'defer' | 'reenter';

/** One call a pause holds for approval; `value` is the hook's `message`, shown to the reviewer. */
export interface GatedCall {
  readonly actionId: string;
  readonly actionName: string;
  readonly actionInput: JsonObject;
  readonly value?: JsonValue;
}

/**
 * An `'immediate'` pause holds every call of the batch that asked for approval, in the order the
 * model made them; `'defer'` and `'reenter'` pause on the one call that handed off or re-entered.
 * `value` is shown while paused; `state` comes back as `ctx.resume.state` on re-entry.
 */
export type SuspendDetails =
  | { readonly mode: 'immediate'; readonly calls: readonly GatedCall[] }
  | {
    readonly mode: 'defer' | 'reenter';
    readonly actionId: string;
    readonly actionName: string;
    readonly actionInput: JsonObject;
    readonly value?: JsonValue;
    readonly state?: JsonValue;
  };

export interface ControlSuspendedEvent extends EventHead<'control.suspended'> {
  readonly reason: string;
  readonly sessionId?: string;
  readonly details: SuspendDetails;
}

export type RuntimeEvent =
  | ExecutionStartedEvent
  | ExecutionPartialEvent
  | ExecutionProgressEvent
  | ExecutionCompletedEvent
  | ExecutionFailedEvent
  | ControlWarningEvent
  | ControlTerminatedEvent
  | ControlSuspendedEvent;

declare const outcomeType: unique symbol;

/**
 * `O` types the result of this process's own `execution.completed` and is type-only: the kernel
 * reads the terminal event, never a return value, so whoever consumes the result validates it.
 */
export type Process<I = unknown, O = unknown> =
  ((input: I, ctx: ExecutionContext) => AsyncIterable<RuntimeEvent>) & { readonly [outcomeType]?: O };

export type Middleware<I = unknown, O = unknown> = (next: Process<I, O>) => Process<I, O>;

/** `Process<I, O>` as a method, so an implementation over a narrower `I` fits a slot typed over a wider one (method parameters are bivariant). */
export type ProcessMethod<I, O> = { process(input: I, ctx: ExecutionContext): AsyncIterable<RuntimeEvent> }['process'] & { readonly [outcomeType]?: O };


/** Under `'defer'` the answer is the resume payload. `value` is shown while paused. */
export type SuspendDecision =
  | false
  | { mode: Exclude<SuspendMode, 'reenter'>; value?: JsonValue };

export interface SuspendDirective<I = unknown> {
  willSuspend(input: I, ctx: ExecutionContext): SuspendDecision | Promise<SuspendDecision>;
  /**
   * Applies when the pause holds only this call (a pause that holds several calls validates the one
   * payload with the harness's `approval.resumeSchema`). A payload that fails it goes to
   * `onInvalidResume`, or raw to the model when that is absent.
   */
  resumeSchema?: ZodType;
  /**
   * Used when the pause holds only this call. Its return is the answer under `'defer'`; under
   * `'immediate'` the body never runs and the return becomes the refusal's message: `Action "x" did
   * not run: the resume was not approved: <return>.`
   */
  onInvalidResume?(payload: unknown, input: I, ctx: ExecutionContext): unknown | Promise<unknown>;
  /**
   * Required for `'immediate'`, or the pause throws `SUSPEND_DIRECTIVE_INVALID`. Gets the parsed
   * payload when a `resumeSchema` applies. `false` or a throw refuses: `execute` does not run and
   * `RESUME_REJECTED` is emitted. Under a harness `approval` it is asked after that decision, with
   * the input that will run, and not at all after a `deny` or `respond`.
   */
  approved?(payload: unknown, input: I, ctx: ExecutionContext): boolean | Promise<boolean>;
  /**
   * Recorded as an opening marked `resume`, after the call's answer, on approve and refuse alike,
   * so what the person sent reaches the model without another call. `undefined` records none. A
   * throw is contained. Asked when the pause holds only this call; otherwise the harness's
   * `approval.toInput` speaks for the pause.
   */
  toInput?(payload: unknown, input: I, ctx: ExecutionContext): JsonValue | undefined | Promise<JsonValue | undefined>;
}

export interface Executable<I = unknown, O = unknown> {
  readonly name: string;
  readonly description?: string;
  readonly schema?: ZodType;
  readonly inputSchema?: Record<string, unknown>;
  readonly timeoutMs?: number;
  readonly suspend?: SuspendDirective<I>;
  /**
   * The loop writes a `action-intent` record before running a non-idempotent executable, so crash
   * recovery knows it may already have had its effect. Default false.
   */
  readonly idempotent?: boolean;
  /** Never interpreted by the kernel; reaches models and hooks on `ExecutableSpec` and reducers on the `executed` action. */
  readonly labels?: Readonly<Record<string, string>>;
  /**
   * Put on the next model call's `ask.data` when this executable succeeds, on that call alone, never
   * recorded. The kernel never reads it; what a model does with a value is the model's, so a
   * value a chat model sends is trusted like the system prompt: never interpolate untrusted data here.
   */
  readonly transientData?: readonly unknown[];
  readonly execute: ProcessMethod<I, O>;
}

export type Reducer<S> = (state: S, event: RuntimeEvent) => S | Promise<S>;

export interface GuardObservationResult {
  readonly state: unknown;
  readonly emitted?: ReadonlyArray<ControlWarningEvent | ControlTerminatedEvent>;
  readonly terminate?: RuntimeError;
}

export interface GuardPolicy {
  readonly name: string;
  readonly scope?: 'local' | 'all';
  /**
   * Event types this guard inspects. Omit to observe every event; list only the types your guard
   * acts on (for example omitting `'execution.partial'`) so `withPolicies` skips invoking `observe`
   * on high-frequency streaming deltas.
   */
  readonly observes?: readonly RuntimeEvent['type'][];
  observe(event: RuntimeEvent, state: unknown): GuardObservationResult;
}

export type TerminalEvent =
  | ExecutionCompletedEvent
  | ExecutionFailedEvent
  | ControlTerminatedEvent
  | ControlSuspendedEvent;

export function isTerminalEvent(event: RuntimeEvent): event is TerminalEvent {
  const { type } = event;

  return type === 'execution.completed'
    || type === 'execution.failed'
    || type === 'control.terminated'
    || type === 'control.suspended';
}

export function isLocalEvent(event: RuntimeEvent, ctx: ExecutionContext): boolean {
  return event.executionId === ctx.executionId
    || event.producer.parentExecutionId === ctx.executionId;
}

/**
 * `control.terminated` from any depth ends the root, since a `scope: 'all'` guard can fire on a
 * child's event. Any other terminal, a pause included, counts only from the root itself.
 */
export function isTerminalOf(rootExecutionId: string): (event: RuntimeEvent) => event is TerminalEvent {
  return function (event): event is TerminalEvent {
    if (event.type === 'control.terminated') {
      return true;
    }

    return isTerminalEvent(event) && event.executionId === rootExecutionId;
  };
}

/**
 * Any turn-kind event names its own execution, a delegate's included; events from wrappers ahead
 * of the loop never do. So it names the root only on the first turn event of a stream the caller
 * owns from the start; a stream that can start mid-turn must carry the root beside each event.
 */
export function rootExecutionIdOf(event: RuntimeEvent): string | undefined {
  return event.producer.kind === 'turn' ? event.executionId : undefined;
}

export interface EventBuilders {
  started(input?: unknown): ExecutionStartedEvent;
  partial(value: unknown, details?: Readonly<Record<string, unknown>>): ExecutionPartialEvent;
  progress(message: string, details?: Readonly<Record<string, unknown>>): ExecutionProgressEvent;
  completed(result: unknown, metadata?: ExecutionMetadata): ExecutionCompletedEvent;
  failed(error: RuntimeError): ExecutionFailedEvent;
  warning(guardName: string, message: string, details?: Readonly<Record<string, unknown>>): ControlWarningEvent;
  terminated(guardName: string, error: RuntimeError): ControlTerminatedEvent;
  suspended(reason: string, details: SuspendDetails): ControlSuspendedEvent;
}

/**
 * `actionId` is the execution's, the id of the action it runs: `started`, `completed` and `failed`
 * carry it, so every terminal joins the frame its `started` opened, with or without the `started` in hand.
 */
export function eventsFor(executionId: string, producer: ProducerRef, actionId?: string): EventBuilders {
  return {
    started(input) {
      const timestamp = Date.now();
      if (actionId === undefined) {
        return input === undefined
          ? { type: 'execution.started', executionId, timestamp, producer }
          : { type: 'execution.started', executionId, timestamp, producer, input };
      }

      return input === undefined
        ? { type: 'execution.started', executionId, timestamp, producer, actionId }
        : { type: 'execution.started', executionId, timestamp, producer, input, actionId };
    },
    partial(value, details) {
      const timestamp = Date.now();
      return details === undefined
        ? { type: 'execution.partial', executionId, timestamp, producer, value }
        : { type: 'execution.partial', executionId, timestamp, producer, value, details };
    },
    progress(message, details) {
      const timestamp = Date.now();
      return details === undefined
        ? { type: 'execution.progress', executionId, timestamp, producer, message }
        : { type: 'execution.progress', executionId, timestamp, producer, message, details };
    },
    completed(result, metadata) {
      const timestamp = Date.now();
      if (actionId === undefined) {
        return metadata === undefined
          ? { type: 'execution.completed', executionId, timestamp, producer, result }
          : { type: 'execution.completed', executionId, timestamp, producer, result, metadata };
      }

      return metadata === undefined
        ? { type: 'execution.completed', executionId, timestamp, producer, result, actionId }
        : { type: 'execution.completed', executionId, timestamp, producer, result, metadata, actionId };
    },
    failed(error) {
      const timestamp = Date.now();
      return actionId === undefined
        ? { type: 'execution.failed', executionId, timestamp, producer, error }
        : { type: 'execution.failed', executionId, timestamp, producer, error, actionId };
    },
    warning(guardName, message, details) {
      const timestamp = Date.now();
      return details === undefined
        ? { type: 'control.warning', executionId, timestamp, producer, guardName, message }
        : { type: 'control.warning', executionId, timestamp, producer, guardName, message, details };
    },
    terminated(guardName, error) {
      return {
        type: 'control.terminated',
        executionId,
        timestamp: Date.now(),
        producer,
        guardName,
        error,
      };
    },
    suspended(reason, details) {
      return {
        type: 'control.suspended',
        executionId,
        timestamp: Date.now(),
        producer,
        reason,
        details,
      };
    },
  };
}

export function deriveContext(
  parent: ExecutionContext,
  kind: ProducerKind,
  name: string,
): { ctx: ExecutionContext; producer: ProducerRef } {
  const executionId = crypto.randomUUID();
  const producer: ProducerRef = { id: `${kind}:${name}`, kind, name, parentExecutionId: parent.executionId };

  return {
    ctx: {
      executionId,
      parentExecutionId: parent.executionId,
      signal: parent.signal,
      metadata: parent.metadata,
      sessionId: parent.sessionId,
      ownerId: parent.ownerId,
      harnessId: parent.harnessId,
    },
    producer,
  };
}
