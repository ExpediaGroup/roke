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
  RokeError,
  Answer,
  AnswerCut,
  RecordedAction,
  RuntimeEvent,
  Executable,
  ExecutionContext,
  BeforeActionExecutionContext,
  BeforeActionExecutionResult,
  HookContext,
  ActionArgs,
  ActionInfo,
  GateDecision,
  ActionExecutionOutcome,
  ControlWarningEvent,
  ControlSuspendedEvent,
  ExecutionCompletedEvent,
  ExecutionFailedEvent,
  JsonObject,
  JsonValue,
  RuntimeError,
} from '../core/index.js';
import { CoreErrors, clip, deriveContext, eventsFor, prepareRecord, toRuntimeError } from '../core/index.js';
import type { LoopState, ExecutableContext } from '../runtime/index.js';
import type { SessionWriter } from '../session/index.js';
import {
  answerBody,
  merge,
  runChild,
  callerIds,
  heldToIdentity,
} from '../runtime/index.js';
import type { SuspendDecision, SuspendDetails } from '../core/index.js';
import { aroundLayers, composeAround } from './around-call.js';
import type { AroundLayer, CallOwner, CallStream } from './around-call.js';
import { callHook, hasHook, runHook, runHookInto, succeeded, frozenView, withCounters } from './hook-runner.js';
import type { HookOutcome, OnSources } from './hook-runner.js';
import type { ExecutableRegistry } from './executable-registry.js';
import type { LoopConfig, SeededExecution, SpineSource } from './loop-types.js';
import { answerAll, liveSpineOf, noteRecords, sourceOf, spineOf } from './loop-utils.js';
import { executedAction } from './executed-action.js';
import { bounded, errorAnswer, errorText, normalize, outcomeUnknown, outputBytes } from './answer.js';
import type { ExecutedAction } from './executed-action.js';

function isCutOff(error: RuntimeError): boolean {
  return error.kind === 'interrupted' && (error.code === CoreErrors.CANCELLED.code || error.code === CoreErrors.ACTION_TIMEOUT.code);
}

type AnswerWriter = { answer(answer: Answer): void };

type Refusal =
  | { readonly kind: 'too-large'; readonly error: ReturnType<typeof CoreErrors.RECORD_TOO_LARGE.create> }
  /** Too deep, or a `__proto__` key: what a parsed JSON value can still carry that the writer refuses. */
  | { readonly kind: 'unrecordable'; readonly error: RokeError };

function isUnrecordableOutput(error: unknown): error is RokeError {
  if (!CoreErrors.RECORD_TOO_DEEP.is(error) && !(CoreErrors.VALIDATION_FAILED.is(error) && error.details?.reason === '__proto__ key')) {
    return false;
  }

  const path = error.details?.path;

  return typeof path === 'string' && path.startsWith('output');
}

function refusalOf(spine: AnswerWriter, answer: Answer): Refusal | undefined {
  try {
    spine.answer(answer);

    return undefined;
  }
  catch (error) {
    if (CoreErrors.RECORD_TOO_LARGE.is(error)) {
      return { kind: 'too-large', error };
    }

    if (isUnrecordableOutput(error)) {
      return { kind: 'unrecordable', error };
    }

    throw error;
  }
}

interface Recorded {
  readonly answered: Answer;
  /** Set when the writer could not hold the output at all, so the answer became `ACTION_OUTPUT_NOT_JSON`. */
  readonly notJson?: string;
}

// One attempt: what is left is the answer's own fields, so a second refusal is not the output's.
function answerOnce(spine: AnswerWriter, answer: Answer): Answer {
  const refused = refusalOf(spine, answer);

  if (refused) {
    throw refused.error;
  }

  return answer;
}

/** Halving bounds the attempts at log2 of the output's length. A cut the result bound made is replaced: the record cap decided the final size. */
function clippedWithinCap(spine: AnswerWriter, answer: Answer & { readonly output: string }, refusal: Refusal & { readonly kind: 'too-large' }): Answer {
  const { actionId, status, output } = answer;
  const { atLeastBytes, maxBytes } = refusal.error.details;
  const cut = { kind: 'clipped', cap: 'record', bytes: atLeastBytes, limit: maxBytes } as const;
  let keep = output.length;

  for (;;) {
    keep = Math.floor(keep / 2);
    const copy: Answer = { actionId, status, output: clip(output, keep), cut };
    const refused = refusalOf(spine, copy);

    if (!refused) {
      return copy;
    }

    // Nothing of the output is left to drop: the oversize is the answer's own, not its output.
    if (keep === 0) {
      throw refused.error;
    }
  }
}

function hasStringOutput(answer: Answer): answer is Answer & { readonly output: string } {
  return typeof answer.output === 'string';
}

/**
 * The writer's refusal is the measure, so an answer under the cap pays only the check it already
 * runs. Over it, a string keeps its head and any other value is dropped whole, its status kept.
 */
function answerWithinCap(spine: AnswerWriter | undefined, answer: Answer, actionName: string): Recorded {
  if (!spine) {
    return { answered: answer };
  }

  const refusal = refusalOf(spine, answer);

  if (!refusal) {
    return { answered: answer };
  }

  if (refusal.kind === 'unrecordable') {
    const cause = errorText(refusal.error.message);
    const notJson = errorAnswer(answer.actionId, CoreErrors.ACTION_OUTPUT_NOT_JSON.code, `Action "${actionName}" ran, but its output cannot be recorded: ${cause}.`, { cause });

    return { answered: answerOnce(spine, notJson), notJson: cause };
  }

  if (hasStringOutput(answer)) {
    return { answered: clippedWithinCap(spine, answer, refusal) };
  }

  const { atLeastBytes, maxBytes } = refusal.error.details;
  const dropped: Answer = { actionId: answer.actionId, status: answer.status, cut: { kind: 'dropped', cap: 'record', bytes: atLeastBytes, limit: maxBytes } };

  return { answered: answerOnce(spine, dropped) };
}

export const GATE_AUDIT_MESSAGE = 'gate audit';

export interface ActionPlan {
  action: RecordedAction;
  executable: Executable;
  decision?: SuspendDecision | false;
  /** Set when `beforeActionExecution` asked for approval. */
  hookSuspend?: { value?: JsonValue };
  /** Schema-parsed and legitimately nullish: gate on `'input' in plan`, never `??`. */
  input?: unknown;
  /** Set only when re-entering a suspended action. */
  resume?: ExecutionContext['resume'];
  intentSeq?: number;
}

/**
 * `immediate` suspends before execute (the executable runs on resume), every call of the batch that asked
 * at once; `defer` runs it first and defers its result to the resume payload, one call. Siblings a
 * `defer` pause drops surface as abort `results`.
 */
export type ActionBatch =
  & { results: Answer[]; events: RuntimeEvent[] }
  & (
    | { kind: 'continue'; plans: ActionPlan[] }
    | { kind: 'approval'; gated: ActionPlan[]; plans: ActionPlan[] }
    | { kind: 'defer'; plan: ActionPlan; decision: Exclude<SuspendDecision, false> & { mode: 'defer' } }
  );

interface ResolveFields {
  registry: ExecutableRegistry;
  config: LoopConfig;
  state: LoopState<Record<string, unknown>, ExecutedAction>;
  hooks: OnSources;
  hookCtx: HookContext | undefined;
  ctx: ExecutableContext;
  /** Unset where no model call precedes, as on resume. */
  hidden?: ReadonlySet<string>;
}

/** Every answer lands in the spine as it settles. */
export type ResolveContext = ResolveFields & SpineSource;

export interface RejectActionOptions {
  action: RecordedAction;
  code: string;
  kind: 'failure' | 'defect' | 'interrupted';
  eventMessage: string;
  resultMessage: string;
  /** What the code alone does not say, as `REQUEST_SETTLED` carries its outcome. */
  details?: JsonObject;
  events: RuntimeEvent[];
  results: Answer[];
  state: LoopState<Record<string, unknown>, ExecutedAction>;
  ctx: ExecutableContext;
}

/** A rejected call is still its own execution, under a fresh id, so the loop keeps one started and one terminal. */
export function rejectAction(options: RejectActionOptions): void {
  const { action, code, kind, eventMessage, resultMessage, details, events, results, state, ctx } = options;
  const carried = details === undefined ? {} : { details };
  const error = kind === 'interrupted'
    ? { code, kind, message: eventMessage, reason: code, scope: 'all' as const, ...carried }
    : { code, kind, message: eventMessage, ...carried };
  const { ctx: child, producer } = deriveContext(ctx, 'action', action.name);
  const build = eventsFor(child.executionId, producer, action.id);
  events.push(build.started(action.input), build.failed(error));
  results.push(errorAnswer(action.id, code, resultMessage, details));
  state.addAction({ type: 'action_call', timestamp: Date.now(), name: action.name, durationMs: 0, status: 'error' });
}

function abortSiblings(plans: ActionPlan[], chosen: ActionPlan, message: string, results: Answer[]): void {
  for (const plan of plans) {
    if (plan !== chosen) {
      results.push(errorAnswer(plan.action.id, CoreErrors.SUSPENDED.code, message));
    }
  }
}

export interface ResolveActionAccum {
  results: Answer[];
  events: RuntimeEvent[];
}

export type SuspendVerdict =
  | { readonly kind: 'run' }
  | { readonly kind: 'suspend'; readonly decision: Exclude<SuspendDecision, false> }
  /** `willSuspend` threw or timed out; the call never runs. */
  | { readonly kind: 'rejected' };

/** Shared by the live batch and recovery: a throwing directive rejects the call like any failed hook. */
export async function decideSuspend(plan: ActionPlan, rctx: ResolveContext, accum: ResolveActionAccum): Promise<SuspendVerdict> {
  const { config, ctx } = rctx;
  const { suspend } = plan.executable;

  if (!suspend) {
    return { kind: 'run' };
  }

  const answer = await callHook(() => suspend.willSuspend('input' in plan ? plan.input : plan.action.input, ctx), { ctx, point: 'willSuspend', timeoutMs: config.hookTimeoutMs });

  if (answer.kind === 'failed') {
    const hookError = answer.error;
    accum.events.push(hookError.event);
    rejectAction({
      action: plan.action,
      code: hookError.code,
      kind: hookError.code === CoreErrors.HOOK_ERROR.code ? 'failure' : 'interrupted',
      eventMessage: `willSuspend hook error: ${hookError.message}`,
      resultMessage: 'Action blocked by hook error',
      events: accum.events,
      results: accum.results,
      state: rctx.state,
      ctx,
    });

    return { kind: 'rejected' };
  }

  const decision = answer.value;

  return decision === false || decision === undefined ? { kind: 'run' } : { kind: 'suspend', decision };
}

/** Shared by the live path and recovery, so defaults and transforms apply to both. */
export function parseActionInput(executable: Executable | undefined, raw: unknown): { ok: true; input: unknown } | { ok: false; message: string } {
  if (!executable?.schema) {
    return { ok: true, input: raw };
  }

  const parseResult = executable.schema.safeParse(raw);

  if (parseResult.success) {
    return { ok: true, input: parseResult.data };
  }

  const message = parseResult.error.issues
    .map((issue: { path: PropertyKey[]; message: string }) => `${issue.path.join('.')}: ${issue.message}`)
    .join('; ');

  return { ok: false, message };
}

type GateVerdict =
  | { readonly decision: 'allow' }
  | { readonly decision: 'approve'; readonly message?: string }
  | { readonly decision: 'deny'; readonly rejection: Pick<RejectActionOptions, 'code' | 'kind' | 'eventMessage' | 'resultMessage'> };

const GATE_DECISIONS: readonly GateDecision[] = ['allow', 'approve', 'deny'];

function isGateDecision(value: unknown): value is GateDecision {
  return GATE_DECISIONS.includes(value as GateDecision);
}

/** Deny over approve over allow; a failed or malformed answer denies. */
function gateVerdict(outcomes: readonly HookOutcome<BeforeActionExecutionResult>[], actionName: string): GateVerdict {
  const failure = outcomes.find((outcome) => outcome.kind === 'failed');

  if (failure?.kind === 'failed') {
    const { code, message } = failure.error;

    return {
      decision: 'deny',
      rejection: {
        code,
        kind: code === CoreErrors.HOOK_ERROR.code ? 'failure' : 'interrupted',
        eventMessage: `beforeActionExecution hook error: ${message}`,
        resultMessage: 'Action blocked by hook error',
      },
    };
  }

  const answers = succeeded(outcomes);

  if (answers.some((answer) => !isGateDecision(answer?.decision))) {
    return {
      decision: 'deny',
      rejection: {
        code: CoreErrors.HOOK_ERROR.code,
        kind: 'failure',
        eventMessage: `beforeActionExecution hook returned no valid decision for '${actionName}'`,
        resultMessage: 'Action blocked by hook error',
      },
    };
  }

  const denial = answers.find((answer) => answer.decision === 'deny');

  if (denial) {
    return {
      decision: 'deny',
      rejection: {
        code: CoreErrors.POLICY_DENIED.code,
        kind: 'failure',
        eventMessage: `Action '${actionName}' is denied by a hook`,
        resultMessage: `Action "${actionName}" was not run: ${denial.message ?? 'denied by a hook'}`,
      },
    };
  }

  const approval = answers.find((answer) => answer.decision === 'approve');

  return approval ? { decision: 'approve', message: approval.message } : { decision: 'allow' };
}

/** Shared with the approve-resume path so an approved action runs the same validation and hooks. */
async function resolveAction(
  action: RecordedAction,
  rctx: ResolveContext,
  accum: ResolveActionAccum,
): Promise<ActionPlan | null> {
  const { registry, config, state, hooks, hookCtx, ctx, hidden } = rctx;
  const { results, events } = accum;

  if (hidden?.has(action.name)) {
    rejectAction({ action, code: CoreErrors.POLICY_DENIED.code, kind: 'failure', eventMessage: `Action '${action.name}' is denied by policy`, resultMessage: `Action "${action.name}" is denied by policy`, events, results, state, ctx });
    return null;
  }

  const resolved = registry.get(action.name);

  const parsed = parseActionInput(resolved, action.input);

  if (!parsed.ok) {
    rejectAction({ action, code: CoreErrors.VALIDATION_FAILED.code, kind: 'failure', eventMessage: `Invalid input for action '${action.name}': ${parsed.message}`, resultMessage: `Invalid input: ${parsed.message}`, events, results, state, ctx });
    return null;
  }

  const input = parsed.input;
  let hookSuspend: ActionPlan['hookSuspend'];

  if (hasHook(hooks, 'beforeActionExecution') && hookCtx) {
    const spec = registry.getSpec(action.name);
    const info: ActionInfo = Object.freeze({ action: frozenView(action), input: frozenView(input), spec });
    const gateCtx: BeforeActionExecutionContext = { ...hookCtx, executables: registry.getSpecs() };
    const outcomes = await runHookInto({
      sources: hooks,
      point: 'beforeActionExecution',
      ctx,
      timeoutMs: config.hookTimeoutMs,
      call: (hook) => hook(gateCtx, info),
    }, events);

    for (const result of succeeded(outcomes)) {
      if (result?.audit) {
        events.push(ctx.progress(GATE_AUDIT_MESSAGE, structuredClone(result.audit)));
      }
    }

    const verdict = gateVerdict(outcomes, action.name);

    if (verdict.decision === 'deny') {
      rejectAction({ action, ...verdict.rejection, events, results, state, ctx });
      return null;
    }

    hookSuspend = verdict.decision === 'approve' ? { value: verdict.message } : undefined;
  }

  if (!resolved) {
    rejectAction({ action, code: CoreErrors.UNHANDLED.code, kind: 'defect', eventMessage: `Unknown executable: ${action.name}`, resultMessage: `Unknown executable: ${action.name}`, events, results, state, ctx });
    return null;
  }

  return { action, executable: resolved, input, hookSuspend };
}

/** A call that must wait while the batch's gated calls await a reviewer. */
function deferredBehindApproval(plan: ActionPlan): Answer {
  return errorAnswer(
    plan.action.id,
    CoreErrors.SUSPENDED.code,
    `Action "${plan.action.name}" needs a human handoff, but other calls in the same turn are waiting for confirmation. Call it again after they resolve.`,
  );
}

/**
 * Every call that asks for approval joins one pause, and the rest run beside it. A `defer` pause
 * alone keeps the first-wins rule: the others are aborted, since only one handoff can be the turn's.
 */
export async function resolveActionBatch(
  actions: readonly RecordedAction[],
  rctx: ResolveContext,
): Promise<ActionBatch> {
  const accum: ResolveActionAccum = { results: [], events: [] };
  const resolved: ActionPlan[] = [];
  const plans: ActionPlan[] = [];
  const gated: ActionPlan[] = [];
  const deferred: ActionPlan[] = [];

  for (const action of actions) {
    const plan = await resolveAction(action, rctx, accum);
    if (!plan) {
      continue;
    }

    const verdict: SuspendVerdict = plan.hookSuspend
      ? { kind: 'suspend', decision: { mode: 'immediate', value: plan.hookSuspend.value } }
      : await decideSuspend(plan, rctx, accum);

    if (verdict.kind === 'rejected') {
      continue;
    }

    resolved.push(plan);

    if (verdict.kind === 'suspend') {
      plan.decision = verdict.decision;
      (verdict.decision.mode === 'immediate' ? gated : deferred).push(plan);
    }
    else {
      plans.push(plan);
    }
  }

  const { results, events } = accum;

  if (gated.length > 0) {
    results.push(...deferred.map(deferredBehindApproval));
    return { kind: 'approval', gated, plans, results, events };
  }

  const [chosen] = deferred;

  if (chosen) {
    abortSiblings(resolved, chosen, 'Action aborted: turn requires human intervention', results);
    return { kind: 'defer', plan: chosen, decision: chosen.decision as Exclude<SuspendDecision, false> & { mode: 'defer' }, results, events };
  }

  return { kind: 'continue', results, plans, events };
}

interface ExecuteFields {
  plans: ActionPlan[];
  config: LoopConfig;
  state: LoopState<Record<string, unknown>, ExecutedAction>;
  hooks: OnSources;
  hookCtx: HookContext | undefined;
  ctx: ExecutableContext;
  /** Appended in place, so a caller the batch throws out of still holds one result per unsuspended plan. */
  results?: Answer[];
  pending?: unknown[];
  defer?: boolean;
}

export type ExecuteActionPlansOptions = ExecuteFields & (SpineSource | { readonly spine?: never; readonly records?: never });

/** The own re-entry of a call: a pause on the one call whose body unwound. */
export type ReentryEvent = ControlSuspendedEvent & { readonly details: Extract<SuspendDetails, { readonly mode: 'defer' | 'reenter' }> };

/** A delegate's loop terminal shares the plan's execution id but carries its inner action's id. */
function isOwnReentry(event: ControlSuspendedEvent, plan: ActionPlan): event is ReentryEvent {
  return event.details.mode === 'reenter' && plan.action.id === event.details.actionId;
}

function unresumableFailure(event: ControlSuspendedEvent, actionName: string, actionId: string): ExecutionFailedEvent {
  return eventsFor(event.executionId, event.producer, actionId).failed({
    code: CoreErrors.SUSPENDED.code,
    kind: 'interrupted',
    message: `Action '${actionName}' ran a delegate that paused for input, and that pause cannot be resumed. Do not call the action again expecting an answer; tell the user this step could not be completed. (Developer: wrap the delegate with harness.asExecutable() so its pause can be resumed.)`,
    reason: 'unresumable',
    scope: 'local',
  });
}

function unresumableWarning(ctx: ExecutableContext, actionName: string, actionExecutionId: string): ControlWarningEvent {
  return eventsFor(ctx.executionId, ctx.producer).warning(
    'nestedSuspension',
    `Action '${actionName}' ran a delegate loop that paused, and the pause has no session to resume. Use harness.asExecutable() to run a delegate.`,
    { actionName, actionExecutionId },
  );
}

function nestedPauseIgnoredWarning(ctx: ExecutableContext, actionName: string, actionExecutionId: string): ControlWarningEvent {
  return eventsFor(ctx.executionId, ctx.producer).warning(
    'nestedSuspension',
    `Action '${actionName}' ran a delegate that paused, and the action completed without resuming it, so the delegate's session is left paused. Use harness.asExecutable() to run a delegate.`,
    { actionName, actionExecutionId },
  );
}

const CAP_NAMES: Readonly<Record<AnswerCut['cap'], string>> = { result: 'maxOutputBytes', record: 'the session record cap' };

function outputCapWarning(ctx: ExecutableContext, action: RecordedAction, actionExecutionId: string, cut: AnswerCut): ControlWarningEvent {
  return eventsFor(ctx.executionId, ctx.producer).warning(
    'outputCap',
    `Action '${action.name}' returned an output over ${CAP_NAMES[cut.cap]}; the answer's output is ${cut.kind}`,
    { actionName: action.name, actionId: action.id, actionExecutionId, cut },
  );
}

function outputNotJsonWarning(ctx: ExecutableContext, action: RecordedAction, actionExecutionId: string, cause: string): ControlWarningEvent {
  return eventsFor(ctx.executionId, ctx.producer).warning(
    'outputNotJson',
    `Action '${action.name}' ran, but its output cannot be recorded; the answer is an error`,
    { actionName: action.name, actionId: action.id, actionExecutionId, cause },
  );
}

interface WrapExecutableOptions {
  readonly layers: readonly AroundLayer<ActionArgs>[];
  readonly actionId: string;
  readonly errorCtx: ExecutionContext;
  readonly owner: CallOwner;
  readonly forbidden: ReadonlySet<string>;
  /** Set only when the last input a layer handed `next` is not the one it was given. */
  readonly handed: HandedInput;
}

interface HandedInput {
  ran?: { readonly input: unknown };
}

/** Wrapping inside the executable keeps `runChild`'s child context, timeout and single terminal on the call. */
function wrapExecutable(executable: Executable, options: WrapExecutableOptions): Executable {
  const { layers } = options;

  if (layers.length === 0) {
    return executable;
  }

  return {
    ...executable,
    execute(input, childCtx) {
      const identity = { owner: options.owner, forbidden: options.forbidden };

      function body(call: ActionArgs): CallStream {
        if (call.input === input) {
          // A fallback to the proposal after a changed attempt runs the proposal; `delete` keeps the spread key absent.
          delete options.handed.ran;

          return heldToIdentity(executable.execute(input, childCtx), identity);
        }

        const parsed = parseActionInput(executable, call.input);

        if (!parsed.ok) {
          return refusedInput(executable.name, call.input, parsed.message, options);
        }

        options.handed.ran = { input: parsed.input };

        return heldToIdentity(executable.execute(parsed.input, childCtx), identity);
      }

      const run = composeAround(layers, childCtx, body, { ...identity, errorCtx: options.errorCtx, point: 'aroundActionCall' });

      return run({ name: executable.name, actionId: options.actionId, input });
    },
  };
}

/** A failed terminal under the call's own id, so every layer above sees a well-formed call that failed. */
async function* refusedInput(actionName: string, input: unknown, message: string, options: WrapExecutableOptions): AsyncGenerator<RuntimeEvent> {
  const build = eventsFor(options.owner.executionId, options.owner.producer, options.owner.actionId);

  yield build.started(input);
  yield build.failed({
    code: CoreErrors.VALIDATION_FAILED.code,
    kind: 'failure',
    message: `Action "${actionName}" was not run: the input an aroundActionCall layer passed to next failed its schema: ${message}`,
  });
}

export interface ActionPlansOutcome {
  /** Own `reenter` pauses, in order; they get no answer: the caller pauses the loop on them. */
  suspended: ReentryEvent[];
}

export function unansweredResult(plan: ActionPlan, cause: string): Answer {
  const { id: actionId, name } = plan.action;

  if (plan.executable.idempotent === true) {
    return errorAnswer(actionId, CoreErrors.CANCELLED.code, `Action "${name}" did not return a result: ${cause}.`);
  }

  return outcomeUnknown(actionId, name, cause);
}

interface Measured {
  readonly answer: Answer;
  /** The output's size as the executable returned it, before any bound. */
  readonly bytes: number;
  readonly notJson?: string;
}

function measuredError(answer: Answer): Measured {
  return { answer, bytes: outputBytes(answer.output) };
}

function settledAnswer(plan: ActionPlan, settled: ExecutionCompletedEvent | ExecutionFailedEvent, config: LoopConfig): Measured {
  const { id: actionId, name } = plan.action;

  if (settled.type === 'execution.completed') {
    const normalized = normalize(settled.result, config.maxOutputBytes);

    if (normalized.kind === 'not-json') {
      const cause = errorText(normalized.cause);
      // Says the action ran, so a model does not read it as a failed side effect.
      const answer = errorAnswer(actionId, CoreErrors.ACTION_OUTPUT_NOT_JSON.code, `Action "${name}" ran, but its output has no JSON form: ${cause}.`, { cause });

      return { ...measuredError(answer), notJson: cause };
    }

    const answer: Answer = normalized.output === undefined ? { actionId, status: 'success' } : { actionId, status: 'success', output: normalized.output };

    return { answer, bytes: normalized.bytes };
  }

  if (isCutOff(settled.error) && plan.executable.idempotent !== true) {
    // The body may have run: a cancel or timeout on a side effect is an unknown outcome, as after a crash.
    const cause = settled.error.code === CoreErrors.ACTION_TIMEOUT.code
      ? `the call timed out after ${plan.executable.timeoutMs ?? config.actionTimeoutMs}ms before it returned a result`
      : 'the call was cancelled before it returned a result';

    return measuredError(outcomeUnknown(actionId, name, cause));
  }

  // A thrown error's details are the executable's own object, not copied into the record.
  return measuredError(errorAnswer(actionId, settled.error.code, settled.error.message));
}

interface StartedActionStream {
  readonly plan: ActionPlan;
  readonly executionId: string;
  readonly stream: AsyncGenerator<RuntimeEvent, void>;
  hadNestedPause?: boolean;
  staged?: ReturnType<typeof stageResult>;
  appended?: Parameters<typeof noteRecords>[1];
  readonly startedAt: number;
  readonly handed: HandedInput;
}

function startActionStream(
  plan: ActionPlan,
  config: LoopConfig,
  ctx: ExecutableContext,
  layers: readonly AroundLayer<ActionArgs>[],
  forbidden: ReadonlySet<string>,
): StartedActionStream {
  const startedAt = Date.now();
  const { ctx: child, producer } = deriveContext(ctx, 'action', plan.action.name);
  const { executionId } = child;
  const effectiveTimeout = plan.executable.timeoutMs ?? config.actionTimeoutMs;
  const handed: HandedInput = {};
  const wrapped = layers.length === 0
    ? plan.executable
    : wrapExecutable(plan.executable, { layers, actionId: plan.action.id, errorCtx: ctx, owner: { executionId, producer, actionId: plan.action.id }, forbidden, handed });
  const stream = runChild(wrapped, 'input' in plan ? plan.input : plan.action.input, ctx, producer, {
    executionId,
    timeoutMs: effectiveTimeout,
    actionId: plan.action.id,
    intentSeq: plan.intentSeq,
    resume: plan.resume,
  });

  return { plan, executionId, stream, startedAt, handed };
}

function checkpointAnswer(
  records: SessionWriter,
  state: ExecuteFields['state'],
  executed: ExecutedAction,
  checked: Recorded,
  results: Answer[],
): Recorded {
  let recorded = checked;
  let failure: { error: unknown } | undefined;

  function write(answer: Answer, sessionState?: JsonObject): void {
    try {
      if (sessionState === undefined) {
        records.answer(answer);
        return;
      }

      records.append({ ...answerBody(answer), sessionState });
    }
    catch (error) {
      if (records.open.has(answer.actionId)) {
        throw error;
      }

      // The index can throw after the answer and checkpoint have both landed.
      failure = { error };
    }
  }

  try {
    state.dispatch(executed, function (next) {
      const writer = { answer: (answer: Answer) => write(answer, next as JsonObject) };
      recorded = answerWithinCap(writer, checked.answered, executed.actionName);
    });
  }
  catch (error) {
    recorded = answerWithinCap({ answer: write }, checked.answered, executed.actionName);
    failure = { error };
  }

  results.push(recorded.answered);

  if (failure) {
    throw failure.error;
  }

  return checked.notJson === undefined ? recorded : { ...recorded, notJson: checked.notJson };
}

function recordAnswer(options: ExecuteActionPlansOptions, started: StartedActionStream, measured: Measured, results: Answer[]): Recorded {
  const { records, state, config } = options;
  const { plan, handed } = started;
  const spine = spineOf(options);
  const { action, executable } = plan;
  const within = bounded(measured.answer, measured.bytes, config.maxOutputBytes);

  // A successful handoff stays open until the reviewer answers it.
  const deferred = options.defer && within.status === 'success';

  if (deferred || !state.reduces || !records) {
    const recorded = answerWithinCap(deferred ? undefined : spine, within, action.name);

    if (!deferred) {
      results.push(recorded.answered);
    }

    if (state.reduces) {
      state.dispatch(executedAction(executable, action, recorded.answered.status, measured.bytes, handed.ran));
    }

    return recorded;
  }

  // A structured output can become an error at the record boundary. Decide its status before reducing once.
  const checked: Recorded = within.output !== null && typeof within.output === 'object' && within.status === 'success'
    ? answerWithinCap({ answer: (answer) => { prepareRecord(answerBody(answer)); } }, within, action.name)
    : { answered: within };

  const executed = executedAction(executable, action, checked.answered.status, measured.bytes, handed.ran);

  return checkpointAnswer(records, state, executed, checked, results);
}

type Terminal = ExecutionCompletedEvent | ExecutionFailedEvent | ControlSuspendedEvent;

function stageResult(options: ExecuteActionPlansOptions, started: StartedActionStream, event: Terminal, results: Answer[]) {
  const { config, state, hooks, hookCtx } = options;
  const { plan, startedAt } = started;
  const { action } = plan;
  const settled = event.type === 'control.suspended' ? unresumableFailure(event, action.name, action.id) : event;
  const measured = settledAnswer(plan, settled, config);
  const { answered, notJson } = recordAnswer(options, started, measured, results);

  state.addAction({ type: 'action_call', timestamp: Date.now(), name: action.name, durationMs: Date.now() - startedAt, status: answered.status });
  const snapshot = hookCtx && hasHook(hooks, 'afterActionExecution') ? state.snapshot() : undefined;

  return { answered, notJson: measured.notJson ?? notJson, snapshot };
}

function terminal(event: RuntimeEvent): event is Terminal {
  return event.type === 'execution.completed' || event.type === 'execution.failed' || event.type === 'control.suspended';
}

/** A slow earlier source can delay delivery, but must not hold another side effect's result hostage. */
async function* actionEvents(started: StartedActionStream, options: ExecuteActionPlansOptions, results: Answer[], expected: number): AsyncGenerator<RuntimeEvent> {
  const { plan, executionId } = started;

  for await (const event of started.stream) {
    if (event.executionId !== executionId) {
      if (event.type === 'control.suspended') {
        started.hadNestedPause = true;
      }
    }
    else if (options.records && results.length + 1 < expected && plan.executable.idempotent !== true && terminal(event)) {
      if (event.type === 'control.suspended' && isOwnReentry(event, plan)) {
        yield event;
        continue;
      }

      started.staged = stageResult(options, started, event, results);
      started.appended = await options.records.flush('result'); // crash-matrix: parallel results
    }

    yield event;
  }
}

async function* settleActionEvent(options: ExecuteActionPlansOptions, started: StartedActionStream, event: Terminal, results: Answer[]): AsyncGenerator<RuntimeEvent> {
  const { config, hooks, hookCtx, ctx, pending } = options;
  const { plan, startedAt, handed, hadNestedPause } = started;
  const action = plan.action;
  yield event.type === 'control.suspended' ? unresumableFailure(event, action.name, action.id) : event;
  yield* noteRecords(ctx, started.appended);

  if (event.type === 'control.suspended') {
    yield unresumableWarning(ctx, action.name, event.executionId);
  }

  if (event.type === 'execution.completed' && hadNestedPause) {
    yield nestedPauseIgnoredWarning(ctx, action.name, event.executionId);
  }

  const { answered, notJson: cause, snapshot } = started.staged ?? stageResult(options, started, event, results);

  if (answered.status === 'success' && pending && plan.executable.transientData) {
    pending.push(...plan.executable.transientData);
  }

  if (cause !== undefined) {
    yield outputNotJsonWarning(ctx, action, event.executionId, cause);
  }

  if (answered.cut) {
    yield outputCapWarning(ctx, action, event.executionId, answered.cut);
  }

  if (snapshot && hookCtx) {
    const outcome: ActionExecutionOutcome = frozenView({ action, answer: answered, status: answered.status, durationMs: Date.now() - startedAt, ...handed });

    const settledCtx = withCounters(hookCtx, snapshot);

    yield* runHook({ sources: hooks, point: 'afterActionExecution', ctx, timeoutMs: config.hookTimeoutMs, call: (hook) => hook(settledCtx, outcome) });
  }
}

/** A throw out of the batch first answers every unanswered plan, so transcript and log stay balanced. */
export async function* executeActionPlans(options: ExecuteActionPlansOptions): AsyncGenerator<RuntimeEvent, ActionPlansOutcome> {
  const { plans, config, hooks, ctx, records } = options;
  const spine = spineOf(options);
  const results = options.results ?? [];

  try {
    const suspended: ReentryEvent[] = [];

    if (plans.length === 0) {
      return { suspended };
    }

    const forbidden = callerIds(ctx);
    const layers = aroundLayers<ActionArgs>(hooks, 'aroundActionCall');
    const expected = results.length + plans.length;
    const actionStreams = plans.map((plan) => startActionStream(plan, config, ctx, layers, forbidden));
    const planByExecutionId = new Map(actionStreams.map((started) => [started.executionId, started]));
    const bufferWarnings: ControlWarningEvent[] = [];
    const merged = merge(actionStreams.map((started) => actionEvents(started, options, results, expected)), {
      concurrency: Infinity,
      order: { kind: 'source' },
      onBufferThreshold: function (sourceIndex, depth) {
        const { plan, executionId } = actionStreams[sourceIndex]!;

        bufferWarnings.push(eventsFor(ctx.executionId, ctx.producer).warning(
          'outputBuffer',
          `Action '${plan.action.name}' result stream buffering above threshold while an earlier parallel action is still draining`,
          { actionExecutionId: executionId, depth },
        ));
      },
    });

    for await (const event of merged) {
      while (bufferWarnings.length > 0) {
        yield bufferWarnings.shift()!;
      }

      const entry = planByExecutionId.get(event.executionId);

      if (!entry) {
        yield event;
        continue;
      }

      if (event.type === 'control.suspended' && isOwnReentry(event, entry.plan)) {
        // The persisted pause must match the recorded action, not the schema-parsed input.
        planByExecutionId.delete(event.executionId);
        const pause = { ...event, details: { ...event.details, actionInput: entry.plan.action.input } };
        suspended.push(pause);
        yield pause;
        continue;
      }

      if (!terminal(event)) {
        yield event;
        continue;
      }

      planByExecutionId.delete(event.executionId);
      yield* settleActionEvent(options, entry, event, results);
    }

    if (!options.defer) {
      yield* noteRecords(ctx, await records?.flush('batch-settled')); // crash-matrix: result flush
    }

    return { suspended };
  }
  catch (error) {
    const cause = `the turn failed before this call returned a result (${toRuntimeError(error).message})`;
    const answered = new Set(results.map((result) => result.actionId));
    const unanswered = plans.filter((plan) => !answered.has(plan.action.id)).map((plan) => unansweredResult(plan, cause));

    if (spine) {
      answerAll(spine, unanswered);
    }

    results.push(...unanswered);

    throw error;
  }
}

/**
 * Rejections come first in `results`. A call a hook asked approval for that was not `admitted`
 * lands in `gated`, unrun: nobody can approve it here. Every result is appended to the spine as it settles.
 */
export async function* executeSeededActions(
  seeded: readonly SeededExecution[],
  rctx: ResolveContext,
  pending?: unknown[],
): AsyncGenerator<RuntimeEvent, ActionPlansOutcome & { results: Answer[]; gated: readonly string[] }> {
  const { config, state, hooks, hookCtx, ctx } = rctx;
  const spine = liveSpineOf(rctx);
  const accum: ResolveActionAccum = { results: [], events: [] };
  const plans: ActionPlan[] = [];
  const gated: string[] = [];

  for (const entry of seeded) {
    const action: RecordedAction = { id: entry.actionId, name: entry.actionName, input: entry.actionInput };
    const plan = await resolveAction(action, rctx, accum);

    if (!plan) {
      continue;
    }

    if (plan.hookSuspend && !entry.admitted) {
      gated.push(action.id);
      continue;
    }

    plans.push({ ...plan, resume: entry.resume, intentSeq: entry.intentSeq });
  }

  for (const event of accum.events) {
    yield event;
  }

  answerAll(spine, accum.results);

  const results = [...accum.results];
  const { suspended } = yield* executeActionPlans({ plans, config, state, hooks, hookCtx, ctx, results, pending, ...sourceOf(rctx) });
  yield* noteRecords(ctx, await rctx.records?.flush('result')); // crash-matrix: resumed result

  return { results, suspended, gated };
}
