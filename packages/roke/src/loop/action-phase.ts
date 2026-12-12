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
  Answer,
  JsonObject,
  ControlSuspendedEvent,
  GatedCall,
  RecordedAction,
  RuntimeEvent,
  SpineEntry,
  Steer,
} from '../core/index.js';
import { CoreErrors, eventsFor } from '../core/index.js';
import type { SuspendDetails } from '../core/index.js';
import { answerBody } from '../runtime/index.js';
import type { ExecutableContext } from '../runtime/index.js';
import { rejectAction, resolveActionBatch, executeActionPlans, unansweredResult } from './action-execution.js';
import { errorAnswer } from './answer.js';
import type { ReentryEvent, ResolveContext, ActionPlan, ActionPlansOutcome } from './action-execution.js';
import type { Step } from './loop-types.js';
import { actionsOf, answerAll, batchReason, liveSpineOf, noteRecords, pausedText, sourceOf, stageBatchIntent } from './loop-utils.js';

export interface ActionPhaseOptions {
  /** The entry `append` returned for the decision, which an intent anchors on. */
  decision: SpineEntry;
  hidden: ReadonlySet<string>;
  /** The loop refreshes its `hookCtx` before each phase. */
  resolveCtx: ResolveContext;
  /** Taken before the batch started: any skips the whole batch, and the loop places them. */
  steers?: readonly Steer[];
}

// Only the first action that asks for input in a batch pauses the turn, and none does beside gated calls.
function supersededReentry(suspended: ReentryEvent): Answer {
  return errorAnswer(
    suspended.details.actionId,
    CoreErrors.SUSPENDED.code,
    `Action "${suspended.details.actionName}" needs input, but another call in the same turn is already waiting for input. Call it again after that one resolves.`,
  );
}

// Under `defer` the handoff is already the pause, so a body that also asks for input fails alone.
function rejectedDeferAsk(suspended: ReentryEvent): { actionName: string; message: string; result: Answer } {
  const { actionName } = suspended.details;
  const message = `Action "${actionName}" asked for input under a defer directive, which is not supported. The call was not completed.`;

  return { actionName, message, result: errorAnswer(suspended.details.actionId, CoreErrors.SUSPENDED.code, message) };
}

function displayValuesOf(details: SuspendDetails): unknown[] {
  return details.mode === 'immediate' ? details.calls.map((call) => call.value) : [details.value];
}

/** The one place an action pausing the loop is emitted. */
export function pauseLoop(
  pause: Pick<ControlSuspendedEvent, 'reason' | 'details'>,
  ctx: ExecutableContext,
): { event: ControlSuspendedEvent; text: string } {
  return {
    event: eventsFor(ctx.executionId, ctx.producer).suspended(pause.reason, pause.details),
    text: pausedText(displayValuesOf(pause.details), pause.reason),
  };
}

function gatedCallOf(plan: ActionPlan): GatedCall {
  const { id: actionId, name: actionName, input } = plan.action;

  return { actionId, actionName, actionInput: input, value: plan.decision ? plan.decision.value : undefined };
}

export type ActionPhaseOutcome = Step<{ pending: unknown[] }>;

/** The answer for each call the phase ends without one; a call that may have started cannot say it never ran. */
function unansweredCalls(actions: readonly RecordedAction[], started: readonly ActionPlan[], answered: readonly Answer[]): Answer[] {
  const answeredIds = new Set(answered.map((result) => result.actionId));
  const startedById = new Map(started.map((plan) => [plan.action.id, plan] as const));

  return actions.filter((action) => !answeredIds.has(action.id)).map(function (action) {
    const plan = startedById.get(action.id);

    if (plan) {
      return unansweredResult(plan, 'the turn failed or was closed before this call returned a result');
    }

    return errorAnswer(action.id, CoreErrors.CANCELLED.code, `Action "${action.name}" was not run: the turn failed or was closed before this call started.`);
  });
}

/**
 * Every call of a batch starts together, so the batch is what a steer skips. Before the intent, so no
 * skipped call can fold as one that may have run; staged before its events, so no commit carries
 * the decision without its answers.
 */
function* skipBatch(options: ActionPhaseOptions, actions: readonly RecordedAction[], steers: readonly Steer[]): Generator<RuntimeEvent, ActionPhaseOutcome> {
  const { resolveCtx: { state, ctx } } = options;
  const spine = liveSpineOf(options.resolveCtx);
  const details = { reason: 'steered', requestIds: steers.map((steer) => steer.requestId) };
  const events: RuntimeEvent[] = [];
  const results: Answer[] = [];

  for (const action of actions) {
    rejectAction({
      action,
      code: CoreErrors.CANCELLED.code,
      kind: 'interrupted',
      eventMessage: `Action '${action.name}' was not run: the turn took a user message instead`,
      resultMessage: `Action "${action.name}" was not run: a user message arrived before this call started, and the turn took the message instead.`,
      details,
      events,
      results,
      state,
      ctx,
    });
  }

  answerAll(spine, results);
  yield* events;

  return { kind: 'continue', pending: [] };
}

export async function* runActionPhase(options: ActionPhaseOptions): AsyncGenerator<RuntimeEvent, ActionPhaseOutcome> {
  const { decision, hidden, resolveCtx } = options;

  const { config, state, hooks, hookCtx, ctx, records } = resolveCtx;
  const spine = liveSpineOf(resolveCtx);
  const actions = actionsOf(decision);

  if (options.steers && options.steers.length > 0) {
    return yield* skipBatch(options, actions, options.steers);
  }

  const iterationResolveCtx: ResolveContext = { ...resolveCtx, hidden };

  // Set once the phase has answered every call it must, so the `finally` answers nothing more.
  let closed = false;
  let started: readonly ActionPlan[] = [];
  let rejected: Answer[] = [];
  const results: Answer[] = [];
  // Staged answers outside `results`: a handoff's, or re-entries the batch superseded.
  let settled: Answer[] = [];
  const pending: unknown[] = [];

  async function* settleSuperseded(superseded: readonly ReentryEvent[]): AsyncGenerator<RuntimeEvent> {
    if (superseded.length === 0) {
      return;
    }

    const supersededResults = superseded.map(supersededReentry);
    answerAll(spine, supersededResults);
    settled = supersededResults;
    yield* noteRecords(ctx, await records?.flush('result')); // crash-matrix: superseded re-entry
  }

  // On recovery the fold reports intent-covered calls as outcome-unknown instead of never-started.
  async function* runCalls(batchPlans: readonly ActionPlan[]): AsyncGenerator<RuntimeEvent, ActionPlansOutcome> {
    const { intentSeq, covered } = stageBatchIntent(decision.id, batchPlans, (plan) => plan.action.id, (plan) => plan.executable.idempotent === true, records);
    const plans = intentSeq === undefined
      ? [...batchPlans]
      : batchPlans.map((plan) => (covered.has(plan.action.id) ? { ...plan, intentSeq } : plan));

    // Flushed even without an intent: the never-started verdict needs the decision on disk.
    yield* noteRecords(ctx, await records?.flush(batchReason(intentSeq))); // crash-matrix: intent flush

    started = plans;

    return yield* executeActionPlans({ plans, config, state, hooks, hookCtx, ctx, results, pending, ...sourceOf(resolveCtx) });
  }

  try {
    const batch = await resolveActionBatch(actions, iterationResolveCtx);
    rejected = batch.results;

    // Staged before its events, so a consumer that leaves at one leaves no rejection unstaged.
    answerAll(spine, batch.results);

    for (const event of batch.events) {
      yield event;
    }

    // A hook-raised pause or an executable's own `immediate` one needs someone to consent on resume.
    if (batch.kind === 'approval') {
      for (const plan of batch.gated) {
        const { name: actionName } = plan.action;

        // Mode is chosen at runtime, so the type system cannot require an immediate pause to have a consent gate.
        if (plan.executable.suspend?.approved === undefined && config.approval === undefined) {
          throw CoreErrors.SUSPEND_DIRECTIVE_INVALID.create(
            `Action "${actionName}" suspends with mode: 'immediate' but declares no suspend.approved() and the harness has no approval. ` +
            `An immediate-mode pause must have one of them to gate consent on resume.`,
            { actionName, mode: 'immediate' },
          );
        }
      }

      // Their answers land now, in the turn that ran them, not after however long a reviewer takes.
      const executed = yield* runCalls(batch.plans);
      yield* settleSuperseded(executed.suspended);

      closed = true;

      const calls = batch.gated.map(gatedCallOf);
      const names = calls.map((call) => `'${call.actionName}'`);
      const reason = calls.length === 1 ? `Action ${names[0]} awaits confirmation` : `Actions ${names.join(', ')} await confirmation`;
      const paused = pauseLoop({ reason, details: { mode: 'immediate', calls } }, ctx);
      yield paused.event;

      return { kind: 'done', result: { text: paused.text } };
    }

    if (batch.kind === 'defer') {
      const { name: actionName, input, id: actionId } = batch.plan.action;
      const { value } = batch.decision;

      // A defer body runs now, under an intent, so a crash before the pause lands folds to outcome-unknown.
      const intentSeq = batch.plan.executable.idempotent !== true
        ? records?.actionIntent(decision.id, [actionId])
        : undefined;

      yield* noteRecords(ctx, await records?.flush(batchReason(intentSeq))); // crash-matrix: defer

      const deferPlan = { ...batch.plan, intentSeq };
      // Not staged unless the handoff fails, so kept apart from the staged `results`.
      const handoff: Answer[] = [];
      started = [deferPlan];
      const deferred = yield* executeActionPlans({ plans: [deferPlan], config, state, hooks, hookCtx, ctx, results: handoff });
      const asks = deferred.suspended.map(rejectedDeferAsk);
      const deferredResults = [...handoff, ...asks.map((ask) => ask.result)];

      // A consumer that leaves at a warning gets the handoff answered as any call that may have run.
      for (const ask of asks) {
        yield eventsFor(ctx.executionId, ctx.producer).warning('deferSuspension', ask.message, { actionName: ask.actionName });
      }

      // A failed handoff body continues instead of suspending, so resume never fires for a call that never completed.
      if (deferredResults.some((result) => result.status === 'error')) {
        if (records && state.reduces && handoff[0]) {
          records.append({ ...answerBody(handoff[0]), sessionState: state.sessionState as JsonObject });
        }
        else {
          answerAll(spine, deferredResults);
        }

        settled = deferredResults;
        closed = true;
        yield* noteRecords(ctx, await records?.flush('result')); // crash-matrix: defer body failed

        return { kind: 'continue', pending };
      }

      // The gated call stays unanswered: its result arrives with the resume.
      closed = true;

      const paused = pauseLoop(
        { reason: `Human handoff required for '${actionName}'`, details: { mode: 'defer', actionId, actionName, actionInput: input, value } },
        ctx,
      );
      yield paused.event;

      return { kind: 'done', result: { text: paused.text } };
    }

    const executed = yield* runCalls(batch.plans);
    const [suspended, ...superseded] = executed.suspended;
    yield* settleSuperseded(superseded);

    closed = true;

    if (suspended) {
      const paused = pauseLoop(suspended, ctx);
      yield paused.event;

      return { kind: 'done', result: { text: paused.text } };
    }

    return { kind: 'continue', pending };
  }
  finally {
    // A throw or a teardown keeps the decision and answers what it left open; the turn's commit carries the answers.
    if (!closed) {
      answerAll(spine, unansweredCalls(actions, started, [...rejected, ...results, ...settled]));
    }
  }
}
