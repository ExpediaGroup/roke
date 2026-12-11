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
  TurnResult,
  CommitPosition,
  RunMetadata,
  SpineEntry,
  RuntimeEvent,
  RuntimeError,
  ControlTerminatedEvent,
  ControlSuspendedEvent,
  EventBuilders,
  PauseMetadata,
  ExecutionContext,
  ProducerRef,
  GuardPolicy,
  StopReason,
  CompactionTrigger,
  Decision,
  JsonObject,
  Middleware,
  Process,
  RequestNoticeDetails,
  SettlementTrim,
  TurnScope,
} from '../core/index.js';
import { RokeError, classifyAbort, CoreErrors, eventsFor, isTerminalOf, rootExecutionIdOf, THINKING_DETAIL_KEY, toRuntimeError } from '../core/index.js';
import type { Invocation, InvocationBounds, PendingHalt, Scope, SettledRequest } from '../runtime/index.js';
import {
  withPolicies,
  iterationLimit,
  durationLimit,
  consecutiveErrors,
  repeatedPattern,
  tokenBudget,
  composeMiddleware,
  refusedResult,
  withInvocationStream,
} from '../runtime/index.js';
import { afterTurnScope, runAfterTurn } from './after-turn.js';
import type { AfterTurnRun } from './after-turn.js';
import { appendOpening, createLoop, turnScope } from './turn-loop.js';
import { runCompactionStep } from './compaction-step.js';
import { foldModelState } from './model-call.js';
import type { LoopConfig, LoopResult } from './loop-types.js';
import { displayText } from './loop-utils.js';
import { assertOnConfigs, hasHook, onConfigsOf, registrationDetails, registrationsOf } from './hook-runner.js';
import type { OnSources } from './hook-runner.js';
import type { ExchangeStart, PipelineConfig, InvocationContext, SessionEntry, TurnAdmission } from './session-hydration.js';
import { acceptedInput, claimPause, hydrateSession, openingOf, openSession, ownOpeningAt, steersInExchange, validateSessionState } from './session-hydration.js';
import { stopReasonOf } from './decision.js';
import { outcomeUnknown } from './answer.js';
import { isOwnedModelEvent } from './turn-answer.js';
import { createTerminationTracker } from './termination-tracker.js';
import type { TerminationResult } from './termination-tracker.js';
import type { AppendedRecords, InboxSteering, OpenSession, RequestSettlement, SessionWriter } from '../session/index.js';

export type { PipelineConfig, InvocationContext, SessionEntry, ResumeOptions } from './session-hydration.js';
export { acceptedInput, hydrateSession, openSession } from './session-hydration.js';
export { classifyTermination, createTerminationTracker } from './termination-tracker.js';

/** The producer of every terminal the pipeline synthesizes, the host's included. */
export const ORCH_REF: ProducerRef = { id: 'turn:orchestrator', kind: 'turn', name: 'orchestrator' };

// Hydration and compaction events are built before the loop's execution exists; the stream rebinds them.
const UNBOUND_EXECUTION_ID = '';

/** What the turn's own machinery emits speaks for the turn, so inside a delegate it names the turn's parent. */
function orchestratorRef(parentExecutionId: string | undefined): ProducerRef {
  return { ...ORCH_REF, ...(parentExecutionId === undefined ? {} : { parentExecutionId }) };
}

const EMPTY_USAGE = {
  inputTokens: 0,
  outputTokens: 0,
  totalTokens: 0,
  cacheReadInputTokens: 0,
  cacheWriteInputTokens: 0,
} as const;

/** `signal` reaches the model so a summarizer can cancel its own in-flight call, not just be abandoned. */
export async function compact(
  config: PipelineConfig,
  invCtx: InvocationContext,
  trigger: CompactionTrigger = 'turn-entry',
  signal?: AbortSignal,
): Promise<{ events: RuntimeEvent[]; invCtx: InvocationContext }> {
  const { model } = config;

  if (!model.compact) {
    return { events: [], invCtx };
  }

  const result = await runCompactionStep({
    records: invCtx.open.writer(),
    model,
    state: foldModelState(model, invCtx.request, invCtx.entries),
    trigger,
    tokenUsage: invCtx.session.lastTokenUsage ?? EMPTY_USAGE,
    iteration: 0,
    request: invCtx.request,
    signal,
    timeoutMs: config.loopConfig.hookTimeoutMs,
    parentExecutionId: invCtx.parentExecutionId,
  });

  return { events: result.events, invCtx };
}

function buildRunMetadata(invCtx: InvocationContext): RunMetadata {
  const snap = invCtx.state.snapshot();

  return {
    iterations: snap.iterations,
    elapsedMs: snap.elapsedMs,
    actionLog: snap.actionLog,
    tokenUsage: snap.tokenUsage,
  };
}

export function suspendedOf(build: EventBuilders, pause: Exclude<PauseMetadata, { reason: 'budget_exhausted' }>): ControlSuspendedEvent {
  if (pause.reason === 'immediate') {
    return build.suspended(pause.terminationMessage, { mode: 'immediate', calls: pause.calls });
  }

  const { actionId, actionName, actionInput, value, state } = pause;

  return build.suspended(pause.terminationMessage, { mode: pause.reason, actionId, actionName, actionInput, value, state });
}

/** Ends a new turn against a paused session before any model call: its unanswered action would reach the model. */
function buildPausedSessionEvent(pauseMetadata: PauseMetadata, parentExecutionId: string | undefined): ControlTerminatedEvent | ControlSuspendedEvent {
  const build = eventsFor(crypto.randomUUID(), orchestratorRef(parentExecutionId));

  switch (pauseMetadata.reason) {
    case 'immediate':
    case 'defer':
    case 'reenter':
      return suspendedOf(build, pauseMetadata);
    case 'budget_exhausted':
      return build.terminated('paused-session', {
        // Echo the originating code; fall back only for sessions paused before it was stored.
        code: pauseMetadata.code ?? CoreErrors.ITERATION_LIMIT.code,
        message: pauseMetadata.terminationMessage,
        kind: 'failure',
      });
    default: {
      const _exhaustive: never = pauseMetadata;
      throw new Error(`Unhandled pause reason: ${(_exhaustive as { reason: string }).reason}`);
    }
  }
}

function inboxOf(invCtx: InvocationContext): InboxSteering {
  invCtx.inbox ??= invCtx.open.steering(invCtx.admission?.requestId, () => steersInExchange(invCtx.entries));

  return invCtx.inbox;
}

/**
 * Nothing the loop settles has to land first, so the opening and a resume's answers go in before
 * the turn's first event: a consumer that leaves at it still commits them.
 */
function opensBeforeLoop(invCtx: InvocationContext): boolean {
  return !invCtx.outstanding && !invCtx.seededExecutions;
}

/**
 * An action phase answers every call it leaves open, and a turn left before it settled them is no
 * different: an opening between a call and its answer would split the exchange, which the fold refuses.
 */
function answerLeftCalls(writer: SessionWriter, answers: InvocationContext['answers']): void {
  const final = writer.final()!;

  for (const action of final.actions!) {
    if (writer.open.get(action.id) !== final.id) {
      continue;
    }

    const decided = answers?.find((answer) => answer.actionId === action.id);
    writer.answer(decided ?? outcomeUnknown(action.id, action.name, TURN_LEFT_CAUSE));
  }
}

/** A turn left before the loop settled what it owed first answers what it left open, then appends its opening at the commit. */
function appendUnopened(invCtx: InvocationContext): void {
  const { openingBody } = invCtx;

  if (opensBeforeLoop(invCtx) || !openingBody || ownOpeningAt(invCtx.entries, invCtx.heldSeq) !== -1) {
    return;
  }

  const execution = invCtx.open.actionExecution().kind;

  // A paused session registers no commit, and an opening here would split the paused exchange.
  if (execution === 'awaiting-resume') {
    return;
  }

  const writer = invCtx.open.writer();

  if (execution === 'outstanding') {
    answerLeftCalls(writer, invCtx.answers);
  }

  writer.append(openingBody);
}

function buildLoopInput(config: PipelineConfig, invCtx: InvocationContext) {
  const records = invCtx.open.writer();
  const deferred = !opensBeforeLoop(invCtx);

  return {
    model: config.model,
    registry: config.registry,
    config: config.loopConfig,
    state: invCtx.state,
    session: invCtx.session,
    outputSchema: invCtx.outputSchema,
    on: onConfigsOf(config.on, invCtx.requestOn),
    resumed: invCtx.opening === 'resumed',
    seededExecutions: invCtx.seededExecutions,
    outstanding: invCtx.outstanding,
    records,
    answers: deferred ? invCtx.answers : undefined,
    opening: deferred ? invCtx.openingBody : undefined,
    request: invCtx.request,
    steering: invCtx.steering ?? inboxOf(invCtx),
  };
}

function buildGuards(loopConfig: LoopConfig): GuardPolicy[] {
  const guards: GuardPolicy[] = [
    iterationLimit(loopConfig.budget.maxIterations),
    durationLimit(loopConfig.budget.maxDurationMs),
    consecutiveErrors(loopConfig.stuckDetection.errorThreshold),
    repeatedPattern(loopConfig.stuckDetection.repeatThreshold),
  ];

  if (loopConfig.tokenBudget) {
    guards.push(tokenBudget(loopConfig.tokenBudget.hardLimit, loopConfig.tokenBudget.warnThreshold, loopConfig.tokenBudget.countCacheTokens));
  }

  return guards;
}

function guardMiddleware(guards: GuardPolicy[]): Middleware {
  return function (next: Process): Process {
    return function (input: unknown, ctx: ExecutionContext): AsyncIterable<RuntimeEvent> {
      return withPolicies((scoped) => next(input, scoped), guards, ctx);
    };
  };
}

function eachEventMiddleware(sources: OnSources, scope: TurnScope): Middleware {
  const registrations = registrationsOf(sources).filter((registration) => registration.on.eachEvent);

  return function (next: Process): Process {
    return async function* (input: unknown, ctx: ExecutionContext): AsyncIterable<RuntimeEvent> {
      for await (const event of next(input, ctx)) {
        for (const registration of registrations) {
          try { registration.on.eachEvent!(event, scope); }
          catch (error) {
            yield eventsFor(ctx.executionId, { id: 'middleware:on', kind: 'middleware', name: 'on:eachEvent' }).progress('hook error', { hookPoint: 'eachEvent', error: error instanceof Error ? error.message : String(error), ...registrationDetails(registration) });
          }
        }

        yield event;
      }
    };
  };
}

function preparePersistence(config: PipelineConfig, invCtx: InvocationContext): void {
  const snap = invCtx.state.snapshot();
  const sessionState = snap.sessionState as Record<string, unknown>;

  if (config.sessionStateSchema) {
    validateSessionState(config.sessionStateSchema, sessionState, invCtx.session.sessionId, 'save');
  }
  else {
    try {
      JSON.stringify(sessionState);
    }
    catch {
      throw new Error(
        `sessionState is not JSON-serializable for session ${invCtx.session.sessionId}`,
      );
    }
  }

  invCtx.session.sessionState = sessionState;
  invCtx.session.lastTokenUsage = snap.tokenUsage;
}

const ENDED_BEFORE_TERMINAL = 'The turn ended before its terminal event';
export const TURN_LEFT_CAUSE = 'the turn ended before this call was settled';

/** A turn the gate never saw end still settles its request, so it is not run again behind the caller's back. */
function endedEarly(invCtx: InvocationContext): TurnResult {
  return {
    sessionId: invCtx.session.sessionId,
    text: '',
    outcome: 'failure',
    metadata: buildRunMetadata(invCtx),
    terminationReason: ENDED_BEFORE_TERMINAL,
  };
}

/**
 * Taken this run, or by a dead attempt whose message the exchange holds: neither alone is enough,
 * since an in-loop compaction can drop a taken steer's message and only the spine remembers an
 * earlier attempt's. Settled with the carrying turn's result.
 */
function absorbedSteers(invCtx: InvocationContext, result: TurnResult): RequestSettlement[] {
  return inboxOf(invCtx).absorbed().map((steer) => ({ ...steer, result }));
}

/**
 * Asked at the save, which stages in the same tick: a halt that named a request nothing admitted
 * settles it on the open's cursor, so the turn running for it finds it settled here.
 */
function settledWhileRunning(invCtx: InvocationContext): SettledRequest | undefined {
  const known = invCtx.admission ? invCtx.open.request(invCtx.admission.requestId) : undefined;

  return known?.kind === 'settled' ? known.request : undefined;
}

/**
 * A turn that runs for a request settles it, and every steer it absorbed, in the same transaction
 * as the save; one whose request was settled while it ran commits its entries and state, settles
 * nothing more, and keeps no pause it took, since its request already ended.
 */
export async function finalizeInvocation(config: PipelineConfig, invCtx: InvocationContext): Promise<AppendedRecords> {
  appendUnopened(invCtx);
  preparePersistence(config, invCtx);
  const result = invCtx.result ?? endedEarly(invCtx);
  const steers = absorbedSteers(invCtx, result);
  invCtx.settledSteers = steers;
  invCtx.settledUnder = settledWhileRunning(invCtx);

  if (invCtx.settledUnder) {
    invCtx.session.pauseMetadata = undefined;

    return invCtx.open.save(invCtx.session, { settle: undefined, steers });
  }

  invCtx.settlement ??= invCtx.admission ? { ...invCtx.admission, result } : undefined;

  return invCtx.open.save(invCtx.session, { settle: invCtx.settlement, steers });
}

export type CommitOutcome =
  | { readonly kind: 'committed'; readonly records: AppendedRecords }
  | { readonly kind: 'failed'; readonly error: unknown };

/** Saves the session once, now or as the invocation's fallback finalizer, whichever comes first. */
export type Commit = () => Promise<CommitOutcome>;

function registerCommit(config: PipelineConfig, invCtx: InvocationContext, inv: Invocation): Commit {
  let records: AppendedRecords | undefined;
  const settle = inv.defer(async function () {
    records = await finalizeInvocation(config, invCtx);
  });
  let outcome: Promise<CommitOutcome> | undefined;

  return function () {
    outcome ??= settle().then(function (failure): CommitOutcome {
      if (failure) {
        return { kind: 'failed', error: failure.error };
      }

      // Asked after the invocation closed, the finalizer has already run and reports nothing here;
      // whether it saved is whether it left records. One that threw was reported by the close itself,
      // on the run's terminal or to the consumer that left, so its error is not reported twice.
      return records ? { kind: 'committed', records } : { kind: 'failed', error: new Error('the invocation closed without committing the session') };
    });

    return outcome;
  };
}

/**
 * Holds the root's terminal until the session is saved, so a terminal on the stream means the turn
 * is durable. The request's result is committed from the same fold the caller's result comes from.
 * Hand-written rather than an async generator: every event of the turn passes it.
 */
function commitGate(commit: Commit, invCtx: InvocationContext, sharedFold?: InternalResultFold): Middleware {
  return function (next: Process): Process {
    return function (input: unknown, ctx: ExecutionContext): AsyncIterableIterator<RuntimeEvent> {
      const isRootTerminal = isTerminalOf(ctx.executionId);
      const fold = sharedFold ?? createInternalResultFold();
      let source: AsyncIterator<RuntimeEvent> | undefined;
      let held: RuntimeEvent | undefined;
      let tail: RuntimeEvent[] | undefined;
      let tailIndex = 0;
      let closed = false;

      async function commitAndFinish(): Promise<IteratorResult<RuntimeEvent>> {
        if (!held) {
          closed = true;
          return { done: true, value: undefined };
        }

        const terminal = held;
        held = undefined;
        const folded = sharedFold
          ? sharedFold.peekResult(terminal, invCtx.session.sessionId, buildRunMetadata(invCtx))
          : fold.result(invCtx.session.sessionId, buildRunMetadata(invCtx));

        // A cancelled request ran nothing, so the session keeps whatever pause it had.
        if (!invCtx.halted) {
          invCtx.session.pauseMetadata = folded.pauseMetadata;
        }

        invCtx.result = folded.result;

        if (invCtx.admission) {
          invCtx.settlement = { ...invCtx.admission, result: folded.result };
        }

        const build = eventsFor(ctx.executionId, orchestratorRef(ctx.parentExecutionId));
        const outcome = await commit();

        if (outcome.kind === 'failed') {
          closed = true;
          return { done: false, value: build.failed(toRuntimeError(outcome.error)) };
        }

        const { from, to, kinds, committed, pruned, trimmed } = outcome.records;
        const emitted: RuntimeEvent[] = [
          build.progress('session committed', { fromSeq: from, toSeq: to, records: kinds.length, slot: committed.slot, position: committed.position, ...(pruned ? { pruned } : {}), ...(trimmed ? { trimmed } : {}) }),
        ];

        // In the order the save wrote them; the save reports a trim only for the turn's own settlement.
        for (const steer of invCtx.settledSteers ?? []) {
          emitted.push(settledNotice(build, steer));
        }

        if (invCtx.settledUnder) {
          emitted.push(...endedAsSettled(build, invCtx.settledUnder));
        }
        else {
          if (invCtx.settlement) {
            emitted.push(settledNotice(build, invCtx.settlement, trimmed));
          }

          emitted.push(terminal);
        }

        tail = emitted;
        tailIndex = 1;

        return { done: false, value: emitted[0]! };
      }

      function onNext(result: IteratorResult<RuntimeEvent>): IteratorResult<RuntimeEvent> | Promise<IteratorResult<RuntimeEvent>> {
        if (result.done) {
          return commitAndFinish();
        }

        const event = result.value;

        if (isRootTerminal(event)) {
          if (!sharedFold) {
            fold.observe(event);
          }

          held = event;
          return source!.next().then(onNext);
        }

        fold.observe(event);

        if (sharedFold) {
          sharedFold.lastObserved = event;
        }

        return result;
      }

      return {
        next() {
          if (tail !== undefined) {
            if (tailIndex < tail.length) {
              return Promise.resolve({ done: false as const, value: tail[tailIndex++]! });
            }

            closed = true;
            return Promise.resolve({ done: true as const, value: undefined });
          }

          if (closed) {
            return Promise.resolve({ done: true as const, value: undefined });
          }

          if (!source) {
            source = next(input, ctx)[Symbol.asyncIterator]();
          }

          return source.next().then(onNext);
        },
        return(value?: unknown) {
          closed = true;
          return source?.return ? source.return(value) : Promise.resolve({ done: true as const, value });
        },
        throw(error?: unknown) {
          closed = true;
          return source?.throw ? source.throw(error) : Promise.reject(error);
        },
        [Symbol.asyncIterator]() {
          return this;
        },
      };
    };
  };
}

function settledNotice(build: EventBuilders, settlement: RequestSettlement, trimmed?: readonly SettlementTrim[]): RuntimeEvent {
  const { requestId, attempt, result } = settlement;
  const details: RequestNoticeDetails['request settled'] = { requestId, attempt, outcome: result.outcome, ...(trimmed ? { trimmed } : {}) };

  return build.progress('request settled', details);
}

/** The request's recorded outcome is the turn's, so the caller sees the settlement its log holds and not the run it discarded. */
function endedAsSettled(build: EventBuilders, settled: SettledRequest): [RuntimeEvent, RuntimeEvent] {
  const reason = settled.result?.terminationReason ?? 'Turn cancelled';
  return [
    build.progress('request settled while it ran', { requestId: settled.requestId, ...(settled.seq === undefined ? {} : { seq: settled.seq }) } satisfies RequestNoticeDetails['request settled while it ran']),
    build.failed(settled.result?.error ?? toRuntimeError(CoreErrors.CANCELLED.create(reason))),
  ];
}

// Each event is built as it is yielded, so its timestamp falls after whatever the commit gate did before it.
function syntheticTurn(events: ReadonlyArray<() => RuntimeEvent>): Process {
  return function () {
    return emitEvents(events);
  };
}

function settleSynthetic(invCtx: InvocationContext, loopCtx: ExecutionContext, commit: Commit | undefined, turn: Process): AsyncIterable<RuntimeEvent> {
  return (commit ? commitGate(commit, invCtx)(turn) : turn)(undefined, loopCtx);
}

/**
 * A request a halt covers ends cancelled through the commit gate, calling no model: the turn that
 * holds the claim after a fresh read settles it, whatever its host's mirror of the cut says.
 */
function settleCancelled(invCtx: InvocationContext, admission: TurnAdmission, halt: PendingHalt, loopCtx: ExecutionContext, commit: Commit): AsyncIterable<RuntimeEvent> {
  const build = eventsFor(loopCtx.executionId, orchestratorRef(loopCtx.parentExecutionId));
  const message = halt.reason === undefined ? 'Turn cancelled' : `Turn cancelled: ${halt.reason}`;
  const cancelled = syntheticTurn([
    () => build.started(),
    () => build.progress('request cancelled before it ran', { requestId: admission.requestId, seq: halt.seq, ...(halt.reason === undefined ? {} : { reason: halt.reason }) } satisfies RequestNoticeDetails['request cancelled before it ran']),
    () => build.failed(toRuntimeError(CoreErrors.CANCELLED.create(message))),
  ]);

  return settleSynthetic(invCtx, loopCtx, commit, cancelled);
}

/** A re-attempt an earlier attempt answered ends with that reply through the commit gate, calling no model. */
function settleAnswered(invCtx: InvocationContext, admission: TurnAdmission, answer: SpineEntry, loopCtx: ExecutionContext, commit: Commit | undefined): AsyncIterable<RuntimeEvent> {
  const build = eventsFor(loopCtx.executionId, orchestratorRef(loopCtx.parentExecutionId));
  const reply: LoopResult = { text: answer.text ?? '' };
  const answered = syntheticTurn([
    () => build.started(),
    () => build.progress('request answered earlier', { requestId: admission.requestId, attempt: admission.attempt } satisfies RequestNoticeDetails['request answered earlier']),
    () => build.completed(reply),
  ]);

  return settleSynthetic(invCtx, loopCtx, commit, answered);
}

function loopContext(invCtx: InvocationContext, signal: AbortSignal | undefined): ExecutionContext {
  return {
    executionId: crypto.randomUUID(),
    parentExecutionId: invCtx.parentExecutionId,
    metadata: invCtx.metadata,
    signal,
    sessionId: invCtx.session.sessionId,
    ownerId: invCtx.session.ownerId,
    harnessId: invCtx.session.harnessId,
  };
}

// Hand-written rather than an async generator: once the prefix drains, every token passes through untouched.
function splicePrefix(
  events: AsyncIterable<RuntimeEvent>,
  executionId: string,
  prefixEvents: readonly RuntimeEvent[],
): AsyncIterableIterator<RuntimeEvent> {
  const source = events[Symbol.asyncIterator]();
  let queued: RuntimeEvent[] | undefined;
  let queueIndex = 0;
  let spliced = false;
  let sourceDone = false;

  function onFirst(result: IteratorResult<RuntimeEvent>): IteratorResult<RuntimeEvent> {
    spliced = true;
    const prefix = prefixEvents.map((event) => rebound(event, executionId));

    if (result.done) {
      sourceDone = true;

      if (prefix.length === 0) {
        return result;
      }

      if (prefix.length > 1) {
        queued = prefix;
        queueIndex = 1;
      }

      return { done: false, value: prefix[0]! };
    }

    if (prefix.length === 0) {
      return result;
    }

    const event = result.value;
    const opensRoot = event.type === 'execution.started' && event.executionId === executionId;

    if (opensRoot) {
      queued = prefix;
      queueIndex = 0;
      return result;
    }

    queued = [...prefix, event];
    queueIndex = 1;
    return { done: false, value: queued[0]! };
  }

  return {
    next() {
      if (queued !== undefined) {
        if (queueIndex < queued.length) {
          const value = queued[queueIndex++]!;

          if (queueIndex === queued.length) {
            queued = undefined;
          }

          return Promise.resolve({ done: false as const, value });
        }

        queued = undefined;
      }

      if (sourceDone) {
        return Promise.resolve({ done: true as const, value: undefined });
      }

      return spliced ? source.next() : source.next().then(onFirst);
    },
    return(value?: unknown) {
      queued = undefined;
      spliced = true;
      sourceDone = true;
      return source.return ? source.return(value) : Promise.resolve({ done: true as const, value });
    },
    throw(error?: unknown) {
      queued = undefined;
      spliced = true;
      sourceDone = true;
      return source.throw
        ? source.throw(error)
        : (source.return ? source.return().then(function () { return Promise.reject(error); }) : Promise.reject(error));
    },
    [Symbol.asyncIterator]() {
      return this;
    },
  };
}

export function runStream(
  config: PipelineConfig,
  invCtx: InvocationContext,
  signal?: AbortSignal,
  prefixEvents?: RuntimeEvent[],
  commit?: Commit,
  sharedFold?: InternalResultFold,
): AsyncIterable<RuntimeEvent> {
  // Guard the primitive itself so its direct callers are safe; streamTurn short-circuits before compaction.
  if (invCtx.session.pauseMetadata) {
    return emitEvents([buildPausedSessionEvent(invCtx.session.pauseMetadata, invCtx.parentExecutionId)]);
  }

  // After the paused check, which opens nothing, and before anything is yielded.
  if (opensBeforeLoop(invCtx)) {
    appendOpening(invCtx.open.writer(), invCtx.answers, invCtx.openingBody);
  }

  const loopCtx = loopContext(invCtx, signal);

  if (signal?.aborted) {
    const { code: errorCode } = classifyAbort(signal.reason);
    const message = errorCode === CoreErrors.DEADLINE_EXCEEDED.code
      ? 'Pipeline deadline exceeded'
      : `Execution cancelled before start: ${String(signal.reason ?? 'no reason provided')}`;

    const failed = eventsFor(loopCtx.executionId, orchestratorRef(loopCtx.parentExecutionId)).failed({ code: errorCode, message, retryable: false, kind: 'interrupted', reason: errorCode, scope: 'all' });
    // The root never starts here, but what hydration and compaction did still reaches the stream, ahead of its terminal.
    const prefix = (prefixEvents ?? []).map((event) => () => rebound(event, loopCtx.executionId));

    return settleSynthetic(invCtx, loopCtx, commit, syntheticTurn([...prefix, () => failed]));
  }

  // An answer is found only for an admitted request, so both are set together.
  if (invCtx.answered && invCtx.admission) {
    return settleAnswered(invCtx, invCtx.admission, invCtx.answered, loopCtx, commit);
  }

  const turnExe = createLoop('turn');
  const input = buildLoopInput(config, invCtx);
  const guards = [...buildGuards(config.loopConfig), ...(config.guards ?? [])];

  const middlewares: Middleware[] = [guardMiddleware(guards)];

  // Outside the guards so a guard's own terminal is held too, inside the rest so outer
  // middleware and eachEvent see the terminal only after the commit.
  if (commit) {
    middlewares.push(commitGate(commit, invCtx, config.outerMiddleware?.length ? undefined : sharedFold));
  }

  if (config.outerMiddleware) {
    middlewares.push(...config.outerMiddleware);
  }

  if (hasHook(input.on, 'eachEvent')) {
    middlewares.push(eachEventMiddleware(input.on, turnScope(input.session, loopCtx)));
  }

  // Prefix events are yielded inside the composition so outerMiddleware and on.eachEvent see them too.
  // The prefix's executions descend from the root, so they follow its start; a root that
  // never starts still has its prefix ahead of its terminal.
  const baseProcess: Process = prefixEvents !== undefined && prefixEvents.length > 0
    ? function (li, lc) {
      return splicePrefix(turnExe.execute(li as ReturnType<typeof buildLoopInput>, lc), lc.executionId, prefixEvents);
    }
    : function (li, lc) {
      return turnExe.execute(li as ReturnType<typeof buildLoopInput>, lc);
    };

  return composeMiddleware(middlewares, baseProcess)(input, loopCtx);
}

function rebound(event: RuntimeEvent, executionId: string): RuntimeEvent {
  const bound = event.executionId === UNBOUND_EXECUTION_ID ? { ...event, executionId } : event;

  if (bound.producer.parentExecutionId !== UNBOUND_EXECUTION_ID) {
    return bound;
  }

  return { ...bound, producer: { ...bound.producer, parentExecutionId: executionId } };
}

/** The caller gates on the root's executionId: a nested delegate's loop is 'turn'-kind too. */
export function extractLoopResult(event: RuntimeEvent): LoopResult | undefined {
  if (event.producer.kind === 'turn' && event.type === 'execution.completed') {
    return event.result as LoopResult;
  }

  return undefined;
}

/** `result` takes the run's counters because they live on the invocation, not on the events. */
export interface ResultFold {
  observe(event: RuntimeEvent): void;
  /** Undefined until the turn's first turn event. */
  rootExecutionId(): string | undefined;
  result(sessionId: string, metadata: RunMetadata): { result: TurnResult; pauseMetadata: PauseMetadata | undefined };
}

type FoldedResult = ReturnType<ResultFold['result']>;

interface InternalResultFold extends ResultFold {
  lastObserved: RuntimeEvent | undefined;
  peekResult(terminal: RuntimeEvent, sessionId: string, metadata: RunMetadata): FoldedResult;
}

function createInternalResultFold(): InternalResultFold {
  let root: string | undefined;
  let finalText: string | undefined;
  // Cleared whenever a call starts or fails, so an earlier call's decision never stands in.
  let decided: { stopReason: StopReason; detail?: JsonObject } | undefined;
  let structured: unknown;
  const tracker = createTerminationTracker();
  let textParts: string[] | undefined;

  function buildResult(
    sessionId: string,
    metadata: RunMetadata,
    tracked: TerminationResult,
    textCandidate: string | undefined,
    structuredCandidate: unknown,
  ): FoldedResult {
    const { outcome, terminationReason, error, pauseMetadata } = tracked;
    let text = textCandidate ?? textParts?.join('') ?? '';

    // withPolicies swallows a suspend's execution.completed, so its text comes from the pause's display value.
    if (text === '' && outcome === 'suspended' && pauseMetadata && pauseMetadata.reason !== 'budget_exhausted') {
      text = displayText(pauseMetadata.reason === 'immediate' ? pauseMetadata.calls.map((call) => call.value) : [pauseMetadata.value]);
    }

    return {
      result: { sessionId, text, ...decided, outcome, metadata, terminationReason, error, structured: structuredCandidate },
      pauseMetadata,
    };
  }

  return {
    lastObserved: undefined,
    observe(event) {
      if (root === undefined && event.producer.kind === 'turn') {
        root = event.executionId;
      }

      if (isOwnedModelEvent(event, root)) {
        if (event.type === 'execution.partial') {
          if (finalText === undefined && typeof event.value === 'string' && event.details?.[THINKING_DETAIL_KEY] !== true) {
            (textParts ??= []).push(event.value);
          }

          // A model partial is never the root execution and never a control.terminated event.
          return;
        }
        else if (event.type === 'execution.completed') {
          const decision = event.result as Decision;

          decided = { stopReason: stopReasonOf(decision), detail: decision.detail };
        }
        else if (event.type === 'execution.started' || event.type === 'execution.failed') {
          decided = undefined;
        }
      }

      // Unlike its model calls above, a direct delegate's loop one hop away is not the root's result.
      if (event.executionId === root) {
        const loopResult = extractLoopResult(event);

        if (loopResult) {
          finalText = loopResult.text;
          textParts = undefined;
          if (loopResult.structured !== undefined) {
            structured = loopResult.structured;
          }
        }
      }

      tracker.observe(event);
    },
    rootExecutionId() {
      return root;
    },
    result(sessionId, metadata) {
      return buildResult(sessionId, metadata, tracker.result(), finalText, structured);
    },
    peekResult(terminal, sessionId, metadata) {
      const rootId = root ?? rootExecutionIdOf(terminal);
      let nextFinalText = finalText;
      let nextStructured = structured;

      if (terminal.executionId === rootId) {
        const loopResult = extractLoopResult(terminal);

        if (loopResult) {
          nextFinalText = loopResult.text;
          if (loopResult.structured !== undefined) {
            nextStructured = loopResult.structured;
          }
        }
      }

      return buildResult(sessionId, metadata, tracker.peek(terminal), nextFinalText, nextStructured);
    },
  };
}

export function createResultFold(): ResultFold {
  return createInternalResultFold();
}

/** `within` scopes the turn and its afterTurn execution (a root when unset); `boundaryMs` bounds each store boundary under a caller already gone, `finalizerBudgetMs` each finalizer and the wind-down. */
type EntryBounds = Partial<Pick<InvocationBounds, 'within' | 'boundaryMs' | 'finalizerBudgetMs'>>;

function invocationBounds(config: PipelineConfig, bounds: EntryBounds | undefined): InvocationBounds {
  return { deadlineMs: config.loopConfig.budget.maxDurationMs, reason: CoreErrors.DEADLINE_EXCEEDED.code, ...bounds };
}

type Opened =
  | { kind: 'paused'; invCtx: InvocationContext; pauseMetadata: PauseMetadata }
  | { kind: 'cancelled'; invCtx: InvocationContext; admission: TurnAdmission; halt: PendingHalt; commit: Commit }
  | { kind: 'ready'; invCtx: InvocationContext; prefixEvents: RuntimeEvent[]; commit: Commit };

/**
 * Every fallible hydration step runs before a resume's claim, and compaction after it: a compaction
 * is a write and a model call, and the claim is what admits the resume to make either, so a fenced
 * or lost claim consults no model and stages nothing. The gate commits first; the finalizer covers
 * an early exit.
 */
async function openInvocation(config: PipelineConfig, entry: SessionEntry, inv: Invocation): Promise<Opened> {
  assertOnConfigs(entry.mode === 'resume' ? entry.on : entry.request.on, 'on');
  // Accepted before the session is held: an input the model refuses opens and records nothing.
  const hydrationEntry = entry.mode === 'resume'
    ? { ...entry, signal: inv.signal }
    : { ...entry, request: { ...entry.request, input: acceptedInput(config.model, entry.request.input) } };
  const open = await holdSession(config, hydrationEntry, inv);
  const invCtx = await inv.boundary('during session hydration', () => hydrateSession(config, hydrationEntry, open));

  // Before the pause: a halt covers requests, and the pause stays for the resume that resolves it.
  // Before compaction: a model's compaction may call a model, and a cancelled request runs nothing.
  // A halt is read only for an admitted request, so both are set together.
  if (invCtx.halted && invCtx.admission) {
    return { kind: 'cancelled', invCtx, admission: invCtx.admission, halt: invCtx.halted, commit: registerCommit(config, invCtx, inv) };
  }

  if (entry.mode === 'new' && invCtx.session.pauseMetadata) {
    return { kind: 'paused', invCtx, pauseMetadata: invCtx.session.pauseMetadata };
  }

  // A resume re-attempted after its claim committed continues instead, with no pause to claim.
  if (hydrationEntry.mode === 'resume' && invCtx.opening === 'resumed') {
    await inv.boundary('claiming the pause', () => claimPause(config, hydrationEntry, invCtx));
  }

  const trigger = entry.mode === 'new' ? 'turn-entry' : 'resume';
  // Compaction has its own bound, which skips the model's compaction where a boundary would fail the turn.
  // Already aborted, a boundary runs it detached so the run reaches its cancelled-before-start path.
  const compacted = inv.signal.aborted
    ? await inv.boundary('during compaction', () => compact(config, invCtx, trigger, inv.signal))
    : await compact(config, invCtx, trigger, inv.signal);

  const commit = registerCommit(config, compacted.invCtx, inv);

  return { kind: 'ready', invCtx: compacted.invCtx, prefixEvents: [...compacted.invCtx.events, ...compacted.events], commit };
}

/**
 * Released after the commit (finalizers run LIFO). The release is deferred before the open starts,
 * so an open that lands after the close releases itself instead of holding the session for good.
 */
async function holdSession(config: PipelineConfig, entry: SessionEntry, inv: Invocation): Promise<OpenSession> {
  let held: OpenSession | undefined;
  let closed = false;

  inv.defer(async function () {
    closed = true;
    await held?.release();
  });

  return inv.boundary('during session hydration', async function () {
    const open = await openSession(config, entry);

    if (closed) {
      await open.release();
    }
    else {
      held = open;
    }

    return open;
  });
}

function entrySignal(entry: SessionEntry): AbortSignal | undefined {
  return entry.mode === 'new' ? entry.request.signal : entry.signal;
}

function parentOf(entry: SessionEntry): string | undefined {
  return entry.mode === 'new' ? entry.request.parentExecutionId : entry.parentExecutionId;
}

function afterTurnEvents(config: PipelineConfig, run: AfterTurnRun): AsyncIterable<RuntimeEvent> {
  const on = onConfigsOf(config.on, run.invCtx.requestOn);
  const source: Process = () => runAfterTurn(run);

  return (hasHook(on, 'eachEvent') ? eachEventMiddleware(on, afterTurnScope(run))(source) : source)(undefined, { executionId: run.executionId });
}

// The afterTurn hold is an empty scope closed by hand, so this exit is never read as a cause.
const AFTER_TURN_ENDED = { ok: true, value: undefined, suppressed: [] } as const;

const UNOPENED_METADATA: RunMetadata = { iterations: 0, elapsedMs: 0, actionLog: [] };

/** A settled turn's counters are the settlement's, so the caller's result and the stored one agree to the millisecond. */
function resultMetadata(invCtx: InvocationContext): RunMetadata {
  return invCtx.settlement?.result.metadata ?? buildRunMetadata(invCtx);
}

function requestedSessionId(entry: SessionEntry): string {
  return (entry.mode === 'new' ? entry.request.sessionId : entry.sessionId) ?? '';
}

async function* emitEvents<T>(items: ReadonlyArray<T | (() => T)>): AsyncGenerator<T> {
  for (const item of items) {
    yield typeof item === 'function' ? (item as () => T)() : item;
  }
}

/** A turn that could not open has no loop to speak for it, so it gets its own started and failed. */
function prepareFailure(error: RuntimeError, parentExecutionId: string | undefined): RuntimeEvent[] {
  const build = eventsFor(crypto.randomUUID(), orchestratorRef(parentExecutionId));

  return [build.started(), build.failed(error)];
}

function detachedFailure(rootExecutionId: string | undefined, error: RuntimeError, parentExecutionId: string | undefined): RuntimeEvent[] {
  if (rootExecutionId === undefined) {
    return prepareFailure(error, parentExecutionId);
  }

  return [eventsFor(rootExecutionId, orchestratorRef(parentExecutionId)).failed(error)];
}

/** A throw after the turn's terminal is reported, never a second terminal. */
function threwAfterTerminal(error: RuntimeError, parentExecutionId: string | undefined): RuntimeEvent {
  return eventsFor(crypto.randomUUID(), orchestratorRef(parentExecutionId)).progress('turn threw after its terminal event', { code: error.code, error: error.message });
}

function rootTerminalOf(rootExecutionId: string | undefined): ((event: RuntimeEvent) => boolean) | undefined {
  return rootExecutionId === undefined ? undefined : isTerminalOf(rootExecutionId);
}

/** Surfaced as a last event rather than replacing the primary error the consumer is about to receive. */
function finalizeFailed(failures: readonly RuntimeError[], parentExecutionId: string | undefined): RuntimeEvent {
  return eventsFor(crypto.randomUUID(), orchestratorRef(parentExecutionId)).progress('finalize failed after a primary stream error', { error: failures[0]!.message });
}

function stampSessionId(event: RuntimeEvent, sessionId: string): RuntimeEvent & { sessionId: string } {
  if (event.type === 'execution.partial' && event.details === undefined) {
    return { type: 'execution.partial', executionId: event.executionId, timestamp: event.timestamp, producer: event.producer, value: event.value, sessionId };
  }

  return { ...event, sessionId };
}

/** The only form a turn runs in: a caller that wants only the result drains `events` and awaits `result`. */
export interface StreamingTurn<T = unknown, TDetail extends JsonObject = JsonObject> {
  readonly events: AsyncGenerator<RuntimeEvent & { sessionId: string }>;
  /**
   * Settles once `events` is drained; a turn that could not open or commit resolves a failed result.
   * Rejects only when the consumer closed or threw into the stream before the turn finished.
   */
  readonly result: Promise<TurnResult<T, TDetail>>;
  /** `undefined` when the turn did not commit. Settles with `result`, before any afterTurn execution. */
  readonly committed: Promise<CommitPosition | undefined>;
}

/**
 * The fold observes each event as it is yielded, so stream and result cannot disagree. The session
 * id is stamped once, on the way out, so no layer below re-yields an event to add it.
 */
export function streamTurn(config: PipelineConfig, entry: SessionEntry, bounds?: EntryBounds): StreamingTurn {
  const fold = createInternalResultFold();
  let invCtx: InvocationContext | undefined;
  let opening: ExchangeStart | undefined;
  let commit: Commit | undefined;
  let afterTurnHold: Scope | undefined;
  let settle!: (result: TurnResult) => void;
  let fail!: (error: unknown) => void;
  const result = new Promise<TurnResult>(function (resolve, reject) {
    settle = resolve;
    fail = reject;
  });
  // The stream carries the same error first; a consumer that reads only `events` must not be told twice.
  result.catch(function () { });
  let markCommitted!: (position: CommitPosition | undefined) => void;
  const committed = new Promise<CommitPosition | undefined>(function (resolve) {
    markCommitted = resolve;
  });

  async function commitOutcome(): Promise<CommitOutcome | undefined> {
    return commit ? commit() : undefined;
  }

  async function invocation(inv: Invocation): Promise<AsyncIterable<RuntimeEvent>> {
    let opened: Opened;

    try {
      opened = await openInvocation(config, entry, inv);
    }
    catch (error) {
      return emitEvents(prepareFailure(toRuntimeError(error), parentOf(entry)));
    }

    invCtx = opened.invCtx;
    opening = openingOf(opened.invCtx);

    if (opened.kind === 'paused') {
      return emitEvents([buildPausedSessionEvent(opened.pauseMetadata, opened.invCtx.parentExecutionId)]);
    }

    commit = opened.commit;

    if (opened.kind === 'cancelled') {
      return settleCancelled(opened.invCtx, opened.admission, opened.halt, loopContext(opened.invCtx, inv.signal), opened.commit);
    }

    // Taken while the invocation still holds its place in `within`, so a drain of `within` never
    // reads empty between the turn and its afterTurn execution.
    if (bounds?.within && hasHook(onConfigsOf(config.on, opened.invCtx.requestOn), 'afterTurn')) {
      afterTurnHold = bounds.within.child({ signal: entrySignal(entry) });
    }

    return runStream(config, opened.invCtx, inv.signal, opened.prefixEvents, opened.commit, fold);
  }

  function events(): AsyncGenerator<RuntimeEvent & { sessionId: string }> {
    let sessionId = requestedSessionId(entry);
    let isRootTerminal: ((event: RuntimeEvent) => boolean) | undefined;
    let ended = false;
    let mainIter: AsyncIterator<RuntimeEvent> | undefined;
    let afterIter: AsyncIterator<RuntimeEvent> | undefined;
    let errorTail: Array<RuntimeEvent & { sessionId: string }> | undefined;
    let closed = false;
    let cleanedUp = false;

    function foldTurnResult(): TurnResult {
      return fold.result(sessionId, invCtx ? resultMetadata(invCtx) : UNOPENED_METADATA).result;
    }

    async function cleanup(): Promise<void> {
      if (cleanedUp) {
        return;
      }

      cleanedUp = true;
      // A no-op once the result has settled; otherwise the consumer left before the turn ended.
      fail(new RokeError('The stream was closed before the turn finished', { code: CoreErrors.CANCELLED.code, kind: 'interrupted' }));
      // Likewise: a turn that threw or was left may still have committed through its finalizer.
      const outcome = await commitOutcome();
      markCommitted(outcome?.kind === 'committed' ? outcome.records.committed : undefined);
      await afterTurnHold?.close(AFTER_TURN_ENDED);
    }

    async function closeAndFinish(value?: unknown): Promise<IteratorResult<RuntimeEvent & { sessionId: string }>> {
      closed = true;
      await cleanup();
      return { done: true, value };
    }

    function onSourceError(error: unknown): IteratorResult<RuntimeEvent & { sessionId: string }> {
      const failure = toRuntimeError(error);
      // A source that threw still ends the turn in its stream, never as a throw out of it.
      const tail = ended ? [threwAfterTerminal(failure, parentOf(entry))] : detachedFailure(fold.rootExecutionId(), failure, parentOf(entry));
      const stamped = tail.map(function (event) {
        fold.observe(event);
        return { ...event, sessionId };
      });

      errorTail = stamped.slice(1);
      return { done: false, value: stamped[0]! };
    }

    function onAfterNext(r: IteratorResult<RuntimeEvent>): IteratorResult<RuntimeEvent & { sessionId: string }> | Promise<IteratorResult<RuntimeEvent & { sessionId: string }>> {
      if (r.done) {
        afterIter = undefined;
        return closeAndFinish();
      }

      return { done: false, value: { ...r.value, sessionId } };
    }

    async function finishMain(): Promise<IteratorResult<RuntimeEvent & { sessionId: string }>> {
      mainIter = undefined;
      const turnResult = foldTurnResult();
      settle(turnResult);

      const outcome = await commitOutcome();
      markCommitted(outcome?.kind === 'committed' ? outcome.records.committed : undefined);

      if (!invCtx || outcome?.kind !== 'committed' || invCtx.halted) {
        return closeAndFinish();
      }

      // The turn is committed and its terminal event has gone out: afterTurn is its own execution from here.
      const on = onConfigsOf(config.on, invCtx.requestOn);

      if (!hasHook(on, 'afterTurn')) {
        return closeAndFinish();
      }

      afterIter = afterTurnEvents(config, { config, invCtx, opening, result: turnResult, committed: outcome.records.committed, turnExecutionId: fold.rootExecutionId(), executionId: crypto.randomUUID(), signal: afterTurnHold?.signal ?? entrySignal(entry) })[Symbol.asyncIterator]();
      return afterIter.next().then(onAfterNext, onSourceError);
    }

    function onMainNext(r: IteratorResult<RuntimeEvent>): IteratorResult<RuntimeEvent & { sessionId: string }> | Promise<IteratorResult<RuntimeEvent & { sessionId: string }>> {
      if (r.done) {
        return finishMain();
      }

      const event = r.value;

      if (invCtx !== undefined) {
        sessionId = invCtx.session.sessionId;
      }

      if (event !== fold.lastObserved) {
        fold.observe(event);
      }

      if (!ended) {
        isRootTerminal ??= rootTerminalOf(fold.rootExecutionId());
        ended = isRootTerminal?.(event) ?? false;
      }

      return { done: false, value: stampSessionId(event, sessionId) };
    }

    let closePromise: Promise<void> | undefined;

    function closeReturn(reportFailure: boolean): Promise<void> {
      if (closePromise !== undefined) {
        return closePromise;
      }

      closed = true;
      const active = afterIter ?? mainIter;
      afterIter = undefined;
      mainIter = undefined;

      closePromise = (async function () {
        try {
          await active?.return?.();
        }
        catch (error) {
          if (reportFailure) {
            // The consumer left (`return()` at a yield) and closing the turn failed: leaving never throws,
            // so the failure is the result's alone.
            fail(error);
          }
        }

        await cleanup();
      })();

      return closePromise;
    }

    const gen: AsyncGenerator<RuntimeEvent & { sessionId: string }> = {
      next() {
        if (errorTail !== undefined) {
          const nextEvent = errorTail.shift();

          if (nextEvent !== undefined) {
            return Promise.resolve({ done: false as const, value: nextEvent });
          }

          errorTail = undefined;
          settle(foldTurnResult());
          return closeAndFinish();
        }

        if (closed) {
          return Promise.resolve({ done: true as const, value: undefined });
        }

        if (afterIter !== undefined) {
          return afterIter.next().then(onAfterNext, onSourceError);
        }

        if (mainIter === undefined) {
          // A closed `within` takes no child: a turn asked for before it closed but first pulled after
          // ends as one the closed harness refused, never as a throw.
          const source = bounds?.within?.closed
            ? emitEvents(prepareFailure(toRuntimeError(CoreErrors.HARNESS_CLOSED.create('The harness is closed')), parentOf(entry)))
            : withInvocationStream(entrySignal(entry), invocationBounds(config, bounds), invocation, (failures) => finalizeFailed(failures, parentOf(entry)));
          mainIter = source[Symbol.asyncIterator]();
        }

        return mainIter.next().then(onMainNext, onSourceError);
      },
      async return(value?: unknown): Promise<IteratorResult<RuntimeEvent & { sessionId: string }>> {
        errorTail = undefined;

        if (!closed || closePromise !== undefined) {
          await closeReturn(true);
        }

        return { done: true, value };
      },
      async throw(error?: unknown): Promise<IteratorResult<RuntimeEvent & { sessionId: string }>> {
        errorTail = undefined;

        if (!closed || closePromise !== undefined) {
          fail(error);
          await closeReturn(false);
        }

        throw error;
      },
      [Symbol.asyncIterator]() {
        return gen;
      },
      async [Symbol.asyncDispose]() {
        await gen.return(undefined);
      },
    };

    return gen;
  }

  return { events: events(), result, committed };
}

export function refusedTurn(sessionId: string, error: RuntimeError): StreamingTurn {
  return {
    events: emitEvents(prepareFailure(error, undefined).map((event) => ({ ...event, sessionId }))),
    result: Promise.resolve(refusedResult(sessionId, error)),
    committed: Promise.resolve(undefined),
  };
}
