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
  ControlSuspendedEvent,
  Decision,
  ModelAsk,
  HookContext,
  ModelCallContext,
  AfterModelCallOutcome,
  TurnScope,
  TurnIdentity,
  RuntimeEvent,
  RuntimeError,
  RuntimeErrorKind,
  ExecutionContext,
  ModelCallInputSummary,
  SpineEntry,
  Steer,
  RequestNoticeDetails,
} from '../core/index.js';
import { RokeError, CoreErrors, eventsFor, toRuntimeError } from '../core/index.js';
import {
  createExecutable,
  holdUntilCommit,
  isContentEvent,
  repeatedActionId,
} from '../runtime/index.js';
import type { ExecutableContext, ExecutionOwner, Spine } from '../runtime/index.js';
import { hasHook, withCounters, registrationDetails, runHook, frozenView, readOnlyView } from './hook-runner.js';
import type { OnSources } from './hook-runner.js';
import { executeSeededActions } from './action-execution.js';
import type { ResolveContext } from './action-execution.js';
import { settleOutstandingCalls } from './recovery.js';
import { callModel, foldModelState, modelAsk, modelCallOwner, resolveExecutableSelection } from './model-call.js';
import type { ExecutableSelection, ModelCallOutcome } from './model-call.js';
import { runActionPhase, pauseLoop } from './action-phase.js';
import type { LoopInput, LoopResult } from './loop-types.js';
import { runCompactionStep } from './compaction-step.js';
import { answerAll, batchReason, liveSpineOf, noteRecords, sourceOf, stageBatchIntent } from './loop-utils.js';
import { steerOpening } from './session-hydration.js';

interface ModelCallHookOptions {
  hooks: OnSources;
  hookCtx: ModelCallContext;
  ctx: ExecutionContext;
  timeoutMs?: number;
}

async function* collectModelCallData(options: ModelCallHookOptions): AsyncGenerator<RuntimeEvent, unknown[]> {
  const { hooks, hookCtx, ctx, timeoutMs } = options;
  const outcomes = yield* runHook({ sources: hooks, point: 'beforeModelCall', ctx, timeoutMs, call: (hook) => hook(hookCtx) });
  const data: unknown[] = [];

  for (const outcome of outcomes) {
    const added = outcome.kind === 'ok' ? outcome.value?.data : undefined;

    if (!added || added.length === 0) {
      continue;
    }

    data.push(...added);
    yield eventsFor(ctx.executionId, { id: 'middleware:on', kind: 'middleware', name: 'on:beforeModelCall' }).progress('data injected', { ...registrationDetails(outcome.registration), count: added.length });
  }

  return data;
}

interface AfterModelCallOptions {
  hooks: OnSources;
  hookCtx: HookContext;
  ctx: ExecutionContext;
  timeoutMs?: number;
  outcome: () => AfterModelCallOutcome;
}

async function* observeModelCall(options: AfterModelCallOptions): AsyncGenerator<RuntimeEvent> {
  const { hooks, hookCtx, ctx, timeoutMs } = options;

  if (!hasHook(hooks, 'afterModelCall')) {
    return;
  }

  const outcome = options.outcome();

  yield* runHook({ sources: hooks, point: 'afterModelCall', ctx, timeoutMs, call: (hook) => hook(hookCtx, outcome) });
}

/** The one builder, so the loop's hooks, afterTurn and `eachEvent` cannot be told different ids or metadata. */
export function turnScope(session: TurnIdentity, ctx: Pick<ExecutionContext, 'executionId' | 'metadata' | 'signal'>): TurnScope {
  const { sessionId, ownerId, harnessId } = session;

  return {
    executionId: ctx.executionId,
    sessionId,
    ownerId,
    harnessId,
    metadata: ctx.metadata,
    signal: ctx.signal,
  };
}

function buildHookContext(input: LoopInput, spine: readonly SpineEntry[], ctx: ExecutionContext): HookContext {
  return withCounters({ ...turnScope(input.session, ctx), spine }, input.state.snapshot());
}

type Validation = { success: true; data: unknown } | { success: false; errorMessage: string };

function validateValue(value: unknown, schema: ZodType): Validation {
  const parsed = schema.safeParse(value);

  if (parsed.success) {
    return { success: true, data: parsed.data };
  }

  return { success: false, errorMessage: parsed.error.issues.map((issue) => `${issue.path.join('.')}: ${issue.message}`).join('; ') };
}

// A partial finish is never recorded and its `structured` is not the turn's, so it is not validated.
function structuredOf(decision: Decision, schema: ZodType | undefined): Validation | undefined {
  if (!schema || decision.kind !== 'finish' || decision.partial) {
    return undefined;
  }

  if (decision.structured === undefined) {
    return { success: false, errorMessage: 'No structured output found in the response' };
  }

  return validateValue(decision.structured, schema);
}

function isContextOverflowFailure(event: RuntimeEvent): boolean {
  return event.type === 'execution.failed' && event.error.code === CoreErrors.CONTEXT_OVERFLOW.code;
}

const PRESERVED_MODEL_FAILURE_CODES: ReadonlySet<string> = new Set([
  CoreErrors.CONTEXT_OVERFLOW.code,
  CoreErrors.CANCELLED.code,
  CoreErrors.DEADLINE_EXCEEDED.code,
  CoreErrors.MODEL_TIMEOUT.code,
]);

interface ModelCallFailure {
  readonly code: string;
  readonly kind: RuntimeErrorKind;
  readonly retryable: boolean;
  readonly clientMessage?: string;
}

// Codes outside the preserved set collapse to MODEL_REQUEST_FAILED so no adapter-internal code leaks.
function classifyModelCallFailure(outcome: ModelCallFailure): ModelCallFailure {
  if (PRESERVED_MODEL_FAILURE_CODES.has(outcome.code)) {
    return outcome;
  }

  return {
    code: CoreErrors.MODEL_REQUEST_FAILED.code,
    kind: CoreErrors.MODEL_REQUEST_FAILED.kind,
    retryable: false,
    clientMessage: CoreErrors.MODEL_REQUEST_FAILED.clientMessage,
  };
}

type OverflowDetectResult =
  | { overflow: false; outcome: ModelCallOutcome }
  | {
    overflow: true;
    outcome: ModelCallOutcome;
    overflowEvent: RuntimeEvent;
    /** Flushed before `overflowEvent` when the overflow cannot be compacted away, so the failure has its `execution.started`. */
    heldPrefix: readonly RuntimeEvent[];
  };

function heldPrefixOverflow(limit: number): RuntimeError {
  return toRuntimeError(CoreErrors.MODEL_REQUEST_FAILED.create(
    `Model call held more than ${limit} events before its first content`,
    { reason: 'held-prefix-limit', limit },
  ));
}

function failedOutcome(error: RuntimeError): ModelCallOutcome {
  return { ok: false, error, code: error.code, kind: error.kind, retryable: false, clientMessage: error.clientMessage, midStream: false };
}

// A discarded overflow attempt yields no events at all. An overflow is rejected before any
// generation, so holding the pre-content prefix is enough to discard it.
async function* streamCallDetectingOverflow(
  gen: AsyncGenerator<RuntimeEvent, ModelCallOutcome>,
  owner: ExecutionOwner,
): AsyncGenerator<RuntimeEvent, OverflowDetectResult> {
  const isCommit = (event: RuntimeEvent) => isContentEvent(event) && !isContextOverflowFailure(event);

  const held = yield* holdUntilCommit(gen, isCommit);

  // The call ends the turn, so it shows its start and failure, as under the retry; a model may hold
  // a limit's worth of events before its start, so one is built then.
  if (held.kind === 'overflowed') {
    const start = held.held.find((event) => event.type === 'execution.started' && event.executionId === owner.executionId)
      ?? eventsFor(owner.executionId, owner.producer).started();
    const error = heldPrefixOverflow(held.limit);

    yield start;
    yield eventsFor(start.executionId, start.producer).failed(error);

    return { overflow: false, outcome: failedOutcome(error) };
  }

  if (held.kind === 'committed') {
    return { overflow: false, outcome: held.returned };
  }

  const overflowEvent = held.held.find(isContextOverflowFailure);

  if (!overflowEvent) {
    yield* held.held;
    return { overflow: false, outcome: held.returned };
  }

  return {
    outcome: held.returned,
    overflow: true,
    overflowEvent,
    heldPrefix: held.held.filter((event) => event !== overflowEvent),
  };
}

/** After every result the turn owes its spine's last call, so the opening never splits a call from its answer. */
export function appendOpening(
  target: Pick<Spine, 'answer' | 'append'>,
  answers: LoopInput['answers'],
  opening: LoopInput['opening'],
): void {
  if (answers) {
    answerAll(target, answers);
  }

  if (opening) {
    target.append(opening);
  }
}

const LOOP_CLOSED = Symbol('loopClosed');

interface Deferred<T> {
  readonly resolve: (value: T) => void;
  readonly reject: (error: unknown) => void;
}

interface LoopStream {
  emit(event: RuntimeEvent): Promise<void>;
  emitAll(events: Iterable<RuntimeEvent>): Promise<void>;
  delegate<R>(source: AsyncGenerator<RuntimeEvent, R>): Promise<R>;
}

/**
 * Drives the loop body without wrapping every streamed model delta in an outer `async function*`
 * `yield*` suspension. While a sub-generator (e.g. `callModel`) is active, `next()` pulls from it
 * directly and passes non-terminal results straight through.
 */
export function driveLoopStream<R>(
  run: (stream: LoopStream) => Promise<R>,
  onEvent: (event: RuntimeEvent) => void,
): AsyncGenerator<RuntimeEvent, R> {
  const closedResult: IteratorReturnResult<R> = { done: true, value: undefined as unknown as R };
  const resolvedClosed: Promise<IteratorResult<RuntimeEvent, R>> = Promise.resolve(closedResult);
  let started = false;
  let closed = false;
  let activeDelegate: AsyncGenerator<RuntimeEvent, unknown> | undefined;
  let onDelegateDone: ((value: unknown) => void) | undefined;
  let onDelegateError: ((error: unknown) => void) | undefined;
  let pendingEmit: (Deferred<void> & { readonly event: RuntimeEvent }) | undefined;
  let resumeAfterYield: Deferred<void> | undefined;
  let waitingNext: Deferred<IteratorResult<RuntimeEvent, R>> | undefined;
  let doneResult: { readonly kind: 'value'; readonly value: R } | { readonly kind: 'error'; readonly error: unknown } | undefined;
  let pulling = false;
  let pendingNexts: Deferred<IteratorResult<RuntimeEvent, R>>[] | undefined;
  let driverDone: Promise<void> | undefined;
  let abortPromise: Promise<void> | undefined;

  function takeWaiting(): Deferred<IteratorResult<RuntimeEvent, R>> | undefined {
    const waiter = waitingNext;
    waitingNext = undefined;
    return waiter;
  }

  function clearDelegate(): void {
    activeDelegate = undefined;
    onDelegateDone = undefined;
    onDelegateError = undefined;
  }

  function onDelegateNext(result: IteratorResult<RuntimeEvent, unknown>): IteratorResult<RuntimeEvent, R> | Promise<IteratorResult<RuntimeEvent, R>> {
    if (closed) {
      return closedResult;
    }

    if (!result.done) {
      onEvent(result.value);
      return result as IteratorResult<RuntimeEvent, R>;
    }

    const finish = onDelegateDone;
    clearDelegate();
    finish?.(result.value);
    return pullAfterResume();
  }

  function onDelegateFail(error: unknown): IteratorResult<RuntimeEvent, R> | Promise<IteratorResult<RuntimeEvent, R>> {
    if (closed) {
      return closedResult;
    }

    const fail = onDelegateError;
    clearDelegate();
    fail?.(error);
    return pullAfterResume();
  }

  function pullAfterResume(): Promise<IteratorResult<RuntimeEvent, R>> {
    if (pendingEmit !== undefined) {
      const item = pendingEmit;
      pendingEmit = undefined;
      resumeAfterYield = { resolve: item.resolve, reject: item.reject };
      onEvent(item.event);
      return Promise.resolve({ done: false as const, value: item.event });
    }

    if (activeDelegate !== undefined) {
      return activeDelegate.next().then(onDelegateNext, onDelegateFail);
    }

    if (doneResult !== undefined) {
      const result = doneResult;
      doneResult = undefined;
      closed = true;
      return result.kind === 'value'
        ? Promise.resolve({ done: true as const, value: result.value })
        : Promise.reject(result.error);
    }

    return new Promise<IteratorResult<RuntimeEvent, R>>(function (resolve, reject) {
      waitingNext = { resolve, reject };
    });
  }

  const stream: LoopStream = {
    emit(event) {
      if (closed) {
        return Promise.reject(LOOP_CLOSED);
      }

      const waiter = takeWaiting();

      if (waiter !== undefined) {
        onEvent(event);
        waiter.resolve({ done: false, value: event });

        return new Promise<void>(function (resolve, reject) {
          resumeAfterYield = { resolve, reject };
        });
      }

      return new Promise<void>(function (resolve, reject) {
        pendingEmit = { event, resolve, reject };
      });
    },
    async emitAll(events) {
      for (const event of events) {
        await stream.emit(event);
      }
    },
    delegate<T>(source: AsyncGenerator<RuntimeEvent, T>): Promise<T> {
      if (closed) {
        source.return?.(undefined as never).catch(function () { });
        return Promise.reject(LOOP_CLOSED);
      }

      activeDelegate = source as AsyncGenerator<RuntimeEvent, unknown>;

      const promise = new Promise<T>(function (resolve, reject) {
        onDelegateDone = resolve as (value: unknown) => void;
        onDelegateError = reject;
      });

      const waiter = takeWaiting();

      if (waiter !== undefined) {
        activeDelegate.next().then(onDelegateNext, onDelegateFail).then(waiter.resolve, waiter.reject);
      }

      return promise;
    },
  };

  function start(): void {
    started = true;
    driverDone = run(stream).then(
      function (value) {
        if (closed) {
          return;
        }

        const waiter = takeWaiting();

        if (waiter !== undefined) {
          closed = true;
          waiter.resolve({ done: true, value });
        }
        else {
          doneResult = { kind: 'value', value };
        }
      },
      function (error: unknown) {
        if (error === LOOP_CLOSED || closed) {
          return;
        }

        const waiter = takeWaiting();

        if (waiter !== undefined) {
          closed = true;
          waiter.reject(error);
        }
        else {
          doneResult = { kind: 'error', error };
        }
      },
    );
  }

  function abortDriver(): Promise<void> {
    if (abortPromise !== undefined) {
      return abortPromise;
    }

    closed = true;
    doneResult = undefined;
    pulling = false;
    const queued = pendingNexts;
    pendingNexts = undefined;
    const delegate = activeDelegate;
    const delegateErr = onDelegateError;
    clearDelegate();
    takeWaiting()?.resolve(closedResult);

    if (queued !== undefined) {
      for (const waiter of queued) {
        waiter.resolve(closedResult);
      }
    }

    abortPromise = (async function () {
      let delegateReturnError: unknown;
      let hasDelegateReturnError = false;

      if (delegate) {
        try {
          await delegate.return?.(undefined as never);
        }
        catch (error) {
          delegateReturnError = error;
          hasDelegateReturnError = true;
        }
      }

      delegateErr?.(LOOP_CLOSED);

      if (pendingEmit !== undefined) {
        const reject = pendingEmit.reject;
        pendingEmit = undefined;
        reject(LOOP_CLOSED);
      }

      if (resumeAfterYield !== undefined) {
        const reject = resumeAfterYield.reject;
        resumeAfterYield = undefined;
        reject(LOOP_CLOSED);
      }

      await driverDone;

      if (hasDelegateReturnError) {
        throw delegateReturnError;
      }
    })();

    return abortPromise;
  }

  function pullOnce(): Promise<IteratorResult<RuntimeEvent, R>> {
    if (activeDelegate !== undefined) {
      return activeDelegate.next().then(onDelegateNext, onDelegateFail);
    }

    if (closed) {
      return resolvedClosed;
    }

    if (!started) {
      start();
    }
    else if (resumeAfterYield !== undefined) {
      const resume = resumeAfterYield.resolve;
      resumeAfterYield = undefined;
      resume();
    }

    return pullAfterResume();
  }

  function drainNext(): void {
    if (pendingNexts === undefined || pendingNexts.length === 0) {
      pulling = false;
      return;
    }

    const waiter = pendingNexts.shift()!;

    if (pendingNexts.length === 0) {
      pendingNexts = undefined;
    }

    pullOnce().then(
      function (result) {
        waiter.resolve(result);
        drainNext();
      },
      function (error: unknown) {
        waiter.reject(error);
        drainNext();
      },
    );
  }

  function onPullSettled(result: IteratorResult<RuntimeEvent, R>): IteratorResult<RuntimeEvent, R> {
    drainNext();
    return result;
  }

  function onPullRejected(error: unknown): never {
    drainNext();
    throw error;
  }

  const gen: AsyncGenerator<RuntimeEvent, R> = {
    next() {
      if (pulling) {
        return new Promise<IteratorResult<RuntimeEvent, R>>(function (resolve, reject) {
          (pendingNexts ??= []).push({ resolve, reject });
        });
      }

      if (closed) {
        return resolvedClosed;
      }

      pulling = true;

      return pullOnce().then(onPullSettled, onPullRejected);
    },
    async return(value?: R | PromiseLike<R>): Promise<IteratorResult<RuntimeEvent, R>> {
      if (started && (!closed || abortPromise !== undefined)) {
        await abortDriver();
      }

      closed = true;
      return { done: true, value: (await value) as R };
    },
    async throw(error?: unknown): Promise<IteratorResult<RuntimeEvent, R>> {
      if (closed) {
        if (abortPromise !== undefined) {
          await abortPromise;
        }

        throw error;
      }

      if (activeDelegate !== undefined && activeDelegate.throw) {
        return activeDelegate.throw(error).then(onDelegateNext, onDelegateFail);
      }

      if (resumeAfterYield !== undefined) {
        const reject = resumeAfterYield.reject;
        resumeAfterYield = undefined;
        reject(error);
        return pullAfterResume();
      }

      if (started) {
        await abortDriver();
      }

      closed = true;
      throw error;
    },
    [Symbol.asyncIterator]() {
      return gen;
    },
    async [Symbol.asyncDispose]() {
      await gen.return(undefined as unknown as R);
    },
  };

  return gen;
}

const NO_HIDDEN: ReadonlySet<string> = new Set();
const NO_INJECTED: readonly unknown[] = Object.freeze([]);

async function runLoopBody(input: LoopInput, ctx: ExecutableContext, stream: LoopStream): Promise<LoopResult> {
  const { model, registry, config, state, request } = input;
  const spine = liveSpineOf(input);
  const source = sourceOf(input);
  // Live: only a compaction rewrites it, and in place.
  const { entries } = spine;
  // One view for the turn: every hook reads the live entries through it, and none can write.
  const hookSpine = readOnlyView(entries);
  const hooks = input.on;
  const hasBeforeModelCall = hasHook(hooks, 'beforeModelCall');
  const hasBeforeExecutableSelection = hasHook(hooks, 'beforeExecutableSelection');
  const hasAfterModelCall = hasHook(hooks, 'afterModelCall');
  const hasActionHooks = hasHook(hooks, 'beforeActionExecution') || hasHook(hooks, 'afterActionExecution');

  const resolveCtx: ResolveContext = {
    registry, config, state, hooks,
    hookCtx: hasActionHooks ? buildHookContext(input, hookSpine, ctx) : undefined,
    ctx, ...source,
  };

  // Rebuilt from the spine at turn start and whenever compaction rewrites it; folded live between.
  let modelState: unknown;

  function rebuildModelState(): void {
    modelState = foldModelState(model, request, entries);
  }

  // Each entry the loop appends after a rebuild, folded as it lands, so live and rebuilt states agree.
  function folded(entry: SpineEntry): void {
    modelState = model.evolve(modelState, entry);
  }

  // Never persisted, and dropped at a suspend: an action's data lives only until the next model call.
  let carried: unknown[] = [];

  // An interrupted turn's unanswered calls settle before this turn's message is appended, so
  // their results land under the decision that made them.
  if (input.outstanding) {
    await stream.delegate(settleOutstandingCalls(input.outstanding, resolveCtx, carried));
  }

  async function consultCompaction(trigger: 'in-loop' | 'overflow'): Promise<boolean> {
    const snap = state.snapshot();
    const step = await runCompactionStep({
      ...source,
      model,
      state: modelState,
      trigger,
      tokenUsage: snap.tokenUsage,
      iteration: snap.iterations,
      request,
      signal: ctx.signal,
      timeoutMs: config.hookTimeoutMs,
      executionId: ctx.executionId,
      parentExecutionId: ctx.parentExecutionId,
    });

    await stream.emitAll(step.events);

    const applied = step.status === 'applied';

    if (applied) {
      rebuildModelState();
    }

    return applied;
  }

  let reentered: ControlSuspendedEvent | undefined;

  if (input.seededExecutions) {
    const seeded = input.seededExecutions;
    // The deferred action counts as an iteration, so its hooks see iterations >= 1 and the live action log.
    state.incrementIterations();

    if (hasActionHooks) {
      resolveCtx.hookCtx = buildHookContext(input, hookSpine, ctx);
    }

    // One batch, so one decision entry anchors every call and one intent covers the non-idempotent ones.
    const anchor = spine.open.get(seeded[0]!.actionId);
    const { intentSeq, covered } = stageBatchIntent(anchor, seeded, (entry) => entry.actionId, (entry) => registry.get(entry.actionName)?.idempotent === true, input.records);

    await stream.emitAll(noteRecords(ctx, await input.records?.flush(batchReason(intentSeq)))); // crash-matrix: resumed intent

    const coveredSeeded = intentSeq === undefined
      ? seeded
      : seeded.map((entry) => (covered.has(entry.actionId) ? { ...entry, intentSeq } : entry));
    const { suspended } = await stream.delegate(executeSeededActions(coveredSeeded, resolveCtx, carried));
    [reentered] = suspended;
  }

  appendOpening(spine, input.answers, input.opening);

  if (reentered) {
    const paused = pauseLoop(reentered, ctx);
    await stream.emit(paused.event);

    return { text: paused.text };
  }

  rebuildModelState();

  let firstCallMade = false;
  // The last structured-output failure, carried on every later ask until a finish validates.
  let validation: ModelAsk['validation'];
  // Taken before a batch, which they skip, and placed at the next boundary.
  let taken: readonly Steer[] = [];

  function placeSteers(steers: readonly Steer[]): void {
    for (const steer of steers) {
      folded(spine.append(steerOpening(steer)));
    }
  }

  try {
    while (true) {
      state.incrementIterations();

      // After the previous answers and before the next call, so an action and its answer are never split.
      if (model.compact) {
        await consultCompaction('in-loop');
      }

      // After compaction, so no steer is compacted in the boundary that took it; before action data and
      // the hooks, because a steer is spine. Placed before any event, so a turn left at a yield has them.
      if (taken.length > 0 || input.steering?.pending()) {
        const steers = input.steering?.pending() ? [...taken, ...input.steering.take()] : taken;
        taken = [];
        placeSteers(steers);

        for (const steer of steers) {
          await stream.emit(ctx.progress('steer taken', { requestId: steer.requestId } satisfies RequestNoticeDetails['steer taken']));
        }
      }

      let hookCtx = hasBeforeModelCall || hasBeforeExecutableSelection || hasAfterModelCall
        ? buildHookContext(input, hookSpine, ctx)
        : undefined;
      const fromActions = carried;

      if (fromActions.length > 0) {
        await stream.emit(ctx.progress('transient data injected', { count: fromActions.length }));
        carried = [];
      }

      let injected: readonly unknown[] = NO_INJECTED;

      if (hasBeforeModelCall) {
        const modelHookCtx: ModelCallContext = { ...hookCtx!, firstCallOfTurn: !firstCallMade, resumed: input.resumed === true };
        injected = await stream.delegate(collectModelCallData({ hooks, hookCtx: modelHookCtx, ctx, timeoutMs: config.hookTimeoutMs }));
      }

      // Built once, outside `askNow`, which runs again after an overflow's compaction.
      const data = fromActions.length === 0
        ? injected
        : injected.length === 0
          ? fromActions
          : [...fromActions, ...injected];

      let selection: ExecutableSelection;

      if (hasBeforeExecutableSelection) {
        selection = await stream.delegate(resolveExecutableSelection({
          hooks,
          registry,
          hookCtx: hookCtx!,
          ctx,
          timeoutMs: config.hookTimeoutMs,
        }));
      }
      else {
        const permitted = registry.getSpecs();
        selection = { specs: permitted, listed: permitted, hidden: NO_HIDDEN };
      }

      const iteration = state.iterations;

      // Built late so a retry after an overflow's compaction asks over the refolded state.
      function askNow(): ModelAsk {
        return modelAsk({
          state: modelState,
          records: input.records,
          executables: selection.specs,
          listedExecutables: selection.listed,
          data,
          iteration,
          outputSchema: input.outputSchema,
          validation,
        });
      }

      const callStart = Date.now();

      const makeCall = (ask: ModelAsk, callCtx?: ExecutionContext) => callModel({
        model,
        ask,
        entryCount: entries.length,
        ctx,
        retry: config.retry,
        modelTimeoutMs: config.modelTimeoutMs,
        hooks,
        callCtx,
      });

      let outcome: ModelCallOutcome;

      if (model.compact) {
        const callCtx = ctx.child();
        const attempt: OverflowDetectResult = await stream.delegate(streamCallDetectingOverflow(makeCall(askNow(), callCtx), modelCallOwner(callCtx)));

        if (!attempt.overflow) {
          outcome = attempt.outcome;
        }
        else {
          // Exactly one compaction-and-retry per overflow.
          const compacted = await consultCompaction('overflow');

          if (compacted) {
            outcome = await stream.delegate(makeCall(askNow()));
          }
          else {
            await stream.emitAll(attempt.heldPrefix);
            await stream.emit(attempt.overflowEvent);
            outcome = attempt.outcome;
          }
        }
      }
      else {
        outcome = await stream.delegate(makeCall(askNow()));
      }

      firstCallMade = true;

      if (!outcome.ok) {
        const failed = outcome;

        if (hasAfterModelCall) {
          await stream.delegate(observeModelCall({ hooks, hookCtx: hookCtx!, ctx, timeoutMs: config.hookTimeoutMs, outcome: () => ({ kind: 'failed', error: failed.error, durationMs: Date.now() - callStart }) }));
        }

        // Never return an earlier turn's reply here: under a failed outcome it would read as this turn's answer.
        const failure = classifyModelCallFailure(outcome);

        throw new RokeError('Model call failed', {
          code: failure.code,
          kind: failure.kind,
          retryable: failure.retryable,
          clientMessage: failure.clientMessage,
        });
      }

      const { decision, resolved, usage } = outcome;

      // The fold refuses a repeated action id; failing the turn here keeps the session usable.
      const repeated = repeatedActionId(spine.callIds, resolved.actions);

      if (repeated !== undefined) {
        const error = CoreErrors.MODEL_REQUEST_FAILED.create(`the model reused action id "${repeated}", which the session already holds`, { reason: 'duplicate-action-id', actionId: repeated });

        if (hasAfterModelCall) {
          await stream.delegate(observeModelCall({ hooks, hookCtx: hookCtx!, ctx, timeoutMs: config.hookTimeoutMs, outcome: () => ({ kind: 'failed', error: toRuntimeError(error), durationMs: Date.now() - callStart }) }));
        }

        throw error;
      }

      // A finish that fails the output schema is not kept, as a partial one is not. A decision the
      // writer refuses throws here, so it never reaches the log or the model state.
      const structured = structuredOf(decision, input.outputSchema);
      const partial = decision.kind === 'finish' && decision.partial === true;
      const recorded = structured?.success === false || partial ? undefined : spine.append(resolved);

      if (recorded) {
        folded(recorded);
      }

      if (hasAfterModelCall) {
        hookCtx = buildHookContext(input, hookSpine, ctx);

        await stream.delegate(observeModelCall({
          hooks,
          hookCtx,
          ctx,
          timeoutMs: config.hookTimeoutMs,
          outcome: () => ({
            kind: 'completed',
            ask: outcome.ask,
            decision: frozenView(decision),
            usage,
            durationMs: Date.now() - callStart,
          }),
        }));
      }

      if (decision.kind === 'finish') {
        const text = resolved.text ?? '';

        if (partial) {
          return { text, structured: input.outputSchema ? undefined : decision.structured };
        }

        if (!structured) {
          return { text, structured: decision.structured };
        }

        if (structured.success) {
          return { text, structured: structured.data };
        }

        const attemptNumber = state.iterations;
        await stream.emit(ctx.progress('structured output validation failed', { error: structured.errorMessage, attempt: attemptNumber }));
        validation = { attempt: attemptNumber, error: structured.errorMessage };
        continue;
      }

      if (hasActionHooks) {
        resolveCtx.hookCtx = hasAfterModelCall ? hookCtx! : buildHookContext(input, hookSpine, ctx);
      }
      // Held by the loop from the take, so a turn left on the skip's events still places them.
      taken = input.steering?.pending() ? input.steering.take() : [];
      const answeredFrom = entries.length;
      const actionPhase = await stream.delegate(runActionPhase({
        decision: recorded!,
        hidden: selection.hidden,
        resolveCtx,
        steers: taken,
      }));

      if (actionPhase.kind === 'done') {
        return actionPhase.result;
      }

      // Nothing compacts inside an action phase, so the answers it appended are the entries after its decision.
      for (let i = answeredFrom; i < entries.length; ++i) {
        folded(entries[i]!);
      }

      carried = actionPhase.pending;
    }
  }
  finally {
    // A turn left between a take and its boundary still saves the steers, so none settles without its
    // message. A consumer that left reads no `steer taken` for these: the commit's settlement says it.
    for (const steer of taken) {
      spine.append(steerOpening(steer));
    }
  }
}

export function createLoop(name: string, description?: string) {
  return createExecutable<LoopInput>({
    name,
    kind: 'turn',
    description,
    // The input is machinery (model, registry, record writer), so the started event carries only a count.
    // The opening is counted in: the loop appends it only after anything it settles first.
    announce: (input): ModelCallInputSummary => ({ kind: 'summary', entryCount: liveSpineOf(input).entries.length + (input.opening ? 1 : 0) }),
    stream(input: LoopInput, ctx: ExecutableContext): AsyncGenerator<RuntimeEvent, LoopResult> {
      return driveLoopStream(
        (stream) => runLoopBody(input, ctx, stream),
        (event) => input.state.observe(event, ctx),
      );
    },
  });
}
