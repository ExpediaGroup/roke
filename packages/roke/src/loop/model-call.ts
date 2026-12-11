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
  ModelCallInputSummary,
  ModelAsk,
  Decision,
  JsonObject,
  Usage,
  Model,
  RuntimeError,
  SpineEntry,
  ExecutableSpec,
  HookContext,
  RuntimeEvent,
  RuntimeErrorKind,
  BeforeExecutableSelectionContext,
  TerminalEvent,
  ExecutionContext,
  TurnOpening,
} from '../core/index.js';
import { CoreErrors, classifyAbort, eventsFor, isTerminalEvent, toRuntimeError } from '../core/index.js';
import { callerIds, modelProducerRef, withModelRetry } from '../runtime/index.js';
import type { ExecutionOwner, RetryConfig, ExecutableContext } from '../runtime/index.js';
import type { SessionWriter } from '../session/index.js';
import { aroundLayers, composeAround } from './around-call.js';
import { checkBody, checkUsage, resolveDecision } from './decision.js';
import type { DecisionBody } from '../runtime/index.js';
import { runHook, succeeded } from './hook-runner.js';
import type { OnSources } from './hook-runner.js';
import type { ExecutableRegistry } from './executable-registry.js';
import { spineSearch } from './loop-utils.js';

// A plain loop, not `reduce`: this runs over the whole spine at every turn start.
export function foldModelState<S>(model: Pick<Model<JsonObject, S>, 'init' | 'evolve'>, request: TurnOpening, entries: readonly SpineEntry[]): S {
  let state = model.init(request);

  for (let i = 0; i < entries.length; ++i) {
    state = model.evolve(state, entries[i]!);
  }

  return state;
}

export interface ModelCallOptions {
  /** `decide` must end in one terminal under `ctx.executionId` whose result is a `Decision`; retry finds it by that id. */
  model: Model;
  ask: ModelAsk;
  entryCount: number;
  ctx: ExecutableContext;
  retry?: RetryConfig;
  modelTimeoutMs?: number;
  hooks?: OnSources;
  /** The call's own context, minted from `ctx` when absent; a caller that must speak for the call mints it, so it knows the call's owner. */
  callCtx?: ExecutionContext;
}

export type ModelCallOutcome =
  | { ok: true; decision: Decision; resolved: DecisionBody; usage?: Usage; ask: ModelAsk }
  | { ok: false; error: RuntimeError; code: string; kind: RuntimeErrorKind; retryable: boolean; clientMessage?: string; midStream: boolean };

export interface AskSource<S> {
  readonly state: S;
  readonly records?: SessionWriter;
  readonly executables: readonly ExecutableSpec[];
  /** Put on the ask as given, never copied. */
  readonly listedExecutables: readonly ExecutableSpec[];
  readonly data: readonly unknown[];
  readonly iteration: number;
  readonly outputSchema?: ZodType;
  readonly validation?: ModelAsk['validation'];
}

// Shared, so a session whose hooks return no data copies nothing per call.
const NO_DATA: readonly unknown[] = Object.freeze([]);

/**
 * Frozen, and nothing in it grows with the session: the spine and search are read only when the
 * model calls them, and `listedExecutables` is the source's array, so nothing grows with the executable count.
 */
export function modelAsk<S>(source: AskSource<S>): ModelAsk<S> {
  const { records, outputSchema, validation } = source;
  const executables = Object.isFrozen(source.executables) ? source.executables : [...source.executables];
  const data = source.data.length === 0 ? NO_DATA : [...source.data];

  if (!records) {
    return Object.freeze({
      state: source.state,
      executables,
      listedExecutables: source.listedExecutables,
      data,
      iteration: source.iteration,
      ...(outputSchema ? { outputSchema } : {}),
      ...(validation ? { validation } : {}),
    });
  }

  const writer = records;
  const search = spineSearch(writer);

  // The writer's live entries: every message the loop holds is already staged.
  function spine(): readonly SpineEntry[] {
    return writer.entries;
  }

  return Object.freeze({
    state: source.state,
    executables,
    listedExecutables: source.listedExecutables,
    data,
    iteration: source.iteration,
    ...(outputSchema ? { outputSchema } : {}),
    ...(validation ? { validation } : {}),
    spine,
    ...(search ? { search } : {}),
  });
}

function frozenAsked(ask: ModelAsk): ModelAsk {
  return Object.isFrozen(ask) ? ask : Object.freeze({ ...ask });
}

function isMidStreamWarning(event: RuntimeEvent): boolean {
  return event.type === 'control.warning' && event.guardName === 'modelRetry' && event.details?.midStream === true;
}

// Every buffer of the stream keeps each start, so a start carrying the transcript would copy the history per call.
// Hand-written rather than an async generator: once the start is rewritten, every token passes through untouched.
function tracedStart(
  events: AsyncIterable<RuntimeEvent>,
  executionId: string,
  input: ModelCallInputSummary,
): AsyncIterableIterator<RuntimeEvent> {
  const source = events[Symbol.asyncIterator]();
  let replaced = false;

  function rewrite(result: IteratorResult<RuntimeEvent>): IteratorResult<RuntimeEvent> {
    if (result.done) {
      return result;
    }

    const event = result.value;

    if (event.type === 'execution.started' && event.executionId === executionId) {
      replaced = true;
      return { done: false, value: { ...event, input } };
    }

    return result;
  }

  return {
    next() {
      return replaced ? source.next() : source.next().then(rewrite);
    },
    return(value?: unknown) {
      return source.return ? source.return(value) : Promise.resolve({ done: true as const, value });
    },
    throw(error?: unknown) {
      return source.throw ? source.throw(error) : Promise.reject(error);
    },
    [Symbol.asyncIterator]() {
      return this;
    },
  };
}

function mintActionId(): string {
  return crypto.randomUUID();
}

export function modelCallOwner(callCtx: Pick<ExecutionContext, 'executionId' | 'parentExecutionId'>): ExecutionOwner {
  return { executionId: callCtx.executionId, producer: modelProducerRef(callCtx) };
}

/** The result is read from the call's own terminal event only, so whatever a wrapper emitted is what the loop keeps. */
export function callModel(options: ModelCallOptions): AsyncGenerator<RuntimeEvent, ModelCallOutcome> {
  const { model, ask, entryCount, ctx, retry, modelTimeoutMs, hooks } = options;

  function abortedError(code: string, message: string): RuntimeError {
    return { code, message, kind: 'interrupted', reason: code, scope: 'local', retryable: false };
  }

  // One execution id across retries, so the wrapper, the model's `fetch`, and the consumer all see the same one.
  const callCtx = options.callCtx ?? ctx.child();
  const owner = modelCallOwner(callCtx);
  const input: ModelCallInputSummary = { kind: 'summary', entryCount };

  // The call's own lifecycle, never the loop's: a terminal under the loop's id would end the turn twice.
  if (modelTimeoutMs && ctx.signal?.aborted) {
    return (async function* (): AsyncGenerator<RuntimeEvent, ModelCallOutcome> {
      const reason = ctx.signal!.reason;
      const reasonStr = typeof reason === 'symbol' ? String(reason) : reason;
      const { code } = classifyAbort(reason);
      const error = abortedError(code, `Model call aborted before start: ${String(reasonStr ?? 'signal already aborted')}`);
      const emit = eventsFor(owner.executionId, owner.producer);
      yield emit.started(input);
      yield emit.failed(error);
      return { ok: false, error, code, kind: 'interrupted', retryable: false, midStream: false };
    })();
  }

  const foreign = callerIds(ctx);

  // withModelRetry's owned scope turns a throw, a missing terminal, or an interrupt into a terminal, so nothing throws out of this frame.
  let asked = ask;

  function attempts(called: ModelAsk): AsyncIterable<RuntimeEvent> {
    asked = frozenAsked(called);

    const events = withModelRetry(
      function (signal) {
        return model.decide(asked, { ...callCtx, signal });
      },
      retry,
      ctx,
      { owner, forbidden: foreign, timeout: modelTimeoutMs ? { ms: modelTimeoutMs, reason: CoreErrors.MODEL_TIMEOUT.code } : undefined },
    );

    return tracedStart(events, owner.executionId, input);
  }

  const run = composeAround(aroundLayers<ModelAsk>(hooks, 'aroundModelCall'), callCtx, attempts, { owner, forbidden: foreign, errorCtx: ctx, point: 'aroundModelCall' });
  let source: AsyncIterator<RuntimeEvent> | undefined;
  let midStream = false;
  let terminal: TerminalEvent | undefined;
  let resolved: DecisionBody | undefined;
  let closed = false;

  function buildOutcome(): ModelCallOutcome {
    if (terminal?.type === 'execution.completed' && resolved) {
      return { ok: true, decision: terminal.result as Decision, resolved, usage: terminal.metadata?.usage, ask: asked };
    }

    const error = terminal?.type === 'execution.failed'
      ? terminal.error
      : toRuntimeError(CoreErrors.UNHANDLED.create('Model call ended without a terminal event'));

    return {
      ok: false,
      error,
      code: error.code,
      kind: error.kind,
      retryable: error.retryable ?? false,
      clientMessage: error.clientMessage,
      midStream,
    };
  }

  function onNext(result: IteratorResult<RuntimeEvent>): IteratorResult<RuntimeEvent, ModelCallOutcome> {
    if (result.done) {
      closed = true;
      return { done: true, value: buildOutcome() };
    }

    let event = result.value;

    // Fast path for streaming deltas: never a mid-stream warning, completion, or terminal.
    if (event.type === 'execution.partial') {
      return result as IteratorResult<RuntimeEvent, ModelCallOutcome>;
    }

    midStream ||= isMidStreamWarning(event);

    if (event.type === 'execution.completed' && event.executionId === owner.executionId) {
      // Rewritten before it is yielded, so no consumer is told an unusable decision completed.
      try {
        const decision = event.result as Decision;
        resolved = resolveDecision(decision, mintActionId);
        checkBody(model.body, resolved.body);
        checkUsage(event.metadata?.usage);
      }
      catch (error) {
        event = eventsFor(owner.executionId, event.producer).failed(toRuntimeError(error));
      }
    }

    if (isTerminalEvent(event) && event.executionId === owner.executionId) {
      terminal = event;
    }

    return event === result.value ? (result as IteratorResult<RuntimeEvent, ModelCallOutcome>) : { done: false, value: event };
  }

  const gen: AsyncGenerator<RuntimeEvent, ModelCallOutcome> = {
    next() {
      if (closed) {
        return Promise.resolve({ done: true as const, value: buildOutcome() });
      }

      if (!source) {
        source = run(ask)[Symbol.asyncIterator]();
      }

      return source.next().then(onNext);
    },
    async return(value?: ModelCallOutcome | PromiseLike<ModelCallOutcome>): Promise<IteratorResult<RuntimeEvent, ModelCallOutcome>> {
      closed = true;
      await source?.return?.();
      return { done: true, value: (await value) as ModelCallOutcome };
    },
    async throw(error?: unknown): Promise<IteratorResult<RuntimeEvent, ModelCallOutcome>> {
      closed = true;
      await source?.return?.();
      throw error;
    },
    [Symbol.asyncIterator]() {
      return gen;
    },
    async [Symbol.asyncDispose]() {
      await gen.return(undefined as unknown as ModelCallOutcome);
    },
  };

  return gen;
}

export interface ExecutableSelectionOptions {
  hooks: OnSources;
  registry: ExecutableRegistry;
  hookCtx: HookContext;
  ctx: ExecutableContext;
  timeoutMs?: number;
}

export interface ExecutableSelection {
  /** A subset of `listed`, in its order. */
  specs: readonly ExecutableSpec[];
  /** The registry's frozen specs, every one, whatever the hooks chose; the array the hooks were handed. */
  listed: readonly ExecutableSpec[];
  /** Refused if the model calls one anyway. */
  hidden: ReadonlySet<string>;
}

/** Registrations' lists intersect; a failed registration is reported and ignored, and the others still apply. */
export async function* resolveExecutableSelection(options: ExecutableSelectionOptions): AsyncGenerator<RuntimeEvent, ExecutableSelection> {
  const { hooks, registry, hookCtx, ctx, timeoutMs } = options;
  const permitted = registry.getSpecs();
  const selectionCtx: BeforeExecutableSelectionContext = { ...hookCtx, executables: permitted };

  const outcomes = yield* runHook({ sources: hooks, point: 'beforeExecutableSelection', ctx, timeoutMs, call: (hook) => hook(selectionCtx) });
  const lists = succeeded(outcomes).flatMap((result) => result ? [new Set(result.executables.map((executable) => executable.name))] : []);

  if (lists.length === 0) {
    return { specs: permitted, listed: permitted, hidden: new Set() };
  }

  const specs = permitted.filter((spec) => lists.every((names) => names.has(spec.name)));
  const hidden = new Set(permitted.filter((spec) => !specs.includes(spec)).map((spec) => spec.name));

  yield ctx.progress('executables selected', { shown: specs.length, hidden: hidden.size });

  return { specs, listed: permitted, hidden };
}
