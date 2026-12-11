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

import type { ApprovalConfig, JsonObject, JsonValue, Model, OnConfig, Middleware, GuardPolicy, Executable, TurnRequest, ExecutionContext, ProducerRef, RecordStore, RuntimeError, RuntimeEvent, SteeringSource, StoreCloseBound } from '../core/index.js';
import { CoreErrors, eventsFor, toRuntimeError } from '../core/index.js';
import type { ZodType } from 'zod';
import { SessionLog } from '../session/index.js';
import type { CommitPolicy } from '../session/index.js';
import { acceptedInput, assertOnConfigs, onConfigsOf, refusedTurn, streamTurn, ExecutableRegistry } from '../loop/index.js';
import type { Bounds, StreamingTurn, PipelineConfig, ResumeOptions, LoopConfig, HarnessExecutable, ExecutedAction } from '../loop/index.js';
import { lifecycle, timeout } from '../runtime/index.js';
import type { RetryConfig, SessionReducer, Scope, TokenBudgetConfig } from '../runtime/index.js';
import { createHarnessExecutable, newTurn, resumedTurn } from './as-executable.js';
import type { AsExecutableOptions } from './as-executable.js';
import { closeExtensions, findUnknownKey, isDetachment, openExtensions, outcomeEvent } from './extension.js';
import type { Extension, ExtensionOpening, ExtensionOutcome } from './extension.js';

const DEFAULT_LOOP_CONFIG: LoopConfig = {
  budget: {
    maxIterations: 25,
    maxDurationMs: 300000,
  },
  stuckDetection: {
    repeatThreshold: 5,
    errorThreshold: 3,
  },
};

const HARNESS_CONFIG_KEYS: { readonly [K in keyof HarnessConfig]-?: true } = {
  model: true,
  executables: true,
  loopConfig: true,
  approval: true,
  defaultHarnessId: true,
  defaultOwnerId: true,
  initialSessionState: true,
  sessionReducer: true,
  sessionStateSchema: true,
  on: true,
  middleware: true,
  guards: true,
  store: true,
  maxResidentSessions: true,
  commit: true,
  extensions: true,
  extensionTimeoutMs: true,
  closeTimeoutMs: true,
};

const LOOP_CONFIG_KEYS: { readonly [K in keyof Omit<LoopConfig, 'approval'>]-?: true } = {
  budget: true,
  stuckDetection: true,
  tokenBudget: true,
  retry: true,
  maxOutputBytes: true,
  actionTimeoutMs: true,
  modelTimeoutMs: true,
  hookTimeoutMs: true,
};

const BUDGET_KEYS: { readonly [K in keyof LoopConfig['budget']]-?: true } = { maxIterations: true, maxDurationMs: true };
const STUCK_DETECTION_KEYS: { readonly [K in keyof LoopConfig['stuckDetection']]-?: true } = { repeatThreshold: true, errorThreshold: true };
const TOKEN_BUDGET_KEYS: { readonly [K in keyof TokenBudgetConfig]-?: true } = { hardLimit: true, warnThreshold: true, countCacheTokens: true };
const RETRY_KEYS: { readonly [K in keyof RetryConfig]-?: true } = { maxRetries: true, baseDelayMs: true, maxDelayMs: true, jitter: true };

// The type's excess-property check only catches a fresh literal; a config assembled through a typed variable or a spread slips past it.
function refuseUnknownKey(position: string, value: object | undefined, known: object): void {
  if (!value) {
    return;
  }

  const key = findUnknownKey(value, known);

  if (key !== undefined) {
    throw new Error(`${position}.${key} is not read by openHarness; ${position} takes ${Object.keys(known).join(', ')}`);
  }
}

function assertKnownLoopConfigKeys(loopConfig: HarnessConfig['loopConfig']): void {
  if (loopConfig && Object.hasOwn(loopConfig, 'approval')) {
    throw new Error('loopConfig.approval is not read by openHarness; use the top-level approval field.');
  }

  refuseUnknownKey('loopConfig', loopConfig, LOOP_CONFIG_KEYS);
  refuseUnknownKey('loopConfig.budget', loopConfig?.budget, BUDGET_KEYS);
  refuseUnknownKey('loopConfig.stuckDetection', loopConfig?.stuckDetection, STUCK_DETECTION_KEYS);
  refuseUnknownKey('loopConfig.tokenBudget', loopConfig?.tokenBudget, TOKEN_BUDGET_KEYS);
  refuseUnknownKey('loopConfig.retry', loopConfig?.retry, RETRY_KEYS);
}

function refuseBound(field: string, value: unknown, expected: string): never {
  throw new RangeError(`Invalid harness ${field}: ${String(value)} (${expected})`);
}

function assertCount(field: string, value: number | undefined, least: number): void {
  if (value === undefined || !Number.isSafeInteger(value) || value < least) {
    refuseBound(field, value, `a whole number of at least ${least}`);
  }
}

function assertPositiveMs(field: string, value: number | undefined): void {
  if (value === undefined || !Number.isFinite(value) || value <= 0) {
    refuseBound(field, value, 'a finite number of milliseconds above 0');
  }
}

function assertNonNegativeMs(field: string, value: number | undefined): void {
  if (value === undefined || !Number.isFinite(value) || value < 0) {
    refuseBound(field, value, 'a finite number of milliseconds, 0 or more');
  }
}

// A guard compares against its bound, so NaN or undefined never trips it, and `mergeBounds`'s `Math.min` carries it into every delegate.
function assertLoopBounds(loopConfig: LoopConfig): void {
  const { budget, stuckDetection, tokenBudget, retry } = loopConfig;

  const counts: ReadonlyArray<readonly [string, number | undefined, number, boolean]> = [
    ['loopConfig.budget.maxIterations', budget.maxIterations, 1, true],
    ['loopConfig.stuckDetection.repeatThreshold', stuckDetection.repeatThreshold, 1, true],
    ['loopConfig.stuckDetection.errorThreshold', stuckDetection.errorThreshold, 1, true],
    ...(tokenBudget ? [
      ['loopConfig.tokenBudget.hardLimit', tokenBudget.hardLimit, 1, true] as const,
      ['loopConfig.tokenBudget.warnThreshold', tokenBudget.warnThreshold, 1, false] as const,
    ] : []),
    ...(retry ? [['loopConfig.retry.maxRetries', retry.maxRetries, 0, true] as const] : []),
    ['loopConfig.maxOutputBytes', loopConfig.maxOutputBytes, 1, false],
  ];

  for (const [field, value, least, required] of counts) {
    if (required || value !== undefined) {
      assertCount(field, value, least);
    }
  }

  assertPositiveMs('loopConfig.budget.maxDurationMs', budget.maxDurationMs);

  for (const field of ['actionTimeoutMs', 'modelTimeoutMs', 'hookTimeoutMs'] as const) {
    if (loopConfig[field] !== undefined) {
      assertPositiveMs(`loopConfig.${field}`, loopConfig[field]);
    }
  }

  if (retry) {
    for (const field of ['baseDelayMs', 'maxDelayMs'] as const) {
      if (retry[field] !== undefined) {
        assertNonNegativeMs(`loopConfig.retry.${field}`, retry[field]);
      }
    }
  }
}

function buildLoopConfig(config: HarnessConfig): LoopConfig {
  assertKnownLoopConfigKeys(config.loopConfig);

  const loopConfig = resolveLoopConfig(config);

  assertLoopBounds(loopConfig);

  return loopConfig;
}

function resolveLoopConfig(config: HarnessConfig): LoopConfig {
  return {
    budget: {
      ...DEFAULT_LOOP_CONFIG.budget,
      ...config.loopConfig?.budget,
    },
    stuckDetection: {
      ...DEFAULT_LOOP_CONFIG.stuckDetection,
      ...config.loopConfig?.stuckDetection,
    },
    tokenBudget: config.loopConfig?.tokenBudget,
    retry: config.loopConfig?.retry,
    maxOutputBytes: config.loopConfig?.maxOutputBytes,
    actionTimeoutMs: config.loopConfig?.actionTimeoutMs,
    modelTimeoutMs: config.loopConfig?.modelTimeoutMs,
    hookTimeoutMs: config.loopConfig?.hookTimeoutMs,
    approval: config.approval,
  };
}

function buildPipelineConfig(
  config: HarnessConfig,
  bounds: Bounds,
  sessionLog: SessionLog,
  registry: ExecutableRegistry,
): PipelineConfig {
  return {
    ...bounds,
    model: config.model,
    sessionLog,
    registry,
    defaultHarnessId: config.defaultHarnessId,
    defaultOwnerId: config.defaultOwnerId,
    initialSessionState: config.initialSessionState,
    sessionReducer: config.sessionReducer,
    sessionStateSchema: config.sessionStateSchema,
    outerMiddleware: config.middleware,
  };
}

export const HARNESS_REF: ProducerRef = { id: 'harness', kind: 'harness', name: 'harness' };

/**
 * Three groups. What the harness is: `model`, `executables`, and the session state (`initialSessionState`,
 * `sessionReducer`, `sessionStateSchema`). What it may do, its bounds: `loopConfig`, `approval`,
 * `guards`, and the gating points of `on` and of each opened extension's `on`
 * (`beforeExecutableSelection`, `beforeActionExecution`); every `asExecutable` delegate among `executables` runs under
 * these merged with its own, so it can only be narrower. Their other points and `middleware` are
 * this harness's own and do not reach a delegate. Where it lives: `store`, `commit`,
 * `maxResidentSessions`, `extensions`, the default ids, and the extension and close timeouts.
 */
export interface HarnessConfig<S extends RecordStore = RecordStore, TDetail extends JsonObject = JsonObject> {
  /** `TDetail` is the `detail` the model gives its decisions, and reaches the result of `turn`. */
  model: Model<TDetail>;
  /** What an action may name; a chat model shows them to its provider as tools. Every delegate among them (`asExecutable`) is bound to the harness's session log and bounds, so its branches land there and it is never looser than this harness. */
  executables?: Executable[];
  loopConfig?: Partial<Omit<LoopConfig, 'approval'>>;
  /** Required for a `suspend` raised by a `beforeActionExecution` hook to be approvable. */
  approval?: ApprovalConfig;
  defaultHarnessId?: string;
  defaultOwnerId?: string;
  /**
   * State the session keeps beside the model's, for hooks, guards and extensions (`ctx.sessionState`).
   * `sessionReducer` folds each `executed` action into it; it is committed with each turn, so it survives a
   * compaction that drops the messages it came from. `sessionStateSchema` checks it on save and restore.
   */
  initialSessionState?: Record<string, unknown>;
  sessionReducer?: SessionReducer<Record<string, unknown>, ExecutedAction>;
  sessionStateSchema?: ZodType;
  /** List entries fire in order, then each opened extension's, then any per-request `on`. */
  on?: OnConfig | readonly OnConfig[];
  middleware?: Middleware[];
  /** Every guard observes every event; the first to terminate ends the turn. */
  guards?: GuardPolicy[];
  /** Closed last, if it has `close`. */
  store: S;
  /** Past it the least recently used are dropped, at one read on their next turn. Set it above the turns you run at once. Default 1024. */
  maxResidentSessions?: number;
  /** Default `{ at: 'step' }`; set `turn` for a store with a network between the turn and its state. */
  commit?: CommitPolicy;
  /** Opened in parallel before the harness is returned, each contributing executables and, optionally, one `on` registration; closed in reverse order after the turns. */
  extensions?: readonly Extension[];
  /** Bound on each extension's `open` and on each `close`. Default 30 s. */
  extensionTimeoutMs?: number;
  /** Bound on each stage of `close()`: the drain, the unwind after the interrupt, and the store's close. Default 30 s. */
  closeTimeoutMs?: number;
}

export interface HarnessOpened {
  readonly executionId: string;
  readonly extensions: readonly ExtensionOutcome[];
  /** Empty means every extension opened and every executable registered; a caller wanting strict mode checks this and closes. */
  readonly errors: readonly RuntimeError[];
}

export type StoreClosed<S extends RecordStore> = S extends { close(...args: never[]): Promise<infer R> } ? R : undefined;

export interface HarnessClosed<S extends RecordStore = RecordStore> {
  /** True when every turn ended inside the drain bound without an interrupt. */
  readonly drained: boolean;
  readonly extensions: readonly ExtensionOutcome[];
  /** Absent when the store has no `close`, or its `close` threw or overran (then in `errors`). */
  readonly store: StoreClosed<S> | undefined;
  readonly errors: readonly RuntimeError[];
}

export interface Harness<S extends RecordStore = RecordStore, TDetail extends JsonObject = JsonObject> extends AsyncDisposable {
  readonly executionId: string;
  readonly opened: HarnessOpened;
  readonly loopConfig: Readonly<LoopConfig>;
  readonly log: SessionLog<S>;
  /** Aborts with `HARNESS_CLOSED` only when `close()` has to interrupt the turns; a close whose turns drained never aborts it. */
  readonly signal: AbortSignal;
  /** True once `close()` stops taking turns, at the end of its drain, drained or not. */
  readonly closed: boolean;
  /** The bound on each stage of `close()`, so a composition that drains part of the harness's work drains it as long. */
  readonly closeTimeoutMs: number;
  /**
   * A failure is a failed event and a failed result, never a rejection. Once `closed`, a turn is
   * refused with `HARNESS_CLOSED`; a refused request without a `sessionId` gets `''`.
   */
  turn: {
    <T>(request: TurnRequest & { outputSchema: ZodType<T> }): StreamingTurn<T, TDetail>;
    (request: TurnRequest): StreamingTurn<unknown, TDetail>;
  };
  resume: {
    <T>(sessionId: string, payload: unknown, options: { outputSchema: ZodType<T>; signal?: AbortSignal; metadata?: Readonly<Record<string, unknown>>; steering?: SteeringSource }): StreamingTurn<T, TDetail>;
    (sessionId: string, payload?: unknown, options?: ResumeOptions): StreamingTurn<unknown, TDetail>;
  };
  /**
   * The input a turn would open with: its JSON, having passed the model's `input`. Throws what a
   * turn would be refused with (`VALIDATION_FAILED`, `RECORD_TOO_LARGE`, `RECORD_TOO_DEEP`, `INPUT_SCHEMA_INVALID`).
   * For a layer that accepts a request before it runs one, as a host does before it admits; a
   * turn checks its own input, so a caller of `turn` needs none of this.
   */
  acceptedInput(input: unknown): JsonValue;
  /** Each call runs this harness inline as a branch of the parent's session, in the parent's log; a pause inside it pauses the parent. */
  asExecutable: <I = unknown>(options: AsExecutableOptions<I>) => HarnessExecutable<I>;
  /** Replays every event emitted so far, synchronously, then follows. A listener that throws is dropped. */
  observe(listener: (event: RuntimeEvent) => void): () => void;
  /** Idempotent: a second call returns the first promise. Never rejects. */
  close(): Promise<HarnessClosed<S>>;
  [Symbol.asyncDispose](): Promise<void>;
}

const DEFAULT_EXTENSION_TIMEOUT_MS = 30_000;
const DEFAULT_CLOSE_TIMEOUT_MS = 30_000;
// The turns' scope is closed by hand only once it is empty, so this exit is never read as a cause.
const TURNS_ENDED = { ok: true, value: undefined, suppressed: [] } as const;

function assertUniqueExtensionNames(extensions: readonly Extension[]): void {
  const seen = new Set<string>();

  for (const extension of extensions) {
    if (seen.has(extension.name)) {
      throw CoreErrors.VALIDATION_FAILED.create(`Extension name collision: '${extension.name}' is declared twice`, { extension: extension.name });
    }

    seen.add(extension.name);
  }
}

async function settlesWithin(pending: () => Promise<void>, ms: number): Promise<boolean> {
  try {
    await timeout(pending, ms, { reason: CoreErrors.CANCELLED.code });
    return true;
  }
  catch {
    return false;
  }
}

function harnessClosedError(): RuntimeError {
  return toRuntimeError(CoreErrors.HARNESS_CLOSED.create('The harness is closed'));
}

function unwindExceeded(timeoutMs: number): RuntimeError {
  return toRuntimeError(CoreErrors.DEADLINE_EXCEEDED.create(`Turns did not unwind within ${timeoutMs}ms of the interrupt`, { timeoutMs }));
}

type StoreCloseOutcome =
  | { readonly kind: 'closed'; readonly report: unknown }
  | { readonly kind: 'failed'; readonly error: RuntimeError }
  | { readonly kind: 'detached'; readonly error: RuntimeError };

// A store that ignores its signal is left running, never waited on.
async function closeStore(close: (bound: StoreCloseBound) => Promise<unknown>, timeoutMs: number): Promise<StoreCloseOutcome> {
  try {
    const report = await timeout(function (bounded) {
      return close({ timeoutMs, signal: bounded });
    }, timeoutMs, { reason: CoreErrors.DEADLINE_EXCEEDED.code });

    return { kind: 'closed', report };
  }
  catch (error) {
    return { kind: isDetachment(error) ? 'detached' : 'failed', error: toRuntimeError(error) };
  }
}

interface RefusedExecutable {
  readonly extension: string;
  readonly executableName: string;
  readonly code: RuntimeError['code'];
}

// A name already taken is never shadowed.
function register(registry: ExecutableRegistry, extension: Extension, executable: Executable): RuntimeError | undefined {
  const details = { extension: extension.name, executableName: executable.name };

  if (registry.has(executable.name)) {
    return toRuntimeError(CoreErrors.VALIDATION_FAILED.create(`Executable name collision: '${executable.name}' from extension '${extension.name}' is already registered`, details));
  }

  // A contributed executable is wire data to the harness: one that breaks a registry invariant is refused, not thrown.
  try {
    registry.add([executable]);
    return undefined;
  }
  catch (error) {
    return toRuntimeError(error);
  }
}

function registerContributions(registry: ExecutableRegistry, openings: readonly ExtensionOpening[]): { readonly registry: ExecutableRegistry; readonly errors: readonly RuntimeError[]; readonly refused: readonly RefusedExecutable[] } {
  const errors: RuntimeError[] = [];
  const refused: RefusedExecutable[] = [];

  for (const { extension, executables, errors: own } of openings) {
    errors.push(...own);

    for (const executable of executables) {
      const failure = register(registry, extension, executable);

      if (failure) {
        errors.push(failure);
        refused.push({ extension: extension.name, executableName: executable.name, code: failure.code });
      }
    }
  }

  return { registry, errors, refused };
}

// Declaration order, so each extension's registration fires after the harness's own and before the next extension's.
function contributedOn(openings: readonly ExtensionOpening[]): readonly OnConfig[] {
  return openings.flatMap(function (opening) { return opening.on ? [opening.on] : []; });
}

interface Opened {
  readonly pipeline: PipelineConfig;
  readonly turns: Scope;
  readonly report: HarnessOpened;
}

interface Ended {
  readonly drained: boolean;
  readonly extensions: readonly ExtensionOutcome[];
  readonly store: unknown;
  readonly errors: readonly RuntimeError[];
}

/**
 * What happens to the harness is an event (`observe`) and a typed report, never a throw. It rejects
 * only for the consumer's own literals, before anything opens, or for a throw binding the executables, after
 * closing the extensions that opened.
 */
export async function openHarness<S extends RecordStore = RecordStore, TDetail extends JsonObject = JsonObject>(config: HarnessConfig<S, TDetail>): Promise<Harness<S, TDetail>> {
  const { store, maxResidentSessions, commit, extensions = [], extensionTimeoutMs = DEFAULT_EXTENSION_TIMEOUT_MS, closeTimeoutMs = DEFAULT_CLOSE_TIMEOUT_MS } = config;

  refuseUnknownKey('config', config, HARNESS_CONFIG_KEYS);
  assertOnConfigs(config.on, 'on');
  if (config.extensionTimeoutMs !== undefined) {
    assertPositiveMs('extensionTimeoutMs', config.extensionTimeoutMs);
  }
  if (config.closeTimeoutMs !== undefined) {
    assertPositiveMs('closeTimeoutMs', config.closeTimeoutMs);
  }
  assertUniqueExtensionNames(extensions);
  const registry = new ExecutableRegistry(config.executables ?? []);
  const loopConfig = buildLoopConfig(config);

  const executionId = crypto.randomUUID();
  const log = new SessionLog(store, { maxResidentSessions, commit });
  const events: RuntimeEvent[] = [];
  const listeners = new Set<(event: RuntimeEvent) => void>();
  const emit = eventsFor(executionId, HARNESS_REF);
  let opened: Opened | undefined;
  let ended: Ended | undefined;
  let refusing = false;
  let requestClose!: () => void;
  const closeRequested = new Promise<void>(function (resolve) {
    requestClose = resolve;
  });
  let resolveOpen!: () => void;
  let rejectOpen!: (error: unknown) => void;
  const openSettled = new Promise<void>(function (resolve, reject) {
    resolveOpen = resolve;
    rejectOpen = reject;
  });

  async function* body(_ctx: ExecutionContext, scope: Scope): AsyncGenerator<RuntimeEvent, { readonly drained: boolean; readonly errors: readonly RuntimeError[] }> {
    const turns = scope.child();
    const openings = await openExtensions(extensions, extensionTimeoutMs, scope.signal);

    for (const { outcome } of openings) {
      const { message, details } = outcomeEvent(outcome, extensionTimeoutMs);
      yield emit.progress(message, details);
    }

    const openedExtensions = openings.filter(function (opening) { return opening.resolved; }).map(function (opening) { return opening.extension; });
    let errors: readonly RuntimeError[];
    let pipeline: PipelineConfig;

    // A throw here rejects the open, so no `close()` would ever reach what already opened.
    try {
      const registered = registerContributions(registry, openings);
      errors = registered.errors;

      for (const { extension, executableName, code } of registered.refused) {
        yield emit.progress('executable refused', { extension, executableName, code });
      }

      // Built only once the extensions open, so a contributed gate binds every delegate too.
      const bounds: Bounds = { loopConfig, guards: config.guards, on: [...onConfigsOf(config.on), ...contributedOn(openings)] };
      pipeline = buildPipelineConfig(config, bounds, log, registry.bindDelegates(log, bounds));
    }
    catch (error) {
      for await (const outcome of closeExtensions(openedExtensions, extensionTimeoutMs)) {
        const { message, details } = outcomeEvent(outcome, extensionTimeoutMs);
        yield emit.progress(message, details);
      }

      rejectOpen(error);
      throw error;
    }

    opened = {
      pipeline,
      turns,
      report: { executionId, extensions: openings.map(function (opening) { return opening.outcome; }), errors },
    };
    yield emit.progress('harness opened', { executables: registry.size, errors: errors.length });
    resolveOpen();

    await closeRequested;

    const closeErrors: RuntimeError[] = [];
    yield emit.progress('draining', { inFlight: turns.openChildren() });
    await settlesWithin(function () { return turns.drained(); }, closeTimeoutMs);
    // Counted after the flag is set, so a turn that opened as the drain settled is interrupted, not run past the extensions' close.
    refusing = true;
    const drained = turns.openChildren() === 0;

    if (!drained) {
      yield emit.progress('interrupting', { inFlight: turns.openChildren() });
      turns.interrupt(CoreErrors.HARNESS_CLOSED.code);

      if (!await settlesWithin(function () { return turns.drained(); }, closeTimeoutMs)) {
        yield emit.progress('close unwind exceeded', { timeoutMs: closeTimeoutMs });
        closeErrors.push(unwindExceeded(closeTimeoutMs));
      }
    }

    // A turn that would not stop is left for the root's close to abandon at the finalizer budget.
    if (turns.openChildren() === 0) {
      await turns.close(TURNS_ENDED);
    }

    const closedExtensions: ExtensionOutcome[] = [];

    for await (const outcome of closeExtensions(openedExtensions, extensionTimeoutMs)) {
      const { message, details } = outcomeEvent(outcome, extensionTimeoutMs);
      closedExtensions.push(outcome);
      yield emit.progress(message, details);

      if (outcome.kind === 'failed' || outcome.kind === 'detached') {
        closeErrors.push(outcome.error);
      }
    }

    let storeReport: unknown;

    if (store.close) {
      const outcome = await closeStore(store.close.bind(store), closeTimeoutMs);

      switch (outcome.kind) {
        case 'closed':
          storeReport = outcome.report;
          yield emit.progress('store closed');
          break;
        case 'failed':
          closeErrors.push(outcome.error);
          yield emit.progress('store close failed', { code: outcome.error.code, error: outcome.error.message });
          break;
        case 'detached':
          closeErrors.push(outcome.error);
          yield emit.progress('store detached', { timeoutMs: closeTimeoutMs });
          break;
      }
    }

    ended = { drained, extensions: closedExtensions, store: storeReport, errors: closeErrors };
    return { drained, errors: [...closeErrors] };
  }

  const publishQueue: RuntimeEvent[] = [];
  let publishing = false;
  let runFailure: RuntimeError | undefined;

  function deliver(listener: (event: RuntimeEvent) => void, event: RuntimeEvent): boolean {
    try {
      listener(event);
      return true;
    }
    catch (error) {
      listeners.delete(listener);
      publish(emit.progress('observer dropped', { error: toRuntimeError(error).message }));
      return false;
    }
  }

  function publish(event: RuntimeEvent): void {
    publishQueue.push(event);

    if (publishing) {
      return;
    }

    publishing = true;

    try {
      while (publishQueue.length > 0) {
        const next = publishQueue.shift()!;
        events.push(next);

        for (const listener of [...listeners]) {
          deliver(listener, next);
        }
      }
    }
    finally {
      publishing = false;
    }
  }

  const input = { extensions: extensions.map(function (extension) { return extension.name; }) };

  const run = (async function () {
    for await (const event of lifecycle(HARNESS_REF, { executionId }, body, { input })) {
      if (event.type === 'execution.failed' && event.executionId === executionId) {
        runFailure = event.error;
      }

      publish(event);
    }

    // A no-op once open: the body reaches its terminal only through `close()`.
    rejectOpen(new Error('The harness ended before it opened'));
  })();

  await openSettled;
  const { pipeline, turns, report } = opened!;
  const withinTurns = { within: turns };

  async function closeOnce(): Promise<HarnessClosed<S>> {
    requestClose();
    await run;

    if (!ended) {
      return {
        drained: false,
        extensions: [],
        store: undefined as StoreClosed<S> | undefined,
        errors: runFailure ? [runFailure] : [],
      };
    }

    return { ...ended, store: ended.store as StoreClosed<S> | undefined };
  }

  let closing: Promise<HarnessClosed<S>> | undefined;

  const harness: Harness<S> = {
    executionId,
    opened: report,
    loopConfig,
    log,
    signal: turns.signal,
    closeTimeoutMs,
    get closed(): boolean {
      return refusing;
    },
    turn(request: TurnRequest): StreamingTurn {
      if (refusing) {
        return refusedTurn(request.sessionId ?? '', harnessClosedError());
      }

      return streamTurn(pipeline, newTurn(request), withinTurns);
    },
    resume(sessionId: string, payload?: unknown, options?: ResumeOptions): StreamingTurn {
      if (refusing) {
        return refusedTurn(sessionId, harnessClosedError());
      }

      return streamTurn(pipeline, resumedTurn(sessionId, payload, options), withinTurns);
    },
    acceptedInput(value: unknown): JsonValue {
      return acceptedInput(pipeline.model, value);
    },
    asExecutable<I>(options: AsExecutableOptions<I>): HarnessExecutable<I> {
      return createHarnessExecutable(pipeline, options);
    },
    observe(listener: (event: RuntimeEvent) => void): () => void {
      for (let i = 0; i < events.length; ++i) {
        if (!deliver(listener, events[i]!)) {
          return function () { };
        }
      }

      listeners.add(listener);
      return function () {
        listeners.delete(listener);
      };
    },
    close(): Promise<HarnessClosed<S>> {
      closing ??= closeOnce();
      return closing;
    },
    async [Symbol.asyncDispose](): Promise<void> {
      await harness.close();
    },
  };

  // The pipeline is typed for any model; the `detail` a turn folds is this model's, so it narrows here.
  return harness as Harness<S, TDetail>;
}
