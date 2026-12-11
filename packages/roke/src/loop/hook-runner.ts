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

import type { ErrorCode, ExecutionContext, ExecutionProgressEvent, HookContext, OnConfig, RuntimeEvent, TurnIdentity } from '../core/index.js';
import { CoreErrors, eventsFor, isRokeError } from '../core/index.js';
import { timeout } from '../runtime/index.js';
import type { LoopStateSnapshot } from '../runtime/index.js';

export interface AttemptOptions {
  readonly timeoutMs?: number;
  readonly signal?: AbortSignal;
}

/** A hook's own throw propagates unchanged; an abort rejects with an interrupted `RokeError` carrying the classified code. */
export function attempt<T>(hook: (signal: AbortSignal) => Promise<T>, options: AttemptOptions): Promise<T> {
  const { timeoutMs, signal } = options;
  const ms = timeoutMs !== undefined && timeoutMs > 0 ? timeoutMs : undefined;

  return timeout(hook, ms, { signal, reason: CoreErrors.HOOK_TIMEOUT.code });
}

export function hookContext(signal: AbortSignal | undefined, session: TurnIdentity): ExecutionContext {
  const { sessionId, ownerId, harnessId } = session;

  return { executionId: crypto.randomUUID(), signal, sessionId, ownerId, harnessId };
}

function isCallAbort(error: unknown): boolean {
  return isRokeError(error) && error.kind === 'interrupted';
}

export interface HookError {
  readonly event: ExecutionProgressEvent;
  readonly code: ErrorCode;
  /** Unprefixed: the same string `event.details.error` carries. */
  readonly message: string;
  readonly cause: unknown;
}

export interface BuildHookErrorOptions {
  readonly extraDetails?: Record<string, unknown>;
}

/** The one hook-error builder; anything but an `attempt()` abort fails closed as `HOOK_ERROR`. */
export function buildHookError(
  ctx: ExecutionContext,
  hookPoint: string,
  error: unknown,
  options?: BuildHookErrorOptions,
): HookError {
  const { extraDetails } = options ?? {};
  const message = error instanceof Error ? error.message : String(error);

  let code: ErrorCode;
  let reason: 'timeout' | 'cancelled' | 'error';

  if (isCallAbort(error)) {
    code = (error as { code: ErrorCode }).code;
    reason = code === CoreErrors.HOOK_TIMEOUT.code ? 'timeout' : 'cancelled';
  }
  else {
    code = CoreErrors.HOOK_ERROR.code;
    reason = 'error';
  }

  const event = eventsFor(ctx.executionId, { id: 'middleware:on', kind: 'middleware', name: `on:${hookPoint}` }).progress('hook error', { hookPoint, code, reason, error: message, ...extraDetails });

  return { event, code, message, cause: error };
}

export type HookCall<T> =
  | { readonly kind: 'ok'; readonly value: T }
  | { readonly kind: 'failed'; readonly error: HookError };

export interface CallHookOptions extends BuildHookErrorOptions {
  readonly ctx: ExecutionContext;
  readonly point: string;
  readonly timeoutMs?: number;
}

/** The one boundary around a consumer callback: a throw or a timeout is a hook error the caller reads, never a throw out of it. */
export async function callHook<T>(hook: (signal: AbortSignal) => T | Promise<T>, options: CallHookOptions): Promise<HookCall<Awaited<T>>> {
  const { ctx, point, timeoutMs, extraDetails } = options;

  try {
    return { kind: 'ok', value: await attempt(async (signal) => hook(signal), { timeoutMs, signal: ctx.signal }) };
  }
  catch (error) {
    return { kind: 'failed', error: buildHookError(ctx, point, error, { extraDetails }) };
  }
}

/** Finite so a hook that never settles cannot hold a turn; `loopConfig.hookTimeoutMs` overrides it. */
export const DEFAULT_HOOK_TIMEOUT_MS = 10_000;

export type OnSources = OnConfig | readonly OnConfig[] | undefined;

export type HookPoint = Exclude<keyof OnConfig, 'name'>;

/** `index` is its place in harness-then-request order. */
export interface HookRegistration {
  readonly index: number;
  readonly name?: string;
  readonly on: OnConfig;
}

export type HookOutcome<T> =
  | { readonly kind: 'ok'; readonly registration: HookRegistration; readonly value: T }
  | { readonly kind: 'failed'; readonly registration: HookRegistration; readonly error: HookError };

/** In firing order: the harness's own, then the request's. */
export function onConfigsOf(...groups: readonly OnSources[]): readonly OnConfig[] {
  return groups.flatMap(function (group): readonly OnConfig[] {
    if (!group) {
      return [];
    }

    return Array.isArray(group) ? group : [group as OnConfig];
  });
}

export const ON_CONFIG_KEYS: { readonly [K in keyof OnConfig]-?: true } = {
  name: true,
  beforeModelCall: true,
  aroundModelCall: true,
  aroundActionCall: true,
  afterModelCall: true,
  beforeExecutableSelection: true,
  beforeActionExecution: true,
  afterActionExecution: true,
  afterTurn: true,
  eachEvent: true,
};

/**
 * Throws `VALIDATION_FAILED` for a registration with a key `OnConfig` lacks: a misspelt or retired
 * hook would never fire, and a gate that never fires looks like a working harness.
 */
export function assertOnConfigs(sources: OnSources, position: string): void {
  const configs = onConfigsOf(sources);

  for (const [index, on] of configs.entries()) {
    const key = Object.keys(on).find(function (candidate) { return !Object.hasOwn(ON_CONFIG_KEYS, candidate); });

    if (key === undefined) {
      continue;
    }

    const at = Array.isArray(sources) ? `${position}[${index}]` : position;

    throw CoreErrors.VALIDATION_FAILED.create(`${at}.${key} is not a hook; ${position} takes ${Object.keys(ON_CONFIG_KEYS).join(', ')}`, { position: at, key });
  }
}

export function registrationsOf(...groups: readonly OnSources[]): readonly HookRegistration[] {
  return onConfigsOf(...groups).map((on, index) => ({ index, name: on.name, on }));
}

export function hasHook(sources: OnSources, point: HookPoint): boolean {
  if (sources === undefined) {
    return false;
  }

  if (Array.isArray(sources)) {
    for (let i = 0; i < sources.length; ++i) {
      if ((sources[i] as OnConfig)[point] !== undefined) {
        return true;
      }
    }

    return false;
  }

  return (sources as OnConfig)[point] !== undefined;
}

export function registrationDetails(registration: HookRegistration): Record<string, unknown> {
  return registration.name === undefined
    ? { registration: registration.index }
    : { registration: registration.index, name: registration.name };
}

export interface RunHookOptions<P extends HookPoint, T> {
  readonly sources: OnSources;
  readonly point: P;
  readonly ctx: ExecutionContext;
  readonly timeoutMs?: number;
  readonly call: (hook: NonNullable<OnConfig[P]>, signal: AbortSignal) => T | Promise<T>;
}

/** A failure never stops the other registrations; the outcomes say which failed, so a fail-closed caller can act on it. */
export async function* runHook<P extends HookPoint, T>(options: RunHookOptions<P, T>): AsyncGenerator<RuntimeEvent, HookOutcome<Awaited<T>>[]> {
  const { sources, point, ctx, call } = options;

  if (sources === undefined) {
    return [];
  }

  const timeoutMs = options.timeoutMs ?? DEFAULT_HOOK_TIMEOUT_MS;
  const outcomes: HookOutcome<Awaited<T>>[] = [];

  if (Array.isArray(sources)) {
    for (let index = 0; index < sources.length; ++index) {
      const on = sources[index] as OnConfig;
      const hook = on[point];

      if (hook === undefined) {
        continue;
      }

      const registration: HookRegistration = { index, name: on.name, on };
      const answer = await callHook((signal) => call(hook, signal), { ctx, point, timeoutMs, extraDetails: registrationDetails(registration) });

      if (answer.kind === 'failed') {
        yield answer.error.event;
        outcomes.push({ kind: 'failed', registration, error: answer.error });
        continue;
      }

      outcomes.push({ kind: 'ok', registration, value: answer.value });
    }

    return outcomes;
  }

  const on = sources as OnConfig;
  const hook = on[point];

  if (hook !== undefined) {
    const registration: HookRegistration = { index: 0, name: on.name, on };
    const answer = await callHook((signal) => call(hook, signal), { ctx, point, timeoutMs, extraDetails: registrationDetails(registration) });

    if (answer.kind === 'failed') {
      yield answer.error.event;
      outcomes.push({ kind: 'failed', registration, error: answer.error });
    }
    else {
      outcomes.push({ kind: 'ok', registration, value: answer.value });
    }
  }

  return outcomes;
}

export async function runHookInto<P extends HookPoint, T>(options: RunHookOptions<P, T>, events: RuntimeEvent[]): Promise<HookOutcome<Awaited<T>>[]> {
  const run = runHook(options);

  for (let next = await run.next(); ; next = await run.next()) {
    if (next.done) {
      return next.value;
    }

    events.push(next.value);
  }
}

export function succeeded<T>(outcomes: readonly HookOutcome<T>[]): T[] {
  return outcomes.flatMap((outcome) => outcome.kind === 'ok' ? [outcome.value] : []);
}

function deepFreeze<T>(value: T): T {
  if (typeof value !== 'object' || value === null || Object.isFrozen(value) || ArrayBuffer.isView(value)) {
    return value;
  }

  Object.freeze(value);

  for (const child of Object.values(value)) {
    deepFreeze(child);
  }

  return value;
}

/** Cloned as well as frozen, so the kernel's copy cannot be written through. */
export function frozenView<T>(value: T): T {
  return deepFreeze(structuredClone(value));
}

type HookCounters = Pick<HookContext, 'iterations' | 'elapsedMs' | 'tokenUsage' | 'actionLog' | 'sessionState'>;

/**
 * A hook's counters are the loop's state when it is called, read from one snapshot. `actionLog`
 * stays the snapshot's lazy slice, so a hook that never reads it never pays for the copy.
 */
export function withCounters<T extends object>(base: T, snapshot: LoopStateSnapshot<Record<string, unknown>>): T & HookCounters {
  return {
    ...base,
    iterations: snapshot.iterations,
    elapsedMs: snapshot.elapsedMs,
    tokenUsage: snapshot.tokenUsage,
    sessionState: snapshot.sessionState,
    get actionLog() {
      return snapshot.actionLog;
    },
  };
}

function refuseWrite(): never {
  throw new TypeError('a hook is handed the spine read-only');
}

const READ_ONLY: ProxyHandler<readonly unknown[]> = {
  set: refuseWrite,
  defineProperty: refuseWrite,
  deleteProperty: refuseWrite,
  setPrototypeOf: refuseWrite,
  preventExtensions: refuseWrite,
};

/** The live array itself, which the loop still appends to, behind a view no write passes: its entries are frozen already. */
export function readOnlyView<T>(array: readonly T[]): readonly T[] {
  return new Proxy<readonly T[]>(array, READ_ONLY);
}
