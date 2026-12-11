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

import type { Executable, JsonObject, OnConfig, RuntimeError } from '../core/index.js';
import { CoreErrors, isRokeError, toRuntimeError } from '../core/index.js';
import { timeout } from '../runtime/index.js';
import { assertOnConfigs } from '../loop/index.js';

export interface ExtensionOpenContext {
  /** Aborts at `extensionTimeoutMs` or when the harness ends; the extension honours it or is detached. */
  readonly signal: AbortSignal;
}

export interface ExtensionContribution {
  readonly executables: readonly Executable[];
  /** One registration, the same `OnConfig` the harness and a request take; the harness registers it after its own `on`. */
  readonly on?: OnConfig;
  /** What went wrong that is not fatal to the extension. */
  readonly errors: readonly RuntimeError[];
}

const CONTRIBUTION_KEYS: { readonly [K in keyof ExtensionContribution]-?: true } = {
  executables: true,
  on: true,
  errors: true,
};

/** An extension that depends on another is written as one extension; the harness keeps no dependency graph. */
export interface Extension {
  /** Unique within one harness. */
  readonly name: string;
  /** Throws only for what makes the extension unusable. */
  open(context: ExtensionOpenContext): Promise<ExtensionContribution>;
  /** Called once, after every turn has ended, only if `open` resolved. */
  close(signal: AbortSignal): Promise<void>;
}

export type ExtensionPhase = 'open' | 'close';

export type ExtensionOutcome =
  /** `hooks` are the points the extension's registration defines, in its order; `[]` when it set none. */
  | { readonly kind: 'opened'; readonly name: string; readonly executables: readonly string[]; readonly hooks: readonly string[]; readonly durationMs: number }
  | { readonly kind: 'closed'; readonly name: string; readonly durationMs: number }
  | { readonly kind: 'failed'; readonly name: string; readonly phase: ExtensionPhase; readonly error: RuntimeError }
  /** Aborted at the bound and left running; `error.code` is `DEADLINE_EXCEEDED`. */
  | { readonly kind: 'detached'; readonly name: string; readonly phase: ExtensionPhase; readonly error: RuntimeError };

export interface ExtensionOpening {
  readonly extension: Extension;
  readonly outcome: ExtensionOutcome;
  readonly executables: readonly Executable[];
  /** Only an opened extension's, named after the extension when it set no name. */
  readonly on?: OnConfig;
  readonly errors: readonly RuntimeError[];
  /** Its `open` resolved, refused contribution or not, so its `close` is owed. */
  readonly resolved: boolean;
}

const DEADLINE_EXCEEDED = CoreErrors.DEADLINE_EXCEEDED.code;

// `timeout` rejects with an interrupted error carrying the bound's own reason.
export function isDetachment(error: unknown): boolean {
  return isRokeError(error) && error.kind === 'interrupted' && error.code === DEADLINE_EXCEEDED;
}

function unsettled(name: string, phase: ExtensionPhase, error: unknown): Extract<ExtensionOutcome, { kind: 'failed' | 'detached' }> {
  return { kind: isDetachment(error) ? 'detached' : 'failed', name, phase, error: toRuntimeError(error) };
}

// Named after its extension so a gate the consumer did not write says whose it is in `hook error` events.
function registrationOf(extension: Extension, on: OnConfig | undefined): OnConfig | undefined {
  return on && { ...on, name: on.name ?? extension.name };
}

function hookPointsOf(on: OnConfig | undefined): readonly string[] {
  if (!on) {
    return [];
  }

  return Object.entries(on).flatMap(function ([point, hook]) { return point !== 'name' && hook !== undefined ? [point] : []; });
}

export function findUnknownKey(value: object, known: object): string | undefined {
  for (const key of Object.keys(value)) {
    if (!Object.hasOwn(known, key)) {
      return key;
    }
  }

  return undefined;
}

// A contribution is wire data to the harness: one with a key it does not know fails the extension, as a throw from `open` would.
function assertContribution(extension: Extension, contribution: ExtensionContribution): void {
  if (contribution === null || typeof contribution !== 'object' || Array.isArray(contribution)) {
    throw CoreErrors.VALIDATION_FAILED.create(
      `Extension '${extension.name}' must contribute an object with executables and errors arrays`,
      { extension: extension.name },
    );
  }

  const key = findUnknownKey(contribution, CONTRIBUTION_KEYS);

  if (key !== undefined) {
    throw CoreErrors.VALIDATION_FAILED.create(
      `Extension '${extension.name}' contributed ${key}, which a contribution does not take; it takes ${Object.keys(CONTRIBUTION_KEYS).join(', ')}`,
      { extension: extension.name, key },
    );
  }

  if (
    !Array.isArray(contribution.executables) ||
    !contribution.executables.every(function (executable) {
      return executable !== null && typeof executable === 'object' && typeof executable.name === 'string';
    })
  ) {
    throw CoreErrors.VALIDATION_FAILED.create(
      `Extension '${extension.name}' contributed invalid executables: expected an array of executables with string names`,
      { extension: extension.name, key: 'executables' },
    );
  }

  if (!Array.isArray(contribution.errors)) {
    throw CoreErrors.VALIDATION_FAILED.create(
      `Extension '${extension.name}' contributed invalid errors: expected an array`,
      { extension: extension.name, key: 'errors' },
    );
  }

  assertOnConfigs(contribution.on, 'on');
}

async function openOne(extension: Extension, timeoutMs: number, signal: AbortSignal): Promise<ExtensionOpening> {
  const started = Date.now();
  let contribution: ExtensionContribution;

  try {
    contribution = await timeout(function (bounded) {
      return extension.open({ signal: bounded });
    }, timeoutMs, { signal, reason: DEADLINE_EXCEEDED });
  }
  catch (error) {
    const outcome = unsettled(extension.name, 'open', error);

    return { extension, outcome, executables: [], errors: [outcome.error], resolved: false };
  }

  try {
    assertContribution(extension, contribution);
    const names = contribution.executables.map(function (executable) { return executable.name; });
    const on = registrationOf(extension, contribution.on);
    const outcome: ExtensionOutcome = { kind: 'opened', name: extension.name, executables: names, hooks: hookPointsOf(on), durationMs: Date.now() - started };

    return { extension, outcome, executables: contribution.executables, on, errors: contribution.errors, resolved: true };
  }
  catch (error) {
    const outcome = unsettled(extension.name, 'open', error);

    return { extension, outcome, executables: [], errors: [outcome.error], resolved: true };
  }
}

// Declaration order whatever order they settle in, so the report and the registry are deterministic.
export function openExtensions(extensions: readonly Extension[], timeoutMs: number, signal: AbortSignal): Promise<readonly ExtensionOpening[]> {
  return Promise.all(extensions.map(function (extension) {
    return openOne(extension, timeoutMs, signal);
  }));
}

async function closeOne(extension: Extension, timeoutMs: number): Promise<ExtensionOutcome> {
  const started = Date.now();

  try {
    await timeout(function (bounded) {
      return extension.close(bounded);
    }, timeoutMs, { reason: DEADLINE_EXCEEDED });

    return { kind: 'closed', name: extension.name, durationMs: Date.now() - started };
  }
  catch (error) {
    return unsettled(extension.name, 'close', error);
  }
}

export async function* closeExtensions(opened: readonly Extension[], timeoutMs: number): AsyncGenerator<ExtensionOutcome> {
  for (let i = opened.length - 1; i >= 0; --i) {
    yield await closeOne(opened[i]!, timeoutMs);
  }
}

export function outcomeEvent(outcome: ExtensionOutcome, timeoutMs: number): { readonly message: string; readonly details: JsonObject } {
  switch (outcome.kind) {
    case 'opened':
      return { message: 'extension opened', details: { name: outcome.name, executables: [...outcome.executables], hooks: [...outcome.hooks], durationMs: outcome.durationMs } };
    case 'closed':
      return { message: 'extension closed', details: { name: outcome.name, durationMs: outcome.durationMs } };
    case 'failed':
      return { message: 'extension failed', details: { name: outcome.name, phase: outcome.phase, code: outcome.error.code, error: outcome.error.message } };
    case 'detached':
      return { message: 'extension detached', details: { name: outcome.name, phase: outcome.phase, timeoutMs } };
  }
}
