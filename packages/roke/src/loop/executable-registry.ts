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

import type { Executable, ExecutableSpec } from '../core/index.js';
import { CoreErrors } from '../core/index.js';
import type { SessionLog } from '../session/index.js';
import type { Bounds } from './loop-types.js';
import { frozenView } from './hook-runner.js';

export const HARNESS_EXECUTABLE_KIND = 'harness-executable';

/** A harness run as an executable: its delegate runs as a branch of its caller's session. */
export interface HarnessExecutable<I = unknown> extends Executable<I> {
  readonly kind: typeof HARNESS_EXECUTABLE_KIND;
  /**
   * `bounds` are the caller's: the delegate runs under `mergeBounds(bounds, its own)`. Binds its own
   * delegates too, under the merged bounds; `openHarness` binds every executable it is given.
   */
  readonly delegate: { bind(log: SessionLog, bounds: Bounds): HarnessExecutable<I> };
}

export function isHarnessExecutable(executable: Executable): executable is HarnessExecutable {
  return (executable as Executable & { readonly kind?: unknown }).kind === HARNESS_EXECUTABLE_KIND;
}

// `add` refused an executable with no description or schema, so neither fallback is ever taken.
function toSpec(exe: Executable): ExecutableSpec {
  return {
    name: exe.name,
    description: exe.description ?? '',
    inputSchema: exe.inputSchema ?? {},
    ...(exe.labels !== undefined && { labels: exe.labels }),
  };
}

export class ExecutableRegistry {
  private readonly _executables = new Map<string, Executable>();
  private _cachedSpecs: readonly ExecutableSpec[] | null = null;
  private readonly _cachedSpecByName = new Map<string, ExecutableSpec>();

  constructor(executables?: Executable[]) {
    if (executables) {
      this.add(executables);
    }
  }

  get(name: string): Executable | undefined {
    return this._executables.get(name);
  }

  has(name: string): boolean {
    return this._executables.has(name);
  }

  get size(): number {
    return this._executables.size;
  }

  add(executables: Executable[]): void {
    const seenInBatch = new Set<string>();

    for (const executable of executables) {
      // An executable the model cannot be shown is refused here, before anything opens, not at the first model call.
      if (!executable.description) {
        throw CoreErrors.VALIDATION_FAILED.create(`Executable '${executable.name}' has no description: give createExecutable a description`, { executableName: executable.name });
      }
      if (!executable.inputSchema) {
        throw CoreErrors.VALIDATION_FAILED.create(
          `Executable '${executable.name}' has no input schema: give createExecutable a \`schema\` (a Zod type) or \`rawJsonSchema\` (a JSON Schema object)`,
          { executableName: executable.name },
        );
      }
      if (this._executables.has(executable.name) || seenInBatch.has(executable.name)) {
        throw CoreErrors.VALIDATION_FAILED.create(
          `Executable name collision: '${executable.name}' is already registered`,
          { executableName: executable.name },
        );
      }
      if (executable.suspend && typeof executable.suspend.willSuspend !== 'function') {
        throw new Error(
          `Executable '${executable.name}' declares a suspend directive without a willSuspend function. `
          + `Every suspend directive must define willSuspend(input, ctx): SuspendDecision.`,
        );
      }
      seenInBatch.add(executable.name);
    }

    for (const executable of executables) {
      this._executables.set(executable.name, executable);
    }
    this._cachedSpecs = null;
    this._cachedSpecByName.clear();
  }

  /**
   * Deep-frozen, and a copy, so a hook is handed it without a clone per call and cannot write
   * through to an executable's schema; the same array until the next `add`, so every ask over this registry
   * lists it by identity, and a hook and the model see the same specs.
   */
  getSpecs(): readonly ExecutableSpec[] {
    if (this._cachedSpecs) {
      return this._cachedSpecs;
    }
    this._cachedSpecs = frozenView(Array.from(this._executables.values()).map(toSpec));
    return this._cachedSpecs;
  }

  /** One of `getSpecs()`'s specs. */
  getSpec(name: string): ExecutableSpec | undefined {
    if (this._cachedSpecByName.size === 0) {
      for (const spec of this.getSpecs()) {
        this._cachedSpecByName.set(spec.name, spec);
      }
    }
    return this._cachedSpecByName.get(name);
  }

  bindDelegates(log: SessionLog, bounds: Bounds): ExecutableRegistry {
    return new ExecutableRegistry(Array.from(this._executables.values(), (executable) => (isHarnessExecutable(executable) ? executable.delegate.bind(log, bounds) : executable)));
  }

  [Symbol.iterator](): Iterator<Executable> {
    return this._executables.values();
  }
}
