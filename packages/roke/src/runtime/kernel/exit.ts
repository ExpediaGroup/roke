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

import type { ErrorCode, RuntimeError } from '../../core/index.js';
import { classifyAbort } from '../../core/index.js';

/** `suppressed` collects finalizer failures and abandoned closes. */
export type Cause = RuntimeError & { readonly suppressed: readonly RuntimeError[] };

export type Exit<A> =
  | { readonly ok: true; readonly value: A; readonly suppressed: readonly RuntimeError[] }
  | { readonly ok: false; readonly error: Cause };

const NONE: readonly RuntimeError[] = Object.freeze([]);

export function succeed<A>(value: A): Exit<A> {
  return { ok: true, value, suppressed: NONE };
}

export function fail(error: RuntimeError): Exit<never> {
  return { ok: false, error: { ...error, suppressed: error.suppressed?.length ? [...error.suppressed] : NONE } };
}

export function interrupted(reason: ErrorCode, scope: 'local' | 'all'): Exit<never> {
  return fail({
    code: reason,
    message: classifyAbort(reason).message,
    retryable: false,
    kind: 'interrupted',
    reason,
    scope,
  });
}

export function withSuppressed<A>(exit: Exit<A>, more: readonly RuntimeError[]): Exit<A> {
  if (more.length === 0) {
    return exit;
  }

  if (exit.ok) {
    return { ...exit, suppressed: [...exit.suppressed, ...more] };
  }

  return { ok: false, error: { ...exit.error, suppressed: [...exit.error.suppressed, ...more] } };
}

export type Abandoned = 'finalizer' | 'child' | 'source';

export function abandonedKind(error: RuntimeError): Abandoned | undefined {
  const kind = error.details?.abandoned;
  return kind === 'finalizer' || kind === 'child' || kind === 'source' ? kind : undefined;
}

export function isInterrupted(exit: Exit<unknown>): boolean {
  return !exit.ok && exit.error.kind === 'interrupted';
}
