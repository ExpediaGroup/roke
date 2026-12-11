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

import { z } from 'zod';
import type { ZodType } from 'zod';

/**
 * `'failure'` is a modeled outcome a caller can branch on, `'defect'` an unclassified throw,
 * `'interrupted'` a cancellation rather than a failure of the work.
 */
export type RuntimeErrorKind = 'failure' | 'defect' | 'interrupted';

interface RuntimeErrorCommon {
  readonly code: ErrorCode;
  readonly message: string;
  readonly retryable?: boolean;
  readonly details?: Readonly<Record<string, unknown>>;
  /** Safe to show a client; `toClientError` prefers it over the phrase `CoreErrors` defines for the code. */
  readonly clientMessage?: string;
  /** Failures while this one was being reported (a finalizer, an abandoned child close); never masks it. */
  readonly suppressed?: readonly RuntimeError[];
}

export interface FailureRuntimeError extends RuntimeErrorCommon {
  readonly kind: 'failure' | 'defect';
}

export interface InterruptedRuntimeError extends RuntimeErrorCommon {
  readonly kind: 'interrupted';
  /** A guard name, or the abort code `classifyAbort` found. */
  readonly reason: string;
  /** `'all'` propagates to every nested child. */
  readonly scope: 'local' | 'all';
}

export type RuntimeError = FailureRuntimeError | InterruptedRuntimeError;

export function isRetryableHttpStatus(status: unknown): boolean {
  return typeof status === 'number' && (status === 429 || status >= 500);
}

interface CoreErrorSpec {
  readonly clientMessage: string;
  readonly kind?: RuntimeErrorKind;
  readonly retryable?: boolean | ((details: Record<string, unknown>) => boolean);
  readonly details?: ZodType<Record<string, unknown>>;
}

const CORE_ERROR_SPECS = {
  ITERATION_LIMIT: 'The run exceeded its iteration limit',
  DURATION_LIMIT: 'The run exceeded its time limit',
  CONSECUTIVE_ERRORS: 'The run stopped after repeated failures',
  REPEATED_PATTERN: 'The run stopped after a repeated pattern was detected',
  TOKEN_BUDGET_HARD: 'The run exceeded its token budget',
  CANCELLED: { kind: 'interrupted', clientMessage: 'The run was cancelled' },
  SUSPENDED: { kind: 'interrupted', clientMessage: 'The run was suspended' },
  UNHANDLED: { kind: 'defect', clientMessage: 'The request could not be completed' },
  POLICY_DENIED: 'The request was denied by policy',
  VALIDATION_FAILED: 'The request failed validation',
  MODEL_RETRYABLE: { retryable: true, clientMessage: 'The upstream model is temporarily unavailable' },
  ACTION_TIMEOUT: { kind: 'interrupted', clientMessage: 'An action timed out' },
  // Producers that set no `details.status` stay non-retryable.
  MODEL_REQUEST_FAILED: {
    retryable: (d: Record<string, unknown>) => isRetryableHttpStatus(d.status),
    clientMessage: 'The model request failed',
  },
  MODEL_TIMEOUT: { kind: 'interrupted', clientMessage: 'The model request timed out' },
  DEADLINE_EXCEEDED: { kind: 'interrupted', clientMessage: 'The run exceeded its deadline' },
  HOOK_ERROR: 'A hook failed',
  HOOK_TIMEOUT: { kind: 'interrupted', clientMessage: 'A hook timed out' },
  OUTPUT_SCHEMA_INVALID: 'The response did not match the expected schema',
  INPUT_SCHEMA_INVALID: 'The input did not match the expected schema',
  CONTEXT_OVERFLOW: 'The run exceeded its context window',
  RESUME_REJECTED: 'The resume request was rejected',
  SUSPEND_DIRECTIVE_INVALID: { kind: 'defect', clientMessage: 'The suspend directive was invalid' },
  SESSION_NOT_FOUND: 'The session could not be found',
  SESSION_NOT_PAUSED: 'The session is not paused',
  RECORD_TOO_LARGE: {
    clientMessage: 'The session record was too large to store',
    details: z.object({ atLeastBytes: z.number(), maxBytes: z.number() }),
  },
  RECORD_TOO_DEEP: 'The session record was nested too deeply to process',
  // An answer's code, never thrown: an action ran and returned what no record can hold.
  ACTION_OUTPUT_NOT_JSON: 'An action returned a value that could not be recorded',
  // An answer's code, never thrown: the body may have had its effect and was not run again.
  ACTION_OUTCOME_UNKNOWN: {
    kind: 'interrupted',
    clientMessage: 'An action was interrupted and its outcome is unknown',
  },
  RECORD_VERSION_UNSUPPORTED: 'The session was written by an incompatible version',
  // The remedy is the model the session was written under, never a retry.
  MODEL_MISMATCH: 'The session was written by another model',
  SESSION_LOG_CORRUPT: { kind: 'defect', clientMessage: 'The session could not be recovered' },
  // Not retryable by the kernel; the caller may send again once the mailbox drains.
  MAILBOX_FULL: 'The session has too many turns waiting',
  DUPLICATE_REQUEST: 'This request already ran in the session',
  // Attempts reached the host's cap across process deaths; it never runs again.
  REQUEST_ABANDONED: 'The request was abandoned after repeated attempts',
  // Stands in on a retry's replay of a stored failure, with the stored outcome in `details.outcome`.
  REQUEST_SETTLED: 'This request already ran in the session and did not succeed',
  HOST_CLOSED: 'The host is closed',
  HARNESS_CLOSED: 'The harness is closed',
  // Not retryable: every later append under the superseded epoch fails too, and losing ownership is the caller's call.
  SESSION_FENCED: 'This session is now owned by another writer',
  // Nothing was written; the caller may retry once the holder releases the session or its lease runs out.
  SESSION_BUSY: { retryable: true, clientMessage: 'The session is busy with another writer' },
  // The next turn hydrates what won.
  SESSION_WRITE_CONFLICT: { retryable: true, clientMessage: 'The session was changed by another writer' },
  BLOB_PRECONDITION_FAILED: 'The stored copy was changed by another writer',
} as const satisfies Record<string, string | CoreErrorSpec>;

export type SdkErrorCode = keyof typeof CORE_ERROR_SPECS;

export type ErrorCode = SdkErrorCode | (string & {});

/**
 * Only the codes core owns; extensions own theirs. `classifyAbort`/`toRuntimeError` treat an
 * abort reason in this list as a known code.
 */
export const SDK_ERROR_CODES = Object.freeze(Object.keys(CORE_ERROR_SPECS)) as readonly SdkErrorCode[];

const SDK_ERROR_CODE_SET: ReadonlySet<string> = new Set(SDK_ERROR_CODES);

// Realm-global via `Symbol.for`, so a duplicate bundle of this package stamps the same brand.
const ROKE_ERROR_BRAND = Symbol.for('roke/RokeError');

export class RokeError<D extends Record<string, unknown> = Record<string, unknown>> extends Error {
  readonly code: ErrorCode;
  readonly retryable: boolean;
  readonly details: Readonly<D>;
  readonly kind: RuntimeErrorKind;
  readonly clientMessage?: string;
  readonly suppressed?: readonly RuntimeError[];
  readonly reason?: string;
  readonly scope?: 'local' | 'all';

  constructor(message: string, options: {
    code: ErrorCode;
    kind: RuntimeErrorKind;
    retryable?: boolean;
    details?: D;
    clientMessage?: string;
    suppressed?: readonly RuntimeError[];
    reason?: string;
    scope?: 'local' | 'all';
  }) {
    super(message);
    this.name = 'RokeError';
    this.code = options.code;
    this.retryable = options.retryable ?? false;
    this.details = Object.freeze(options.details ?? {} as D);
    this.kind = options.kind;
    this.clientMessage = options.clientMessage;
    this.suppressed = options.suppressed;
    this.reason = options.reason;
    this.scope = options.scope;
    Object.defineProperty(this, ROKE_ERROR_BRAND, { value: true, enumerable: false });
  }
}

export function isRokeError(error: unknown): error is RokeError {
  if (error instanceof RokeError) {
    return true;
  }

  return (
    typeof error === 'object' &&
    error !== null &&
    (error as Record<PropertyKey, unknown>)[ROKE_ERROR_BRAND] === true
  );
}

export interface DefineErrorOptions<D extends Record<string, unknown>> {
  readonly kind: RuntimeErrorKind;
  /** A predicate over the validated `details` when retryability varies per occurrence (e.g. an HTTP status). */
  readonly retryable: boolean | ((details: D) => boolean);
  readonly clientMessage: string;
  readonly details?: ZodType<D>;
}

export interface ErrorDefinition<D extends Record<string, unknown> = Record<string, unknown>> {
  readonly code: ErrorCode;
  readonly kind: RuntimeErrorKind;
  readonly retryable: boolean | ((details: D) => boolean);
  readonly clientMessage: string;
  create(message: string, details?: D): RokeError<D>;
  is(error: unknown): error is RokeError<D>;
}

/** The one place a package builds an `RokeError` for a code; `create` validates `details` against the schema. */
export function defineError<D extends Record<string, unknown> = Record<string, unknown>>(
  code: ErrorCode,
  options: DefineErrorOptions<D>,
): ErrorDefinition<D> {
  return {
    code,
    kind: options.kind,
    retryable: options.retryable,
    clientMessage: options.clientMessage,
    create(message: string, details?: D): RokeError<D> {
      const resolvedDetails = options.details ? options.details.parse(details ?? {}) : details;
      const retryable = typeof options.retryable === 'function'
        ? options.retryable(resolvedDetails ?? {} as D)
        : options.retryable;

      return new RokeError(message, {
        code,
        retryable,
        details: resolvedDetails,
        kind: options.kind,
        clientMessage: options.clientMessage,
      });
    },
    is(error: unknown): error is RokeError<D> {
      return isRokeError(error) && error.code === code;
    },
  };
}

type DetailsOf<S> = S extends { readonly details: ZodType<infer D extends Record<string, unknown>> }
  ? D
  : Record<string, unknown>;

type CoreErrorsMap<Specs extends Record<string, string | CoreErrorSpec>> = {
  readonly [K in keyof Specs]: ErrorDefinition<DetailsOf<Specs[K]>>;
};

function buildCoreErrors<const Specs extends Record<string, string | CoreErrorSpec>>(
  specs: Specs,
): CoreErrorsMap<Specs> {
  const errors: Record<string, ErrorDefinition> = {};

  for (const [code, spec] of Object.entries(specs)) {
    const options: DefineErrorOptions<Record<string, unknown>> = typeof spec === 'string'
      ? { kind: 'failure', retryable: false, clientMessage: spec }
      : {
        kind: spec.kind ?? 'failure',
        retryable: spec.retryable ?? false,
        clientMessage: spec.clientMessage,
        details: spec.details,
      };

    errors[code] = defineError(code, options);
  }

  return errors as unknown as CoreErrorsMap<Specs>;
}

export const CoreErrors = buildCoreErrors(CORE_ERROR_SPECS);

const CLIENT_PHRASES: ReadonlyMap<ErrorCode, string> = new Map(
  Object.values(CoreErrors).map(function (definition) { return [definition.code, definition.clientMessage]; }),
);

/** A core code's own phrase, for an error that carries only its code (a guard's termination, an interruption). */
export function clientPhrase(code: ErrorCode): string | undefined {
  return CLIENT_PHRASES.get(code);
}

/** `message` derives from `code` alone, never from the upstream message or details, so nothing specific leaks. */
export interface ClientError {
  readonly code: ErrorCode;
  readonly message: string;
  readonly retryable: boolean;
}

const GENERIC_CLIENT_MESSAGE = 'The request could not be completed';

export function toClientError(error: RuntimeError): ClientError {
  return {
    code: error.code,
    message: error.clientMessage ?? clientPhrase(error.code) ?? GENERIC_CLIENT_MESSAGE,
    retryable: error.retryable ?? false,
  };
}

export interface AbortClassification {
  readonly code: ErrorCode;
  readonly message: string;
}

function describeAbortReason(reason: unknown): string {
  if (reason instanceof Error) {
    return reason.message;
  }

  if (typeof reason === 'string') {
    return reason;
  }

  return 'no reason provided';
}

/**
 * A known SDK code passes through, since by convention a timeout aborts with its own code as the
 * reason (`controller.abort(CoreErrors.ACTION_TIMEOUT.code)`). Anything else becomes `CANCELLED`.
 */
export function classifyAbort(reason: unknown): AbortClassification {
  if (typeof reason === 'string' && SDK_ERROR_CODE_SET.has(reason)) {
    return { code: reason as SdkErrorCode, message: `Execution cancelled (${reason})` };
  }

  return { code: 'CANCELLED', message: `Execution cancelled: ${describeAbortReason(reason)}` };
}

// Narrower than `classifyAbort`: any string can be thrown, but a known code only arrives as an abort
// reason. A native AbortError is matched by name because its class varies by runtime.
function isAbortReason(error: unknown): boolean {
  if (typeof error === 'string') {
    return SDK_ERROR_CODE_SET.has(error);
  }

  return typeof error === 'object' && error !== null && (error as { name?: unknown }).name === 'AbortError';
}

/** Anything that is neither an `RokeError` nor an abort reason is a defect, `UNHANDLED`. */
export function toRuntimeError(error: unknown): RuntimeError {
  if (isRokeError(error)) {
    const common = {
      code: error.code,
      message: error.message,
      retryable: error.retryable,
      details: error.details,
      clientMessage: error.clientMessage,
      ...(error.suppressed?.length ? { suppressed: [...error.suppressed] } : {}),
    };

    // A boundary conversion cannot know whether the caller meant it to cascade, so 'all' is the safe default.
    if (error.kind === 'interrupted') {
      return {
        ...common,
        kind: 'interrupted',
        reason: error.reason ?? error.code,
        scope: error.scope ?? 'all',
      };
    }

    return { ...common, kind: error.kind };
  }

  if (isAbortReason(error)) {
    const { code, message } = classifyAbort(error);
    return { code, message, retryable: false, kind: 'interrupted', reason: code, scope: 'all' };
  }

  return {
    code: 'UNHANDLED',
    message: error instanceof Error ? error.message : String(error),
    retryable: false,
    kind: 'defect',
  };
}
