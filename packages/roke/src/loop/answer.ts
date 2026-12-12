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

import type { Answer, ApprovalDecision, JsonObject, JsonValue, RecordedAction } from '../core/index.js';
import { clipBytes, CoreErrors, MAX_RECORD_BYTES } from '../core/index.js';
import type { SeededExecution } from './loop-types.js';

export type Normalized =
  | { readonly kind: 'value'; readonly output: JsonValue | undefined; readonly bytes: number }
  | { readonly kind: 'not-json'; readonly cause: string };

// A thrown value's own `message` or `toString` can throw too, and naming it must never fail.
function causeOf(error: unknown): string {
  try {
    return String((error as { message?: unknown } | null)?.message ?? error);
  }
  catch {
    return '<unrepresentable thrown value>';
  }
}

// A boundary: a consumer's `toJSON` or getter runs here, and a cycle or a `bigint` throws.
function serialized(value: unknown): { readonly kind: 'text'; readonly text: string | undefined } | { readonly kind: 'threw'; readonly cause: string } {
  try {
    // `undefined` for a function or a symbol, which `JSON.stringify`'s type does not admit.
    return { kind: 'text', text: JSON.stringify(value) as string | undefined };
  }
  catch (error) {
    return { kind: 'threw', cause: causeOf(error) };
  }
}

/**
 * The JSON a record holds for what an executable returned, and its size. A string is itself; any other
 * value is what `JSON.stringify` makes of it, read back, so `evolve` is handed the value a refold
 * will hand it and never the executable's own object. What `JSON.stringify` converts without throwing (a
 * `Date`, a `NaN`, a class instance) is recorded as converted: the action has run, so refusing its
 * return would turn a side effect into an error the model may retry. A request's input, where
 * nothing has run, is held strictly by `recordedValue` instead.
 */
export function normalize(value: unknown, limit?: number): Normalized {
  if (typeof value === 'string') {
    return { kind: 'value', output: value, bytes: Buffer.byteLength(value) };
  }

  if (value === undefined) {
    return { kind: 'value', output: undefined, bytes: 0 };
  }

  const result = serialized(value);

  if (result.kind === 'threw') {
    return { kind: 'not-json', cause: result.cause };
  }

  if (result.text === undefined) {
    return { kind: 'not-json', cause: `a ${typeof value} has no JSON form` };
  }

  const bytes = Buffer.byteLength(result.text);
  // A toJSON that returned a string still needs its decoded head for clipping.
  if (limit !== undefined && bytes > limit && result.text[0] !== '"') {
    return { kind: 'value', output: undefined, bytes };
  }

  return { kind: 'value', output: JSON.parse(result.text) as JsonValue, bytes };
}

/**
 * The UTF-8 bytes a kernel-authored error's words keep: a sixteenth of the record cap, so a message
 * and a cause, at JSON's worst escape of six bytes a character, still leave room for the record.
 */
export const ERROR_TEXT_BYTES = MAX_RECORD_BYTES / 16;

/** Words in a kernel-authored error, bounded so the answer keeps its code under the record cap whatever an executable threw. */
export function errorText(text: string): string {
  return clipBytes(text, ERROR_TEXT_BYTES);
}

/** An answer the kernel authors: always an error, its output `{ code, message, details? }`, the message within `ERROR_TEXT_BYTES`. */
export function errorAnswer(actionId: string, code: string, message: string, details?: JsonObject): Answer {
  const bounded = errorText(message);
  const output: JsonObject = details === undefined ? { code, message: bounded } : { code, message: bounded, details };

  return { actionId, status: 'error', output };
}

/** The body may have run and nobody knows its outcome. */
export function outcomeUnknown(actionId: string, name: string, cause: string, details?: JsonObject): Answer {
  return errorAnswer(actionId, CoreErrors.ACTION_OUTCOME_UNKNOWN.code, `Action "${name}" was interrupted: ${cause}. Its outcome is unknown, and it was not run again.`, details);
}

/** The bytes of a kernel-authored output: small, and only on the failure path. */
export function outputBytes(output: JsonValue | undefined): number {
  return output === undefined ? 0 : Buffer.byteLength(typeof output === 'string' ? output : JSON.stringify(output));
}

/** Under the result bound: a string keeps its head, any other value is dropped whole. An error's output is the kernel's or the executable's message, and passes. */
export function bounded(answer: Answer, bytes: number, limit: number | undefined): Answer {
  if (limit === undefined || answer.status === 'error' || bytes <= limit) {
    return answer;
  }

  const { actionId, status, output } = answer;

  if (typeof output === 'string') {
    return { actionId, status, output: clipBytes(output, limit), cut: { kind: 'clipped', cap: 'result', bytes, limit } };
  }

  return { actionId, status, cut: { kind: 'dropped', cap: 'result', bytes, limit } };
}

/** Someone answered in the executable's place: a success, its value what they gave. */
export function respondedAnswer(output: JsonValue | undefined, actionId: string): Answer {
  return output === undefined ? { actionId, status: 'success' } : { actionId, status: 'success', output };
}

/** A consumer's return crosses a boundary: only a value of the closed set is a decision. */
export function isApprovalDecision(value: unknown): value is ApprovalDecision {
  if (typeof value !== 'object' || value === null) {
    return false;
  }

  const decision = value as { kind?: unknown; message?: unknown; input?: unknown; text?: unknown };

  switch (decision.kind) {
    case 'allow':
      return true;
    case 'deny':
      return decision.message === undefined || typeof decision.message === 'string';
    case 'edit':
      return typeof decision.input === 'object' && decision.input !== null && !Array.isArray(decision.input);
    case 'respond':
      return typeof decision.text === 'string';
    default:
      return false;
  }
}

export function nonDecisionText(actionName: string, value: unknown): string {
  return `approved() for action "${actionName}" must return an ApprovalDecision; got ${typeof value}`;
}

/** An answer that is not a decision is the approver failing, flat or stacked, so it throws inside the hook's boundary. */
export function decisionOf(actionName: string, value: unknown): ApprovalDecision {
  if (!isApprovalDecision(value)) {
    throw new Error(nonDecisionText(actionName, value));
  }

  return value;
}

export type DecidedCall =
  | { readonly kind: 'run'; readonly seeded: SeededExecution }
  | { readonly kind: 'answered'; readonly answer: Answer };

/**
 * What a decision makes of its call, for the live resume and for recovery alike, so a call decided
 * before a crash ends as it would have without one. `respond` is a success because the reviewer
 * did answer; `deny` stays an error so the model can tell the two apart.
 */
export function decidedAnswer(action: RecordedAction, decision: ApprovalDecision): DecidedCall {
  const { id: actionId, name } = action;

  switch (decision.kind) {
    case 'allow':
      return { kind: 'run', seeded: { actionId, actionName: name, actionInput: action.input, admitted: true } };
    case 'edit':
      return { kind: 'run', seeded: { actionId, actionName: name, actionInput: decision.input, admitted: true } };
    case 'deny':
      return { kind: 'answered', answer: errorAnswer(actionId, CoreErrors.RESUME_REJECTED.code, `Action "${name}" did not run: the resume was not approved${decision.message ? `: ${decision.message}` : ''}.`) };
    case 'respond':
      return { kind: 'answered', answer: respondedAnswer(decision.text, actionId) };
  }
}
