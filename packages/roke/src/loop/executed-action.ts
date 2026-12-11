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

import type { Answer, Executable, RecordedAction } from '../core/index.js';
import type { SessionAction } from '../runtime/index.js';

export const EXECUTED_ACTION = 'executed';

export interface ExecutedAction extends SessionAction {
  readonly type: typeof EXECUTED_ACTION;
  readonly actionName: string;
  readonly actionId: string;
  readonly labels?: Readonly<Record<string, string>>;
  readonly status: Answer['status'];
  /** Bytes of the output as the executable returned it, before any bound: a string's own UTF-8, any other value's JSON. */
  readonly resultBytes: number;
  /** Bytes of `input`, the proposal, on every path; a layer that changed the input leaves it unchanged, and the bytes of what ran are measured from `ran.input`. */
  readonly inputBytes: number;
  /** The proposal as the gate saw it, raw: the model's, or a reviewer's edit on a resume. Never put on an event or an audit. */
  readonly input: unknown;
  /** Present only when an `aroundActionCall` layer changed the input: the schema-parsed value the body was last handed. Never put on an event or an audit. */
  readonly ran?: { readonly input: unknown };
}

export function inputBytes(input: unknown): number {
  return Buffer.byteLength(JSON.stringify(input) ?? '');
}

export function executedAction(executable: Executable, action: RecordedAction, status: Answer['status'], resultBytes: number, ran?: { readonly input: unknown }): ExecutedAction {
  return {
    type: EXECUTED_ACTION,
    actionName: executable.name,
    actionId: action.id,
    ...(executable.labels !== undefined && { labels: executable.labels }),
    status,
    resultBytes,
    inputBytes: inputBytes(action.input),
    input: action.input,
    ...(ran !== undefined && { ran }),
  };
}
