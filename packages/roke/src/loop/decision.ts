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
import type { ActDecision, Decision, FinishDecision, JsonObject, JsonValue, RecordedAction, StopReason } from '../core/index.js';
import { CoreErrors, decisionBodySchema, jsonObjectSchema, recordedValue } from '../core/index.js';
import type { DecisionBody } from '../runtime/index.js';

const actionSchema = z.strictObject({
  name: z.string().min(1),
  input: jsonObjectSchema,
  id: z.string().min(1).optional(),
});

const decisionSchema = z.discriminatedUnion('kind', [
  z.strictObject({
    kind: z.literal('act'),
    actions: z.array(actionSchema).min(1),
    detail: jsonObjectSchema.optional(),
    body: z.unknown().optional(),
  }),
  z.strictObject({
    kind: z.literal('finish'),
    text: z.string().optional(),
    structured: z.unknown().optional(),
    partial: z.literal(true).optional(),
    detail: jsonObjectSchema.optional(),
    body: z.unknown().optional(),
  }),
]);

const usageSchema = z.object({
  inputTokens: z.number().finite().nonnegative(),
  outputTokens: z.number().finite().nonnegative(),
  totalTokens: z.number().finite().nonnegative(),
  cacheReadInputTokens: z.number().finite().nonnegative(),
  cacheWriteInputTokens: z.number().finite().nonnegative(),
});

export function stopReasonOf(decision: ActDecision): 'actions';
export function stopReasonOf(decision: FinishDecision): 'finished' | 'partial';
export function stopReasonOf(decision: Decision): StopReason;
export function stopReasonOf(decision: Decision): StopReason {
  if (decision.kind === 'act') {
    return 'actions';
  }

  return decision.partial ? 'partial' : 'finished';
}

function invalid(reason: string): Error {
  return CoreErrors.MODEL_REQUEST_FAILED.create(`the model returned an invalid decision: ${reason}`, { reason: 'invalid-decision' });
}

// A body is recorded as a model field, which no schema walks: taken to its record form here, so
// `evolve` reads the same value live and on refold, and one with no JSON form fails the call.
function recordedBody(body: unknown): JsonValue {
  try {
    return recordedValue(body);
  }
  catch (error) {
    throw invalid(`its body cannot be recorded: ${error instanceof Error ? error.message : String(error)}`);
  }
}

function actOf(decision: ActDecision, body: JsonValue | undefined, mint: () => string): DecisionBody {
  const actions: RecordedAction[] = [];

  for (const action of decision.actions) {
    actions.push({ id: action.id ?? mint(), name: action.name, input: action.input as JsonObject });
  }

  return { kind: 'entry', entry: 'decision', op: 'act', actions, ...(body === undefined ? {} : { body }) };
}

/**
 * `structured` rides the record only on a finish with no `text`: `text` is the record of what the
 * model said, and a value read from it is read again. It is held to the record's JSON schema by
 * `assertRecordable`, unless the finish is partial and never recorded.
 */
function finishOf(decision: FinishDecision, body: JsonValue | undefined): DecisionBody {
  const text = decision.text || undefined;
  const structured = text === undefined ? decision.structured : undefined;

  return {
    kind: 'entry',
    entry: 'decision',
    op: 'finish',
    ...(text === undefined ? {} : { text }),
    ...(structured === undefined ? {} : { structured: structured as JsonValue }),
    ...(body === undefined ? {} : { body }),
  };
}

// A partial finish is never recorded, so neither its words nor its `structured` are held to the record's schema.
function assertRecordable(body: DecisionBody): void {
  const checked = decisionBodySchema.safeParse(body);

  if (!checked.success) {
    throw invalid(z.prettifyError(checked.error));
  }
}

/**
 * The one place a `Decision` meets the spine: each action recorded under the id the kernel holds
 * it by, a finish's words as `text`, and a `body` as its JSON. A bad one fails the model call, not
 * the record write.
 */
export function resolveDecision(decision: Decision, mint: () => string): DecisionBody {
  const checked = decisionSchema.safeParse(decision);

  if (!checked.success) {
    throw invalid(z.prettifyError(checked.error));
  }

  const partial = decision.kind === 'finish' && decision.partial === true;
  const body = decision.body === undefined || partial ? undefined : recordedBody(decision.body);
  const resolved = decision.kind === 'act' ? actOf(decision, body, mint) : finishOf(decision, body);

  // `decisionSchema` already checked `actions` and `text`; only a non-partial wordless finish's
  // `structured` remains unvalidated against the record's JSON schema.
  if (!partial && resolved.structured !== undefined) {
    assertRecordable(resolved);
  }

  return resolved;
}

/** A resolved body, held to the model's own schema in the form it is recorded in, so `evolve` reads only what it declared. */
export function checkBody(schema: ZodType | undefined, body: JsonValue | undefined): void {
  if (schema === undefined || body === undefined) {
    return;
  }

  const checked = schema.safeParse(body);

  if (!checked.success) {
    throw invalid(`its body fails the model's schema: ${z.prettifyError(checked.error)}`);
  }
}

function isValidTokenCount(value: unknown): boolean {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0;
}

/** Checked before anything sums it: one `NaN` makes a running total `NaN`, and a limit never trips. */
export function checkUsage(usage: unknown): void {
  if (usage === undefined) {
    return;
  }

  if (typeof usage === 'object' && usage !== null && !Array.isArray(usage)) {
    const candidate = usage as Record<string, unknown>;

    if (
      isValidTokenCount(candidate.inputTokens)
      && isValidTokenCount(candidate.outputTokens)
      && isValidTokenCount(candidate.totalTokens)
      && isValidTokenCount(candidate.cacheReadInputTokens)
      && isValidTokenCount(candidate.cacheWriteInputTokens)
    ) {
      return;
    }
  }

  const checked = usageSchema.safeParse(usage);

  if (!checked.success) {
    throw CoreErrors.MODEL_REQUEST_FAILED.create(`the model reported invalid usage: ${z.prettifyError(checked.error)}`, { reason: 'invalid-usage' });
  }
}
