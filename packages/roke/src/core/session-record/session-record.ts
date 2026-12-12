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
import { CoreErrors } from '../errors.js';
import type { TurnResult, Answer, PauseMetadata, RecordedAction, RecordedDecision, RunMetadata, Summary, Usage } from '../types/index.js';

export const SESSION_RECORD_VERSION = 1;

/**
 * DynamoDB's nesting limit. Without a stated cap the ceiling is the call stack, so acceptance would
 * not be a property of the record.
 */
export const MAX_RECORD_DEPTH = 32;

/** Settled request ids a `state` record keeps after the settlements themselves are pruned. */
export const REMEMBERED_SETTLEMENTS = 64;

const MAX_REQUEST_ID_LENGTH = 256;
const MAX_HALT_REASON_LENGTH = 1_024;

const requestIdSchema = z.string().min(1).max(MAX_REQUEST_ID_LENGTH);

export type JsonValue = string | number | boolean | null | JsonValue[] | { [key: string]: JsonValue };
export type JsonObject = { [key: string]: JsonValue };

const INVALID_JSON = Symbol('invalid-json');

function cleanJsonObject(
  value: unknown,
  depth: number,
  seen: Set<object> | undefined,
): JsonObject | typeof INVALID_JSON {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return INVALID_JSON;
  }

  const proto = Object.getPrototypeOf(value) as object | null;

  if (
    (proto !== Object.prototype && proto !== null)
    || Symbol.toStringTag in value
    || Object.prototype.toString.call(value) !== '[object Object]'
    || Object.getOwnPropertySymbols(value).length > 0
  ) {
    return INVALID_JSON;
  }

  let activeSeen = seen;
  let tracked = false;

  if (depth > MAX_RECORD_DEPTH) {
    if (activeSeen === undefined) {
      activeSeen = new Set<object>();
    }
    else if (activeSeen.has(value)) {
      return INVALID_JSON;
    }

    activeSeen.add(value);
    tracked = true;
  }

  const keys = Object.keys(value);
  const record = value as Record<string, unknown>;
  let copy: JsonObject | undefined = proto === null ? {} : undefined;

  for (let i = 0; i < keys.length; ++i) {
    const key = keys[i]!;
    const prop = record[key];
    const cleaned = cleanJsonValue(prop, depth + 1, activeSeen);

    if (cleaned === INVALID_JSON) {
      if (tracked) {
        activeSeen!.delete(value);
      }
      return INVALID_JSON;
    }

    if (key === '__proto__') {
      if (copy === undefined) {
        copy = {};
        for (let j = 0; j < i; ++j) {
          const prevKey = keys[j]!;
          copy[prevKey] = record[prevKey] as JsonValue;
        }
      }
      continue;
    }

    if (cleaned !== prop && copy === undefined) {
      copy = {};
      for (let j = 0; j < i; ++j) {
        const prevKey = keys[j]!;
        copy[prevKey] = record[prevKey] as JsonValue;
      }
    }

    if (copy !== undefined) {
      copy[key] = cleaned;
    }
  }

  if (tracked) {
    activeSeen!.delete(value);
  }

  return copy ?? (value as JsonObject);
}

function cleanJsonValue(
  value: unknown,
  depth: number,
  seen: Set<object> | undefined,
): JsonValue | typeof INVALID_JSON {
  if (value === null) {
    return null;
  }

  const kind = typeof value;

  if (kind === 'string' || kind === 'boolean') {
    return value as string | boolean;
  }

  if (kind === 'number') {
    return Number.isFinite(value as number) ? (value as number) : INVALID_JSON;
  }

  if (kind !== 'object') {
    return INVALID_JSON;
  }

  if (Array.isArray(value)) {
    let activeSeen = seen;
    let tracked = false;

    if (depth > MAX_RECORD_DEPTH) {
      if (activeSeen === undefined) {
        activeSeen = new Set<object>();
      }
      else if (activeSeen.has(value)) {
        return INVALID_JSON;
      }

      activeSeen.add(value);
      tracked = true;
    }

    let copy: JsonValue[] | undefined;

    for (let i = 0; i < value.length; ++i) {
      if (!(i in value)) {
        if (tracked) {
          activeSeen!.delete(value);
        }
        return INVALID_JSON;
      }

      const item: unknown = value[i];
      const cleaned = cleanJsonValue(item, depth + 1, activeSeen);

      if (cleaned === INVALID_JSON) {
        if (tracked) {
          activeSeen!.delete(value);
        }
        return INVALID_JSON;
      }

      if (cleaned !== item && copy === undefined) {
        copy = value.slice(0, i) as JsonValue[];
      }

      if (copy !== undefined) {
        copy.push(cleaned);
      }
    }

    if (tracked) {
      activeSeen!.delete(value);
    }

    return copy ?? (value as JsonValue[]);
  }

  return cleanJsonObject(value, depth, seen);
}

// A JSON round-trip turns `NaN` and `Infinity` into a valid `null`, so the write boundary refuses them first.
const fastJsonValueSchema: z.ZodType<JsonValue> = z.unknown().transform((value, ctx) => {
  const cleaned = cleanJsonValue(value, 0, undefined);

  if (cleaned === INVALID_JSON) {
    ctx.addIssue({ code: 'custom', message: 'Expected a JSON value' });
    return z.NEVER;
  }

  return cleaned;
});

const fastJsonObjectSchema: z.ZodType<JsonObject> = z.unknown().transform((value, ctx) => {
  const cleaned = cleanJsonObject(value, 0, undefined);

  if (cleaned === INVALID_JSON) {
    ctx.addIssue({ code: 'custom', message: 'Expected a JSON object' });
    return z.NEVER;
  }

  return cleaned;
});

// Public schema: must remain convertible via `z.toJSONSchema(...)` for executables and structured output.
const exportedJsonValueSchema: z.ZodType<JsonValue> = z.lazy(() => z.union([
  z.string(),
  z.number(),
  z.boolean(),
  z.null(),
  z.array(exportedJsonValueSchema),
  z.record(z.string(), exportedJsonValueSchema),
]));

export const jsonObjectSchema: z.ZodType<JsonObject> = z.record(z.string(), exportedJsonValueSchema);

// A model field: JSON by the write boundary's serializer and by the parse a read starts from, so the
// schema holds its place and walks none of it.
const modelFieldSchema = z.unknown() as z.ZodType<JsonValue>;

// The same, where the field is required: `null` is a value, a missing key is not.
const requiredModelFieldSchema = z.unknown().refine((value) => value !== undefined, 'required') as z.ZodType<JsonValue>;

// A kernel field, strict on both paths.
const answerCutSchema = z.strictObject({
  kind: z.enum(['clipped', 'dropped']),
  cap: z.enum(['result', 'record']),
  bytes: z.number().int().nonnegative(),
  limit: z.number().int().positive(),
});

/**
 * `"<seq>"` for an `entry` record's entry, `"<seq>.<i>"` for a `compaction`'s i-th inserted summary.
 * Derived from the creating record, so there is no allocator and ids never collide.
 */
export type EntryId = string;

const CHAR_0 = 48;
const CHAR_9 = 57;
const CHAR_DOT = 46;

function parseCreatingSeq(value: string): number {
  const len = value.length;

  if (len === 0) {
    return -1;
  }

  const first = value.charCodeAt(0);
  if (first < CHAR_0 + 1 || first > CHAR_9) {
    return -1;
  }

  let seq = first - CHAR_0;
  let i = 1;

  while (i < len) {
    const code = value.charCodeAt(i);
    if (code === CHAR_DOT) {
      break;
    }
    if (code < CHAR_0 || code > CHAR_9) {
      return -1;
    }
    seq = seq * 10 + (code - CHAR_0);
    if (!Number.isSafeInteger(seq)) {
      return -1;
    }
    ++i;
  }

  if (i === len) {
    return seq;
  }

  ++i;
  if (i === len) {
    return -1;
  }

  const indexFirst = value.charCodeAt(i);
  if (indexFirst < CHAR_0 || indexFirst > CHAR_9) {
    return -1;
  }

  if (indexFirst === CHAR_0) {
    return i + 1 === len ? seq : -1;
  }

  let index = indexFirst - CHAR_0;
  ++i;

  while (i < len) {
    const code = value.charCodeAt(i);
    if (code < CHAR_0 || code > CHAR_9) {
      return -1;
    }
    index = index * 10 + (code - CHAR_0);
    if (!Number.isSafeInteger(index)) {
      return -1;
    }
    ++i;
  }

  return seq;
}

function requireSafeInteger(value: number, min: number, what: string): void {
  if (!Number.isSafeInteger(value) || value < min) {
    throw CoreErrors.VALIDATION_FAILED.create(
      `${what} must be a safe integer >= ${min}: ${value}`,
      { [what]: value },
    );
  }
}

// Refuses what the grammar refuses: `entryId(1.5)` would collide with `insertedEntryId(1, 5)`.
export function entryId(seq: number): EntryId {
  requireSafeInteger(seq, 1, 'seq');

  return String(seq);
}

export function insertedEntryId(seq: number, index: number): EntryId {
  requireSafeInteger(seq, 1, 'seq');
  requireSafeInteger(index, 0, 'index');

  return `${seq}.${index}`;
}

export function isEntryId(value: string): boolean {
  return parseCreatingSeq(value) !== -1;
}

/** An id whose creating seq is below the retention floor was pruned, not corrupted. */
export function creatingSeqOf(id: EntryId): number {
  const seq = parseCreatingSeq(id);

  if (seq === -1) {
    throw CoreErrors.VALIDATION_FAILED.create(`Not an EntryId: "${id}"`, { id });
  }

  return seq;
}

const entryIdSchema = z.string().refine(isEntryId, 'not an EntryId');

// The reader carries an action without acting on its keys, so an unknown key is refused on append
// and stripped on read. Stripped, not preserved: a kept key would reach a provider that does not
// know it and escape the privacy redactor. What the reader acts on stays strict on both paths, and
// branch sets (record kinds, enums) stay closed.

type PayloadObject = <Shape extends z.core.$ZodLooseShape>(shape: Shape) => z.ZodObject<Shape, z.core.$ZodObjectConfig>;

// Shapes, not schemas: the read tree adds the envelope, and a refined schema cannot be extended.
const openingShape = {
  kind: z.literal('entry'),
  entry: z.literal('opening'),
  requestId: requestIdSchema.optional(),
  steer: z.literal(true).optional(),
  resume: z.literal(true).optional(),
  input: requiredModelFieldSchema,
};

const answerShape = {
  kind: z.literal('entry'),
  entry: z.literal('answer'),
  actionId: z.string().min(1),
  status: z.enum(['success', 'error']),
  output: modelFieldSchema.optional(),
  cut: answerCutSchema.optional(),
  sessionState: fastJsonObjectSchema.optional(),
};

function decisionShape(object: PayloadObject) {
  const action = object({
    id: z.string().min(1),
    name: z.string().min(1),
    input: fastJsonObjectSchema,
  });

  return {
    kind: z.literal('entry'),
    entry: z.literal('decision'),
    op: z.enum(['act', 'finish']),
    actions: z.array(action).min(1).optional(),
    text: z.string().min(1).optional(),
    structured: fastJsonValueSchema.optional(),
    body: modelFieldSchema.optional(),
  };
}

// A kernel-shaped wrapper around one model field, strict on both paths: `null` is a body, a missing key is not.
const summarySchema = z.strictObject({ body: requiredModelFieldSchema });

const summaryEntry = { kind: z.literal('entry'), entry: z.literal('summary'), body: requiredModelFieldSchema };

// One encoding per fact: an act holds its actions and no words, a finish its words and no actions.
function agreesWithOp(body: { op: string; actions?: unknown; text?: unknown; structured?: unknown }): boolean {
  if (body.op === 'act') {
    return body.actions !== undefined && body.text === undefined && body.structured === undefined;
  }

  return body.actions === undefined;
}

const OP_DISAGREES = { message: 'an act holds an action and no words, and a finish no action', path: ['op'] };

// A drop leaves nothing and a clip leaves the head of a string: a record that says otherwise was not cut by the kernel.
function cutAgrees(body: { output?: unknown; cut?: { kind: string } }): boolean {
  if (body.cut === undefined) {
    return true;
  }

  return body.cut.kind === 'dropped' ? body.output === undefined : typeof body.output === 'string';
}

const CUT_DISAGREES = { message: 'a dropped output is absent and a clipped one is a string', path: ['cut'] };

// One mark at most: a steer is taken by a running turn, a resume's words continue a paused one.
function marksOnce(body: { steer?: true; resume?: true }): boolean {
  return body.steer === undefined || body.resume === undefined;
}

const MARKED_TWICE = { message: 'an opening is a steer or a resume\'s words, not both', path: ['resume'] };

// The constraint is the assertion: a schema that drifts from its runtime type fails to compile.
type AssertNarrowing<Persisted extends Runtime, Runtime> = Persisted;

/** The record a decision resolves to, held to the record's schema before the model call completes. */
export const decisionBodySchema = z.strictObject(decisionShape(z.strictObject)).refine(agreesWithOp, OP_DISAGREES);

const writeAnswer = z.strictObject(answerShape);

// Proven against the write tree only: the read tree infers identically, so its stripping is tested instead.
export type PersistedAnswer = AssertNarrowing<Omit<z.infer<typeof writeAnswer>, 'kind' | 'entry'>, Answer>;
export type PersistedAction = AssertNarrowing<NonNullable<z.infer<typeof decisionBodySchema>['actions']>[number], RecordedAction>;
export type PersistedSummary = AssertNarrowing<z.infer<typeof summarySchema>, Summary>;

const usageSchema = z.strictObject({
  inputTokens: z.number().int().nonnegative(),
  outputTokens: z.number().int().nonnegative(),
  totalTokens: z.number().int().nonnegative(),
  cacheReadInputTokens: z.number().int().nonnegative(),
  cacheWriteInputTokens: z.number().int().nonnegative(),
});

const gatedCallSchema = z.strictObject({
  actionId: z.string().min(1),
  actionName: z.string().min(1),
  actionInput: fastJsonObjectSchema,
  value: fastJsonValueSchema.optional(),
});

const pauseMetadataSchema = z.discriminatedUnion('reason', [
  z.strictObject({
    reason: z.literal('immediate'),
    timestamp: z.number().int().nonnegative(),
    calls: z.array(gatedCallSchema).min(1),
    terminationMessage: z.string(),
  }),
  z.strictObject({
    reason: z.literal(['defer', 'reenter']),
    timestamp: z.number().int().nonnegative(),
    actionId: z.string().min(1),
    actionName: z.string().min(1),
    actionInput: fastJsonObjectSchema,
    value: fastJsonValueSchema.optional(),
    state: fastJsonValueSchema.optional(),
    terminationMessage: z.string(),
  }),
  z.strictObject({
    reason: z.literal('budget_exhausted'),
    timestamp: z.number().int().nonnegative(),
    terminationMessage: z.string(),
    code: z.string().optional(),
  }),
]);

const recordedDecisionSchema = z.discriminatedUnion('kind', [
  z.strictObject({ actionId: z.string().min(1), kind: z.literal('allow') }),
  z.strictObject({ actionId: z.string().min(1), kind: z.literal('deny'), message: z.string().optional() }),
  z.strictObject({ actionId: z.string().min(1), kind: z.literal('edit'), input: fastJsonObjectSchema }),
  z.strictObject({ actionId: z.string().min(1), kind: z.literal('respond'), text: z.string() }),
]);

export type PersistedRecordedDecision = AssertNarrowing<z.infer<typeof recordedDecisionSchema>, RecordedDecision>;

const reducedStateShape = {
  sessionState: fastJsonObjectSchema,
  pause: pauseMetadataSchema.optional(),
  tokenUsage: usageSchema.optional(),
  retainedFromSeq: z.number().int().positive(),
};

const reducedStateSchema = z.strictObject({
  ...reducedStateShape,
  // Oldest first, so a retry is still refused after compaction. Ids only: 64 results would not be small.
  settledRequests: z.array(requestIdSchema).max(REMEMBERED_SETTLEMENTS).optional(),
  // Only a resume's claim writes it. Read as an event (the latest claim, with its own seq), not as control state.
  resume: z.strictObject({
    requestId: requestIdSchema.optional(),
    /** One per gated call of the pause it claims, in the pause's order. */
    decisions: z.array(recordedDecisionSchema).optional(),
  }).optional(),
});

/**
 * Written whole: the latest committed `state` record is the control state. The one exception is
 * `resume`, which the fold reads as an event: the latest claim stands across later `state`
 * records, with the claim record's own seq.
 */
export type ReducedState = z.infer<typeof reducedStateSchema>;

export type PersistedPauseMetadata = AssertNarrowing<z.infer<typeof pauseMetadataSchema>, PauseMetadata>;
export type PersistedUsage = AssertNarrowing<z.infer<typeof usageSchema>, Usage>;

// Opaque on both paths: the kernel carries a request's input and never reads it.
const requestInputSchema = z.discriminatedUnion('kind', [
  z.strictObject({ kind: z.literal('input'), input: requiredModelFieldSchema }),
  z.strictObject({ kind: z.literal('resume'), payload: fastJsonValueSchema.optional() }),
]);

/** A request's input is the value its opening will hold. */
export type RequestInput =
  | { readonly kind: 'input'; readonly input: JsonValue }
  | { readonly kind: 'resume'; readonly payload?: JsonValue };

export type PersistedRequestInput = AssertNarrowing<z.infer<typeof requestInputSchema>, RequestInput>;

/** `queue` is never written: an ordinary admission's record is the one it always was. */
export type RequestDelivery = 'queue' | 'steer';

const ephemeralSchema = z.array(z.enum(['metadata', 'on', 'outputSchema']));

/** Inputs a replay runs without: functions and schemas are not records. */
export type EphemeralInput = z.infer<typeof ephemeralSchema>[number];

type PersistedError = {
  code: string;
  message: string;
  retryable?: boolean;
  details?: JsonObject;
  clientMessage?: string;
  suppressed?: PersistedError[];
} & ({ kind: 'failure' | 'defect' } | { kind: 'interrupted'; reason: string; scope: 'local' | 'all' });

function definePersistedError(object: PayloadObject): z.ZodType<PersistedError> {
  const schema: z.ZodType<PersistedError> = z.lazy(function () {
    const common = {
      code: z.string(),
      message: z.string(),
      retryable: z.boolean().optional(),
      details: fastJsonObjectSchema.optional(),
      clientMessage: z.string().optional(),
      suppressed: z.array(schema).optional(),
    };

    return z.discriminatedUnion('kind', [
      object({ ...common, kind: z.enum(['failure', 'defect']) }),
      object({ ...common, kind: z.literal('interrupted'), reason: z.string(), scope: z.enum(['local', 'all']) }),
    ]);
  });

  return schema;
}

function definePersistedResult(object: PayloadObject) {
  return object({
    text: z.string(),
    stopReason: z.enum(['actions', 'finished', 'partial']).optional(),
    detail: fastJsonObjectSchema.optional(),
    outcome: z.enum(['success', 'failure', 'suspended', 'budget_exhausted', 'stuck']),
    metadata: object({
      iterations: z.number().int().nonnegative(),
      elapsedMs: z.number().nonnegative(),
      tokenUsage: usageSchema.optional(),
    }),
    terminationReason: z.string().optional(),
    error: definePersistedError(object).optional(),
    structured: fastJsonValueSchema.optional(),
  });
}

const persistedTurnResultSchema = definePersistedResult(z.strictObject);
const readPersistedResult = definePersistedResult(z.object);

// A retry answers with the session it was sent to, which a fork's copy is not, and no retry reads the action log.
type StoredTurnResult = Omit<TurnResult, 'sessionId' | 'metadata'> & { metadata: Omit<RunMetadata, 'actionLog'> };

export type PersistedTurnResult = AssertNarrowing<z.infer<typeof persistedTurnResultSchema>, StoredTurnResult>;

/**
 * Cut to fit the record cap, in this order: `structured` and the error's `details`/`suppressed`
 * left out, then `text`, `terminationReason` and the error's `message` shortened.
 */
const settlementTrimSchema = z.enum(['structured', 'error', 'text', 'terminationReason']);

export type SettlementTrim = z.infer<typeof settlementTrimSchema>;

// Strict on both paths, or a request could run differently from how it was admitted. Only the stored result reads tolerantly.
const admittedShape = {
  kind: z.literal('request'),
  op: z.literal('admitted'),
  requestId: requestIdSchema,
  sessionId: z.string().min(1),
  input: requestInputSchema,
  delegation: fastJsonValueSchema.optional(),
  ephemeral: ephemeralSchema.optional(),
  deliver: z.literal('steer').optional(),
};

const attemptShape = {
  kind: z.literal('request'),
  op: z.literal('attempt'),
  requestId: requestIdSchema,
  attempt: z.number().int().min(2),
};

// No `requestId`: one halt covers every request admitted before it, so its own seq is the cut.
const haltShape = {
  kind: z.literal('request'),
  op: z.literal('halt'),
  action: z.literal('cancel'),
  reason: z.string().max(MAX_HALT_REASON_LENGTH).optional(),
};

function settledShape(result: typeof persistedTurnResultSchema | typeof readPersistedResult) {
  return {
    kind: z.literal('request'),
    op: z.literal('settled'),
    requestId: requestIdSchema,
    attempt: z.number().int().positive(),
    result,
    trimmed: z.array(settlementTrimSchema).min(1).optional(),
  };
}

const envelopeTail = {
  seq: z.number().int().positive(),
  epoch: z.number().int().positive(),
  at: z.number().int().nonnegative(),
};

const envelopeShape = { v: z.literal(SESSION_RECORD_VERSION), ...envelopeTail };

const pinSchema = z.union([z.literal('none'), z.strictObject({ id: z.string().min(1), version: z.number().int().nonnegative() })]);

/** The model a session is written under: `'none'` for a model with no identity. */
export type ModelPin = z.infer<typeof pinSchema>;

const recordShapes = {
  // Strict on both paths: an ignored clause would commit part of the writer's transaction.
  compaction: {
    kind: z.literal('compaction'),
    reason: z.string().min(1),
    drop: z.array(entryIdSchema).optional(),
    // A list: summarizing two spans around a kept exchange needs two anchors.
    insert: z.array(z.strictObject({
      before: z.union([entryIdSchema, z.literal('end')]),
      summaries: z.array(summarySchema).min(1),
    })).optional(),
  },
  // Control state is written whole, so a key dropped on read is erased by the next append.
  state: {
    kind: z.literal('state'),
    state: reducedStateSchema,
    pin: pinSchema,
  },
  actionIntent: {
    kind: z.literal('action-intent'),
    anchor: entryIdSchema,
    actionIds: z.array(z.string().min(1)).min(1),
  },
};

// A running turn takes a steer as an opening, so a log that steers a resume is refused on both paths.
function steersAnInput<T extends z.ZodType<{ readonly input: RequestInput; readonly deliver?: 'steer' }>>(admitted: T): T {
  return admitted.refine((body) => body.deliver === undefined || body.input.kind === 'input', { message: 'a steer carries an input, not a resume', path: ['deliver'] });
}

/** The store assigns the envelope, so `seq` is not the writer's to pick. */
const writeEntry = z.discriminatedUnion('entry', [
  z.strictObject(openingShape).refine(marksOnce, MARKED_TWICE),
  decisionBodySchema,
  writeAnswer.refine(cutAgrees, CUT_DISAGREES),
  z.strictObject(summaryEntry),
]);

// Strict at the record, as every record is: what the reader carries without acting on is inside an action.
const readEntry = z.discriminatedUnion('entry', [
  z.strictObject({ ...envelopeShape, ...openingShape }).refine(marksOnce, MARKED_TWICE),
  z.strictObject({ ...envelopeShape, ...decisionShape(z.object) }).refine(agreesWithOp, OP_DISAGREES),
  z.strictObject({ ...envelopeShape, ...answerShape }).refine(cutAgrees, CUT_DISAGREES),
  z.strictObject({ ...envelopeShape, ...summaryEntry }),
]);

export const sessionRecordBodySchema = z.discriminatedUnion('kind', [
  writeEntry,
  z.strictObject(recordShapes.compaction),
  z.strictObject(recordShapes.state),
  z.strictObject(recordShapes.actionIntent),
  z.discriminatedUnion('op', [
    steersAnInput(z.strictObject(admittedShape)),
    z.strictObject(attemptShape),
    z.strictObject(settledShape(persistedTurnResultSchema)),
    z.strictObject(haltShape),
  ]),
]);

const sessionRecordSchema = z.discriminatedUnion('kind', [
  readEntry,
  z.strictObject({ ...envelopeShape, ...recordShapes.compaction }),
  z.strictObject({ ...envelopeShape, ...recordShapes.state }),
  z.strictObject({ ...envelopeShape, ...recordShapes.actionIntent }),
  z.discriminatedUnion('op', [
    steersAnInput(z.strictObject({ ...envelopeShape, ...admittedShape })),
    z.strictObject({ ...envelopeShape, ...attemptShape }),
    z.strictObject({ ...envelopeShape, ...settledShape(readPersistedResult) }),
    z.strictObject({ ...envelopeShape, ...haltShape }),
  ]),
]);

export type SessionRecordBody = z.infer<typeof sessionRecordBodySchema>;
export type SessionRecord = z.infer<typeof sessionRecordSchema>;

export type EntryRecord = Extract<SessionRecord, { kind: 'entry' }>;
export type CompactionRecord = Extract<SessionRecord, { kind: 'compaction' }>;
export type RequestRecord = Extract<SessionRecord, { kind: 'request' }>;

function isUnsupportedVersion(version: unknown): version is number {
  return typeof version === 'number' && Number.isInteger(version) && version > 0 && version !== SESSION_RECORD_VERSION;
}

/** The depth cap and `__proto__` rule are enforced once at write by `prepareRecord`, not re-walked here. */
export function parseSessionRecord(input: unknown): SessionRecord {
  const version = (input as { v?: unknown } | null)?.v;

  // Only a real other version means another kernel wrote it, whose remedy is to leave the session
  // alone. A missing or non-numeric `v` is a broken record and fails as `VALIDATION_FAILED`.
  if (isUnsupportedVersion(version)) {
    throw CoreErrors.RECORD_VERSION_UNSUPPORTED.create(
      `Unsupported session record version: ${JSON.stringify(version)} (supported: ${SESSION_RECORD_VERSION})`,
      { found: version, supported: SESSION_RECORD_VERSION },
    );
  }

  const parsed = sessionRecordSchema.safeParse(input);

  if (!parsed.success) {
    throw CoreErrors.VALIDATION_FAILED.create(
      `Invalid session record: ${z.prettifyError(parsed.error)}`,
      { issues: parsed.error.issues },
    );
  }

  return parsed.data;
}
