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

import type { ZodType } from 'zod';
import type { EntryId, JsonObject, JsonValue } from '../session-record/session-record.js';
import type { ExecutableSpec, ProcessMethod, RuntimeEvent, Usage } from './execution.js';

/** Content-free, so a model call's start is O(1) however long the history; `aroundModelCall` sees the ask. */
export interface ModelCallInputSummary {
  kind: 'summary';
  entryCount: number;
}

/** Not an invocation: the kernel may reject, gate or suspend it, or run it. */
export interface Action {
  name: string;
  input: Record<string, unknown>;
  /** When absent the kernel assigns one before the record. */
  id?: string;
}

/** An action as the record holds it, under the id the kernel holds it by. */
export interface RecordedAction {
  readonly id: string;
  readonly name: string;
  readonly input: JsonObject;
}

export interface ActDecision<TDetail extends JsonObject = JsonObject, TBody extends JsonValue = JsonValue> {
  kind: 'act';
  actions: Action[];
  detail?: TDetail;
  /** Recorded with the decision, for the model's own `evolve`. The kernel never reads it. */
  body?: TBody;
}

/** `partial` marks a finish cut short by an output limit or deadline; it is never recorded. */
export interface FinishDecision<TDetail extends JsonObject = JsonObject, TBody extends JsonValue = JsonValue> {
  kind: 'finish';
  text?: string;
  structured?: unknown;
  partial?: true;
  detail?: TDetail;
  /** Recorded with the decision, for the model's own `evolve`. The kernel never reads it. */
  body?: TBody;
}

/** The kernel validates, carries and persists `detail` but never reads it. Usage rides `execution.completed`. */
export type Decision<TDetail extends JsonObject = JsonObject, TBody extends JsonValue = JsonValue> = ActDecision<TDetail, TBody> | FinishDecision<TDetail, TBody>;

export type StopReason = 'actions' | 'finished' | 'partial';

export type EntryKind = 'opening' | 'decision' | 'answer' | 'summary';

/** What a bound did to an answer's output. `bytes` is what was measured against `limit`: the output's for `result`, at least the record's for `record`. */
export interface AnswerCut {
  readonly kind: 'clipped' | 'dropped';
  readonly cap: 'result' | 'record';
  readonly bytes: number;
  readonly limit: number;
}

/** One action's outcome. `output` is absent when the executable returned nothing or a bound dropped it. */
export interface Answer {
  readonly actionId: string;
  readonly status: 'success' | 'error';
  readonly output?: JsonValue;
  readonly cut?: AnswerCut;
}

/** The `output` of every answer the kernel authors, always with `status: 'error'`: a model switches on `code`. */
export interface AnswerError {
  readonly code: string;
  readonly message: string;
  readonly details?: JsonObject;
}

/**
 * One fact the log holds, its fields read once when it is folded. Every kind has the same shape, so
 * the reads a turn start makes over every entry stay monomorphic; a field another kind owns is
 * undefined. Frozen when it is folded, with each of its actions; `actions` is readonly by type
 * only, and an action's `input`, an answer's `output`, an opening's `input` and a `body` are the
 * record's own values, not copies: never mutate any of them. A folded entry keeps its first
 * reader's `reading` beside it, off its keys; an entry built by hand keeps none. The entry and its
 * reading fill one allocation class: a seventeenth field costs every folded entry 32 bytes.
 */
export interface SpineEntry {
  readonly id: EntryId;
  /** The record that created it: an inserted summary's is its compaction's. */
  readonly seq: number;
  readonly kind: EntryKind;
  /** A decision's. */
  readonly op: 'act' | 'finish' | undefined;
  /** A decision's actions, in order: one or more on an act, none on a finish. */
  readonly actions: readonly RecordedAction[] | undefined;
  /** A finish's words, absent when it gave none. */
  readonly text: string | undefined;
  readonly structured: JsonValue | undefined;
  /** A decision's or a summary's: the model's own value, which the kernel never reads. */
  readonly body: JsonValue | undefined;
  /** An answer's. */
  readonly actionId: string | undefined;
  readonly status: 'success' | 'error' | undefined;
  readonly output: JsonValue | undefined;
  readonly cut: AnswerCut | undefined;
  /** An opening's: the value its request, steer or resume gave, as the record holds it. The kernel never reads it. */
  readonly input: JsonValue | undefined;
  /** An opening's. */
  readonly requestId: string | undefined;
  /** Taken by a running turn. */
  readonly steer: true | undefined;
  /** A resume's words, inside the turn it resumes; never with `steer`. */
  readonly resume: true | undefined;
}

export type TurnOpening =
  | { readonly kind: 'request'; readonly input: JsonValue; readonly metadata?: Readonly<Record<string, unknown>> }
  | { readonly kind: 'resume'; readonly payload: unknown; readonly metadata?: Readonly<Record<string, unknown>> };

/**
 * Frozen, with `executables` and `data` copied; `listedExecutables` is the registry's own frozen
 * array, and `state` is the model's own, possibly mutable, object. `spine` and `search` read the
 * record lazily, so call them during the call or not at all.
 */
export interface ModelAsk<S = unknown> {
  readonly state: S;
  /** After `beforeExecutableSelection`: what an action may name this call, a subset of `listedExecutables` by name, in its order. */
  readonly executables: readonly ExecutableSpec[];
  /**
   * Every executable the turn's registry holds, in registration order, whatever `beforeExecutableSelection`
   * chose: the same array on every call of an opened harness, so a source may key what it builds
   * from it by identity.
   */
  readonly listedExecutables: readonly ExecutableSpec[];
  /**
   * Values for this call alone, never recorded and never read by the kernel: first the
   * `transientData` of the executables that succeeded since the last call, in the order they settled,
   * then `beforeModelCall` data in registration order. A model narrows them by its own
   * discriminant; one that needs a value later records it through its own decision.
   */
  readonly data: readonly unknown[];
  /** What hooks see as `iterations`; a seeded resume's deferred action is iteration 1. */
  readonly iteration: number;
  readonly outputSchema?: ZodType;
  /** Set once a finish's `structured` failed `outputSchema`. */
  readonly validation?: { readonly attempt: number; readonly error: string };
  /** Absent when the loop runs over no session log. */
  readonly spine?: () => readonly SpineEntry[];
  /** Best first. Absent when the store offers no search. */
  readonly search?: (query: string, options?: { limit?: number }) => Promise<readonly SpineEntry[]>;
}

/** `in-loop` is before every model call; `overflow` is forced when the provider rejects the request as too large. */
export type CompactionTrigger = 'turn-entry' | 'resume' | 'in-loop' | 'overflow';

type CompactionStatus = 'applied' | 'skipped' | 'declined' | 'failed';

type CompactionProgressBase = {
  readonly kind: 'compaction';
  readonly status: CompactionStatus;
  readonly trigger: CompactionTrigger;
  /** Spine entries before and after; equal unless `applied`. */
  readonly entries: { readonly before: number; readonly after: number };
};

/**
 * The details of every compaction progress event, narrowed by `status`. Each consultation ends in
 * one from the step (`turn:compaction`); `declined` is the model's "no", `skipped` an op the spine
 * cannot take, `failed` a model that threw or timed out. A model may add its own, `skipped` with
 * its reason, under its consultation's execution.
 */
export type CompactionProgress =
  | (CompactionProgressBase & { readonly status: 'applied'; readonly dropped: number; readonly inserted: number; readonly records: number })
  | (CompactionProgressBase & { readonly status: 'skipped'; readonly reason: string; readonly [detail: string]: unknown })
  | (CompactionProgressBase & { readonly status: 'declined' })
  | (CompactionProgressBase & { readonly status: 'failed'; readonly code: string; readonly error: string });

/**
 * What a compaction inserts in place of the entries it dropped: the model's own value, never a
 * fact. The kernel checks that it is JSON and under the record cap, and never reads it.
 */
export interface Summary {
  readonly body: JsonValue;
}

/** Applied `drop`, then each `insert` group in order; an inserted id is `<seq>.<i>` across groups. */
export interface CompactionOp {
  readonly drop?: readonly EntryId[];
  readonly insert?: readonly { readonly before: EntryId | 'end'; readonly summaries: readonly Summary[] }[];
}

/** Frozen. `entries` is the live spine, read during the call; an op naming a `pinned` entry is skipped. */
export interface CompactionAsk<S = unknown> {
  readonly state: S;
  readonly entries: readonly SpineEntry[];
  readonly pinned: ReadonlySet<EntryId>;
  readonly trigger: CompactionTrigger;
  readonly tokenUsage: Readonly<Usage>;
  /** Model calls so far this turn; 0 at turn entry and resume. */
  readonly iteration: number;
  readonly request: TurnOpening;
  /** Best first. Absent without a session log, or when its store offers no search. */
  readonly search?: ModelAsk['search'];
}

/**
 * For a compaction that makes a model call. `parentExecutionId` is the compaction's own id, so its
 * model calls are never counted as the turn's.
 */
export interface CompactionStrategyContext {
  readonly emit: (event: RuntimeEvent) => void;
  readonly signal?: AbortSignal;
  readonly parentExecutionId?: string;
}

/**
 * The loop holds the state: `init` seeds it from the turn's request and nothing else, `evolve`
 * folds one spine entry into it (every entry at each turn start and after each compaction, then
 * each entry as the loop records it), and `decide`'s own terminal carries a `Decision<D>`.
 * `evolve` runs once per spine entry at every turn start, so it must not copy the state per
 * entry; it may mutate and return its argument, and the loop keeps only the latest.
 */
export interface Model<D extends JsonObject = JsonObject, S = unknown, B extends JsonValue = JsonValue> {
  /** Pinned on the session's `state` record: a session written under one identity is refused under another. */
  readonly identity?: ModelIdentity;
  /** Checked on every decision's `body` in the JSON form it is recorded in, the value `evolve` reads. */
  readonly body?: ZodType<B>;
  /**
   * Checked on a request's input where the request is accepted: by `turn` before the session is
   * opened, and by a host's `send` before it is admitted, a steer included. One that fails is
   * refused with `INPUT_SCHEMA_INVALID` and nothing is recorded. A check, not a transform: the
   * input is recorded as sent. An opening marked `resume`, and a steer a caller's own
   * `SteeringSource` hands over, are not requests and are not checked.
   */
  readonly input?: ZodType;
  // Methods, so the loop's slot takes a `Model<D, S>` for any `S`.
  init(request: TurnOpening): S;
  evolve(state: S, entry: SpineEntry): S;
  readonly decide: ProcessMethod<ModelAsk<S>, Decision<D, B>>;
  /**
   * Consulted at turn entry, on resume, before every model call, and once on a provider overflow;
   * a model without it never compacts. `undefined` declines. One that throws or outlives
   * `hookTimeoutMs` is skipped with an event and never fails the turn.
   */
  compact?(ask: CompactionAsk<S>, ctx: CompactionStrategyContext): CompactionOp | undefined | Promise<CompactionOp | undefined>;
  /**
   * The words a store's search finds the entry by. Called once, as the entry is recorded over a
   * session log whose store offers search, a compaction's inserted summaries included; `undefined`
   * or `''` indexes nothing. A model without it indexes nothing: the kernel does not guess which
   * strings in a value are words. A pure function of the entry. The index is written with the
   * record and never rebuilt, so a changed rule applies only to entries recorded after it.
   */
  index?(entry: SpineEntry): string | undefined;
}

export interface ModelIdentity {
  readonly id: string;
  readonly version: number;
}
