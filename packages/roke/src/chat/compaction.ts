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

import type {
  CompactionAsk,
  CompactionOp,
  CompactionProgress,
  CompactionStrategyContext,
  CompactionTrigger,
  EntryId,
  ProducerRef,
  SpineEntry,
  Summary,
  TurnOpening,
  Usage,
} from '../core/index.js';
import type { ContentBlock } from './content-block.js';
import type { Message } from './message.js';
import { eventsFor } from '../core/index.js';
import { validateMessageStructure } from './message-validation.js';
import { summaryBody } from './summary.js';
import type { TokenEstimator } from './token-estimator.js';
import { messageOf, roleOf, sends, transcript } from './transcript.js';
import type { Transcript } from './transcript.js';

/** Blocks compare by reference, in order. Metadata is ignored: the fold restamps span tags from the blocks. */
export function sameContent(message: Message, role: Message['role'], blocks: readonly ContentBlock[]): boolean {
  const content = message.content;

  if (message.role !== role || content.length !== blocks.length) {
    return false;
  }

  for (let i = 0; i < blocks.length; ++i) {
    if (blocks[i] !== content[i]) {
      return false;
    }
  }

  return true;
}

/**
 * Absolute tokens, cache reads counted. `current` is the last reported prompt, or an estimate, plus
 * what was appended since; the estimate counts the system always, and the tools, guidance, context
 * and instruction of the last call over this transcript once there is one, wherever
 * `contextPlacement` put them. Nothing gates on `trigger` and `target` but the strategy.
 */
export interface CompactionOccupancy {
  readonly current: number;
  readonly trigger?: number;
  readonly target?: number;
}

export type CompactionRequest = TurnOpening;

/**
 * `messages` is the transcript a chat model is sent, the entries the kernel protects left out:
 * consecutive answers are one message. `entries` are the entries those messages stand for.
 * `iteration` is 0 at turn entry and resume.
 */
export interface CompactionContext {
  readonly messages: readonly Message[];
  readonly entries: readonly SpineEntry[];
  readonly tokenUsage: Readonly<Usage>;
  readonly occupancy: CompactionOccupancy;
  readonly iteration: number;
  readonly trigger: CompactionTrigger;
  readonly request: CompactionRequest;
  /** Best first. Absent without a session log, or when its store offers no search. */
  readonly search?: (query: string, options?: { limit?: number }) => Promise<readonly SpineEntry[]>;
}

export interface CompactionResult {
  messages: Message[];
}

/**
 * Owns both when and how: consulted at every safe boundary. One that throws or exceeds
 * `hookTimeoutMs` is skipped for that boundary with an event; it never fails the turn.
 */
export interface CompactionStrategy {
  compact(context: CompactionContext, ctx?: CompactionStrategyContext): CompactionResult | Promise<CompactionResult>;
}

/** Compared by identity: a result holding the context's own messages, in order, writes nothing. */
export function unchanged(context: Pick<CompactionContext, 'messages'>): CompactionResult {
  return { messages: [...context.messages] };
}

export function isOverTrigger(context: Pick<CompactionContext, 'occupancy'>): boolean {
  const { current, trigger } = context.occupancy;

  return trigger !== undefined && current >= trigger;
}

/**
 * `triggerTokens` and `targetTokens` reach the strategy as `context.occupancy`; nothing else reads
 * them. Occupancy is counted by the model's one estimator, `ChatModelOptions.estimateTokens`.
 */
export interface ChatCompactionOptions {
  readonly strategy: CompactionStrategy;
  readonly triggerTokens?: number;
  readonly targetTokens?: number;
}

/** The model's estimator and its system's count: what compaction's estimate adds beside the transcript. */
export interface CompactionCost {
  readonly estimate: TokenEstimator;
  readonly system: number;
}

const SKIP_REF: ProducerRef = { id: 'model:chat-compaction', kind: 'model', name: 'chat-compaction' };

interface PromptAnchor {
  /** The transcript's share of the prompt measured: what that call carried beside it left out. */
  readonly tokens: number;
  readonly messages: number;
  /** The last message measured: an answer joined onto it replaces it without adding one. */
  readonly last: Message | undefined;
}

// Keyed by the state the loop holds, which it replaces at every rebuild and `transcript.evolve`
// keeps between rebuilds: an anchor lives exactly as long as the transcript it measured. One model
// serves every session, so what a call carried is kept here, per transcript, never in the model.
const anchors = new WeakMap<Transcript, PromptAnchor>();
const callNotes = new WeakMap<Transcript, number>();

function anchorOf(state: Transcript, tokens: number): PromptAnchor {
  return { tokens, messages: state.messages.length, last: state.messages.at(-1) };
}

// Cache reads and writes occupy the window whatever a spend policy counts; output is not the prompt.
function promptOccupancy(usage: Usage): number {
  return usage.inputTokens + usage.cacheReadInputTokens + usage.cacheWriteInputTokens;
}

/** What a call that reported usage was sent, so the next estimate covers only what came after. */
export function notePrompt(state: Transcript, usage: Usage): void {
  anchors.set(state, anchorOf(state, promptOccupancy(usage) - (callNotes.get(state) ?? 0)));
}

/** What the call being built over `state` carries beside it: the system, the tools, the guidance, the context and the instruction. */
export function noteCall(state: Transcript, fixed: number): void {
  callNotes.set(state, fixed);
}

// What a join added to the last measured message: the joined message less the one measured.
function joinedSince(state: Transcript, anchor: PromptAnchor, estimate: TokenEstimator): number {
  const now = state.messages[anchor.messages - 1];

  return anchor.last === undefined || now === anchor.last ? 0 : estimate([now!]) - estimate([anchor.last]);
}

// Written back, so a provider that reports no usage still costs only what was appended since. The
// anchor holds the transcript's share alone, so the latest call's fixed part is added once and never
// accumulates; with no call yet over this transcript, the system is the one fixed part known.
function occupancyOf(state: Transcript, cost: CompactionCost): number {
  const { estimate } = cost;
  const anchor = anchors.get(state);
  const fixed = callNotes.get(state) ?? cost.system;

  if (anchor !== undefined) {
    const joined = joinedSince(state, anchor, estimate);

    if (anchor.messages >= state.messages.length) {
      const current = anchor.tokens + fixed + joined;

      if (joined !== 0) {
        anchors.set(state, anchorOf(state, current - fixed));
      }

      return current;
    }

    const current = anchor.tokens + fixed + joined + estimate(state.messages.slice(anchor.messages));
    anchors.set(state, anchorOf(state, current - fixed));

    return current;
  }

  const current = fixed + estimate(state.messages);
  anchors.set(state, anchorOf(state, current - fixed));

  return current;
}

/** One message of the transcript a strategy sees, and the entries it stands for. */
interface Viewed {
  message: Message;
  readonly entries: SpineEntry[];
  /** The index of its first entry. */
  readonly at: number;
}

interface Anchor {
  readonly entry: SpineEntry;
  readonly at: number;
}

interface View {
  readonly droppable: readonly Viewed[];
  readonly anchors: readonly Anchor[];
}

const VIEW_REQUEST: TurnOpening = { kind: 'request', input: null };

// Each run between pinned entries is folded as chat sends it, so a run's answers join as they do in the call.
function viewOf(entries: readonly SpineEntry[], pinned: ReadonlySet<EntryId>): View {
  const droppable: Viewed[] = [];
  const anchors: Anchor[] = [];
  let run: Transcript | undefined;

  for (let at = 0; at < entries.length; ++at) {
    const entry = entries[at]!;
    const last = droppable.at(-1);

    if (pinned.has(entry.id)) {
      anchors.push({ entry, at });
      run = undefined;
      continue;
    }

    // No words to send: it goes with the message before it, so dropping that drops it.
    if (!sends(entry)) {
      last?.entries.push(entry);
      continue;
    }

    run ??= transcript.init(VIEW_REQUEST);
    const sent = run.messages.length;
    run = transcript.evolve(run, entry);

    if (run.messages.length > sent) {
      droppable.push({ message: run.messages.at(-1)!, entries: [entry], at });
      continue;
    }

    last!.message = run.messages.at(-1)!;
    last!.entries.push(entry);
  }

  return { droppable, anchors };
}

function isSameTranscript(before: readonly Message[], after: readonly Message[]): boolean {
  return before.length === after.length && before.every((message, i) => message === after[i]);
}

/** A block-identical copy counts as kept. A new message can only be a summary: words, not a call or an answer. */
type Classified =
  | { readonly kind: 'kept'; readonly viewed: Viewed }
  | { readonly kind: 'summary'; readonly summary: Summary; readonly message: Message };

type Derived =
  | { readonly kind: 'derived'; readonly op: CompactionOp; readonly merged: Message[] }
  | { readonly kind: 'reordered' }
  | { readonly kind: 'rewrites-fact' };

// Indexed by first block too, so a copy carrying the same blocks resolves to the input it copies.
function inputLookup(droppable: readonly Viewed[]): (message: Message) => Viewed | undefined {
  const byObject = new Map<Message, Viewed>();
  const byFirstBlock = new Map<unknown, Viewed[]>();

  for (let i = 0; i < droppable.length; ++i) {
    const viewed = droppable[i]!;
    byObject.set(viewed.message, viewed);
    const first = viewed.message.content[0];
    let sharing = byFirstBlock.get(first);

    if (sharing === undefined) {
      sharing = [];
      byFirstBlock.set(first, sharing);
    }

    sharing.push(viewed);
  }

  return function lookup(message) {
    const known = byObject.get(message);

    if (known) {
      return known;
    }

    if (message.content.length === 0) {
      return undefined;
    }

    const candidates = byFirstBlock.get(message.content[0]);

    if (candidates === undefined) {
      return undefined;
    }

    for (let i = 0; i < candidates.length; ++i) {
      const candidate = candidates[i]!;

      if (sameContent(message, candidate.message.role, candidate.message.content)) {
        return candidate;
      }
    }

    return undefined;
  };
}

function classify(droppable: readonly Viewed[], output: readonly Message[]): Classified[] | undefined {
  const lookup = inputLookup(droppable);
  const classified: Classified[] = [];

  for (const message of output) {
    const viewed = lookup(message);

    if (viewed) {
      classified.push({ kind: 'kept', viewed });
      continue;
    }

    const body = summaryBody(message);

    if (!body) {
      return undefined;
    }

    classified.push({ kind: 'summary', summary: { body }, message });
  }

  return classified;
}

/** Survivors keep their order: an operation over ids cannot move an entry. */
function expressible(classified: readonly Classified[]): boolean {
  let last = -1;

  for (const item of classified) {
    if (item.kind === 'summary') {
      continue;
    }

    if (item.viewed.at <= last) {
      return false;
    }

    last = item.viewed.at;
  }

  return true;
}

function nextKept(classified: readonly Classified[], from: number): Viewed | undefined {
  for (let i = from; i < classified.length; ++i) {
    const item = classified[i]!;

    if (item.kind === 'kept') {
      return item.viewed;
    }
  }

  return undefined;
}

// A summary run lands after any anchor preceding the entry it is inserted before, because that is where the fold lands it.
function derive(view: View, output: readonly Message[]): Derived {
  const { droppable, anchors } = view;
  const classified = classify(droppable, output);

  if (!classified) {
    return { kind: 'rewrites-fact' };
  }

  if (!expressible(classified)) {
    return { kind: 'reordered' };
  }

  const survivors = new Set<Viewed>();

  for (let i = 0; i < classified.length; ++i) {
    const item = classified[i]!;

    if (item.kind === 'kept') {
      survivors.add(item.viewed);
    }
  }

  const drop: EntryId[] = [];

  for (let i = 0; i < droppable.length; ++i) {
    const viewed = droppable[i]!;

    if (!survivors.has(viewed)) {
      for (let j = 0; j < viewed.entries.length; ++j) {
        drop.push(viewed.entries[j]!.id);
      }
    }
  }

  const insert: { before: EntryId | 'end'; summaries: Summary[] }[] = [];
  const merged: Message[] = [];
  let placed = 0;
  let reached = -1;

  function placeAnchorsBefore(at: number): void {
    while (placed < anchors.length && anchors[placed]!.at < at) {
      const entry = anchors[placed++]!.entry;

      merged.push(messageOf(entry) ?? { role: roleOf(entry), content: [] });
    }
  }

  for (let i = 0; i < classified.length; ++i) {
    const item = classified[i]!;

    if (item.kind === 'kept') {
      placeAnchorsBefore(item.viewed.at);
      merged.push(item.viewed.message);
      reached = item.viewed.at;
      continue;
    }

    let end = i;

    while (end < classified.length && classified[end]!.kind === 'summary') {
      end += 1;
    }

    const next = nextKept(classified, end);
    const anchor = next ? undefined : anchors.find((candidate) => candidate.at > reached);
    const before = next?.entries[0]!.id ?? anchor?.entry.id ?? 'end';

    placeAnchorsBefore(next?.at ?? anchor?.at ?? Number.POSITIVE_INFINITY);

    const summaries: Summary[] = [];

    for (let j = i; j < end; ++j) {
      const summaryItem = classified[j]!;

      if (summaryItem.kind === 'summary') {
        summaries.push(summaryItem.summary);
        merged.push(summaryItem.message);
      }
    }

    insert.push({ before, summaries });
    i = end - 1;
  }

  placeAnchorsBefore(Number.POSITIVE_INFINITY);

  return { kind: 'derived', op: { ...(drop.length > 0 ? { drop } : {}), ...(insert.length > 0 ? { insert } : {}) }, merged };
}

// Not silent, and to the kernel a decline: it records nothing.
function skipped(ctx: CompactionStrategyContext, ask: CompactionAsk<Transcript>, refusal: { readonly reason: string; readonly [detail: string]: unknown }): undefined {
  const count = ask.entries.length;
  const details: CompactionProgress = { ...refusal, kind: 'compaction', status: 'skipped', trigger: ask.trigger, entries: { before: count, after: count } };

  ctx.emit(eventsFor(ctx.parentExecutionId ?? '', SKIP_REF).progress('compaction skipped', details));

  return undefined;
}

/** The strategy rewrites the transcript it is shown; the op is what that rewrite does to the spine's ids. */
export async function compactTranscript(options: ChatCompactionOptions, cost: CompactionCost, ask: CompactionAsk<Transcript>, ctx: CompactionStrategyContext): Promise<CompactionOp | undefined> {
  const current = occupancyOf(ask.state, cost);
  const view = viewOf(ask.entries, ask.pinned);
  const messages: Message[] = [];
  const entries: SpineEntry[] = [];

  for (let i = 0; i < view.droppable.length; ++i) {
    const viewed = view.droppable[i]!;
    messages.push(viewed.message);

    for (let j = 0; j < viewed.entries.length; ++j) {
      entries.push(viewed.entries[j]!);
    }
  }

  const context: CompactionContext = {
    messages,
    entries,
    tokenUsage: ask.tokenUsage,
    occupancy: { current, trigger: options.triggerTokens, target: options.targetTokens },
    iteration: ask.iteration,
    trigger: ask.trigger,
    request: ask.request,
    ...(ask.search ? { search: ask.search } : {}),
  };
  const result = await options.strategy.compact(context, ctx);

  if (isSameTranscript(messages, result.messages)) {
    return undefined;
  }

  const derived = derive(view, result.messages);

  if (derived.kind === 'reordered') {
    return skipped(ctx, ask, { reason: 'reordered' });
  }

  // A model never rewrites a fact: an output that changes a call or an answer is not applied.
  if (derived.kind === 'rewrites-fact') {
    return skipped(ctx, ask, { reason: 'rewrites a fact' });
  }

  const errors = validateMessageStructure(derived.merged);

  if (errors.length > 0) {
    return skipped(ctx, ask, { reason: 'invalid structure', errors });
  }

  return derived.op;
}
