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

import type { EventBuilders, ExecutionContext, ModelAsk, ProducerRef, RuntimeEvent, SpineEntry } from '../core/index.js';
import type { Message } from './message.js';
import { eventsFor } from '../core/index.js';
import type { TokenEstimator } from './token-estimator.js';
import { messagesOf, roleOf, sends } from './transcript.js';
import type { Transcript } from './transcript.js';

/** The call's `ModelAsk`, with `spine` present: a policy runs only over a session log. */
export type WindowAsk = ModelAsk<Transcript> & {
  /** The live spine, read when called and never edited; `ask.search()` returns entries from it too. */
  readonly spine: () => readonly SpineEntry[];
};

/**
 * What one call may still spend on the spine, by the model's `estimateTokens`. Handed to the
 * policy when `chatModel` has a `capacity`; absent otherwise.
 */
export interface WindowBudget {
  /**
   * `capacity` less the system prompt, the tools, the guidance, the context (wherever
   * `contextPlacement` puts it), the structured-output instruction and what the composition pins,
   * before `project`, so an over-count when the projection clips. Negative when those alone exceed
   * the capacity: then nothing you select fits, and the call is sent with the pins and warned.
   */
  readonly remaining: number;
  /**
   * Costs exactly the entries handed, less pinned and unknown ones (a pinned entry is sent whether
   * you choose it or not; an unknown one is not sent). What the composition adds for validity (a
   * partner you did not hand it, the user message before a decision) is not costed here and shows
   * in `estimated`. Hand whole exchanges.
   */
  estimate(entries: Iterable<SpineEntry>): number;
}

/**
 * Which entries one chat call sends, chosen from `ask.spine()`. Return them in any order; the
 * composition puts them in spine order and adds what a valid call needs: the final decision to
 * the end, the turn's opening with every steer after it, each call's answer and each answer's
 * call, and, before a decision or assistant-side summary selected without a user message before
 * it, the nearest request, steer or user-side summary. It adds nothing else: a tool exchange you
 * did not choose is not sent. Return nothing to send only what is pinned. `budget` is present
 * when the model has a `capacity`: spend up to `budget.remaining`, costed by `budget.estimate`. A
 * selection over it is still sent, and the call warns. Runs inside the model call, under its
 * bound and `ctx.signal`: a throw fails the call.
 */
export type WindowPolicy = (ask: WindowAsk, ctx: ExecutionContext, budget?: WindowBudget) => Iterable<SpineEntry> | Promise<Iterable<SpineEntry>>;

/** Pure and per call: what it returns is sent, and nothing it changes is recorded. */
export type MessageProjection = (messages: readonly Message[]) => readonly Message[];

export interface WindowSizing {
  readonly capacity: number;
  /** What the call carries beside the transcript, counted by the model. */
  readonly fixed: number;
  readonly estimate: TokenEstimator;
}

/** How the model shapes what the window selects: its projection, and with a `capacity`, its measure. */
export interface WindowShaping {
  readonly project: MessageProjection;
  readonly sizing?: WindowSizing;
}

interface Windowed {
  /** What the call sends of the transcript, projected. */
  readonly messages: readonly Message[];
  readonly events: readonly RuntimeEvent[];
}

const WINDOW_REF: ProducerRef = { id: 'turn:window', kind: 'model', name: 'window' };

function hasSpine(ask: ModelAsk<Transcript>): ask is WindowAsk {
  return ask.spine !== undefined;
}

/** A resume's words that follow an answer: the one opening that pulls something in. */
function sentWithAnswer(entry: SpineEntry, join: number): boolean {
  return entry.resume === true && join !== -1;
}

function finalDecisionAt(entries: readonly SpineEntry[]): number {
  for (let i = entries.length - 1; i >= 0; --i) {
    if (entries[i]!.kind === 'decision') {
      return i;
    }
  }

  return -1;
}

/**
 * For each entry the transcript joins to the user message before it (an answer, or an opening, right
 * after an answer), the entry it joins; -1 for every other. Layout, not kind: read only to find the
 * answer a resume's words were sent with.
 */
function joinsOf(entries: readonly SpineEntry[]): number[] {
  const joins: number[] = [];
  let answer = -1;

  entries.forEach((entry, index) => {
    const joining = answer !== -1 && (entry.kind === 'answer' || entry.kind === 'opening');
    joins.push(joining ? answer : -1);

    if (sends(entry)) {
      answer = entry.kind === 'answer' ? index : -1;
    }
  });

  return joins;
}

/**
 * The final decision to the end (its answers, a resume's words, steers), and the turn's opening
 * before it, the latest opening that is neither a steer nor a resume's words, with every steer
 * after that. A resume's words open nothing, whatever they follow: they are sent in the trailing
 * exchange or when selected. In spine order, so the pins are costed as they are sent without a sort.
 */
function pinnedAt(entries: readonly SpineEntry[]): ReadonlySet<number> {
  const final = finalDecisionAt(entries);
  const openings: number[] = [];

  for (let i = final - 1; i >= 0; --i) {
    const entry = entries[i]!;

    if (entry.kind !== 'opening' || entry.resume) {
      continue;
    }

    openings.push(i);

    if (!entry.steer) {
      break;
    }
  }

  const pinned = new Set(openings.reverse());

  for (let i = Math.max(final, 0); i < entries.length; ++i) {
    pinned.add(i);
  }

  return pinned;
}

interface Pairs {
  /** A call's id, to its decision's index. */
  readonly callAt: ReadonlyMap<string, number>;
  /** A call's id, to its answer's index. */
  readonly answerAt: ReadonlyMap<string, number>;
  readonly joins: readonly number[];
}

function pairsOf(entries: readonly SpineEntry[], joins: readonly number[]): Pairs {
  const callAt = new Map<string, number>();
  const answerAt = new Map<string, number>();

  entries.forEach((entry, index) => {
    for (const action of entry.actions ?? []) {
      callAt.set(action.id, index);
    }

    if (entry.actionId !== undefined) {
      answerAt.set(entry.actionId, index);
    }
  });

  return { callAt, answerAt, joins };
}

function partnersOf(entries: readonly SpineEntry[], index: number, pairs: Pairs): number[] {
  const entry = entries[index]!;

  // A request and a steer stand alone; a resume's words bring the answer they were sent with, when there is one.
  if (entry.kind === 'opening') {
    const join = pairs.joins[index]!;

    return sentWithAnswer(entry, join) ? [join] : [];
  }

  if (entry.actionId !== undefined) {
    const decision = pairs.callAt.get(entry.actionId);

    return decision === undefined ? [] : [decision];
  }

  const answers: number[] = [];

  for (const action of entry.actions ?? []) {
    const answer = pairs.answerAt.get(action.id);

    if (answer !== undefined) {
      answers.push(answer);
    }
  }

  return answers;
}

// An answer pulls in its decision, whose other calls pull in their answers, and a resume's words
// pull in the answer they were sent with, so this runs to a fixpoint.
function closePairs(entries: readonly SpineEntry[], pairs: Pairs, selected: Set<number>): void {
  let grew = true;

  while (grew) {
    grew = false;

    for (const index of [...selected]) {
      for (const partner of partnersOf(entries, index, pairs)) {
        if (!selected.has(partner)) {
          selected.add(partner);
          grew = true;
        }
      }
    }
  }
}

/** A request, a steer or a user-side summary: what `closeGaps` may add, since it pulls nothing in. */
function standsAlone(entry: SpineEntry): boolean {
  if (entry.kind === 'opening') {
    return entry.resume !== true;
  }

  return entry.kind === 'summary' && roleOf(entry) === 'user';
}

// What it adds stands alone and is user-side, so an add closes no pair and opens no gap: one pass is enough.
function closeGaps(entries: readonly SpineEntry[], selected: Set<number>): number {
  let standalone = -1;
  let afterAssistant = true;
  let added = 0;

  for (let i = 0; i < entries.length; ++i) {
    const entry = entries[i]!;

    if (!sends(entry)) {
      continue;
    }

    if (standsAlone(entry)) {
      standalone = i;
    }

    if (!selected.has(i)) {
      continue;
    }

    const assistant = roleOf(entry) === 'assistant';

    if (assistant && afterAssistant && standalone !== -1 && !selected.has(standalone)) {
      selected.add(standalone);
      ++added;
    }

    afterAssistant = assistant;
  }

  return added;
}

interface Selected {
  readonly messages: readonly Message[];
  readonly counts: { readonly selected: number; readonly of: number; readonly unknown?: number; readonly added?: number };
}

/** The spine the policy chose from, and what the composition pins on it whatever the policy returns. */
interface IndexedSpine {
  readonly entries: readonly SpineEntry[];
  readonly indexOf: ReadonlyMap<string, number>;
  readonly joins: readonly number[];
  /** Ascending. */
  readonly pinned: ReadonlySet<number>;
}

function selectionOf(spine: IndexedSpine, selection: Iterable<SpineEntry>): Selected {
  const { entries, indexOf, joins } = spine;
  const selected = new Set<number>(spine.pinned);
  let unknown = 0;

  for (const entry of selection) {
    const i = indexOf.get(entry.id);

    if (i === undefined) {
      ++unknown;
      continue;
    }

    selected.add(i);
  }

  const pairs = pairsOf(entries, joins);
  closePairs(entries, pairs, selected);
  const added = closeGaps(entries, selected);
  const counts = { selected: selected.size, of: entries.length, ...(unknown > 0 ? { unknown } : {}), ...(added > 0 ? { added } : {}) };

  return { messages: messagesOf(entries.filter((_entry, i) => selected.has(i))), counts };
}

function inSpineOrder(entries: readonly SpineEntry[], at: Iterable<number>): SpineEntry[] {
  return [...at].sort((a, b) => a - b).map((i) => entries[i]!);
}

// In spine order, because `messagesOf` joins an answer onto the user message before it: an exchange
// handed in reverse would otherwise count differently. Units come in spine order, so the sort is
// paid only for a hand that is not.
function budgetOf(remaining: number, estimate: TokenEstimator, spine: IndexedSpine): WindowBudget {
  const { entries, indexOf, pinned } = spine;

  return {
    remaining,
    estimate(handed) {
      const at: number[] = [];
      let ascending = true;

      for (const entry of handed) {
        const i = indexOf.get(entry.id);

        if (i === undefined || pinned.has(i)) {
          continue;
        }

        if (at.length > 0 && i <= at[at.length - 1]!) {
          ascending = false;
        }

        at.push(i);
      }

      if (at.length === 0) {
        return 0;
      }

      return estimate(messagesOf(ascending ? at.map((i) => entries[i]!) : inSpineOrder(entries, new Set(at))));
    },
  };
}

// Counted after `project`, so the figure is the call as sent; never trimmed, since which entries a
// call sends is the policy's decision.
async function sizedWindow(policy: WindowPolicy, ask: WindowAsk, ctx: ExecutionContext, spine: IndexedSpine, shaping: Required<WindowShaping>, emit: EventBuilders): Promise<Windowed> {
  const { project, sizing: { capacity, fixed, estimate } } = shaping;
  const remaining = capacity - fixed - estimate(messagesOf(Array.from(spine.pinned, (i) => spine.entries[i]!)));
  const windowed = selectionOf(spine, await policy(ask, ctx, budgetOf(remaining, estimate, spine)));
  const messages = project(windowed.messages);
  const estimated = fixed + estimate(messages);
  const applied = emit.progress('window applied', { window: { ...windowed.counts, tokens: { capacity, remaining, estimated } } });
  const events = estimated <= capacity ? [applied] : [applied, emit.warning('windowCapacity', `the call is estimated at ${estimated} tokens against a capacity of ${capacity}`, { capacity, remaining, estimated })];

  return { messages, events };
}

/** The policy's selection, with what `WindowPolicy` says the composition adds, projected as it is sent. */
export async function projectWindow(policy: WindowPolicy, ask: ModelAsk<Transcript>, ctx: ExecutionContext, shaping: WindowShaping): Promise<Windowed> {
  const { project, sizing } = shaping;
  const emit = eventsFor(ctx.executionId, WINDOW_REF);

  if (!hasSpine(ask)) {
    return { messages: project(ask.state.messages), events: [emit.progress('window skipped', { reason: 'no session records' })] };
  }

  // The one place a chat call pays for the session's length beyond sending it: the ids live in the log.
  // The pins depend on the spine, not on the selection, so they are known before the policy runs.
  const entries = ask.spine();
  const joins = joinsOf(entries);
  const spine: IndexedSpine = { entries, indexOf: new Map(entries.map((entry, i) => [entry.id, i] as const)), joins, pinned: pinnedAt(entries) };

  if (sizing) {
    return sizedWindow(policy, ask, ctx, spine, { project, sizing }, emit);
  }

  const windowed = selectionOf(spine, await policy(ask, ctx));

  return { messages: project(windowed.messages), events: [emit.progress('window applied', { window: windowed.counts })] };
}
