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

// A call that may have run is answered, never re-run: the model decides whether to verify, retry, or ask.
import type { Answer, ApprovalDecision, RecordedAction, RuntimeEvent, SpineEntry } from '../core/index.js';
import { clip, CoreErrors } from '../core/index.js';
import type { FoldResult, ResumeClaim, Spine, ActionExecutionState } from '../runtime/index.js';
import type { SessionWriter } from '../session/index.js';
import { actionsOf, answerAll, batchReason, liveSpineOf, noteRecords, stageBatchIntent } from './loop-utils.js';
import type { OutstandingCalls } from './loop-types.js';
import { decidedAnswer, errorAnswer, outcomeUnknown } from './answer.js';
import { decideSuspend, executeSeededActions, parseActionInput } from './action-execution.js';
import type { ResolveContext, ResolveActionAccum } from './action-execution.js';
import { isHarnessExecutable } from './executable-registry.js';
import type { ExecutableRegistry } from './executable-registry.js';

export const RECOVERY_MESSAGE = 'interrupted turn recovered';

export const BRANCH_SUMMARY_TEXT_CHARS = 1000;

export const BRANCH_SUMMARY_ACTIONS = 50;

type RecoveredBranchState = 'completed' | 'interrupted' | 'paused' | 'empty';

interface RecoveredBranch {
  readonly actionId: string;
  readonly sessionId: string;
  readonly state: RecoveredBranchState;
}

interface BranchLookup {
  readonly records: SessionWriter;
  readonly anchorSeq: number;
}

interface RecoveredCall {
  readonly result: Answer;
  readonly branch?: RecoveredBranch;
}

/** A claim older than the final decision belongs to an earlier exchange and decided none of its calls. */
function decisionsOf(claim: ResumeClaim | undefined, final: SpineEntry): ReadonlyMap<string, ApprovalDecision> {
  if (claim === undefined || claim.seq < final.seq) {
    return new Map();
  }

  return new Map(claim.decisions.map((decision) => [decision.actionId, decision]));
}

/** Only the final decision's calls can be open, so they are its. */
export function findOutstandingCalls(state: ActionExecutionState, final: SpineEntry | undefined, claim: ResumeClaim | undefined): OutstandingCalls | undefined {
  if (state.kind !== 'outstanding') {
    return undefined;
  }

  return {
    neverStarted: actionsOf(final!, state.neverStarted),
    outcomeUnknown: actionsOf(final!, state.outcomeUnknown),
    notRun: [],
    decisions: decisionsOf(claim, final!),
  };
}

function anchorOf(spine: Spine, actionId: string): SpineEntry {
  const final = spine.final();

  if (final === undefined || spine.open.get(actionId) !== final.id) {
    throw new Error(`outstanding call "${actionId}" is not open on the final decision`);
  }

  return final;
}

function interruptedResult(action: RecordedAction): Answer {
  return outcomeUnknown(action.id, action.name, 'the process ended before this call returned a result');
}

function branchStateOf(fold: FoldResult): RecoveredBranchState {
  if (fold.finalDecision === undefined) {
    return 'empty';
  }

  if (fold.actionExecution.kind === 'awaiting-resume') {
    return 'paused';
  }

  if (fold.actionExecution.kind === 'outstanding' || fold.entries.at(-1) !== fold.finalDecision) {
    return 'interrupted';
  }

  return 'completed';
}

function clipped(text: string): string {
  return text.length > BRANCH_SUMMARY_TEXT_CHARS ? `${clip(text, BRANCH_SUMMARY_TEXT_CHARS)}…` : text;
}

function namesOf(names: readonly string[]): string {
  const listed = names.slice(0, BRANCH_SUMMARY_ACTIONS).join(', ');
  const more = names.length - BRANCH_SUMMARY_ACTIONS;

  return more > 0 ? `${listed} and ${more} more` : listed;
}

function actionNamesOf(entries: readonly SpineEntry[]): Map<string, string> {
  const names = new Map<string, string>();

  for (const entry of entries) {
    for (const action of entry.actions ?? []) {
      names.set(action.id, action.name);
    }
  }

  return names;
}

function settledActionsOf(entries: readonly SpineEntry[], names: Map<string, string>): string[] {
  return entries.flatMap((entry) => (entry.kind === 'answer' ? [`${names.get(entry.actionId!) ?? entry.actionId} (${entry.status})`] : []));
}

function promptOf(value: unknown): string {
  return typeof value === 'string' ? value : JSON.stringify(value ?? null);
}

function waitingFor(fold: FoldResult): string {
  const pause = fold.state?.pause;

  if (pause?.reason === 'budget_exhausted' || pause === undefined) {
    return 'was waiting for input';
  }

  const calls: ReadonlyArray<{ readonly actionName: string; readonly value?: unknown }> = pause.reason === 'immediate' ? pause.calls : [pause];
  const names = calls.map((call) => call.actionName).join(', ');

  return `was waiting for input on ${names}: "${clipped(calls.map((call) => promptOf(call.value)).join('; '))}"`;
}

function branchSummary(fold: FoldResult, state: RecoveredBranchState): string {
  if (state === 'empty') {
    return 'had not run anything';
  }

  const names = actionNamesOf(fold.entries);
  const settled = settledActionsOf(fold.entries, names);
  const unknown = fold.actionExecution.kind === 'outstanding' ? fold.actionExecution.outcomeUnknown : [];
  const neverStarted = fold.actionExecution.kind === 'outstanding' ? fold.actionExecution.neverStarted : [];
  const text = fold.finalDecision!.text ?? '';
  const parts = [
    settled.length > 0 ? `ran and settled ${namesOf(settled)}` : undefined,
    unknown.length > 0 ? `started ${namesOf(unknown.map((id) => names.get(id) ?? id))}, outcome unknown` : undefined,
    neverStarted.length > 0 ? `selected ${namesOf(neverStarted.map((id) => names.get(id) ?? id))}, never started` : undefined,
    state === 'paused' ? waitingFor(fold) : undefined,
    state === 'completed' ? `completed and said: "${clipped(text)}"` : undefined,
  ];

  return parts.filter((part) => part !== undefined).join('; ');
}

// Nothing runs on the branch; the model decides whether its work stands.
function interruptedBranchResult(action: RecordedAction, branchId: string, summary: string): Answer {
  return errorAnswer(
    action.id,
    CoreErrors.ACTION_OUTCOME_UNKNOWN.code,
    `Action "${action.name}" was interrupted: the process ended while its delegate was running (branch \`${branchId}\`). Its outcome is unknown, and it was not run again. Before the interruption the delegate: ${summary}.`,
    { branch: branchId },
  );
}

async function recoverUnknownCall(action: RecordedAction, registry: ExecutableRegistry, lookup: BranchLookup | undefined): Promise<RecoveredCall> {
  const executable = registry.get(action.name);

  if (!lookup || !executable || !isHarnessExecutable(executable)) {
    return { result: interruptedResult(action) };
  }

  const found = await lookup.records.branchOf({ anchorSeq: lookup.anchorSeq, actionId: action.id });

  if (!found) {
    return { result: outcomeUnknown(action.id, action.name, 'the process ended before its delegate started') };
  }

  const state = branchStateOf(found.fold);

  return {
    result: interruptedBranchResult(action, found.branch.sessionId, branchSummary(found.fold, state)),
    branch: { actionId: action.id, sessionId: found.branch.sessionId, state },
  };
}

function gatedResult(action: RecordedAction): Answer {
  return errorAnswer(action.id, CoreErrors.CANCELLED.code, `Action "${action.name}" was interrupted before it ran. It requires confirmation to run, so it was not run again.`);
}

// Not "never started": an idempotent call carries no intent, so its body may have run.
function notRunResult(action: RecordedAction): Answer {
  return errorAnswer(action.id, CoreErrors.CANCELLED.code, `Action "${action.name}" was not run again: the request that made this call ended before its result was recorded.`);
}

function reenteredResult(action: RecordedAction): Answer {
  return errorAnswer(action.id, CoreErrors.SUSPENDED.code, `Action "${action.name}" asked for input while an interrupted turn was being recovered, and recovery cannot pause the turn. The call was not completed.`);
}

/**
 * A call a resume decided runs, or is answered, as the claim says: the approvers consented before
 * it was written. A call that gates on confirmation with no decision is not run: the pause that
 * would have asked was never written. Runs before the turn appends its opening, so every answer
 * lands right after the calls' message.
 */
export async function* settleOutstandingCalls(
  outstanding: OutstandingCalls,
  rctx: ResolveContext,
  pending: unknown[],
): AsyncGenerator<RuntimeEvent> {
  const { registry, ctx, records } = rctx;
  const spine = liveSpineOf(rctx);
  const first = outstanding.neverStarted[0] ?? outstanding.outcomeUnknown[0] ?? outstanding.notRun[0];

  if (!first) {
    return;
  }

  const anchor = anchorOf(spine, first.id);
  const lookup = records ? { records, anchorSeq: anchor.seq } : undefined;
  const gated: RecordedAction[] = [];
  const rejected: RecordedAction[] = [];
  const runnable: RecordedAction[] = [];
  const admitted = new Set<string>();
  const decidedAnswers: Answer[] = [];
  const accum: ResolveActionAccum = { results: [], events: [] };

  // Input that fails the schema stays runnable so the executor rejects it as a live batch does.
  for (const action of outstanding.neverStarted) {
    const decision = outstanding.decisions.get(action.id);

    if (decision) {
      const decided = decidedAnswer(action, decision);

      if (decided.kind === 'answered') {
        decidedAnswers.push(decided.answer);
      }
      else {
        runnable.push({ ...action, input: decided.seeded.actionInput });
        admitted.add(action.id);
      }

      continue;
    }

    const executable = registry.get(action.name);
    const parsed = parseActionInput(executable, action.input);
    const verdict = executable && parsed.ok ? await decideSuspend({ action, executable, input: parsed.input }, rctx, accum) : { kind: 'run' as const };
    (verdict.kind === 'run' ? runnable : verdict.kind === 'suspend' ? gated : rejected).push(action);
  }

  for (const event of accum.events) {
    yield event;
  }

  const unknown = await Promise.all(outstanding.outcomeUnknown.map((action) => recoverUnknownCall(action, registry, lookup)));
  const synthesized = [...unknown.map((call) => call.result), ...outstanding.notRun.map(notRunResult), ...gated.map(gatedResult), ...decidedAnswers, ...accum.results];

  answerAll(spine, synthesized);

  const { intentSeq, covered } = stageBatchIntent(anchor.id, runnable, (action) => action.id, (action) => registry.get(action.name)?.idempotent === true, records);

  yield* noteRecords(ctx, await records?.flush(batchReason(intentSeq))); // crash-matrix: recovered: synthesized

  const seeded = runnable.map((action) => ({
    actionName: action.name,
    actionId: action.id,
    actionInput: action.input,
    intentSeq: covered.has(action.id) ? intentSeq : undefined,
    ...(admitted.has(action.id) && { admitted: true as const }),
  }));
  const { suspended, gated: hookGated } = yield* executeSeededActions(seeded, rctx, pending);

  const reentered = suspended.map((event) => reenteredResult(runnable.find((action) => action.id === event.details.actionId)!));
  const hookGatedActions = runnable.filter((action) => hookGated.includes(action.id));
  const unrun = [...reentered, ...hookGatedActions.map(gatedResult)];

  if (unrun.length > 0) {
    answerAll(spine, unrun);
    yield* noteRecords(ctx, await records?.flush('result')); // crash-matrix: recovered: unrun
  }

  yield ctx.progress(RECOVERY_MESSAGE, {
    recovered: {
      ran: runnable.filter((action) => !hookGated.includes(action.id)).map((action) => action.id),
      interrupted: [...outstanding.outcomeUnknown, ...gated, ...hookGatedActions, ...rejected].map((action) => action.id),
      notRun: outstanding.notRun.map((action) => action.id),
      branches: unknown.flatMap((call) => (call.branch ? [call.branch] : [])),
    },
  });
}
