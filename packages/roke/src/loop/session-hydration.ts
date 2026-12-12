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
  Answer,
  EntryId,
  JsonValue,
  PauseMetadata,
  SpineEntry,
  TurnOpening,
  SessionData,
  TurnRequest,
  OnConfig,
  Middleware,
  ExecutionContext,
  RuntimeEvent,
  TurnIdentity,
  Model,
  TurnResult,
  Steer,
  SteeringSource,
  ApprovalConfig,
  ApprovalDecision,
  RecordedAction,
  RecordedDecision,
  SuspendDirective,
} from '../core/index.js';
import { CoreErrors, eventsFor, recordedValue } from '../core/index.js';
import { z } from 'zod';
import type { ZodType } from 'zod';
import type { InboxSteering, KnownRequest, OpenOptions, OpenSession, RequestSettlement, SessionLog } from '../session/index.js';
import { LoopState } from '../runtime/index.js';
import type { OpeningBody, PendingHalt, SessionReducer, SettledRequest } from '../runtime/index.js';
import type { ExecutedAction } from './executed-action.js';
import { callHook, hookContext } from './hook-runner.js';
import type { HookCall, HookError } from './hook-runner.js';
import type { Bounds, OutstandingCalls, SeededExecution } from './loop-types.js';
import { findOutstandingCalls } from './recovery.js';
import { decidedAnswer, decisionOf, errorAnswer, normalize, respondedAnswer } from './answer.js';
import type { ExecutableRegistry } from './executable-registry.js';

export interface ResumeOptions {
  outputSchema?: ZodType;
  signal?: AbortSignal;
  /** Never persisted with the session: a resume must re-supply it. */
  metadata?: Readonly<Record<string, unknown>>;
  /** Runs after the harness's own hooks. */
  on?: OnConfig | readonly OnConfig[];
  parentExecutionId?: string;
  /** A settled id is refused; the turn's commit settles it. */
  requestId?: string;
  /** Not persisted. Unset, the resumed turn steers from the session's inbox. */
  steering?: SteeringSource;
}

export interface TurnAdmission {
  readonly requestId: string;
  readonly attempt: number;
}

export type SessionEntry =
  | { mode: 'new'; request: TurnRequest }
  | ({ mode: 'resume'; sessionId: string; payload?: unknown } & ResumeOptions);

export interface InvocationContext {
  session: SessionData;
  /** Its writer and unanswered calls read the cursor it hydrated from. */
  open: OpenSession;
  /** The writer's live entries: hydration stages nothing, so a resume that fails before its claim leaves no row behind. */
  entries: readonly SpineEntry[];
  /** The last seq the spine held when the turn opened: an opening past it that is no steer is the turn's own. */
  heldSeq: number;
  /** The resume's answers, for the loop to append after anything it settles first. */
  answers?: readonly Answer[];
  /** Appended by the loop after `answers`. */
  openingBody?: OpeningBody;
  state: LoopState<Record<string, unknown>, ExecutedAction>;
  metadata?: Readonly<Record<string, unknown>>;
  parentExecutionId?: string;
  requestOn?: OnConfig | readonly OnConfig[];
  /** `resumed` must still claim its pause; `continued` re-attempts an exchange an earlier attempt committed. */
  opening: 'fresh' | 'resumed' | 'continued';
  outputSchema?: ZodType;
  /** Run as one batch before the first model call. */
  seededExecutions?: readonly SeededExecution[];
  /** What the resume decided for each gated call; the claim records it before anything runs. */
  decisions?: readonly RecordedDecision[];
  /** Settled before the first model call. */
  outstanding?: OutstandingCalls;
  request: TurnOpening;
  /** Yielded ahead of the loop's own events. */
  events: RuntimeEvent[];
  /** The turn's commit settles this request. */
  admission?: TurnAdmission;
  /** Folded from the turn's own events before the save. */
  settlement?: RequestSettlement;
  /** The absorbed steers the save settled, so the commit gate can name each. */
  settledSteers?: readonly RequestSettlement[];
  /** The turn's result as its commit gate folded it, with or without a request to settle. */
  result?: TurnResult;
  /** The caller's; unset, the loop takes from `inbox`. */
  steering?: SteeringSource;
  /** Built once, by the loop's input or the commit, whichever comes first. */
  inbox?: InboxSteering;
  /** A final reply an earlier attempt committed without its settlement: the turn settles with it and calls no model. */
  answered?: SpineEntry;
  /** A halt covers the turn's request: the turn settles it cancelled and calls no model. */
  halted?: PendingHalt;
  /** Set at the save when a halt settled the turn's request while it ran: the turn commits no settlement of its own. */
  settledUnder?: SettledRequest;
}

export interface PipelineConfig extends Bounds {
  model: Model;
  sessionLog: SessionLog;
  registry: ExecutableRegistry;
  defaultHarnessId?: string;
  defaultOwnerId?: string;
  initialSessionState?: Record<string, unknown>;
  sessionReducer?: SessionReducer<Record<string, unknown>, ExecutedAction>;
  sessionStateSchema?: ZodType;
  outerMiddleware?: Middleware[];
}

export function validateSessionState(
  schema: ZodType | undefined,
  state: Record<string, unknown>,
  sessionId: string,
  phase: 'restore' | 'save',
): void {
  if (!schema) {
    return;
  }

  const parsed = schema.safeParse(state);

  if (!parsed.success) {
    throw new Error(
      `sessionStateSchema validation failed on ${phase} for session ${sessionId}: ${JSON.stringify(parsed.error)}`,
    );
  }
}

function buildLoopState(config: PipelineConfig, session: SessionData): LoopState<Record<string, unknown>, ExecutedAction> {
  const sessionState = session.sessionState ?? config.initialSessionState ?? {};
  validateSessionState(config.sessionStateSchema, sessionState, session.sessionId, 'restore');
  const { sessionReducer, sessionStateSchema } = config;

  if (!sessionReducer || !sessionStateSchema) {
    return new LoopState(sessionState, sessionReducer);
  }

  return new LoopState(sessionState, function (state, action) {
    const next = sessionReducer(state, action);
    validateSessionState(sessionStateSchema, next, session.sessionId, 'save');

    return next;
  });
}

/**
 * The input a request is accepted with: the JSON its record will hold, having passed the model's
 * `input`. Throws `VALIDATION_FAILED` (no input, or no JSON form), `RECORD_TOO_LARGE`,
 * `RECORD_TOO_DEEP` or `INPUT_SCHEMA_INVALID`. The schema is a check: what is returned is what was sent, so a stored
 * request is safe to check again when its turn runs.
 */
export function acceptedInput(model: Pick<Model, 'input'>, input: unknown): JsonValue {
  if (input === undefined) {
    throw CoreErrors.VALIDATION_FAILED.create('A request needs an input: pass `input`, any JSON value.', { field: 'input' });
  }

  const value = recordedValue(input);
  const checked = model.input?.safeParse(value);

  if (checked && !checked.success) {
    throw CoreErrors.INPUT_SCHEMA_INVALID.create(`The input fails the model's \`input\` schema: ${z.prettifyError(checked.error)}`, { issues: checked.error.issues });
  }

  return value;
}

function requestOpening(input: JsonValue, requestId: string | undefined): OpeningBody {
  return { kind: 'entry', entry: 'opening', ...(requestId === undefined ? {} : { requestId }), input };
}

/** Its own entry: one request id per opening, and the window keeps a steer beside the turn's opening. */
export function steerOpening(steer: Steer): OpeningBody {
  // Here, not in the source: a caller's own `SteeringSource` is held to the record's form too.
  return { kind: 'entry', entry: 'opening', requestId: steer.requestId, steer: true, input: recordedValue(steer.input) };
}

/** What a person sent with a resume: inside the turn the pause left, so it opens none. */
function resumeOpening(input: JsonValue, requestId: string | undefined): OpeningBody {
  return { kind: 'entry', entry: 'opening', ...(requestId === undefined ? {} : { requestId }), resume: true, input };
}

/** The last seq the spine holds: everything a turn appends is numbered past it. */
function heldSeqOf(entries: readonly SpineEntry[]): number {
  return entries.at(-1)?.seq ?? 0;
}

/** Where the turn's own opening is: -1 when it has appended none, or a compaction dropped it. */
export function ownOpeningAt(entries: readonly SpineEntry[], heldSeq: number): number {
  for (let i = entries.length - 1; i >= 0; --i) {
    const entry = entries[i]!;

    // A summary's seq is its compaction's, wherever it was inserted.
    if (entry.kind === 'summary') {
      continue;
    }

    if (entry.seq <= heldSeq) {
      return -1;
    }

    if (entry.kind === 'opening' && entry.steer === undefined) {
      return i;
    }
  }

  return -1;
}

/**
 * Walked back to the last opening that is not a steer, the turn's request or a resume's words, so
 * it costs the exchange and not the spine. A steer before a resume's words was settled by the save
 * that recorded the pause, so the walk need not pass them.
 */
export function steersInExchange(entries: readonly SpineEntry[]): Set<string> {
  const ids = new Set<string>();

  for (let i = entries.length - 1; i >= 0; --i) {
    const entry = entries[i]!;

    if (entry.kind !== 'opening') {
      continue;
    }

    if (!entry.steer) {
      return ids;
    }

    if (entry.requestId !== undefined) {
      ids.add(entry.requestId);
    }
  }

  return ids;
}

interface Admitted {
  readonly admission: TurnAdmission;
  /** Set when a halt covers the request: its turn ends cancelled at its open. */
  readonly halt: PendingHalt | undefined;
}

/**
 * An id the inbox does not know was never admitted (the bare harness); whether it is a first run
 * or a redelivery is for `continues` to say.
 */
function admittedIn(known: KnownRequest | undefined, sessionId: string, requestId: string): Admitted {
  if (known?.kind === 'settled') {
    throw CoreErrors.DUPLICATE_REQUEST.create(`Request ${requestId} already ran in session ${sessionId}`, { requestId, sessionId, retained: known.request.result !== undefined });
  }

  const pending = known?.request;

  return { admission: { requestId, attempt: pending?.attempts ?? 1 }, halt: pending?.halt };
}

function admittedFor(open: OpenSession, requestId: string | undefined): Admitted | undefined {
  return requestId === undefined ? undefined : admittedIn(open.request(requestId), open.session.sessionId, requestId);
}

// A resume's words stop the walk as a request does: they carry the resuming request's id, and
// that request owes what follows them.
function exchangeOpening(entries: readonly SpineEntry[]): SpineEntry | undefined {
  for (let i = entries.length - 1; i >= 0; --i) {
    const entry = entries[i]!;

    if (entry.kind === 'opening' && !entry.steer) {
      return entry;
    }
  }

  return undefined;
}

/**
 * The request that owes the exchange the spine ends in: the resume that claimed a pause after the
 * exchange opened, else the request that opened it, by the walk `exchangeOpening` makes. A claim
 * from before the opening belongs to an exchange that was answered and left behind.
 */
function exchangeOwner(open: OpenSession, entries: readonly SpineEntry[]): string | undefined {
  const opener = exchangeOpening(entries);
  const claim = open.resumed();

  if (claim && (opener === undefined || opener.seq < claim.seq)) {
    return claim.requestId;
  }

  return opener?.requestId;
}

function ended(open: OpenSession, requestId: string): boolean {
  const known = open.request(requestId);

  return known?.kind === 'settled' || (known?.kind === 'pending' && known.request.halt !== undefined);
}

/**
 * The settlement, not the intent, decides: a request whose outcome is recorded owes nothing more,
 * so its never-started calls are not run for a later one. An owner the inbox does not know leaves them.
 */
function withNotRun(outstanding: OutstandingCalls, open: OpenSession, entries: readonly SpineEntry[]): OutstandingCalls {
  const owner = exchangeOwner(open, entries);

  if (owner === undefined || !ended(open, owner)) {
    return outstanding;
  }

  return { ...outstanding, neverStarted: [], notRun: outstanding.neverStarted };
}

interface InboxView {
  readonly admitted: Admitted | undefined;
  readonly outstanding: OutstandingCalls | undefined;
}

/**
 * The new turn's request as the inbox holds it, and the spine's unanswered calls with those whose
 * request ended set apart. The open answers both from the cursor it holds and copies nothing.
 */
function inboxView(open: OpenSession, requestId: string | undefined, entries: readonly SpineEntry[]): InboxView {
  const found = findOutstandingCalls(open.actionExecution(), open.writer().final(), open.resumed());
  const unstarted = found && found.neverStarted.length > 0 ? found : undefined;

  return {
    admitted: admittedFor(open, requestId),
    outstanding: unstarted ? withNotRun(unstarted, open, entries) : found,
  };
}

/**
 * Decided by the log, not the attempt count: a redelivery to the bare harness has no attempt
 * record, only its tagged opening. A second opening would have the model answer twice.
 */
function continues(admission: TurnAdmission | undefined, open: OpenSession): boolean {
  return admission !== undefined && open.writer().openings.has(admission.requestId);
}

/** Asking the model again after this would answer the request twice. */
function finalReply(open: OpenSession): SpineEntry | undefined {
  const writer = open.writer();
  const final = writer.final();

  return final?.op === 'finish' && final === writer.entries.at(-1) ? final : undefined;
}

/**
 * Where afterTurn's exchange starts: the opening the turn appends, else the one an earlier attempt
 * left under the request's id, else the entry the spine ended in when the turn opened. The words a
 * person sent with a resume's answer open nothing: they continue the exchange the pause left.
 */
export type ExchangeStart =
  | { readonly kind: 'opening' }
  | { readonly kind: 'entry'; readonly id: EntryId };

export function openingOf(invCtx: InvocationContext): ExchangeStart | undefined {
  const { admission, open } = invCtx;
  const writer = open.writer();

  const replies = invCtx.seededExecutions !== undefined || (invCtx.answers?.length ?? 0) > 0;

  if (invCtx.openingBody && !replies) {
    return { kind: 'opening' };
  }

  const tagged = admission ? writer.openings.get(admission.requestId) : undefined;
  const last = writer.entries.at(-1);
  const id = tagged ?? last?.id;

  return id === undefined ? undefined : { kind: 'entry', id };
}

async function hydrateNew(config: PipelineConfig, entry: Extract<SessionEntry, { mode: 'new' }>, open: OpenSession): Promise<InvocationContext> {
  const { session } = open;

  const { requestId } = entry.request;
  const { spine: entries } = session;
  const { admitted, outstanding } = inboxView(open, requestId, entries);
  const admission = admitted?.admission;
  const halted = admitted?.halt;

  const continued = continues(admission, open);
  // Accepted where the turn opened: the opening and the model's request hold this one value.
  const { input } = entry.request;

  return {
    session,
    open,
    entries,
    heldSeq: heldSeqOf(entries),
    // A cancelled request opens nothing: the spine never holds an opening no turn answered.
    openingBody: continued || halted ? undefined : requestOpening(input, requestId),
    state: buildLoopState(config, session),
    metadata: entry.request.metadata,
    parentExecutionId: entry.request.parentExecutionId,
    requestOn: entry.request.on,
    opening: continued ? 'continued' : 'fresh',
    outputSchema: entry.request.outputSchema,
    outstanding,
    request: { kind: 'request', input, metadata: entry.request.metadata },
    events: [],
    admission,
    steering: entry.request.steering,
    answered: continued ? finalReply(open) : undefined,
    halted,
  };
}

/** A resume re-attempted after its claim committed finds no pause, only the exchange to continue. */
function continueResume(config: PipelineConfig, entry: Extract<SessionEntry, { mode: 'resume' }>, open: OpenSession, admission: TurnAdmission): InvocationContext {
  const { session } = open;

  return {
    ...resumeContext(config, entry, { session, open, entries: session.spine, admission }),
    opening: 'continued',
    outstanding: findOutstandingCalls(open.actionExecution(), open.writer().final(), open.resumed()),
    events: [],
    answered: finalReply(open),
  };
}

type ResumeBase = Pick<InvocationContext, 'session' | 'open' | 'entries' | 'admission'>;

function resumeContext(config: PipelineConfig, entry: Extract<SessionEntry, { mode: 'resume' }>, base: ResumeBase) {
  return {
    ...base,
    heldSeq: heldSeqOf(base.entries),
    state: buildLoopState(config, base.session),
    metadata: entry.metadata,
    parentExecutionId: entry.parentExecutionId,
    requestOn: entry.on,
    outputSchema: entry.outputSchema,
    request: { kind: 'resume' as const, payload: entry.payload, metadata: entry.metadata },
    steering: entry.steering,
  };
}


type ResumeValidationIssue = { path: PropertyKey[]; message: string };
type ParseResult = { ok: true; value: unknown } | { ok: false; issues: ResumeValidationIssue[] };

function parseAgainstSchema(schema: ZodType, payload: unknown): ParseResult {
  const result = schema.safeParse(payload);
  return result.success ? { ok: true, value: result.data } : { ok: false, issues: result.error.issues };
}

/** A boundary: a `defer` resume's payload is the answer's value, and one with no JSON form fails here. */
function payloadValue(payload: unknown): JsonValue | undefined {
  const normalized = normalize(payload);

  if (normalized.kind === 'not-json') {
    throw CoreErrors.VALIDATION_FAILED.create(`Resume payload is not JSON-serializable: ${normalized.cause}; pass a string or a JSON-serializable value.`);
  }

  return normalized.output;
}

// One producer for every resume-hydration event: `details.code` is the discriminant, not the name.
const RESUME_HYDRATION_REF = { id: 'pipeline:resume-hydration', kind: 'middleware', name: 'resume-hydration' } as const;
// The pipeline stamps the execution id when it yields these ahead of the loop.
const hydrationEvents = eventsFor('', RESUME_HYDRATION_REF);

function buildResumeRejectedEvent(actionName: string, actionId: string): RuntimeEvent {
  return hydrationEvents.progress('resume rejected', { code: CoreErrors.RESUME_REJECTED.code, actionName, actionId });
}

function buildHookErrorEvent(hookPoint: string, failure: HookError, actionName: string, actionId: string): RuntimeEvent {
  const { code, message } = failure;
  return hydrationEvents.progress('hook error', { hookPoint, code, actionName, actionId, error: message });
}

function stringifyInvalidResumeResult(result: unknown): string {
  if (typeof result === 'string') {
    return result;
  }
  if (result === undefined) {
    return 'Resume payload rejected; no further detail was provided.';
  }
  return JSON.stringify(result);
}

interface InvalidResumeOptions {
  actionId: string;
  actionName: string;
  actionInput: Record<string, unknown>;
  payload: unknown;
  issues: ResumeValidationIssue[];
  onInvalidResume: ((payload: unknown, input: unknown, ctx: ExecutionContext) => unknown | Promise<unknown>) | undefined;
  hookTimeoutMs?: number;
  events: RuntimeEvent[];
  signal?: AbortSignal;
  session: TurnIdentity;
}

/** The handler's words for the model, or `undefined` when none is configured. */
async function invalidResumeText(options: InvalidResumeOptions): Promise<string | undefined> {
  const { actionId, actionName, actionInput, payload, issues, onInvalidResume, hookTimeoutMs, events, signal, session } = options;

  events.push(hydrationEvents.progress('resume validation failed', { code: CoreErrors.VALIDATION_FAILED.code, actionName, actionId, issues }));

  if (!onInvalidResume) {
    return undefined;
  }

  const declineCtx = hookContext(signal, session);
  const answer = await callHook(() => onInvalidResume(payload, actionInput, declineCtx), { ctx: declineCtx, point: 'onInvalidResume', timeoutMs: hookTimeoutMs });

  if (answer.kind === 'ok') {
    return stringifyInvalidResumeResult(answer.value);
  }

  events.push(buildHookErrorEvent('onInvalidResume', answer.error, actionName, actionId));
  return `onInvalidResume handler failed for action "${actionName}"; resume payload was rejected.`;
}

const NO_INVALID_RESUME_HANDLER = 'the resume payload failed validation and no onInvalidResume handler is configured';

// The reviewer decided nothing: a crash or a bad answer is a refusal the record can still read back.
const APPROVER_FAILED: ApprovalDecision = { kind: 'deny', message: 'its approval hook failed' };

const ALLOW: ApprovalDecision = { kind: 'allow' };

/** The record holds exactly the decision's own fields, whatever else a consumer returned beside them. */
function recordedDecision(actionId: string, decision: ApprovalDecision): RecordedDecision {
  switch (decision.kind) {
    case 'allow':
      return { actionId, kind: 'allow' };
    case 'deny':
      return decision.message === undefined ? { actionId, kind: 'deny' } : { actionId, kind: 'deny', message: decision.message };
    case 'edit':
      return { actionId, kind: 'edit', input: decision.input };
    case 'respond':
      return { actionId, kind: 'respond', text: decision.text };
  }
}

interface ResumeAsk {
  readonly payload: unknown;
  readonly ctx: ExecutionContext;
  readonly hookTimeoutMs: number | undefined;
  readonly events: RuntimeEvent[];
}

function approverFailed(ask: ResumeAsk, action: RecordedAction, failure: HookError): ApprovalDecision {
  ask.events.push(buildHookErrorEvent('approved', failure, action.name, action.id));
  return APPROVER_FAILED;
}

/** An executable's own gate answers a boolean; anything else is the gate failing, inside the hook's boundary. */
function consentOf(actionName: string, value: unknown): boolean {
  if (typeof value !== 'boolean') {
    throw new Error(`approved() for action "${actionName}" must return a boolean; got ${typeof value}`);
  }

  return value;
}

function callApprover<T>(ask: ResumeAsk, approver: () => T | Promise<T>): Promise<HookCall<Awaited<T>>> {
  return callHook(approver, { ctx: ask.ctx, point: 'approved', timeoutMs: ask.hookTimeoutMs });
}

/**
 * The harness's decision comes first and `deny` or `respond` ends there. The executable's own gate then
 * judges the input that will run, so an edit cannot slip past the author's bound.
 */
async function decideCall(ask: ResumeAsk, action: RecordedAction, suspend: SuspendDirective | undefined, approval: ApprovalConfig | undefined): Promise<ApprovalDecision> {
  const answer = approval ? await callApprover(ask, async () => decisionOf(action.name, await approval.approved(ask.payload, action, ask.ctx))) : { kind: 'ok' as const, value: ALLOW };

  if (answer.kind === 'failed') {
    return approverFailed(ask, action, answer.error);
  }

  const harness = answer.value;

  if (harness.kind === 'deny') {
    ask.events.push(buildResumeRejectedEvent(action.name, action.id));
  }

  if (harness.kind === 'deny' || harness.kind === 'respond' || !suspend?.approved) {
    return harness;
  }

  const input = harness.kind === 'edit' ? harness.input : action.input;
  const consent = await callApprover(ask, async () => consentOf(action.name, await suspend.approved!(ask.payload, input, ask.ctx)));

  if (consent.kind === 'failed') {
    return approverFailed(ask, action, consent.error);
  }

  if (!consent.value) {
    ask.events.push(buildResumeRejectedEvent(action.name, action.id));
    return { kind: 'deny' };
  }

  return harness;
}

interface ImmediateDecided {
  readonly actions: readonly RecordedAction[];
  readonly decisions: readonly RecordedDecision[];
  readonly input: JsonValue | undefined;
}

type ImmediatePause = Extract<PauseMetadata, { reason: 'immediate' }>;

/** One decision per gated call, in the pause's order, whatever the way the approvers fail. */
async function decideImmediate(config: PipelineConfig, entry: Extract<SessionEntry, { mode: 'resume' }>, pause: ImmediatePause, session: TurnIdentity, events: RuntimeEvent[]): Promise<ImmediateDecided> {
  const { approval } = config.loopConfig;
  const hookTimeoutMs = config.loopConfig.hookTimeoutMs;
  const actions = pause.calls.map(({ actionId, actionName, actionInput }): RecordedAction => ({ id: actionId, name: actionName, input: actionInput }));
  const suspends = actions.map((action) => config.registry.get(action.name)?.suspend);
  // An executable's own schema and handler speak for a pause that holds one call of it.
  const own = actions.length === 1 ? suspends[0] : undefined;
  const schema = own?.resumeSchema ?? approval?.resumeSchema;
  const parsed = schema ? parseAgainstSchema(schema, entry.payload) : undefined;

  if (parsed && !parsed.ok) {
    const [first] = pause.calls;
    const text = await invalidResumeText({
      actionId: first!.actionId, actionName: first!.actionName, actionInput: first!.actionInput, payload: entry.payload, issues: parsed.issues,
      onInvalidResume: own?.onInvalidResume, hookTimeoutMs, events, signal: entry.signal, session,
    });

    return { actions, decisions: actions.map(({ id }) => recordedDecision(id, { kind: 'deny', message: text ?? NO_INVALID_RESUME_HANDLER })), input: undefined };
  }

  const ask: ResumeAsk = { payload: parsed ? parsed.value : entry.payload, ctx: hookContext(entry.signal, session), hookTimeoutMs, events };
  const decisions: RecordedDecision[] = [];

  for (const [index, action] of actions.entries()) {
    const suspend = suspends[index];

    // The pause enforced an approver, so none now means the directive changed since: misconfigured.
    if (!suspend?.approved && !approval) {
      throw CoreErrors.SUSPEND_DIRECTIVE_INVALID.create(
        `Action "${action.name}" has no suspend.approved() function and the harness has no approval; cannot resume an 'immediate' pause without one.`,
        { actionName: action.name, mode: 'immediate' },
      );
    }
  }

  for (const [index, action] of actions.entries()) {
    decisions.push(recordedDecision(action.id, await decideCall(ask, action, suspends[index], approval)));
  }

  return { actions, decisions, input: await resumeInputOf(ask, actions, own, approval) };
}

async function resumeInputOf(ask: ResumeAsk, actions: readonly RecordedAction[], suspend: SuspendDirective | undefined, approval: ApprovalConfig | undefined): Promise<JsonValue | undefined> {
  const { payload, ctx, hookTimeoutMs, events } = ask;
  const [first] = actions;
  const toInput = suspend?.toInput && actions.length === 1
    ? () => suspend.toInput!(payload, first!.input, ctx)
    : approval?.toInput && (() => approval.toInput!(payload, actions, ctx));

  if (!toInput) {
    return undefined;
  }

  // A return with no JSON form is the hook's failure, contained like a throw.
  const answer = await callHook(async () => {
    const value = await toInput();

    return value === undefined ? undefined : recordedValue(value);
  }, { ctx, point: 'toInput', timeoutMs: hookTimeoutMs });

  if (answer.kind === 'ok') {
    return answer.value;
  }

  events.push(buildHookErrorEvent('toInput', answer.error, first!.name, first!.id));
  return undefined;
}

async function hydrateResume(config: PipelineConfig, entry: Extract<SessionEntry, { mode: 'resume' }>, open: OpenSession): Promise<InvocationContext> {
  const { session } = open;

  // Not `inboxView`: the owner walk now names the resume that claimed, but this resume owes its
  // exchange whatever the walk says, so none of its unanswered calls is set apart as not run.
  const admitted = admittedFor(open, entry.requestId);
  const admission = admitted?.admission;

  // Before anything is claimed, staged or run: a cancelled resume leaves the pause as it was.
  if (admitted?.halt) {
    return { ...resumeContext(config, entry, { session, open, entries: session.spine, admission }), opening: 'resumed', events: [], halted: admitted.halt };
  }

  if (admission && admission.attempt >= 2 && !session.pauseMetadata) {
    return continueResume(config, entry, open, admission);
  }

  if (!session.pauseMetadata) {
    throw CoreErrors.SESSION_NOT_PAUSED.create(`Session ${entry.sessionId} is not paused`, { sessionId: entry.sessionId });
  }

  // Captured before claimResume, which clears `pauseMetadata` on the hydrated session.
  const pauseMetadata = session.pauseMetadata;
  const { reason } = pauseMetadata;
  const requiresPayload = reason !== 'budget_exhausted';

  if (requiresPayload && entry.payload === undefined) {
    throw CoreErrors.VALIDATION_FAILED.create(`Payload is required when resuming a '${reason}' pause`, { sessionId: entry.sessionId, reason });
  }

  const events: RuntimeEvent[] = [];
  const answers: Answer[] = [];
  const seeded: SeededExecution[] = [];
  let decisions: readonly RecordedDecision[] | undefined;
  let openingBody: OpeningBody | undefined;
  const hookTimeoutMs = config.loopConfig.hookTimeoutMs;

  if (pauseMetadata.reason === 'immediate') {
    const decided = await decideImmediate(config, entry, pauseMetadata, session, events);

    ({ decisions } = decided);

    for (const [index, decision] of decided.decisions.entries()) {
      const outcome = decidedAnswer(decided.actions[index]!, decision);

      if (outcome.kind === 'run') {
        seeded.push(outcome.seeded);
      }
      else {
        answers.push(outcome.answer);
      }
    }

    // Ids and kinds only: the input and the words a reviewer wrote stay in the claim record.
    events.push(hydrationEvents.progress('resume decided', { decisions: decided.decisions.map(({ actionId, kind }) => ({ actionId, kind })) }));

    if (decided.input !== undefined) {
      openingBody = resumeOpening(decided.input, entry.requestId);
    }
  }
  else if (pauseMetadata.reason === 'defer') {
    // The body already ran before the pause; the payload is the operator's reply.
    const { actionId, actionName, actionInput } = pauseMetadata;
    const paused = config.registry.get(actionName);
    const schema = paused?.suspend?.resumeSchema;
    const parsed = schema ? parseAgainstSchema(schema, entry.payload) : undefined;

    if (parsed && !parsed.ok) {
      const text = await invalidResumeText({
        actionId, actionName, actionInput, payload: entry.payload, issues: parsed.issues,
        onInvalidResume: paused?.suspend?.onInvalidResume, hookTimeoutMs, events, signal: entry.signal, session,
      });

      answers.push(text === undefined ? respondedAnswer(payloadValue(entry.payload), actionId) : errorAnswer(actionId, CoreErrors.RESUME_REJECTED.code, text));
    }
    else {
      // A transforming `resumeSchema` owns what the model sees, not the raw payload.
      answers.push(respondedAnswer(payloadValue(parsed ? parsed.value : entry.payload), actionId));
    }
  }
  else if (pauseMetadata.reason === 'reenter') {
    // The executable owns validating its resume payload on re-entry, so no schema or consent gate runs here.
    const { actionId, actionName, actionInput, state } = pauseMetadata;
    seeded.push({ actionId, actionName, actionInput, resume: { payload: entry.payload, state }, admitted: true });
  }
  else if (pauseMetadata.reason === 'budget_exhausted' && entry.payload !== undefined) {
    openingBody = resumeOpening(recordedValue(entry.payload), entry.requestId);
  }

  // The pause is claimed after every fallible opening step, so a failure leaves the resume retryable;
  // compaction waits for the claim, since a fenced or lost claim may consult no model and stage nothing.
  return {
    ...resumeContext(config, entry, { session, open, entries: session.spine, admission }),
    opening: 'resumed',
    seededExecutions: seeded.length > 0 ? seeded : undefined,
    decisions,
    events,
    answers,
    openingBody,
  };
}

/** Two concurrent resumes may both hydrate; only the claim's winner runs, so a gated action never runs twice. */
export async function claimPause(config: PipelineConfig, entry: Extract<SessionEntry, { mode: 'resume' }>, invCtx: InvocationContext): Promise<void> {
  const claimed = await config.sessionLog.claimResume(entry.sessionId, { requestId: entry.requestId, decisions: invCtx.decisions });

  if (!claimed) {
    throw CoreErrors.SESSION_NOT_PAUSED.create(
      `Session ${entry.sessionId} is not paused`,
      { sessionId: entry.sessionId, reason: 'already resumed by a concurrent request' },
    );
  }

  invCtx.session.pauseMetadata = undefined;
}

/** Held until the caller releases it. */
export async function openSession(config: PipelineConfig, entry: SessionEntry): Promise<OpenSession> {
  // The model that runs the turn is the one the session must have been written under, and says what of it is searchable.
  const { model } = config;
  const options: OpenOptions = { pin: model.identity ?? 'none', ...(model.index ? { index: model.index.bind(model) } : {}) };

  if (entry.mode === 'resume') {
    return openExisting(config, entry.sessionId, options);
  }

  // Ids are minted by the log, so a caller's id that the log does not hold is refused, `''` included.
  if (entry.request.sessionId !== undefined) {
    return openExisting(config, entry.request.sessionId, options);
  }

  const ownerId = entry.request.ownerId ?? config.defaultOwnerId ?? 'anonymous';

  return config.sessionLog.openNew(entry.request.harnessId ?? config.defaultHarnessId ?? 'default', ownerId, options);
}

// An existing session's owner is the log's; the request's `ownerId` is not consulted.
async function openExisting(config: PipelineConfig, sessionId: string, options: OpenOptions): Promise<OpenSession> {
  const open = await config.sessionLog.open(sessionId, options);

  if (!open) {
    throw CoreErrors.SESSION_NOT_FOUND.create(`Session not found: ${sessionId}`, { sessionId });
  }

  return open;
}

export function hydrateSession(config: PipelineConfig, entry: SessionEntry, open: OpenSession): Promise<InvocationContext> {
  if (entry.mode === 'new') {
    return hydrateNew(config, entry, open);
  }
  return hydrateResume(config, entry, open);
}
