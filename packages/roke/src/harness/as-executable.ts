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

import type { TurnRequest, BranchOrigin, JsonValue, ProducerRef, RuntimeError, RuntimeEvent, SessionData, SuspendDetails } from '../core/index.js';
import { RokeError, CoreErrors, eventsFor, isTerminalOf, rootExecutionIdOf } from '../core/index.js';
import { createExecutable, suspension } from '../runtime/index.js';
import type { ExecutableContext, Suspension } from '../runtime/index.js';
import { memoryStore, SessionLog } from '../session/index.js';
import { z } from 'zod';
import type { ZodType } from 'zod';
import { acceptedInput, assertOnConfigs, displayText, extractLoopResult, mergeBounds, streamTurn, HARNESS_EXECUTABLE_KIND } from '../loop/index.js';
import type { Bounds, PipelineConfig, ResumeOptions, HarnessExecutable, SessionEntry } from '../loop/index.js';

export function newTurn(request: TurnRequest): SessionEntry {
  return { mode: 'new', request };
}

export function resumedTurn(sessionId: string, payload?: unknown, options?: ResumeOptions): SessionEntry {
  return { mode: 'resume', sessionId, payload, ...options };
}

export interface AsExecutableOptions<I = unknown> {
  name: string;
  description: string;
  /** The input the model is shown; a delegate without one is refused where it is registered. */
  schema: ZodType<I>;
  /** What the delegate's turn opens with; defaults to the action's input. */
  input?(input: I): JsonValue;
  /** Opaque, as on any executable: a policy classifies the delegate by them, and the kernel never reads them. */
  labels?: Readonly<Record<string, string>>;
}

const BRANCH_OPENED = 'branch opened';
const BRANCH_EPHEMERAL = 'branch ephemeral';

const TurnBranchState = z.strictObject({
  kind: z.literal('delegate-branch'),
  sessionId: z.string().min(1),
});

type ChildRun =
  | { kind: 'completed'; text: string }
  | { kind: 'paused'; value: JsonValue | undefined; sessionId: string }
  | { kind: 'failed'; error: RuntimeError };

/**
 * Drained to the end even after a pause: the pause is persisted when the child's stream finishes. The
 * child's `control.terminated` stays off the parent's stream; its root fails instead, so only the action fails.
 */
export async function* driveChild(events: AsyncIterable<RuntimeEvent & { sessionId: string }>): AsyncGenerator<RuntimeEvent, ChildRun> {
  let isRootTerminal: ReturnType<typeof isTerminalOf> | undefined;
  let rootId: string | undefined;
  let rootProducer: ProducerRef | undefined;
  let rootClosed = false;
  let settled: ChildRun | undefined;

  for await (const event of events) {
    if (rootId === undefined && rootExecutionIdOf(event) !== undefined) {
      rootId = event.executionId;
      rootProducer = event.producer;
      isRootTerminal = isTerminalOf(rootId);
    }

    if (event.type === 'control.terminated') {
      settled ??= { kind: 'failed', error: event.error };
      continue;
    }

    yield event;

    if (!isRootTerminal?.(event)) {
      continue;
    }

    rootClosed = true;

    switch (event.type) {
      case 'control.suspended':
        settled ??= { kind: 'paused', value: pausedValue(event.details), sessionId: event.sessionId };
        break;
      case 'execution.failed':
        settled ??= { kind: 'failed', error: event.error };
        break;
      case 'execution.completed': {
        const loopResult = extractLoopResult(event);

        if (loopResult) {
          settled ??= { kind: 'completed', text: loopResult.text };
        }

        break;
      }
    }
  }

  if (!settled) {
    throw CoreErrors.UNHANDLED.create('The delegate run ended without a terminal event');
  }

  if (settled.kind === 'failed' && !rootClosed && rootId && rootProducer) {
    yield eventsFor(rootId, rootProducer).failed(settled.error);
  }

  return settled;
}

/** One call's value passes through whole; a pause on several gated calls shows their strings, one per line. */
function pausedValue(details: SuspendDetails): JsonValue | undefined {
  if (details.mode !== 'immediate') {
    return details.value;
  }

  const [only, ...rest] = details.calls;

  return rest.length === 0 ? only!.value : displayText(details.calls.map((call) => call.value)) || undefined;
}

function conclude(run: ChildRun, parentAborted: boolean): string | Suspension {
  switch (run.kind) {
    case 'completed':
      return run.text;
    case 'paused':
      return suspension({ value: run.value, state: { kind: 'delegate-branch', sessionId: run.sessionId } });
    case 'failed':
      throw new RokeError(run.error.message, {
        code: run.error.code,
        kind: run.error.kind,
        retryable: run.error.retryable,
        details: run.error.details,
        clientMessage: run.error.clientMessage,
        suppressed: run.error.suppressed,
        ...(run.error.kind === 'interrupted'
          ? { reason: run.error.reason, scope: parentAborted ? run.error.scope : 'local' }
          : {}),
      });
  }
}

// Merged at bind time, as nothing the merge reads varies per request, and passed down so a grandchild is bound by every ancestor.
function boundTo(config: PipelineConfig, log: SessionLog, outer: Bounds): PipelineConfig {
  assertOnConfigs(outer.on, 'bounds.on');
  const merged = mergeBounds(outer, config);

  return { ...config, ...merged, sessionLog: log, registry: config.registry.bindDelegates(log, merged) };
}

function underCall(ctx: ExecutableContext): Pick<ResumeOptions, 'parentExecutionId' | 'signal' | 'metadata'> {
  return { parentExecutionId: ctx.executionId, signal: ctx.signal, metadata: ctx.metadata };
}

function parentCallOf(ctx: ExecutableContext): Required<BranchOrigin> | undefined {
  const { sessionId, actionId, intentSeq } = ctx;

  if (sessionId === undefined || actionId === undefined || intentSeq === undefined) {
    return undefined;
  }

  return { sessionId, seq: intentSeq, actionId };
}

function isBranchOfCall(branch: SessionData, ctx: ExecutableContext): boolean {
  return branch.branch === 'delegate' && branch.origin?.sessionId === ctx.sessionId && branch.origin?.actionId === ctx.actionId;
}

// A branch the parent does not own is not this call's.
async function ownedSession(log: SessionLog, sessionId: string, ownerId: string | undefined): Promise<SessionData | undefined> {
  if (await log.ownerOf(sessionId) !== ownerId) {
    return undefined;
  }

  return log.get(sessionId);
}

async function branchToResume(bound: PipelineConfig | undefined, ctx: ExecutableContext, actionName: string): Promise<{ config: PipelineConfig; branch: SessionData }> {
  const state = TurnBranchState.safeParse(ctx.resume?.state);

  if (!state.success) {
    throw CoreErrors.VALIDATION_FAILED.create(
      `Action '${actionName}' was resumed with a pause state that is not { kind: 'delegate-branch', sessionId }: ${state.error.issues.map((issue) => issue.message).join('; ')}`,
      { actionName, cause: 'pause state shape' },
    );
  }

  const { sessionId } = state.data;
  const branch = bound ? await ownedSession(bound.sessionLog, sessionId, ctx.ownerId) : undefined;

  if (bound && branch) {
    if (isBranchOfCall(branch, ctx)) {
      return { config: bound, branch };
    }

    // Reading the session installed its cursor; the accepted path's `finally` is never reached.
    bound.sessionLog.evict(sessionId);
  }

  throw CoreErrors.VALIDATION_FAILED.create(
    `Action '${actionName}' was resumed with branch ${sessionId}, which is not a delegate branch of this call in its log`,
    { actionName, sessionId, cause: 'not this call\'s branch' },
  );
}

function harnessExecutable<I>(config: PipelineConfig, options: AsExecutableOptions<I>, bound: PipelineConfig | undefined): HarnessExecutable<I> {
  // The one place `I` meets the request's type: the child's turn takes it to JSON or refuses it.
  function childInput(input: I): JsonValue {
    return options.input ? options.input(input) : input as JsonValue;
  }

  async function* resume(ctx: ExecutableContext): AsyncGenerator<RuntimeEvent, string | Suspension> {
    const target = await branchToResume(bound, ctx, options.name);

    try {
      return conclude(yield* driveChild(streamTurn(target.config, resumedTurn(target.branch.sessionId, ctx.resume?.payload, underCall(ctx))).events), ctx.signal?.aborted === true);
    }
    finally {
      target.config.sessionLog.evict(target.branch.sessionId);
    }
  }

  const executable = createExecutable<I>({
    name: options.name,
    kind: 'action',
    description: options.description,
    schema: options.schema,
    labels: options.labels,
    stream: async function* (input: I, ctx: ExecutableContext) {
      if (ctx.resume) {
        return yield* resume(ctx);
      }

      // Before a branch is opened: an input the delegate's model refuses leaves no branch behind.
      const opening = acceptedInput(config.model, childInput(input));
      const origin = parentCallOf(ctx);

      if (!bound || !origin) {
        yield ctx.progress(BRANCH_EPHEMERAL, { reason: bound ? 'no parent session' : 'unbound' });
        const active = bound ?? config;
        const ephemeralLog = new SessionLog(memoryStore());
        const ephemeralConfig: PipelineConfig = {
          ...active,
          sessionLog: ephemeralLog,
          registry: config.registry.bindDelegates(ephemeralLog, active),
        };
        const run = yield* driveChild(streamTurn(ephemeralConfig, newTurn({
          ...underCall(ctx),
          input: opening,
          ownerId: ctx.ownerId,
        })).events);

        return conclude(run, ctx.signal?.aborted === true);
      }

      const opened = await bound.sessionLog.openBranch({ origin, harnessId: bound.defaultHarnessId ?? 'default' });

      // The host never learns a branch's id, so a cursor left resident would hold the child's transcript for the process's life.
      try {
        yield ctx.progress(BRANCH_OPENED, { sessionId: opened.branch.sessionId, origin: { ...origin }, created: opened.created });

        return conclude(yield* driveChild(streamTurn(bound, newTurn({
          ...underCall(ctx),
          input: opening,
          sessionId: opened.branch.sessionId,
          harnessId: opened.branch.harnessId,
        })).events), ctx.signal?.aborted === true);
      }
      finally {
        bound.sessionLog.evict(opened.branch.sessionId);
      }
    },
  });

  return {
    ...executable,
    kind: HARNESS_EXECUTABLE_KIND,
    delegate: {
      bind(log: SessionLog, bounds: Bounds): HarnessExecutable<I> {
        return harnessExecutable(config, options, boundTo(config, log, bounds));
      },
    },
  };
}

/** Unbound, or called outside a session, it runs on a throwaway log and says so with `branch ephemeral`. */
export function createHarnessExecutable<I = unknown>(config: PipelineConfig, options: AsExecutableOptions<I>): HarnessExecutable<I> {
  return harnessExecutable(config, options, undefined);
}
