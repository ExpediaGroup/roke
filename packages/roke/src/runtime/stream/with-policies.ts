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
  RuntimeEvent,
  GuardPolicy,
  ExecutionContext,
  RuntimeError,
  ControlTerminatedEvent,
  ExecutionFailedEvent,
  ProducerRef,
} from '../../core/index.js';
import { CoreErrors, eventsFor, isTerminalEvent } from '../../core/index.js';
import type { Exit } from '../kernel/exit.js';
import { execute, repairOrphans } from '../kernel/execute.js';
import type { Scope } from '../kernel/scope.js';
import { rootScope } from '../kernel/scope.js';

interface GuardFoldResult {
  readonly events: readonly RuntimeEvent[];
  readonly terminated: ControlTerminatedEvent | null;
}

const EMPTY_FOLD: GuardFoldResult = Object.freeze({ events: [], terminated: null });

function observesEventType(observes: readonly RuntimeEvent['type'][] | undefined, type: RuntimeEvent['type']): boolean {
  if (observes === undefined) {
    return true;
  }

  return observes.length === 1 ? observes[0] === type : observes.includes(type);
}

function foldGuardSubset(
  event: RuntimeEvent,
  guards: ReadonlyArray<GuardPolicy>,
  indices: readonly number[] | undefined,
  guardStates: unknown[],
  ctx: ExecutionContext,
): GuardFoldResult {
  let events: RuntimeEvent[] | undefined;
  let firstTermination: RuntimeError | undefined;
  let terminatingGuardName = '';
  const executionId = ctx.executionId;
  let local: boolean | undefined;

  const count = indices ? indices.length : guards.length;

  for (let k = 0; k < count; ++k) {
    const i = indices ? indices[k]! : k;
    const guard = guards[i]!;

    if (indices === undefined && !observesEventType(guard.observes, event.type)) {
      continue;
    }

    if (guard.scope !== 'all') {
      local ??= event.executionId === executionId || event.producer.parentExecutionId === executionId;

      if (!local) {
        continue;
      }
    }

    const result = guard.observe(event, guardStates[i]);
    guardStates[i] = result.state;

    if (result.emitted) {
      if (!events) {
        events = [];
      }

      for (const emittedEvent of result.emitted) {
        events.push(emittedEvent);
      }
    }

    if (result.terminate && !firstTermination) {
      firstTermination = result.terminate;
      terminatingGuardName = guard.name;
    }
  }

  if (!events && !firstTermination) {
    return EMPTY_FOLD;
  }

  const terminated = firstTermination
    ? makeTerminated(ctx, firstTermination, terminatingGuardName)
    : null;

  return { events: events ?? [], terminated };
}

const NONE: readonly RuntimeEvent[] = Object.freeze([]);

// Open executions get their terminals before the termination. Nothing rides after the root's own terminal.
function reactionTo(fold: GuardFoldResult, scope: Scope, executionId: string, rootTerminal: boolean): readonly RuntimeEvent[] {
  if (fold === EMPTY_FOLD) {
    return NONE;
  }

  if (rootTerminal) {
    return NONE;
  }

  if (!fold.terminated) {
    return fold.events;
  }

  scope.interrupt(fold.terminated.error.code);
  const repairs = repairOrphans(scope, executionId, { code: fold.terminated.error.code, reason: fold.terminated.guardName });

  if (fold.events.length === 0 && repairs.length === 0) {
    return [fold.terminated];
  }

  return [...fold.events, ...repairs, fold.terminated];
}

function isStreamTerminal(rootExecutionId: string): (event: RuntimeEvent) => boolean {
  return function (event) {
    return event.type === 'control.terminated'
      || (event.type === 'control.suspended' && event.executionId === rootExecutionId);
  };
}

/**
 * Pass a factory where you can: it runs under this level's scope and is waited for and repaired. A
 * pre-built stream runs beside the scope, so nested lifecycles it fabricates are its own to close.
 */
export function withPolicies(
  source: AsyncIterable<RuntimeEvent> | ((ctx: ExecutionContext) => AsyncIterable<RuntimeEvent>),
  guards: ReadonlyArray<GuardPolicy>,
  ctx: ExecutionContext,
): AsyncGenerator<RuntimeEvent> {
  const guardStates = new Array<unknown>(guards.length);
  const partialIndices: number[] = [];

  for (let i = 0; i < guards.length; ++i) {
    if (observesEventType(guards[i]!.observes, 'execution.partial')) {
      partialIndices.push(i);
    }
  }

  // No owner: a guard level supervises an execution, it is not one.
  const scope = rootScope({ signal: ctx.signal });

  function fold(event: RuntimeEvent): readonly RuntimeEvent[] {
    if (guards.length === 0) {
      return NONE;
    }

    if (event.type === 'execution.partial') {
      if (partialIndices.length === 0) {
        return NONE;
      }

      const folded = foldGuardSubset(event, guards, partialIndices, guardStates, ctx);
      return folded === EMPTY_FOLD ? NONE : reactionTo(folded, scope, ctx.executionId, false);
    }

    const folded = foldGuardSubset(event, guards, undefined, guardStates, ctx);

    if (folded === EMPTY_FOLD) {
      return NONE;
    }

    const rootTerminal = isTerminalEvent(event) && event.executionId === ctx.executionId;
    return reactionTo(folded, scope, ctx.executionId, rootTerminal);
  }

  function synthesized(exit: Exit<unknown>): RuntimeEvent[] {
    if (exit.ok) {
      return [];
    }

    if (exit.error.kind === 'interrupted') {
      const isDeadline = exit.error.code === CoreErrors.DEADLINE_EXCEEDED.code;

      return [makeTerminated(ctx, {
        code: exit.error.code,
        message: isDeadline ? 'Pipeline deadline exceeded' : 'Execution cancelled via AbortSignal',
        kind: 'interrupted',
        reason: exit.error.code,
        // `ctx.signal` is this execution's own, so its abort cancels every nested child.
        scope: 'all',
        suppressed: exit.error.suppressed,
      })];
    }

    // This frame's own failure still runs through the guards so consecutiveErrors can count it.
    const failedEvent = synthesizeFailedEvent(ctx, exit.error);
    return [failedEvent, ...fold(failedEvent)];
  }

  return execute(scope, function (s) {
    return typeof source === 'function' ? source({ ...ctx, signal: s.signal }) : source;
  }, {
    executionId: ctx.executionId,
    terminal: synthesized,
    stopAfter: isStreamTerminal(ctx.executionId),
    // Once interrupted, events are the wind-down, not grounds for a second termination.
    ...(guards.length > 0 ? {
      observe(event: RuntimeEvent) {
        return scope.signal.aborted ? NONE : fold(event);
      },
    } : {}),
  });
}

const RUNTIME_PRODUCER: ProducerRef = { id: 'runtime', kind: 'runtime', name: 'runtime' };

function makeTerminated(ctx: ExecutionContext, error: RuntimeError, guardName?: string): ControlTerminatedEvent {
  const name = guardName || 'runtime';
  return eventsFor(ctx.executionId, { id: `guard:${name}`, kind: 'guard', name }).terminated(name, error);
}

function synthesizeFailedEvent(ctx: ExecutionContext, error: RuntimeError): ExecutionFailedEvent {
  return eventsFor(ctx.executionId, RUNTIME_PRODUCER).failed(error);
}
