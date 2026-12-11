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

import type { Executable, ExecutionContext, ProducerRef, RuntimeEvent } from '../../core/index.js';
import { CoreErrors, eventsFor } from '../../core/index.js';
import type { Exit } from '../kernel/exit.js';
import { execute } from '../kernel/execute.js';
import { callerIds } from '../kernel/identity.js';
import { rootScope } from '../kernel/scope.js';

export interface RunChildOptions {
  readonly executionId?: string;
  /** Unset or 0 means no own deadline. */
  readonly timeoutMs?: number;
  readonly actionId?: string;
  readonly intentSeq?: number;
  readonly resume?: ExecutionContext['resume'];
}

function synthesizedTerminal(exit: Exit<unknown>, ctx: ExecutionContext, producer: ProducerRef, timeoutMs: number | undefined): RuntimeEvent {
  const emit = eventsFor(ctx.executionId, producer, ctx.actionId);

  if (exit.ok) {
    return emit.completed(exit.value);
  }

  const { error } = exit;

  if (error.kind !== 'interrupted') {
    return emit.failed(error);
  }

  return emit.failed({
    ...error,
    message: error.code === CoreErrors.ACTION_TIMEOUT.code
      ? `${producer.kind} '${producer.name}' timed out after ${timeoutMs}ms`
      : `${producer.kind} '${producer.name}' aborted`,
    scope: 'local',
  });
}

/**
 * The one way the runtime invokes an Executable: exactly one terminal for the child, nothing after
 * it. A `createExecutable` body's own lifecycle speaks for the same execution, first.
 */
export async function* runChild<I>(
  executable: Executable<I>,
  input: I,
  parentCtx: ExecutionContext,
  producer: ProducerRef,
  options: RunChildOptions = {},
): AsyncGenerator<RuntimeEvent> {
  // Opened on the first pull: a stream built ahead of admission and never pulled leaves no scope behind.
  const { timeoutMs } = options;
  const owner = { executionId: options.executionId ?? crypto.randomUUID(), producer, actionId: options.actionId };
  const scope = timeoutMs !== undefined && timeoutMs > 0
    ? rootScope({ signal: parentCtx.signal, timeoutMs, reason: CoreErrors.ACTION_TIMEOUT.code, owner })
    : rootScope({ signal: parentCtx.signal, owner });
  const childCtx: ExecutionContext = {
    executionId: owner.executionId,
    parentExecutionId: parentCtx.executionId,
    signal: scope.signal,
    metadata: parentCtx.metadata,
    sessionId: parentCtx.sessionId,
    ownerId: parentCtx.ownerId,
    harnessId: parentCtx.harnessId,
    actionId: options.actionId,
    intentSeq: options.intentSeq,
    resume: options.resume,
  };

  yield* execute(scope, function () { return executable.execute(input, childCtx); }, {
    executionId: owner.executionId,
    identity: { owner, forbidden: callerIds(parentCtx) },
    terminal(exit) {
      return [synthesizedTerminal(exit, childCtx, producer, timeoutMs)];
    },
  });
}
