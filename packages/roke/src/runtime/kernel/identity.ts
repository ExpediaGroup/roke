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

import type { ExecutionContext, RuntimeError, RuntimeEvent } from '../../core/index.js';
import { CoreErrors, eventsFor } from '../../core/index.js';
import type { ExecutionOwner } from './scope.js';

// Held by the kernel: a bound that trusts the bounded work to label itself is not a bound.
export interface ChildIdentity {
  readonly owner: ExecutionOwner;
  readonly forbidden: ReadonlySet<string>;
}

export function callerIds(ctx: Pick<ExecutionContext, 'executionId' | 'parentExecutionId'>): ReadonlySet<string> {
  return new Set(ctx.parentExecutionId ? [ctx.executionId, ctx.parentExecutionId] : [ctx.executionId]);
}

export function claimsForbidden(event: RuntimeEvent, identity: ChildIdentity): boolean {
  return identity.forbidden.has(event.executionId);
}

export function foreignExecution(event: RuntimeEvent, identity: ChildIdentity): RuntimeError {
  return {
    code: CoreErrors.UNHANDLED.code,
    message: `execution ${identity.owner.executionId} emitted an event as ${event.executionId}, an execution it does not own`,
    kind: 'defect',
    retryable: false,
    details: { reason: 'foreign-execution', executionId: event.executionId },
  };
}

/** Nothing a child emits can sit one level below its parent except the child itself. */
export function stamped(event: RuntimeEvent, identity: ChildIdentity): RuntimeEvent {
  const { owner } = identity;
  const parentId = owner.producer.parentExecutionId;

  if (event.executionId !== owner.executionId) {
    if (parentId !== undefined && event.producer.parentExecutionId === parentId) {
      return { ...event, producer: { ...event.producer, parentExecutionId: owner.executionId } };
    }

    return event;
  }

  if (event.producer.kind === owner.producer.kind && event.producer.parentExecutionId === parentId) {
    return event;
  }

  return { ...event, producer: { ...event.producer, kind: owner.producer.kind, parentExecutionId: parentId } };
}

/** For a layer inside the envelope that must see what the envelope will. */
export async function* heldToIdentity(source: AsyncIterable<RuntimeEvent>, identity: ChildIdentity): AsyncGenerator<RuntimeEvent> {
  for await (const event of source) {
    if (claimsForbidden(event, identity)) {
      yield eventsFor(identity.owner.executionId, identity.owner.producer, identity.owner.actionId).failed(foreignExecution(event, identity));

      return;
    }

    yield stamped(event, identity);
  }
}
