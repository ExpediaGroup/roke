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

import type { ExecutionContext, OnConfig, RuntimeEvent } from '../core/index.js';
import { claimsForbidden, foreignExecution, stamped } from '../runtime/index.js';
import type { ChildIdentity, ExecutionOwner } from '../runtime/index.js';
import { CoreErrors, eventsFor, isTerminalEvent, toRuntimeError } from '../core/index.js';
import type { TerminalEvent } from '../core/index.js';
import { buildHookError, registrationDetails } from './hook-runner.js';
import type { HookRegistration, OnSources } from './hook-runner.js';

export type CallStream = AsyncIterable<RuntimeEvent>;

export type Wrapper<I> = (ctx: ExecutionContext, call: I, next: (call: I) => CallStream) => CallStream;

export type CallOwner = ExecutionOwner;

export interface AroundLayer<I> {
  readonly registration: HookRegistration;
  readonly wrap: Wrapper<I>;
}

const EMPTY_LAYERS: readonly AroundLayer<unknown>[] = Object.freeze([]);

export function aroundLayers<I>(sources: OnSources, point: 'aroundModelCall' | 'aroundActionCall'): readonly AroundLayer<I>[] {
  if (sources === undefined) {
    return EMPTY_LAYERS as readonly AroundLayer<I>[];
  }

  if (!Array.isArray(sources)) {
    const on = sources as OnConfig;
    const wrap = on[point] as Wrapper<I> | undefined;

    return wrap === undefined ? EMPTY_LAYERS as readonly AroundLayer<I>[] : [{ registration: { index: 0, name: on.name, on }, wrap }];
  }

  let layers: AroundLayer<I>[] | undefined;

  for (let index = 0; index < sources.length; ++index) {
    const on = sources[index] as OnConfig;
    const wrap = on[point] as Wrapper<I> | undefined;

    if (wrap !== undefined) {
      (layers ??= []).push({ registration: { index, name: on.name, on }, wrap });
    }
  }

  return layers ?? EMPTY_LAYERS as readonly AroundLayer<I>[];
}

interface GuardOptions {
  readonly identity: ChildIdentity;
  /** Where `hook error` events are attributed: the execution that made the call. */
  readonly errorCtx: ExecutionContext;
  readonly point: string;
  readonly registration: HookRegistration;
}

// The terminal is held until the wrapper's stream ends, so nothing the wrapper emits follows it.
async function* guarded(source: CallStream, options: GuardOptions): AsyncGenerator<RuntimeEvent> {
  const { identity, errorCtx, point, registration } = options;
  const { owner } = identity;
  const emit = eventsFor(owner.executionId, owner.producer, owner.actionId);
  let started = false;
  let terminal: TerminalEvent | undefined;
  let failure: unknown;

  try {
    for await (const raw of source) {
      if (claimsForbidden(raw, identity)) {
        failure ??= CoreErrors.HOOK_ERROR.create(`${point} ${foreignExecution(raw, identity).message}`);
        continue;
      }

      const event = stamped(raw, identity);

      if (event.executionId !== owner.executionId) {
        yield event;
        continue;
      }

      if (event.type === 'execution.started') {
        if (started) {
          failure ??= CoreErrors.HOOK_ERROR.create(`${point} emitted more than one execution.started for the call`);
          continue;
        }

        started = true;
        yield event;
        continue;
      }

      if (isTerminalEvent(event)) {
        if (terminal) {
          failure ??= CoreErrors.HOOK_ERROR.create(`${point} emitted more than one terminal event for the call`);
          continue;
        }

        terminal = event;
        continue;
      }

      yield event;
    }
  }
  catch (error) {
    failure ??= error;
  }

  if (failure === undefined && terminal && started) {
    yield terminal;
    return;
  }

  failure ??= CoreErrors.HOOK_ERROR.create(terminal
    ? `${point} dropped the execution.started of the call`
    : `${point} ended without a terminal event for the call`);

  // Under the wrapped call's id, not the caller's: outer layers and the envelope hold the call to its own id.
  yield stamped(buildHookError({ ...errorCtx, executionId: owner.executionId }, point, failure, { extraDetails: registrationDetails(registration) }).event, identity);

  if (!started) {
    yield emit.started();
  }

  yield emit.failed(toRuntimeError(failure));
}

export interface ComposeOptions {
  readonly owner: CallOwner;
  /** Its caller's id and that one's parent. */
  readonly forbidden: ReadonlySet<string>;
  readonly errorCtx: ExecutionContext;
  readonly point: 'aroundModelCall' | 'aroundActionCall';
}

/** First registered is outermost; each layer is guarded alone, so outer wrappers still see a well-formed failed call. */
export function composeAround<I>(
  layers: readonly AroundLayer<I>[],
  ctx: ExecutionContext,
  base: (call: I) => CallStream,
  options: ComposeOptions,
): (call: I) => CallStream {
  return layers.reduceRight<(call: I) => CallStream>(
    (next, layer) => (call) => guarded(layer.wrap(ctx, call, next), { identity: { owner: options.owner, forbidden: options.forbidden }, errorCtx: options.errorCtx, point: options.point, registration: layer.registration }),
    base,
  );
}
