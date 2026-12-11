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

import type { Decision, ExecutionContext, JsonObject, JsonValue, Model, ModelAsk, ProducerRef, RuntimeError, SpineEntry, TurnOpening, Usage } from '../../core/index.js';
import { CoreErrors } from '../../core/index.js';
import { driveMappedNotes } from './as-process.js';
import type { Note } from './as-process.js';
import type { InterruptedError } from './lifecycle.js';

/** The producer a model call's events carry: `model:<name>`, under the call's parent. */
export function modelProducerRef(ctx: Pick<ExecutionContext, 'parentExecutionId'>, ref?: { readonly modelName?: string; readonly provider?: string }): ProducerRef {
  const modelName = ref?.modelName ?? 'model';

  const producer: ProducerRef = {
    id: `model:${modelName}`,
    kind: 'model',
    name: modelName,
    parentExecutionId: ctx.parentExecutionId,
  };

  return ref?.provider === undefined ? producer : { ...producer, provider: ref.provider };
}

/** What a model call's bound or abort fails it with: a model's `interrupted` for `driveNotes`. */
export function describeInterrupted(error: InterruptedError): RuntimeError {
  if (error.code === CoreErrors.MODEL_TIMEOUT.code) {
    // The per-call bound ends this call, not the run around it.
    return { ...error, message: 'Model call timed out', scope: 'local' };
  }

  return { ...error, message: 'Model call aborted' };
}

/** A model's own report of what a provider call spent: `asModel` sums it into the call's usage and never yields it as an event. */
export type UsageNote = { readonly type: 'usage'; readonly usage: Usage };

export interface ModelParts<D extends JsonObject = JsonObject, S = unknown, B extends JsonValue = JsonValue> extends Pick<Model<D, S, B>, 'identity' | 'body' | 'input' | 'compact' | 'index'> {
  init(request: TurnOpening): S;
  evolve(state: S, entry: SpineEntry): S;
  decide(ask: ModelAsk<S>, ctx: ExecutionContext): AsyncGenerator<Note | UsageNote, Decision<D, B>>;
}

/** The path into the slot for anything that is not a chat provider: the model cannot forge its start or outcome. */
export function asModel<D extends JsonObject = JsonObject, S = unknown, B extends JsonValue = JsonValue>(parts: ModelParts<D, S, B>, ref: { readonly id: string; readonly name: string; readonly provider?: string }): Model<D, S, B> {
  // The total is per call: one model is shared by concurrent turns and by a parent and its delegates.
  function decide(ask: ModelAsk<S>, ctx: ExecutionContext): ReturnType<Model<D, S, B>['decide']> {
    let total: Usage | undefined;
    const producer: ProducerRef = {
      id: ref.id,
      kind: 'model',
      name: ref.name,
      parentExecutionId: ctx.parentExecutionId,
      ...(ref.provider === undefined ? {} : { provider: ref.provider }),
    };

    return driveMappedNotes(
      producer,
      ctx,
      function (scopedCtx) { return parts.decide(ask, scopedCtx); },
      function (item) {
        if (item.type === 'usage') {
          total = total ? addUsage(total, item.usage) : { ...item.usage };
          return undefined;
        }

        return item;
      },
      {
        metadata: () => (total ? { usage: total } : undefined),
        interrupted: describeInterrupted,
      },
    );
  }

  return {
    ...(parts.identity ? { identity: parts.identity } : {}),
    ...(parts.body ? { body: parts.body } : {}),
    ...(parts.input ? { input: parts.input } : {}),
    init(request) {
      return parts.init(request);
    },
    evolve(state, entry) {
      return parts.evolve(state, entry);
    },
    decide,
    ...(parts.compact ? { compact: parts.compact.bind(parts) } : {}),
    ...(parts.index ? { index: parts.index.bind(parts) } : {}),
  };
}

function addUsage(total: Usage, more: Usage): Usage {
  total.inputTokens += more.inputTokens;
  total.outputTokens += more.outputTokens;
  total.totalTokens += more.totalTokens;
  total.cacheReadInputTokens += more.cacheReadInputTokens;
  total.cacheWriteInputTokens += more.cacheWriteInputTokens;
  return total;
}

export const stateless = {
  init(): undefined {
    return undefined;
  },
  evolve(): undefined {
    return undefined;
  },
};
