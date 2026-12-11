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

import type { ExecutionContext, ExecutionPartialEvent, Decision, FinishDecision, RuntimeEvent } from '../core/index.js';
import { THINKING_DETAIL_KEY } from '../core/index.js';
import { decisionText, isChatLayout, refEnd } from './layout.js';
import type { ChatLayout, LayoutBlock } from './layout.js';

export interface MapModelTextOptions {
  /** Also rewrites the text held back when `delta` is absent. */
  readonly message: (text: string) => string;
  /** A chunk is whatever the model sent: a rewrite that must see a whole word belongs in `message` alone. */
  readonly delta?: (text: string) => string;
}

function isTextPartial(event: RuntimeEvent, callId: string): event is ExecutionPartialEvent & { value: string } {
  return event.type === 'execution.partial'
    && event.executionId === callId
    && typeof event.value === 'string'
    && event.details?.[THINKING_DETAIL_KEY] !== true;
}

function rewrittenWords(layout: ChatLayout, rewrite: (text: string) => string): ChatLayout {
  return { ...layout, blocks: layout.blocks.map((block) => (block.type === 'text' ? { ...block, text: rewrite(block.text) } : block)) };
}

// Each piece between refs is rewritten on its own and the refs moved to where it now ends, so the
// layout still tiles `text` and every piece stays beside what it was produced beside.
function rewrittenFinish(finish: FinishDecision, layout: ChatLayout, text: string, rewrite: (text: string) => string): FinishDecision {
  let cursor = 0;
  let rewritten = '';
  const blocks: LayoutBlock[] = [];

  for (const block of layout.blocks) {
    if (block.type !== 'text_ref') {
      blocks.push(block);
      continue;
    }

    const end = refEnd(block.end, cursor, text.length);
    rewritten += rewrite(text.slice(cursor, end));
    cursor = end;
    blocks.push(block.end === undefined ? block : { ...block, end: rewritten.length });
  }

  if (cursor < text.length) {
    rewritten += rewrite(text.slice(cursor));
  }

  return { ...finish, text: rewritten, body: { ...layout, blocks } };
}

function hasRef(layout: ChatLayout): boolean {
  return layout.blocks.some((block) => block.type === 'text_ref');
}

function rewrittenDecision(decision: Decision, rewrite: (text: string) => string): Decision {
  if (decision.kind === 'act') {
    return isChatLayout(decision.body) ? { ...decision, body: rewrittenWords(decision.body, rewrite) } : decision;
  }

  if (decision.text === undefined) {
    return decision;
  }

  if (isChatLayout(decision.body) && hasRef(decision.body)) {
    return rewrittenFinish(decision, decision.body, decision.text, rewrite);
  }

  return { ...decision, text: rewrite(decision.text) };
}

/**
 * Only the call's own execution is rewritten, not a nested call it forwards. Reasoning passes
 * through untouched. Raw text never leaves: a failed call releases what was held, rewritten.
 */
export function mapModelText(options: MapModelTextOptions): (source: AsyncIterable<RuntimeEvent>, call: Pick<ExecutionContext, 'executionId'>) => AsyncGenerator<RuntimeEvent> {
  const { message: rewrite, delta } = options;

  return async function* (source, call) {
    let first: (ExecutionPartialEvent & { value: string }) | undefined;
    const chunks: string[] = [];

    for await (const event of source) {
      if (isTextPartial(event, call.executionId)) {
        if (delta) {
          yield { ...event, value: delta(event.value) };
        }
        else {
          if (first === undefined) {
            first = event;
          }

          chunks.push(event.value);
        }

        continue;
      }

      if (event.type === 'execution.completed' && event.executionId === call.executionId) {
        const raw = event.result as Decision;
        const decision = rewrittenDecision(raw, rewrite);

        if (first) {
          // A decision with no words of its own (an `act` with no layout) still releases what the model said.
          // Check `raw` so a rewrite returning `''` intentionally suppresses the text instead of falling back to held partials.
          const text = decisionText(raw) ? decisionText(decision) : rewrite(chunks.join(''));

          if (text) {
            yield { ...first, value: text, timestamp: Date.now() };
          }

          first = undefined;
          chunks.length = 0;
        }

        yield { ...event, result: decision };
        continue;
      }

      if (event.type === 'execution.failed' && first && event.executionId === call.executionId) {
        yield { ...first, value: rewrite(chunks.join('')), timestamp: Date.now() };
        first = undefined;
        chunks.length = 0;
      }

      yield event;
    }
  };
}
