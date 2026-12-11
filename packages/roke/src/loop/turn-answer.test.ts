import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import { compactTranscript } from '../chat/compaction.js';
import { MESSAGE_COST } from '../chat/compaction.fixtures.js';
import type { CompactionStrategy, Transcript } from '../chat/index.js';
import type { JsonObject, Model, RuntimeEvent } from '../core/index.js';
import type { ModelStreamEvent, StreamResult } from '../chat/index.js';
import { eventsFor } from '../core/index.js';
import { memoryStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import { createTurnAnswer } from './turn-answer.js';
import type { AnswerDelta } from './turn-answer.js';
import { drain, chatProcess } from './test-helpers.fixtures.js';

function replying(text: string, options: { thinking?: string } = {}): Model<JsonObject, Transcript> {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    if (options.thinking) {
      yield { type: 'thinking_delta', thinking: options.thinking };
    }

    yield { type: 'text_delta', text: text.slice(0, 3) };
    yield { type: 'text_delta', text: text.slice(3) };
    yield { type: 'message_stop', stopReason: 'end_turn' };

    return { message: { role: 'assistant', content: [{ type: 'text', text }] }, stopReason: 'end_turn' };
  });
}

function callingThenReplying(tool: string, text: string, options: { thinking?: string } = {}): Model<JsonObject, Transcript> {
  let calls = 0;
  const final = replying(text, options);
  const call = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    yield { type: 'message_stop', stopReason: 'tool_use' };

    return { message: { role: 'assistant', content: [{ type: 'tool_use', name: tool, toolUseId: 'tu-1', input: {} }] }, stopReason: 'tool_use' };
  });

  return {
    ...call,
    decide(args, ctx) {
      return (calls++ === 0 ? call : final).decide(args, ctx);
    },
  };
}

describe('the turn\'s answer, as it streams', () => {
  test('is the turn\'s own model text only: a sub-agent\'s and a compaction strategy\'s model text never appear, thinking is marked, and the text equals TurnResult.text', async () => {
    const inner = await openHarness({ store: memoryStore(), model: replying('inner words') });
    const summarizing: CompactionStrategy = {
      async compact(context, tools) {
        tools?.emit(eventsFor('summary-call', { id: 'model:summarizer', kind: 'model', name: 'summarizer', parentExecutionId: tools.parentExecutionId }).partial('summary text'));

        return { messages: [...context.messages] };
      },
    };
    const compacting: Model<JsonObject, Transcript> = {
      ...callingThenReplying('ask_inner', 'outer answer', { thinking: 'hmm' }),
      compact(ask, ctx) {
        return compactTranscript({ strategy: summarizing }, MESSAGE_COST, ask, ctx);
      },
    };
    const outer = await openHarness({
      store: memoryStore(),
      model: compacting,
      executables: [inner.asExecutable({ name: 'ask_inner', description: 'Asks the inner agent.', schema: z.object({}), input: () => 'inner go' })],
    });
    const answer = createTurnAnswer();
    const deltas: AnswerDelta[] = [];
    const all: RuntimeEvent[] = [];

    for await (const event of outer.turn({ input: 'go' }).events) {
      all.push(event);
      const { delta } = answer.observe(event);

      if (delta) {
        deltas.push(delta);
      }
    }

    const result = await drain(outer.turn({ input: 'again' }));
    const text = deltas.filter((delta) => delta.kind === 'text').map((delta) => delta.value).join('');
    const streamed = all.filter((event) => event.type === 'execution.partial').map((event) => String(event.value)).join('');

    expect(streamed).toContain('inner words');
    expect(streamed).toContain('summary text');
    expect(text).toBe('outer answer');
    expect(result.text).toBe('outer answer');
    expect(deltas.filter((delta) => delta.kind === 'thinking').map((delta) => delta.value)).toEqual(['hmm']);
    expect(deltas.some((delta) => delta.value.includes('inner') || delta.value.includes('summary'))).toBe(false);
  });
});

describe('a turn\'s answer observed from mid-turn', () => {
  const rootModel = eventsFor('root-model', { id: 'model:root', kind: 'model', name: 'root', parentExecutionId: 'root-1' });
  const childModel = eventsFor('child-model', { id: 'model:child', kind: 'model', name: 'child', parentExecutionId: 'child-1' });
  const childStarted = eventsFor('child-1', { id: 'turn:child', kind: 'turn', name: 'child', parentExecutionId: 'call-1' }).started();

  function answerText(answer: ReturnType<typeof createTurnAnswer>, events: readonly RuntimeEvent[]): string {
    return events.map((event) => answer.observe(event).delta?.value ?? '').join('');
  }

  test('created with the root\'s id, it owns a root model partial seen before any agent event', () => {
    expect(answerText(createTurnAnswer('root-1'), [rootModel.partial('root words')])).toBe('root words');
  });

  test('created with the root\'s id, it owns no sub-agent partial when the sub-agent\'s start comes first', () => {
    const answer = createTurnAnswer('root-1');

    expect(answerText(answer, [childStarted, childModel.partial('child words'), rootModel.partial('root words')])).toBe('root words');
    expect(answer.rootExecutionId()).toBe('root-1');
  });

  test('created without one, it takes the first agent event\'s execution as the root', () => {
    const answer = createTurnAnswer();

    expect(answerText(answer, [childStarted, childModel.partial('child words'), rootModel.partial('root words')])).toBe('child words');
    expect(answer.rootExecutionId()).toBe('child-1');
  });
});

describe('the result fold\'s fallback text', () => {
  test('a turn that streams thinking and text and then fails answers with the text alone', async () => {
    const failing = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      yield { type: 'thinking_delta', thinking: 'private reasoning' };
      yield { type: 'text_delta', text: 'half an ans' };

      throw new Error('provider went away');
    });
    const result = await drain((await openHarness({ store: memoryStore(), model: failing })).turn({ input: 'go' }));

    expect(result.outcome).toBe('failure');
    expect(result.text).toBe('half an ans');
  });
});

