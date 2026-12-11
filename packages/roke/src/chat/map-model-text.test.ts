import { describe, test, expect } from 'bun:test';
import type { Decision, ExecutionCompletedEvent, ExecutionPartialEvent, FinishDecision, ProducerRef, RuntimeEvent } from '../core/index.js';
import type { ContentBlock } from './content-block.js';
import { THINKING_DETAIL_KEY } from '../core/index.js';
import { decisionBlocks, laidOut } from './layout.js';
import { mapModelText } from './map-model-text.js';
import { collect, fromArray } from '../runtime/stream/stream.fixtures.js';

const model: ProducerRef = { id: 'model:model', kind: 'model', name: 'model' };

function started(): RuntimeEvent {
  return { type: 'execution.started', executionId: 'm1', timestamp: 0, producer: model };
}

function text(value: string): RuntimeEvent {
  return { type: 'execution.partial', executionId: 'm1', timestamp: 0, producer: model, value };
}

function thinking(value: string): RuntimeEvent {
  return { type: 'execution.partial', executionId: 'm1', timestamp: 0, producer: model, value, details: { [THINKING_DETAIL_KEY]: true } };
}

function done(decision: Decision): RuntimeEvent {
  return { type: 'execution.completed', executionId: 'm1', timestamp: 0, producer: model, result: decision };
}

function failed(): RuntimeEvent {
  return { type: 'execution.failed', executionId: 'm1', timestamp: 0, producer: model, error: { code: 'MODEL_REQUEST_FAILED', message: 'down', kind: 'failure' } };
}

function reply(text: string): Decision {
  return { kind: 'finish', text };
}

const upper = (value: string) => value.toUpperCase();

function partialValues(events: readonly RuntimeEvent[]): unknown[] {
  return events.filter((event): event is ExecutionPartialEvent => event.type === 'execution.partial').map((event) => event.value);
}

describe('mapModelText', () => {
  test('with delta, each text chunk is rewritten as it passes', async () => {
    const out = await collect(mapModelText({ message: upper, delta: upper })(fromArray([started(), text('ab'), text('cd'), done(reply('abcd'))]), { executionId: 'm1' }));

    expect(partialValues(out)).toEqual(['AB', 'CD']);
  });

  test('without delta, chunks are held and the rewritten text is emitted once, before the completion', async () => {
    const out = await collect(mapModelText({ message: upper })(fromArray([started(), text('ab'), text('cd'), done(reply('abcd'))]), { executionId: 'm1' }));

    expect(out.map((event) => event.type)).toEqual(['execution.started', 'execution.partial', 'execution.completed']);
    expect(partialValues(out)).toEqual(['ABCD']);
  });

  test('an act\'s layout words are rewritten and its action refs pass through', async () => {
    const act: Decision = { kind: 'act', actions: [{ name: 't', input: {} }], body: { kind: 'chat.layout', blocks: [{ type: 'text', text: 'calling' }, { type: 'action', index: 0 }] } };
    const out = await collect(mapModelText({ message: upper })(fromArray([started(), done(act)]), { executionId: 'm1' }));

    expect((out.at(-1) as ExecutionCompletedEvent).result).toEqual({ ...act, body: { kind: 'chat.layout', blocks: [{ type: 'text', text: 'CALLING' }, { type: 'action', index: 0 }] } });
  });

  test('a finish laid out in pieces is rewritten piece by piece, and its refs still tile the new text', async () => {
    const rewrite = (value: string) => `<${value}>`;
    const blocks: ContentBlock[] = [{ type: 'thinking', text: 'hm' }, { type: 'text', text: 'ab' }, { type: 'thinking', text: 'more' }, { type: 'text', text: 'cde' }];
    const { text: words, body } = laidOut(blocks, 'finish');
    const out = await collect(mapModelText({ message: rewrite })(fromArray([started(), done({ kind: 'finish', text: words, body: body! })]), { executionId: 'm1' }));
    const rewritten = (out.at(-1) as ExecutionCompletedEvent).result as FinishDecision;

    expect(rewritten.text).toBe('<ab><cde>');
    expect(decisionBlocks([], rewritten.text, rewritten.body)).toEqual([{ type: 'thinking', text: 'hm' }, { type: 'text', text: '<ab>' }, { type: 'thinking', text: 'more' }, { type: 'text', text: '<cde>' }]);
  });

  test('the final message is rewritten with and without delta', async () => {
    for (const options of [{ message: upper }, { message: upper, delta: upper }]) {
      const out = await collect(mapModelText(options)(fromArray([started(), text('ab'), done(reply('ab'))]), { executionId: 'm1' }));
      const completed = out.at(-1) as ExecutionCompletedEvent;

      expect(completed.result).toEqual(reply('AB'));
    }
  });

  test('reasoning chunks pass through untouched', async () => {
    const out = await collect(mapModelText({ message: upper })(fromArray([started(), thinking('private'), text('ab'), done(reply('ab'))]), { executionId: 'm1' }));

    expect(partialValues(out)).toEqual(['private', 'AB']);
  });

  test('a failed call releases the held text already rewritten, never raw', async () => {
    const out = await collect(mapModelText({ message: upper })(fromArray([started(), text('ab'), text('cd'), failed()]), { executionId: 'm1' }));

    expect(partialValues(out)).toEqual(['ABCD']);
    expect(out.at(-1)?.type).toBe('execution.failed');
  });

  test('a nested model call it forwards is not the call: its text is not rewritten or released as the call\'s own', async () => {
    const nested = (event: RuntimeEvent): RuntimeEvent => ({ ...event, executionId: 'nested', producer: { ...model, parentExecutionId: 'm1' } });
    const nestedDone: RuntimeEvent = nested({ type: 'execution.completed', executionId: 'x', timestamp: 0, producer: model, result: { kind: 'finish', text: 'inner' } });
    const out = await collect(mapModelText({ message: upper })(fromArray([started(), nested(text('inner')), nestedDone, text('ab'), done(reply('ab'))]), { executionId: 'm1' }));

    expect(partialValues(out)).toEqual(['inner', 'AB']);
    expect(out.find((event) => event.executionId === 'nested' && event.type === 'execution.completed')).toBe(nestedDone);
  });

  test('a nested call\'s failure does not release the held text; the call\'s own does', async () => {
    const nestedFailed: RuntimeEvent = { ...failed(), executionId: 'nested' };
    const out = await collect(mapModelText({ message: upper })(fromArray([started(), text('ab'), nestedFailed, text('cd'), failed()]), { executionId: 'm1' }));

    expect(out.map((event) => event.type)).toEqual(['execution.started', 'execution.failed', 'execution.partial', 'execution.failed']);
    expect(partialValues(out)).toEqual(['ABCD']);
  });

  test('an act decision with no words of its own still releases the held text, rewritten', async () => {
    const act: RuntimeEvent = { type: 'execution.completed', executionId: 'm1', timestamp: 0, producer: model, result: { kind: 'act', actions: [{ name: 't', input: {} }] } };
    const out = await collect(mapModelText({ message: upper })(fromArray([started(), text('ab'), act]), { executionId: 'm1' }));

    expect(partialValues(out)).toEqual(['AB']);
  });

  test('when rewrite returns empty string for a decision that had words, it is not called again on held partials', async () => {
    const calls: string[] = [];
    const redactAll = (value: string): string => {
      calls.push(value);

      return '';
    };
    const out = await collect(mapModelText({ message: redactAll })(fromArray([started(), text('secret'), done(reply('secret'))]), { executionId: 'm1' }));

    expect(calls).toEqual(['secret']);
    expect(partialValues(out)).toEqual([]);
    expect((out.at(-1) as ExecutionCompletedEvent).result).toEqual(reply(''));
  });
});
