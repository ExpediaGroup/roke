import { describe, expect, test } from 'bun:test';
import type { Decision, ExecutionContext, ModelAsk, RuntimeEvent, Usage } from '../../core/index.js';
import { RokeError } from '../../core/index.js';
import { asModel, stateless } from './as-model.js';
import type { UsageNote } from './as-model.js';
import { collect, collectWithReturn } from './stream.fixtures.js';
import { withModelRetry } from './retry.js';

const CALL: ModelAsk<undefined> = { state: undefined, executables: [], listedExecutables: [], data: [], iteration: 1 };
const OPTIONS = { id: 'rules:test', name: 'test' };

function contextOf(executionId: string): ExecutionContext {
  return { executionId, parentExecutionId: 'loop-1' };
}

function usageOf(inputTokens: number, outputTokens: number): Usage {
  return { inputTokens, outputTokens, totalTokens: inputTokens + outputTokens, cacheReadInputTokens: 1, cacheWriteInputTokens: 2 };
}

function usageNote(usage: Usage): UsageNote {
  return { type: 'usage', usage };
}

function completedOf(events: RuntimeEvent[]) {
  return events.find((event) => event.type === 'execution.completed');
}

describe('asModel: the provider its ref names', () => {
  async function eventsOf(ref: { readonly id: string; readonly name: string; readonly provider?: string }): Promise<RuntimeEvent[]> {
    const model = asModel({ ...stateless, decide: async function* () {
      yield { type: 'execution.progress', message: 'working' };

      return { kind: 'finish', text: 'done' } satisfies Decision;
    } }, ref);

    return collect(model.decide(CALL, contextOf('call-1')));
  }

  test('a ref with a provider puts it on the one producer the start, the notes and the terminal share', async () => {
    const events = await eventsOf({ ...OPTIONS, provider: 'p' });

    expect(events[0]!.producer).toEqual({ id: 'rules:test', kind: 'model', name: 'test', parentExecutionId: 'loop-1', provider: 'p' });
    expect(events.every((event) => event.producer === events[0]!.producer)).toBe(true);
  });

  test('a ref without one adds no provider key', async () => {
    const events = await eventsOf(OPTIONS);

    expect(events.some((event) => Object.hasOwn(event.producer, 'provider'))).toBe(false);
  });
});

describe('asModel under a retry', () => {
  test('a decide that yields progress and then fails retryably is retried, and only the attempt that counted shows its progress', async () => {
    let calls = 0;
    const model = asModel({ ...stateless, decide: async function* () {
      yield { type: 'execution.progress', message: `attempt ${++calls}` };

      if (calls === 1) {
        throw new RokeError('503', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
      }

      return { kind: 'finish', text: 'done' } satisfies Decision;
    } }, OPTIONS);
    const ctx = contextOf('call-1');
    const owner = { executionId: 'call-1', producer: { id: OPTIONS.id, kind: 'model', name: OPTIONS.name } } as const;

    const { events, returned } = await collectWithReturn(withModelRetry(() => model.decide(CALL, ctx), { maxRetries: 1, baseDelayMs: 1, jitter: false }, ctx, { owner }));

    expect(calls).toBe(2);
    expect(events.flatMap((event) => (event.type === 'execution.progress' ? [event.message] : []))).toEqual(['attempt 2']);
    expect(returned.ok).toBe(true);
  });
});

describe('asModel: the usage a model reports', () => {
  test('a usage note is the completed event\'s metadata.usage', async () => {
    const model = asModel({ ...stateless, decide: async function* () {
      yield usageNote(usageOf(10, 5));

      return { kind: 'finish', text: 'done' } satisfies Decision;
    } }, OPTIONS);
    const events = await collect(model.decide(CALL, contextOf('call-1')));

    expect(completedOf(events)).toMatchObject({ metadata: { usage: usageOf(10, 5) } });
  });

  test('two usage notes in one call are summed field by field', async () => {
    const model = asModel({ ...stateless, decide: async function* () {
      yield usageNote(usageOf(10, 5));
      yield usageNote(usageOf(7, 3));

      return { kind: 'finish', text: 'done' } satisfies Decision;
    } }, OPTIONS);
    const events = await collect(model.decide(CALL, contextOf('call-1')));

    expect(completedOf(events)).toMatchObject({ metadata: { usage: { inputTokens: 17, outputTokens: 8, totalTokens: 25, cacheReadInputTokens: 2, cacheWriteInputTokens: 4 } } });
  });

  test('a usage note is not an event, and the notes around it are forwarded as they were', async () => {
    const model = asModel({ ...stateless, decide: async function* () {
      yield { type: 'execution.progress', message: 'before' };
      yield usageNote(usageOf(1, 1));
      yield { type: 'execution.partial', value: 'after' };

      return { kind: 'finish', text: 'done' } satisfies Decision;
    } }, OPTIONS);
    const events = await collect(model.decide(CALL, contextOf('call-1')));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.progress', 'execution.partial', 'execution.completed']);
    expect(events[1]).toMatchObject({ message: 'before' });
    expect(events[2]).toMatchObject({ value: 'after' });
  });

  test('a call that reports no usage completes with no metadata at all', async () => {
    const model = asModel({ ...stateless, decide: async function* () {
      yield { type: 'execution.progress', message: 'working' };

      return { kind: 'finish', text: 'done' } satisfies Decision;
    } }, OPTIONS);
    const completed = completedOf(await collect(model.decide(CALL, contextOf('call-1'))))!;

    expect(Object.hasOwn(completed, 'metadata')).toBe(false);
  });

  test('concurrent calls on one model each complete with their own usage', async () => {
    const release: Array<() => void> = [];
    const bothWaiting = Promise.withResolvers<void>();
    const model = asModel({ ...stateless, decide: async function* (ask: ModelAsk<undefined>) {
      yield usageNote(usageOf(ask.iteration, 0));
      await new Promise<void>((resolve) => {
        release.push(resolve);

        if (release.length === 2) {
          bothWaiting.resolve();
        }
      });
      yield usageNote(usageOf(ask.iteration, 0));

      return { kind: 'finish', text: 'done' } satisfies Decision;
    } }, OPTIONS);
    const first = collect(model.decide({ ...CALL, iteration: 100 }, contextOf('call-a')));
    const second = collect(model.decide({ ...CALL, iteration: 3 }, contextOf('call-b')));

    await bothWaiting.promise;
    release.forEach((resolve) => resolve());
    const [firstEvents, secondEvents] = await Promise.all([first, second]);

    expect(completedOf(firstEvents)).toMatchObject({ metadata: { usage: { inputTokens: 200 } } });
    expect(completedOf(secondEvents)).toMatchObject({ metadata: { usage: { inputTokens: 6 } } });
  });

  test('an abandoned call closes the decide it was driving', async () => {
    let closed = false;
    const model = asModel({ ...stateless, decide: async function* () {
      try {
        yield usageNote(usageOf(1, 1));
        yield { type: 'execution.progress', message: 'one' };
        yield { type: 'execution.progress', message: 'two' };

        return { kind: 'finish' } satisfies Decision;
      }
      finally {
        closed = true;
      }
    } }, OPTIONS);

    for await (const event of model.decide(CALL, contextOf('call-1'))) {
      if (event.type === 'execution.progress') {
        break;
      }
    }

    expect(closed).toBe(true);
  });

  test('summing two usage notes does not mutate the caller\'s first usage object and preserves NaN on malformed counters', async () => {
    const first = usageOf(10, 5);
    const second = { ...usageOf(3, 2), outputTokens: undefined as unknown as number };
    const model = asModel({ ...stateless, decide: async function* () {
      yield usageNote(first);
      yield usageNote(second);

      return { kind: 'finish', text: 'done' } satisfies Decision;
    } }, OPTIONS);
    const completed = completedOf(await collect(model.decide(CALL, contextOf('call-1'))));
    const reported = completed?.type === 'execution.completed' ? completed.metadata?.usage : undefined;

    expect(first).toEqual(usageOf(10, 5));
    expect(reported?.inputTokens).toBe(13);
    expect(Number.isNaN(reported?.outputTokens)).toBe(true);
  });
});
