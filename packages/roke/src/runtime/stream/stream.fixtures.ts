import type { RuntimeEvent, ProducerRef } from '../../core/index.js';

export const producer: ProducerRef = {
  id: 'prod-1',
  kind: 'action',
  name: 'test-tool',
};

export function partial(value: unknown): RuntimeEvent {
  return {
    type: 'execution.partial',
    executionId: 'exec-1',
    timestamp: Date.now(),
    producer,
    value,
  };
}

export function completed(result: unknown): RuntimeEvent {
  return {
    type: 'execution.completed',
    executionId: 'exec-1',
    timestamp: Date.now(),
    producer,
    result,
  };
}

export async function* fromArray(events: RuntimeEvent[]): AsyncGenerator<RuntimeEvent, void> {
  for (const event of events) {
    yield event;
  }
}

export async function collect<T>(stream: AsyncIterable<T>): Promise<T[]> {
  const result: T[] = [];

  for await (const event of stream) {
    result.push(event);
  }

  return result;
}

/**
 * Like `fromArray`, but a real `AsyncGenerator<RuntimeEvent, R>` -- the shape
 * every stream operator drives -- so tests can assert the return value survives a
 * transform instead of just the yielded events.
 */
export async function* fromArrayReturning<R>(events: RuntimeEvent[], returned: R): AsyncGenerator<RuntimeEvent, R> {
  for (const event of events) {
    yield event;
  }

  return returned;
}

/**
 * Drives a generator by hand (never `for await...of`, which discards the
 * return value) and reports both what it yielded and what it returned.
 */
export async function collectWithReturn<R>(
  gen: AsyncGenerator<RuntimeEvent, R>,
): Promise<{ events: RuntimeEvent[]; returned: R }> {
  const events: RuntimeEvent[] = [];
  let result = await gen.next();

  while (!result.done) {
    events.push(result.value);
    result = await gen.next();
  }

  return { events, returned: result.value };
}
