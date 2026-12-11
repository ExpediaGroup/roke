import { describe, test, expect } from 'bun:test';
import type { ChatCall, ExecutionCompletedEvent, ExecutionFailedEvent, RuntimeEvent } from '@expediagroup/roke';
import { createResponsesProvider } from './index.js';
import type { FetchFunction } from './utils/fetch.js';

const MODEL_ID = 'gpt-4.1';
const CALL: ChatCall = { system: 'Be brief.', messages: [{ role: 'user', content: [{ type: 'text', text: 'hi' }] }], tools: [], listedTools: [] };

function respondWith(status: number, body: unknown): FetchFunction {
  return (async () => new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } })) as unknown as FetchFunction;
}

async function collect(events: AsyncIterable<RuntimeEvent>): Promise<RuntimeEvent[]> {
  const all: RuntimeEvent[] = [];

  for await (const event of events) {
    all.push(event);
  }

  return all;
}

describe('the adapter is a chat provider', () => {
  test('a completed call carries modelId on the completed event and on the producer name', async () => {
    const fetch = respondWith(200, { id: 'resp_1', status: 'completed', output: [{ type: 'message', role: 'assistant', content: [{ type: 'output_text', text: 'Hello!' }] }], usage: { input_tokens: 10, output_tokens: 20 } });
    const process = createResponsesProvider({ modelId: MODEL_ID, fetch, streaming: false });

    const events = await collect(process(CALL, { executionId: 'call-1' }));
    const completed = events.find((event): event is ExecutionCompletedEvent => event.type === 'execution.completed');

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.partial', 'execution.completed']);
    expect(completed?.metadata?.modelId).toBe(MODEL_ID);
    expect(completed?.producer).toMatchObject({ kind: 'model', name: MODEL_ID });
    expect(completed?.result).toEqual({ kind: 'finish', text: 'Hello!', detail: { providerStopReason: 'end_turn' } });
  });

  test('the provider it is given names the producer, and none by default', async () => {
    const fetch = respondWith(503, {});
    const named = await collect(createResponsesProvider({ modelId: MODEL_ID, provider: 'p', fetch, streaming: false })(CALL, { executionId: 'call-4' }));
    const unnamed = await collect(createResponsesProvider({ modelId: MODEL_ID, fetch, streaming: false })(CALL, { executionId: 'call-5' }));

    expect(named.map((event) => event.producer.provider)).toEqual(['p', 'p']);
    expect(unnamed.some((event) => Object.hasOwn(event.producer, 'provider'))).toBe(false);
  });

  test('a provider 503 ends the call on a retryable failed terminal and a 400 on a non-retryable one', async () => {
    const unavailable = await collect(createResponsesProvider({ modelId: MODEL_ID, fetch: respondWith(503, {}), streaming: false })(CALL, { executionId: 'call-2' }));
    const rejected = await collect(createResponsesProvider({ modelId: MODEL_ID, fetch: respondWith(400, {}), streaming: false })(CALL, { executionId: 'call-3' }));
    const failures = [unavailable, rejected].map((events) => events.find((event): event is ExecutionFailedEvent => event.type === 'execution.failed'));

    expect(failures.map((failure) => failure?.error.retryable)).toEqual([true, false]);
  });

  test('a fetch that dies on ECONNRESET ends on a retryable failure; a bare error does not', async () => {
    const dies = (error: unknown): FetchFunction => (async () => { throw error; }) as unknown as FetchFunction;
    const failureOf = async (error: unknown): Promise<ExecutionFailedEvent | undefined> => {
      const events = await collect(createResponsesProvider({ modelId: MODEL_ID, fetch: dies(error), streaming: false })(CALL, { executionId: crypto.randomUUID() }));

      return events.find((event): event is ExecutionFailedEvent => event.type === 'execution.failed');
    };
    const reset = new TypeError('fetch failed', { cause: Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET' }) });

    expect((await failureOf(reset))?.error).toMatchObject({ code: 'MODEL_RETRYABLE', retryable: true });
    expect((await failureOf(new Error('fetch failed: ECONNRESET')))?.error).toMatchObject({ code: 'UNHANDLED', retryable: false });
  });
});
