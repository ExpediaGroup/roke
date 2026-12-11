import { describe, expect, test } from 'bun:test';
import type { ChatCall, ExecutionCompletedEvent, RuntimeEvent } from '@expediagroup/roke';
import type { FetchFunction } from 'models';
import { selectModel } from './model.js';

const CALL: ChatCall = { system: 'Be brief.', messages: [{ role: 'user', content: [{ type: 'text', text: 'hi' }] }], tools: [], listedTools: [] };

async function completedOf(events: AsyncIterable<RuntimeEvent>): Promise<ExecutionCompletedEvent | undefined> {
  let completed: ExecutionCompletedEvent | undefined;

  for await (const event of events) {
    if (event.type === 'execution.completed') {
      completed = event;
    }
  }

  return completed;
}

describe('selectModel', () => {
  test('with no key it picks the scripted echo and never touches the network', async () => {
    const calls: unknown[] = [];
    const fetchFn: FetchFunction = async (input) => {
      calls.push(input);
      throw new Error('network');
    };

    const { provider, description } = selectModel({}, fetchFn);
    const completed = await completedOf(provider(CALL, { executionId: 'scripted' }));

    expect(description).toContain('scripted');
    expect(completed?.result).toMatchObject({ kind: 'finish' });
    expect(calls).toEqual([]);
  });

  test('with a key it calls the Responses endpoint with a bearer token and the chosen model', async () => {
    const seen: Array<{ url: string; authorization: string | null; body: Record<string, unknown> }> = [];
    const fetchFn: FetchFunction = async (input, init) => {
      seen.push({ url: String(input), authorization: new Headers(init?.headers).get('Authorization'), body: JSON.parse(init?.body as string) as Record<string, unknown> });

      return new Response(JSON.stringify({ id: 'resp_1', status: 'completed', output: [{ type: 'message', role: 'assistant', content: [{ type: 'output_text', text: 'hello' }] }], usage: { input_tokens: 1, output_tokens: 1 } }), { status: 200, headers: { 'Content-Type': 'application/json' } });
    };

    const { provider, description } = selectModel({ OPENAI_API_KEY: 'sk-test', OPENAI_MODEL: 'gpt-test', OPENAI_BASE_URL: 'https://proxy.example/v1' }, fetchFn);
    await completedOf(provider(CALL, { executionId: 'responses' }));

    expect(description).toContain('gpt-test');
    expect(seen).toHaveLength(1);
    expect(seen[0]?.url).toBe('https://proxy.example/v1/responses');
    expect(seen[0]?.authorization).toBe('Bearer sk-test');
    expect(seen[0]?.body.model).toBe('gpt-test');
  });

  test('without OPENAI_BASE_URL it posts to the OpenAI API', async () => {
    const urls: string[] = [];
    const fetchFn: FetchFunction = async (input) => {
      urls.push(String(input));

      return new Response('{}', { status: 503 });
    };

    await completedOf(selectModel({ OPENAI_API_KEY: 'sk-test' }, fetchFn).provider(CALL, { executionId: 'default' }));

    expect(urls).toEqual(['https://api.openai.com/v1/responses']);
  });

  test('a blank OPENAI_MODEL or OPENAI_BASE_URL, as copied from .env.example, falls back to the defaults', async () => {
    const seen: Array<{ url: string; model: unknown }> = [];
    const fetchFn: FetchFunction = async (input, init) => {
      seen.push({ url: String(input), model: (JSON.parse(init?.body as string) as Record<string, unknown>).model });

      return new Response('{}', { status: 503 });
    };

    await completedOf(selectModel({ OPENAI_API_KEY: 'sk-test', OPENAI_MODEL: '', OPENAI_BASE_URL: '' }, fetchFn).provider(CALL, { executionId: 'blank' }));

    expect(seen).toEqual([{ url: 'https://api.openai.com/v1/responses', model: 'gpt-5.4' }]);
  });
});
