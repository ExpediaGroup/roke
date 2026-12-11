import { describe, expect, it, test } from 'bun:test';
import { chatModel, chatProvider, createExecutable, memoryStore, openHarness, systemPrompt } from '@expediagroup/roke';
import type { TurnResult, ChatProvider, ChatSource, StreamingTurn, ExecutableSpec } from '@expediagroup/roke';
import { modelConformance } from '@expediagroup/roke/loop/conformance';
import type { ModelScenarios } from '@expediagroup/roke/loop/conformance';
import { createResponsesProvider } from './index.js';
import { ResponsesModel } from './responses/model.js';
import type { FetchFunction } from './utils/fetch.js';

function respondWith(status: number, body: unknown): FetchFunction {
  return (async () => new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } })) as unknown as FetchFunction;
}

type ProviderScenarios = { [K in keyof ModelScenarios]: () => ChatProvider };

/** The adapter runs in the slot as the chat model does: a provider under `chatModel`. */
function overChat(scenarios: ProviderScenarios): ModelScenarios {
  function chat(provider: () => ChatProvider) {
    return () => chatModel({ provider: provider(), system: systemPrompt('Test. Answer.') });
  }

  return {
    answers: chat(scenarios.answers),
    acts: scenarios.acts && chat(scenarios.acts),
    failsRetryably: scenarios.failsRetryably && chat(scenarios.failsRetryably),
    overflows: scenarios.overflows && chat(scenarios.overflows),
    hangs: scenarios.hangs && chat(scenarios.hangs),
  };
}

/** Never answers; rejects as `fetch` does when its signal aborts. */
const parked: FetchFunction = (_input, init) => new Promise((_resolve, reject) => {
  init?.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')), { once: true });
});

modelConformance({ describe, it }, 'responses', overChat({
  answers: () => createResponsesProvider({ modelId: 'm', streaming: false, endpoint: 'https://test.api', fetch: respondWith(200, { id: 'resp_1', status: 'completed', output: [{ type: 'message', role: 'assistant', content: [{ type: 'output_text', text: 'Hello!' }] }], usage: { input_tokens: 1, output_tokens: 1 } }) }),
  acts: () => createResponsesProvider({
    modelId: 'm',
    streaming: false,
    endpoint: 'https://test.api',
    fetch: respondWith(200, { id: 'resp_1', status: 'completed', output: [{ type: 'function_call', call_id: 'fc_1', name: 'probe', arguments: '{"a":1}' }], usage: { input_tokens: 1, output_tokens: 1 } }),
  }),
  failsRetryably: () => createResponsesProvider({ modelId: 'm', streaming: false, endpoint: 'https://test.api', fetch: respondWith(503, {}) }),
  overflows: () => createResponsesProvider({ modelId: 'm', streaming: false, endpoint: 'https://test.api', fetch: respondWith(400, { error: { code: 'context_length_exceeded', message: 'too long' } }) }),
  hangs: () => createResponsesProvider({ modelId: 'm', streaming: false, endpoint: 'https://test.api', fetch: parked }),
}));

const TOOLS: ExecutableSpec[] = [
  { name: 'search', description: 'Search', inputSchema: { type: 'object' } },
  { name: 'fetch_page', description: 'Fetch', inputSchema: { type: 'object' } },
];

/** Serves `first` then an empty reply, keeping every request body. */
function recording(first: () => Response, reply: () => Response): { fetch: FetchFunction; bodies: Array<Record<string, unknown>> } {
  const bodies: Array<Record<string, unknown>> = [];
  const fetchFn = (async (_input: unknown, init?: RequestInit) => {
    bodies.push(JSON.parse(init?.body as string) as Record<string, unknown>);
    return bodies.length === 1 ? first() : reply();
  }) as unknown as FetchFunction;

  return { fetch: fetchFn, bodies };
}

async function drainTurn(turn: StreamingTurn): Promise<TurnResult> {
  for await (const event of turn.events) {
    void event;
  }

  return turn.result;
}

function echo(spec: ExecutableSpec) {
  return createExecutable({ name: spec.name, kind: 'action', description: spec.description, rawJsonSchema: spec.inputSchema, execute: (_input, ctx) => `result ${ctx.actionId}` });
}

/**
 * The provider's reply goes the way a turn records it: decided as actions and chat's layout, resolved
 * and recorded, then sent back as history with the tools' answers. Returns the second request body.
 */
async function roundTrip(build: (fetchFn: FetchFunction) => ChatSource, first: () => Response, reply: () => Response, then?: string): Promise<{ request: Record<string, unknown> }> {
  const { fetch: fetchFn, bodies } = recording(first, reply);
  const model = chatModel({ provider: chatProvider(build(fetchFn)), system: systemPrompt('Test. Answer.') });
  const agent = await openHarness({ store: memoryStore(), model, executables: TOOLS.map(echo) });
  const opened = await drainTurn(agent.turn({ input: 'Find it.' }));

  if (then) {
    await drainTurn(agent.turn({ input: then, sessionId: opened.sessionId }));
  }

  return { request: bodies[1]! };
}

function json(body: unknown): () => Response {
  return function () {
    return new Response(JSON.stringify(body), { status: 200, headers: { 'Content-Type': 'application/json' } });
  };
}

const RESPONSES_TEXT_REPLY = { id: 'resp_2', status: 'completed', output: [{ type: 'message', role: 'assistant', content: [{ type: 'output_text', text: 'Done.' }] }], usage: { input_tokens: 1, output_tokens: 1 } };

function responsesModel(fetchFn: FetchFunction): ChatSource {
  return new ResponsesModel({ modelId: 'gpt-5', fetch: fetchFn, endpoint: 'https://test.api', reasoning: { enabled: true, effort: 'medium', summary: 'auto' } });
}

describe('round trip: responses', () => {
  test('reasoning items and function calls come back in order with ids and encrypted content', async () => {
    const reply = {
      id: 'resp_1',
      status: 'completed',
      output: [
        { type: 'reasoning', id: 'rs_1', encrypted_content: 'e1', summary: [{ type: 'summary_text', text: 'Search first.' }] },
        { type: 'function_call', id: 'fc_1', call_id: 'call_1', name: 'search', arguments: '{"q":"roke"}' },
        { type: 'reasoning', id: 'rs_2', encrypted_content: 'e2', summary: [] },
        { type: 'function_call', id: 'fc_2', call_id: 'call_2', name: 'fetch_page', arguments: '{"url":"u"}' },
      ],
      usage: { input_tokens: 1, output_tokens: 1 },
    };

    const { request } = await roundTrip(responsesModel, json(reply), json(RESPONSES_TEXT_REPLY));

    expect(request.store).toBe(false);
    expect((request.input as unknown[]).slice(1)).toEqual([
      { type: 'reasoning', id: 'rs_1', encrypted_content: 'e1' },
      { type: 'function_call', call_id: 'call_1', name: 'search', arguments: '{"q":"roke"}' },
      { type: 'reasoning', id: 'rs_2', encrypted_content: 'e2' },
      { type: 'function_call', call_id: 'call_2', name: 'fetch_page', arguments: '{"url":"u"}' },
      { type: 'function_call_output', call_id: 'call_1', output: 'result call_1' },
      { type: 'function_call_output', call_id: 'call_2', output: 'result call_2' },
    ]);
  });

  test('a reasoning item before an assistant message comes back reasoning first', async () => {
    const reply = {
      id: 'resp_1',
      status: 'completed',
      output: [
        { type: 'reasoning', id: 'rs_1', encrypted_content: 'e1', summary: [{ type: 'summary_text', text: 'Think.' }] },
        { type: 'message', role: 'assistant', content: [{ type: 'output_text', text: 'Here it is.' }] },
      ],
      usage: { input_tokens: 1, output_tokens: 1 },
    };

    const { request } = await roundTrip(responsesModel, json(reply), json(RESPONSES_TEXT_REPLY), 'Thanks.');

    expect((request.input as unknown[]).slice(1)).toEqual([
      { type: 'reasoning', id: 'rs_1', encrypted_content: 'e1' },
      { role: 'assistant', content: 'Here it is.' },
      { role: 'user', content: 'Thanks.' },
    ]);
  });
});
