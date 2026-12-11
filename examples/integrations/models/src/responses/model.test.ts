import { describe, test, expect, mock } from 'bun:test';
import { ResponsesModel } from './model.js';
import type { FetchFunction } from '../utils/fetch.js';
import type { Message, ExecutableSpec, ModelStreamEvent, StreamResult, ExecutionContext, ThinkingBlock, ToolUseBlock } from '@expediagroup/roke';

const TEST_MODEL_ID = 'gpt-4.1';

function makeResponseObject(overrides: Record<string, unknown> = {}) {
  return {
    id: 'resp_001',
    status: 'completed',
    output: [{
      type: 'message',
      role: 'assistant',
      content: [{ type: 'output_text', text: 'Hello!' }],
    }],
    usage: { input_tokens: 10, output_tokens: 20 },
    ...overrides,
  };
}

function mockFetch(responseBody: unknown, status = 200): FetchFunction {
  return mock(async () => {
    return new Response(JSON.stringify(responseBody), {
      status,
      statusText: status === 200 ? 'OK' : 'Error',
      headers: { 'Content-Type': 'application/json' },
    });
  }) as unknown as FetchFunction;
}

function createModel(fetchFn: FetchFunction, config?: Partial<{ maxTokens: number; temperature: number }>) {
  return new ResponsesModel({
    modelId: TEST_MODEL_ID,
    fetch: fetchFn,
    endpoint: 'https://test.api',
    maxTokens: config?.maxTokens,
    temperature: config?.temperature,
  });
}

function createStreamingModel(fetchFn: FetchFunction) {
  return new ResponsesModel({
    modelId: TEST_MODEL_ID,
    fetch: fetchFn,
    endpoint: 'https://test.api',
    streaming: true,
  });
}

function mockStreamingFetch(sseEvents: Array<{ event: string; data: unknown }>): FetchFunction {
  return mock(async () => {
    const encoder = new TextEncoder();
    const chunks: string[] = [];

    for (const evt of sseEvents) {
      chunks.push(`event: ${evt.event}\ndata: ${JSON.stringify(evt.data)}\n\n`);
    }

    const body = new ReadableStream({
      start(controller) {
        for (const chunk of chunks) {
          controller.enqueue(encoder.encode(chunk));
        }

        controller.close();
      },
    });

    return new Response(body, {
      status: 200,
      headers: { 'Content-Type': 'text/event-stream' },
    });
  }) as unknown as FetchFunction;
}

function mockBareStreamingFetch(dataFrames: unknown[]): FetchFunction {
  return mock(async () => {
    const encoder = new TextEncoder();
    const chunks = dataFrames.map((frame) => `data: ${JSON.stringify(frame)}\n\n`);

    const body = new ReadableStream({
      start(controller) {
        for (const chunk of chunks) {
          controller.enqueue(encoder.encode(chunk));
        }

        controller.close();
      },
    });

    return new Response(body, {
      status: 200,
      headers: { 'Content-Type': 'text/event-stream' },
    });
  }) as unknown as FetchFunction;
}

async function collectStream(
  gen: AsyncGenerator<ModelStreamEvent, StreamResult>,
): Promise<{ events: ModelStreamEvent[]; result: StreamResult }> {
  const events: ModelStreamEvent[] = [];
  let result: StreamResult;

  while (true) {
    const next = await gen.next();

    if (next.done) {
      result = next.value;
      break;
    }

    events.push(next.value);
  }

  return { events, result: result! };
}

const SIMPLE_PARAMS = {
  system: 'You are a helpful assistant.',
  messages: [
    {
      role: 'user' as const,
      content: [{ type: 'text' as const, text: 'Hello' }],
    },
  ],
  tools: [],
  listedTools: [],
};

const CTX: ExecutionContext = { executionId: 'test' };

describe('ResponsesModel', () => {
  describe('usage: cached prompt tokens', () => {
    test('splits the cached prefix out of inputTokens, as Usage defines it', async () => {
      const response = makeResponseObject({
        usage: { input_tokens: 100, output_tokens: 20, input_tokens_details: { cached_tokens: 60 } },
      });
      const { result } = await collectStream(createModel(mockFetch(response)).streamChat(SIMPLE_PARAMS, CTX));

      expect(result.usage).toEqual({ inputTokens: 40, outputTokens: 20, totalTokens: 60, cacheReadInputTokens: 60, cacheWriteInputTokens: 0 });
    });
  });

  describe('non-streaming: simple text response', () => {
    test('yields correct stream events and returns StreamResult', async () => {
      const response = makeResponseObject({
        output: [{
          type: 'message',
          role: 'assistant',
          content: [{ type: 'output_text', text: 'Hello there!' }],
        }],
      });

      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);
      const { events, result } = await collectStream(
        model.streamChat(SIMPLE_PARAMS, CTX),
      );

      expect(events[0]).toEqual({ type: 'message_start', role: 'assistant' });
      expect(events[1]).toEqual({ type: 'content_block_start', contentType: 'text' });
      expect(events[2]).toEqual({ type: 'text_delta', text: 'Hello there!' });
      expect(events[3]).toEqual({ type: 'content_block_stop' });
      expect(events[4]).toEqual({ type: 'message_stop', stopReason: 'end_turn' });
      expect(events[5]).toEqual({
        type: 'metadata',
        usage: {
          inputTokens: 10,
          outputTokens: 20,
          totalTokens: 30,
          cacheReadInputTokens: 0,
          cacheWriteInputTokens: 0,
        },
      });

      expect(result.stopReason).toBe('end_turn');
      expect(result.message.role).toBe('assistant');
      expect(result.message.content).toHaveLength(1);
      expect(result.message.content[0]).toEqual({
        type: 'text',
        text: 'Hello there!',
      });
      expect(result.usage).toEqual({
        inputTokens: 10,
        outputTokens: 20,
        totalTokens: 30,
        cacheReadInputTokens: 0,
        cacheWriteInputTokens: 0,
      });
    });
  });

  describe('non-streaming: tool call response', () => {
    test('yields events for function_call output items', async () => {
      const response = makeResponseObject({
        output: [{
          type: 'function_call',
          call_id: 'fc_123',
          name: 'search',
          arguments: '{"query":"weather"}',
        }],
      });

      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);
      const { events, result } = await collectStream(
        model.streamChat(SIMPLE_PARAMS, CTX),
      );

      // message_start, content_block_start(tool_use), tool_use_input_delta, content_block_stop, message_stop, metadata
      expect(events).toHaveLength(6);

      expect(events[1]).toEqual({
        type: 'content_block_start',
        contentType: 'tool_use',
        name: 'search',
        toolUseId: 'fc_123',
      });

      expect(events[2]).toEqual({
        type: 'tool_use_input_delta',
        input: '{"query":"weather"}',
      });

      expect(result.stopReason).toBe('tool_use');
      expect(result.message.content).toHaveLength(1);
      expect(result.message.content[0]).toEqual({
        type: 'tool_use',
        name: 'search',
        toolUseId: 'fc_123',
        input: { query: 'weather' },
      });
    });
  });

  describe('non-streaming: text + tool call response', () => {
    test('yields events for both text and tool_use blocks', async () => {
      const response = makeResponseObject({
        output: [
          {
            type: 'message',
            role: 'assistant',
            content: [{ type: 'output_text', text: 'Let me search.' }],
          },
          {
            type: 'function_call',
            call_id: 'fc_456',
            name: 'search',
            arguments: '{"q":"test"}',
          },
        ],
      });

      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);
      const { events, result } = await collectStream(
        model.streamChat(SIMPLE_PARAMS, CTX),
      );

      // message_start, text(start,delta,stop), tool(start,delta,stop), message_stop, metadata
      expect(events).toHaveLength(9);

      // Text block events
      expect(events[1]).toEqual({ type: 'content_block_start', contentType: 'text' });
      expect(events[2]).toEqual({ type: 'text_delta', text: 'Let me search.' });
      expect(events[3]).toEqual({ type: 'content_block_stop' });

      // Tool block events
      expect(events[4]).toEqual({
        type: 'content_block_start',
        contentType: 'tool_use',
        name: 'search',
        toolUseId: 'fc_456',
      });
      expect(events[5]).toEqual({ type: 'tool_use_input_delta', input: '{"q":"test"}' });
      expect(events[6]).toEqual({ type: 'content_block_stop' });

      expect(result.stopReason).toBe('tool_use');
      expect(result.message.content).toHaveLength(2);
      expect(result.message.content[0]).toEqual({ type: 'text', text: 'Let me search.' });
      expect(result.message.content[1]).toEqual({
        type: 'tool_use',
        name: 'search',
        toolUseId: 'fc_456',
        input: { q: 'test' },
      });
    });
  });

  describe('non-streaming: incomplete max_output_tokens', () => {
    test('maps incomplete status with max_output_tokens to max_tokens', async () => {
      const response = makeResponseObject({
        status: 'incomplete',
        incomplete_details: { reason: 'max_output_tokens' },
      });

      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);
      const { result } = await collectStream(
        model.streamChat(SIMPLE_PARAMS, CTX),
      );

      expect(result.stopReason).toBe('max_tokens');
    });

    test('drops a function_call from a content_filter turn instead of resolving tool_use', async () => {
      const response = makeResponseObject({
        status: 'incomplete',
        incomplete_details: { reason: 'content_filter' },
        output: [{ type: 'function_call', call_id: 'fc_123', name: 'search', arguments: '{"query":"x"}' }],
      });

      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      expect(result.stopReason).toBe('end_turn');
      expect(result.message.content.some((b) => b.type === 'tool_use')).toBe(false);
      expect(events).toContainEqual({
        type: 'warning',
        code: 'INCOMPLETE_TOOL_CALL_DROPPED',
        message: 'Turn ended "content_filter" with a tool_use content block; dropping it without executing.',
        details: { terminalReason: 'content_filter', stopReason: 'end_turn' },
      });
    });
  });

  describe('request body formatting', () => {
    test('sends correct Responses API request body', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn, { maxTokens: 2048, temperature: 0.7 });

      await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const [url, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];

      expect(url).toBe('responses');
      expect(init.method).toBe('POST');

      const body = JSON.parse(init.body as string);
      expect(body.model).toBe(TEST_MODEL_ID);
      expect(body.max_output_tokens).toBe(2048);
      expect(body.temperature).toBe(0.7);
      expect(body.stream).toBe(false);
      expect(body.instructions).toBe('You are a helpful assistant.');
    });

    test('omits temperature when not set', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.temperature).toBeUndefined();
    });

    // Message.metadata is harness-side; it must never reach a provider payload.
    test('never serializes Message.metadata', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      await collectStream(model.streamChat({
        system: SIMPLE_PARAMS.system,
        messages: [
          {
            role: 'user',
            content: [{ type: 'text', text: 'Hello' }],
            metadata: { tags: ['tu-1', 'exec-1'] },
          },
        ],
        tools: [],
        listedTools: [],
      }, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(JSON.stringify(body)).not.toContain('exec-1');
    });

    test('includes reasoning, store:false, and include when reasoning is configured', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = new ResponsesModel({
        modelId: TEST_MODEL_ID,
        fetch: fetchFn,
        endpoint: 'https://test.api',
        reasoning: { enabled: true, effort: 'medium', summary: 'auto' },
      });

      await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.reasoning).toEqual({ effort: 'medium', summary: 'auto' });
      expect(body.store).toBe(false);
      expect(body.include).toEqual(['reasoning.encrypted_content']);
    });

    test('omits reasoning, store, and include when reasoning is not configured', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.reasoning).toBeUndefined();
      expect(body.store).toBeUndefined();
      expect(body.include).toBeUndefined();
    });

    test('omits reasoning, store, and include when reasoning.enabled is false', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = new ResponsesModel({
        modelId: TEST_MODEL_ID,
        fetch: fetchFn,
        endpoint: 'https://test.api',
        reasoning: { enabled: false, effort: 'medium' },
      });

      await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.reasoning).toBeUndefined();
      expect(body.store).toBeUndefined();
      expect(body.include).toBeUndefined();
    });

    test('includes only configured reasoning fields (effort only)', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = new ResponsesModel({
        modelId: TEST_MODEL_ID,
        fetch: fetchFn,
        endpoint: 'https://test.api',
        reasoning: { enabled: true, effort: 'high' },
      });

      await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.reasoning).toEqual({ effort: 'high' });
      expect(body.store).toBe(false);
      expect(body.include).toEqual(['reasoning.encrypted_content']);
    });

    test('sends store:false when store is explicitly false (no reasoning)', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = new ResponsesModel({
        modelId: TEST_MODEL_ID,
        fetch: fetchFn,
        endpoint: 'https://test.api',
        store: false,
      });

      await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.store).toBe(false);
      expect(body.reasoning).toBeUndefined();
      expect(body.include).toBeUndefined();
    });

    test('sends store:true when store is explicitly true (no reasoning)', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = new ResponsesModel({
        modelId: TEST_MODEL_ID,
        fetch: fetchFn,
        endpoint: 'https://test.api',
        store: true,
      });

      await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.store).toBe(true);
    });

    test('omits store when unset so the provider default applies', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.store).toBeUndefined();
    });

    test('store:false still forced when reasoning is enabled and store is unset', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = new ResponsesModel({
        modelId: TEST_MODEL_ID,
        fetch: fetchFn,
        endpoint: 'https://test.api',
        reasoning: { enabled: true, effort: 'medium' },
      });

      await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.store).toBe(false);
    });

    test('reasoning with explicit store:false is allowed', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = new ResponsesModel({
        modelId: TEST_MODEL_ID,
        fetch: fetchFn,
        endpoint: 'https://test.api',
        reasoning: { enabled: true, effort: 'medium' },
        store: false,
      });

      await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.store).toBe(false);
    });

    test('rejects store:true alongside reasoning at construction', () => {
      expect(() => new ResponsesModel({
        modelId: TEST_MODEL_ID,
        fetch: mockFetch(makeResponseObject()),
        endpoint: 'https://test.api',
        reasoning: { enabled: true, effort: 'medium' },
        store: true,
      })).toThrow(/store: true.*incompatible with reasoning/);
    });

    test('store:true with reasoning.enabled false is allowed (reasoning inactive)', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = new ResponsesModel({
        modelId: TEST_MODEL_ID,
        fetch: fetchFn,
        endpoint: 'https://test.api',
        reasoning: { enabled: false, effort: 'medium' },
        store: true,
      });

      await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.store).toBe(true);
      expect(body.reasoning).toBeUndefined();
    });
  });

  describe('system message handling', () => {
    test('maps string system to instructions field', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      await collectStream(
        model.streamChat({
          system: 'You are helpful.',
          messages: SIMPLE_PARAMS.messages,
          tools: [],
          listedTools: [],
        }, CTX),
      );

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.instructions).toBe('You are helpful.');
    });

    test('joins SystemContentBlock[] into instructions with newline', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      await collectStream(
        model.streamChat({
          system: [
            { type: 'text', text: 'You are helpful.' },
            { type: 'text', text: 'Be concise.' },
          ],
          messages: SIMPLE_PARAMS.messages,
          tools: [],
          listedTools: [],
        }, CTX),
      );

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.instructions).toBe('You are helpful.\nBe concise.');
    });
  });

  describe('message conversion: user text', () => {
    test('converts user TextBlock to EasyInputMessage with string content', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      await collectStream(
        model.streamChat({
          system: 'test',
          messages: [{
            role: 'user',
            content: [{ type: 'text', text: 'Hello' }],
          }],
          tools: [],
          listedTools: [],
        }, CTX),
      );

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.input).toEqual([{ role: 'user', content: 'Hello' }]);
    });
  });

  describe('message conversion: user image', () => {
    test('converts ImageBlock to input_image with data URL', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      const messages: Message[] = [{
        role: 'user',
        content: [{
          type: 'image',
          source: { type: 'base64', media_type: 'image/png', data: 'abc123' },
        }],
      }];

      await collectStream(model.streamChat({ system: 'test', messages, tools: [], listedTools: [] }, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.input).toEqual([{
        role: 'user',
        content: [{ type: 'input_image', image_url: 'data:image/png;base64,abc123' }],
      }]);
    });
  });

  describe('message conversion: assistant tool_use', () => {
    test('converts ToolUseBlock to function_call input item', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      const messages: Message[] = [{
        role: 'assistant',
        content: [{
          type: 'tool_use',
          name: 'search',
          toolUseId: 'fc_abc',
          input: { q: 'hello' },
        }],
      }];

      await collectStream(model.streamChat({ system: 'test', messages, tools: [], listedTools: [] }, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.input).toContainEqual({
        type: 'function_call',
        call_id: 'fc_abc',
        name: 'search',
        arguments: '{"q":"hello"}',
      });
    });
  });

  describe('message conversion: user tool_result', () => {
    test('converts ToolResultBlock to function_call_output item', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      const messages: Message[] = [{
        role: 'user',
        content: [{
          type: 'tool_result',
          toolUseId: 'fc_abc',
          status: 'success',
          content: [{ type: 'text', text: 'Result data' }],
        }],
      }];

      await collectStream(model.streamChat({ system: 'test', messages, tools: [], listedTools: [] }, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.input).toContainEqual({
        type: 'function_call_output',
        call_id: 'fc_abc',
        output: 'Result data',
      });
    });
  });

  describe('message conversion: mixed user text + tool_result', () => {
    test('flushes text before tool_result as separate items', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      const messages: Message[] = [{
        role: 'user',
        content: [
          { type: 'text', text: 'Here are the results' },
          {
            type: 'tool_result',
            toolUseId: 'fc_xyz',
            status: 'success',
            content: [{ type: 'text', text: 'Result output' }],
          },
        ],
      }];

      await collectStream(model.streamChat({ system: 'test', messages, tools: [], listedTools: [] }, CTX));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      // Text flushed as EasyInputMessage, then function_call_output
      expect(body.input[0]).toEqual({ role: 'user', content: 'Here are the results' });
      expect(body.input[1]).toEqual({
        type: 'function_call_output',
        call_id: 'fc_xyz',
        output: 'Result output',
      });
    });
  });

  describe('tools serialization', () => {
    test('maps ExecutableSpec to Responses API function format (no nested function wrapper, no labels)', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      const tools: ExecutableSpec[] = [{
        name: 'search',
        description: 'Search the web',
        inputSchema: {
          type: 'object',
          properties: { query: { type: 'string' } },
          required: ['query'],
        },
        labels: { classification: 'web' },
      }];

      await collectStream(
        model.streamChat({ ...SIMPLE_PARAMS, tools, listedTools: tools }, CTX),
      );

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
      const body = JSON.parse(init.body as string);

      expect(body.tools).toEqual([{
        type: 'function',
        name: 'search',
        description: 'Search the web',
        parameters: {
          type: 'object',
          properties: { query: { type: 'string' } },
          required: ['query'],
        },
      }]);
    });
  });

  describe('listed tools behind sendListedTools', () => {
    const LISTED: ExecutableSpec[] = [
      { name: 'search', description: 'Search.', inputSchema: { type: 'object' } },
      { name: 'gateway.book', description: 'Book.', inputSchema: { type: 'object' } },
      { name: 'cancel', description: 'Cancel.', inputSchema: { type: 'object' } },
    ];

    async function bodiesSent(sendListedTools: boolean | undefined, offered: readonly ExecutableSpec[][]): Promise<Array<Record<string, unknown>>> {
      const fetchFn = mockFetch(makeResponseObject());
      const model = new ResponsesModel({ modelId: TEST_MODEL_ID, fetch: fetchFn, endpoint: 'https://test.api', sendListedTools });

      for (const tools of offered) {
        await collectStream(model.streamChat({ ...SIMPLE_PARAMS, tools, listedTools: LISTED }, CTX));
      }

      return (fetchFn as unknown as ReturnType<typeof mock>).mock.calls.map((call) => JSON.parse((call as [string, RequestInit])[1].body as string));
    }

    function toolNames(body: Record<string, unknown>): string[] {
      return (body.tools as Array<{ name: string }>).map((tool) => tool.name);
    }

    test('sends every listed tool on each call and names the narrowed subset as the allowed tools', async () => {
      const [first, second] = await bodiesSent(true, [[LISTED[0]!], [LISTED[1]!, LISTED[2]!]]);

      expect(toolNames(first!)).toEqual(['search', 'gateway_book', 'cancel']);
      expect(second!.tools).toEqual(first!.tools);
      expect(first!.tool_choice).toEqual({ type: 'allowed_tools', mode: 'auto', tools: [{ type: 'function', name: 'search' }] });
      expect(second!.tool_choice).toEqual({ type: 'allowed_tools', mode: 'auto', tools: [{ type: 'function', name: 'gateway_book' }, { type: 'function', name: 'cancel' }] });
    });

    test('a call that offers every listed tool names no choice', async () => {
      const [body] = await bodiesSent(true, [LISTED]);

      expect(toolNames(body!)).toEqual(['search', 'gateway_book', 'cancel']);
      expect(body!.tool_choice).toBeUndefined();
    });

    test('a call that offers none lists them all and lets the model call none', async () => {
      const [body] = await bodiesSent(true, [[]]);

      expect(toolNames(body!)).toEqual(['search', 'gateway_book', 'cancel']);
      expect(body!.tool_choice).toBe('none');
    });

    test('without it, the request sends only the offered tools and names no choice', async () => {
      const [narrowed, none] = await bodiesSent(undefined, [[LISTED[0]!], []]);

      expect(toolNames(narrowed!)).toEqual(['search']);
      expect(narrowed!.tool_choice).toBeUndefined();
      expect(none!.tools).toBeUndefined();
      expect(none!.tool_choice).toBeUndefined();
    });
  });

  describe('HTTP error handling', () => {
    test('throws on 4xx response', async () => {
      const fetchFn = mockFetch({ message: 'Not found' }, 404);
      const model = createModel(fetchFn);

      await expect(async () => {
        await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));
      }).toThrow(/Responses API error: 404/);
    });

    test('throws on 5xx response', async () => {
      const fetchFn = mockFetch({ message: 'Internal error' }, 500);
      const model = createModel(fetchFn);

      await expect(async () => {
        await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));
      }).toThrow(/Responses API error: 500/);
    });
  });

  describe('no usage in response', () => {
    test('omits metadata event when no usage present', async () => {
      const response = makeResponseObject();
      delete (response as Record<string, unknown>).usage;

      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);
      const { events, result } = await collectStream(
        model.streamChat(SIMPLE_PARAMS, CTX),
      );

      const metadataEvent = events.find((e) => e.type === 'metadata');
      expect(metadataEvent).toBeUndefined();
      expect(result.usage).toBeUndefined();
    });
  });

  describe('streaming: text deltas', () => {
    test('yields correct ModelStreamEvent sequence for text', async () => {
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'message', id: 'msg_001' } } },
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', item_id: 'msg_001', delta: 'Hello' } },
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', item_id: 'msg_001', delta: ' ' } },
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', item_id: 'msg_001', delta: 'world!' } },
        { event: 'response.output_item.done', data: { type: 'response.output_item.done', item: { type: 'message', id: 'msg_001' } } },
        { event: 'response.completed', data: { type: 'response.completed', status: 'completed', output: [{ type: 'message' }], usage: { input_tokens: 10, output_tokens: 20 } } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      expect(events[0]).toEqual({ type: 'message_start', role: 'assistant' });
      expect(events[1]).toEqual({ type: 'content_block_start', contentType: 'text' });
      expect(events[2]).toEqual({ type: 'text_delta', text: 'Hello' });
      expect(events[3]).toEqual({ type: 'text_delta', text: ' ' });
      expect(events[4]).toEqual({ type: 'text_delta', text: 'world!' });
      expect(events[5]).toEqual({ type: 'content_block_stop' });
      expect(events[6]).toEqual({ type: 'message_stop', stopReason: 'end_turn' });
      expect(events[7]).toEqual({ type: 'metadata', usage: { inputTokens: 10, outputTokens: 20, totalTokens: 30, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } });

      expect(result.stopReason).toBe('end_turn');
      expect(result.message.content).toHaveLength(1);
      expect(result.message.content[0]).toEqual({ type: 'text', text: 'Hello world!' });
      expect(result.usage).toEqual({ inputTokens: 10, outputTokens: 20, totalTokens: 30, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 });
    });
  });

  describe('streaming: function call deltas', () => {
    test('yields correct ModelStreamEvent sequence for tool_use', async () => {
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'function_call', id: 'fc_001', name: 'search', call_id: 'call_001', arguments: '' } } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_001', delta: '{"q":' } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_001', delta: '"test"}' } },
        { event: 'response.output_item.done', data: { type: 'response.output_item.done', item: { type: 'function_call', id: 'fc_001', name: 'search', call_id: 'call_001', arguments: '{"q":"test"}' } } },
        { event: 'response.completed', data: { type: 'response.completed', status: 'completed', output: [{ type: 'function_call' }], usage: { input_tokens: 15, output_tokens: 10 } } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      expect(events[0]).toEqual({ type: 'message_start', role: 'assistant' });
      expect(events[1]).toEqual({ type: 'content_block_start', contentType: 'tool_use', name: 'search', toolUseId: 'call_001' });
      expect(events[2]).toEqual({ type: 'tool_use_input_delta', input: '{"q":' });
      expect(events[3]).toEqual({ type: 'tool_use_input_delta', input: '"test"}' });
      expect(events[4]).toEqual({ type: 'content_block_stop' });
      expect(events[5]).toEqual({ type: 'message_stop', stopReason: 'tool_use' });
      expect(events[6]).toEqual({ type: 'metadata', usage: { inputTokens: 15, outputTokens: 10, totalTokens: 25, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } });

      expect(result.stopReason).toBe('tool_use');
      expect(result.message.content).toHaveLength(1);
      expect(result.message.content[0]).toEqual({ type: 'tool_use', name: 'search', toolUseId: 'call_001', input: { q: 'test' } });
    });

    test('derives tool_use stop reason from nested response.completed payload', async () => {
      // Real Responses streaming protocol nests status/output/usage under `response`.
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'function_call', id: 'fc_001', name: 'search', call_id: 'call_001', arguments: '' } } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_001', delta: '{"q":"test"}' } },
        { event: 'response.output_item.done', data: { type: 'response.output_item.done', item: { type: 'function_call', id: 'fc_001', name: 'search', call_id: 'call_001', arguments: '{"q":"test"}' } } },
        { event: 'response.completed', data: { type: 'response.completed', response: { status: 'completed', output: [{ type: 'function_call' }], usage: { input_tokens: 15, output_tokens: 10 } } } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      expect(result.stopReason).toBe('tool_use');
      expect(result.usage).toEqual({ inputTokens: 15, outputTokens: 10, totalTokens: 25, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 });
    });

    test('reconciles when response.completed omits the function_call (Azure/sglang snapshot bug)', async () => {
      // The function call streams incrementally, but the terminal snapshot drops it (empty message
      // wrapper) and output_item.done is skipped — so resolveStopReason sees no function_call and
      // returns end_turn. closeStreamingBlocks recovers the tool block; finalization reconciles.
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'function_call', id: 'fc_001', name: 'search', call_id: 'call_001', arguments: '' } } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_001', delta: '{"q":"test"}' } },
        { event: 'response.completed', data: { type: 'response.completed', response: { status: 'completed', output: [{ type: 'message', role: 'assistant', content: [{ type: 'text', text: '' }] }], usage: { input_tokens: 15, output_tokens: 10 } } } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      expect(result.stopReason).toBe('tool_use');
      expect(result.message.content).toContainEqual({ type: 'tool_use', name: 'search', toolUseId: 'call_001', input: { q: 'test' } });
      expect(events).toContainEqual({
        type: 'warning',
        code: 'STOP_REASON_RECONCILED',
        message: 'Stop reason "end_turn" contradicted a tool_use content block; resolving to "tool_use".',
        details: { previousStopReason: 'end_turn' },
      });
    });

    test('response.incomplete (max_output_tokens) mid-tool-call resolves max_tokens, not tool_use', async () => {
      // A truncated stream emits response.incomplete, not response.completed. The partial tool call
      // must surface as max_tokens (terminal) — finalizeStreamState preserves it, never flips to tool_use.
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'function_call', id: 'fc_001', name: 'search', call_id: 'call_001', arguments: '' } } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_001', delta: '{"q":' } },
        { event: 'response.incomplete', data: { type: 'response.incomplete', response: { status: 'incomplete', incomplete_details: { reason: 'max_output_tokens' }, output: [{ type: 'function_call' }], usage: { input_tokens: 15, output_tokens: 10 } } } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      expect(result.stopReason).toBe('max_tokens');
      expect(events.some((e) => e.type === 'warning' && e.code === 'STOP_REASON_RECONCILED')).toBe(false);
    });

    test('response.incomplete (content_filter) drops the partial tool call instead of executing it', async () => {
      // A safety-filtered turn is authoritative: the partial function_call must NOT be reconciled to
      // tool_use, or the agent loop would execute a filtered, half-built call. The block is dropped
      // and the stop reason stays end_turn (terminal) with an observable warning.
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'function_call', id: 'fc_001', name: 'search', call_id: 'call_001', arguments: '' } } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_001', delta: '{"q":' } },
        { event: 'response.incomplete', data: { type: 'response.incomplete', response: { status: 'incomplete', incomplete_details: { reason: 'content_filter' }, output: [], usage: { input_tokens: 15, output_tokens: 10 } } } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      expect(result.stopReason).toBe('end_turn');
      expect(result.message.content.some((b) => b.type === 'tool_use')).toBe(false);
      expect(events.some((e) => e.type === 'warning' && e.code === 'STOP_REASON_RECONCILED')).toBe(false);
      expect(events).toContainEqual({
        type: 'warning',
        code: 'INCOMPLETE_TOOL_CALL_DROPPED',
        message: 'Turn ended "content_filter" with a tool_use content block; dropping it without executing.',
        details: { terminalReason: 'content_filter', stopReason: 'end_turn' },
      });
    });
  });

  describe('streaming: text + function call mixed', () => {
    test('yields both text and tool_use blocks in correct order', async () => {
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'message', id: 'msg_001' } } },
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', item_id: 'msg_001', delta: 'Let me search.' } },
        { event: 'response.output_item.done', data: { type: 'response.output_item.done', item: { type: 'message', id: 'msg_001' } } },
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'function_call', id: 'fc_002', name: 'search', call_id: 'call_002', arguments: '' } } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_002', delta: '{"q":"test"}' } },
        { event: 'response.output_item.done', data: { type: 'response.output_item.done', item: { type: 'function_call', id: 'fc_002', name: 'search', call_id: 'call_002', arguments: '{"q":"test"}' } } },
        { event: 'response.completed', data: { type: 'response.completed', status: 'completed', output: [{ type: 'message' }, { type: 'function_call' }], usage: { input_tokens: 20, output_tokens: 30 } } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const types = events.map((e) => e.type);

      // Verify content_block_stop appears between text and tool blocks
      const firstStop = types.indexOf('content_block_stop');
      const secondBlockStart = types.indexOf('content_block_start', firstStop);
      expect(secondBlockStart).toBeGreaterThan(firstStop);

      expect(result.message.content).toHaveLength(2);
      expect(result.message.content[0]).toEqual({ type: 'text', text: 'Let me search.' });
      expect(result.message.content[1]).toEqual({ type: 'tool_use', name: 'search', toolUseId: 'call_002', input: { q: 'test' } });
      expect(result.stopReason).toBe('tool_use');
    });
  });

  describe('streaming: lifecycle event order', () => {
    test('emits canonical event type sequence', async () => {
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'message', id: 'msg_001' } } },
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', item_id: 'msg_001', delta: 'Hi' } },
        { event: 'response.output_item.done', data: { type: 'response.output_item.done', item: { type: 'message', id: 'msg_001' } } },
        { event: 'response.completed', data: { type: 'response.completed', status: 'completed', output: [{ type: 'message' }], usage: { input_tokens: 5, output_tokens: 1 } } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { events } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const types = events.map((e) => e.type);
      expect(types).toEqual([
        'message_start',
        'content_block_start',
        'text_delta',
        'content_block_stop',
        'message_stop',
        'metadata',
      ]);
    });
  });

  describe('streaming: LiteLLM proxy frames with no event: header', () => {
    test('dispatches on the JSON body\'s own type field, not the SSE event default', async () => {
      const fetchFn = mockBareStreamingFetch([
        { type: 'response.created', response: {}, sequence_number: 0 },
        { type: 'response.output_item.added', output_index: 0, item: { id: 'msg_1', type: 'message', status: 'in_progress', content: [], role: 'assistant' } },
        { type: 'response.content_part.added', item_id: 'msg_1', output_index: 0, content_index: 0, part: { type: 'output_text', text: '' } },
        { type: 'response.output_text.delta', item_id: 'msg_1', output_index: 0, content_index: 0, delta: 'pong' },
        { type: 'response.output_text.done', item_id: 'msg_1', output_index: 0, content_index: 0, text: 'pong' },
        { type: 'response.output_item.done', output_index: 0, item: { id: 'msg_1', type: 'message', status: 'completed', content: [{ type: 'output_text', text: 'pong' }] } },
        { type: 'response.completed', response: { status: 'completed', output: [{ type: 'message' }], usage: { input_tokens: 24, output_tokens: 4 } } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const textDelta = events.find((e) => e.type === 'text_delta');
      expect(textDelta).toEqual({ type: 'text_delta', text: 'pong' });

      const textBlock = result.message.content.find((b): b is { type: 'text'; text: string } => b.type === 'text');
      expect(textBlock?.text).toBe('pong');
    });
  });

  describe('streaming: end-of-stream cleanup for malformed function calls', () => {
    function eventCounts(events: ModelStreamEvent[]) {
      return {
        starts: events.filter((e) => e.type === 'content_block_start').length,
        stops: events.filter((e) => e.type === 'content_block_stop').length,
      };
    }

    test('drops the call with a warning when the stream is severed before call_id is known', async () => {
      // A malformed `output_item.added` payload (missing call_id) leaves the tracked item
      // incomplete, and no `output_item.done` ever arrives to recover it from. A tool_use without
      // an id can neither run nor be answered, so it is reported and not emitted.
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'function_call', id: 'fc_001', name: 'search', arguments: '' } } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_001', delta: '{"q":' } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      expect(result.message.content.filter((b) => b.type === 'tool_use')).toHaveLength(0);
      expect(events.some((e) => e.type === 'warning' && e.code === 'MALFORMED_FUNCTION_CALL_ITEM')).toBe(true);

      const counts = eventCounts(events);
      expect(counts.starts).toBe(counts.stops);
    });

    test('output_item.done recovers call_id from the complete doneItem when added was malformed', async () => {
      // `added` omitted call_id, but the complete `doneItem` on `output_item.done` carries it —
      // the common case where the fix at output_item.done resolves the malformed added payload.
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'function_call', id: 'fc_001', name: 'search', arguments: '' } } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_001', delta: '{"q":"test"}' } },
        { event: 'response.output_item.done', data: { type: 'response.output_item.done', item: { type: 'function_call', id: 'fc_001', name: 'search', call_id: 'call_001', arguments: '{"q":"test"}' } } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      expect(result.message.content).toContainEqual({ type: 'tool_use', name: 'search', toolUseId: 'call_001', input: { q: 'test' } });
      expect(events.some((e) => e.type === 'warning' && e.code === 'MALFORMED_FUNCTION_CALL_ITEM')).toBe(false);

      const counts = eventCounts(events);
      expect(counts.starts).toBe(counts.stops);
    });

    test('output_item.done drops the call with one warning when the doneItem is also missing call_id', async () => {
      // Both `added` and `doneItem` omit call_id — genuinely unrecoverable. One warning, no
      // block, and the tracked entry is deleted so closeStreamingBlocks does not report it again.
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'function_call', id: 'fc_001', name: 'search', arguments: '' } } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_001', delta: '{"q":"test"}' } },
        { event: 'response.output_item.done', data: { type: 'response.output_item.done', item: { type: 'function_call', id: 'fc_001', name: 'search', arguments: '{"q":"test"}' } } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      expect(result.message.content.filter((b) => b.type === 'tool_use')).toHaveLength(0);
      expect(events.filter((e) => e.type === 'warning' && e.code === 'MALFORMED_FUNCTION_CALL_ITEM')).toHaveLength(1);

      const counts = eventCounts(events);
      expect(counts.starts).toBe(counts.stops);
    });
  });

  describe('streaming: end-of-stream cleanup for a complete function call', () => {
    test('flushes a complete tracked function_call from closeStreamingBlocks when the stream ends without output_item.done', async () => {
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'function_call', id: 'fc_001', name: 'search', call_id: 'call_001', arguments: '' } } },
        { event: 'response.function_call_arguments.delta', data: { type: 'response.function_call_arguments.delta', item_id: 'fc_001', delta: '{"q":"test"}' } },
      ]);

      const model = createStreamingModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      expect(result.message.content).toContainEqual({ type: 'tool_use', name: 'search', toolUseId: 'call_001', input: { q: 'test' } });

      const counts = {
        starts: events.filter((e) => e.type === 'content_block_start').length,
        stops: events.filter((e) => e.type === 'content_block_stop').length,
      };
      expect(counts.starts).toBe(counts.stops);
    });
  });

  describe('streaming: HTTP 4xx error', () => {
    test('throws with descriptive message on 400', async () => {
      const fetchFn = mock(async () => {
        return new Response('{"error":"bad request"}', {
          status: 400,
          statusText: 'Bad Request',
        });
      }) as unknown as FetchFunction;

      const model = createStreamingModel(fetchFn);

      await expect(async () => {
        await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));
      }).toThrow(/Responses API error: 400/);
    });
  });

  describe('streaming: HTTP 5xx error', () => {
    test('throws with descriptive message on 500', async () => {
      const fetchFn = mock(async () => {
        return new Response('{"error":"internal"}', {
          status: 500,
          statusText: 'Internal Server Error',
        });
      }) as unknown as FetchFunction;

      const model = createStreamingModel(fetchFn);

      await expect(async () => {
        await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));
      }).toThrow(/Responses API error: 500/);
    });
  });

  describe('streaming: response.failed event', () => {
    test('throws on failed SSE event', async () => {
      const fetchFn = mockStreamingFetch([
        { event: 'response.failed', data: { type: 'response.failed', error: { code: 'rate_limit', message: 'Rate limit exceeded' } } },
      ]);

      const model = createStreamingModel(fetchFn);

      await expect(async () => {
        await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));
      }).toThrow(/Responses API error: rate_limit - Rate limit exceeded/);
    });

    test('surfaces error from nested response.failed payload', async () => {
      // Real protocol nests the error under `response`.
      const fetchFn = mockStreamingFetch([
        { event: 'response.failed', data: { type: 'response.failed', response: { error: { code: 'rate_limit', message: 'Rate limit exceeded' } } } },
      ]);

      const model = createStreamingModel(fetchFn);

      await expect(async () => {
        await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));
      }).toThrow(/Responses API error: rate_limit - Rate limit exceeded/);
    });
  });

  describe('non-streaming: failed status', () => {
    test('throws MODEL_REQUEST_FAILED for an HTTP 200 response with status failed', async () => {
      const fetchFn = mockFetch(makeResponseObject({
        status: 'failed',
        output: [],
        error: { code: 'server_error', message: 'Upstream exploded' },
      }));
      const model = createModel(fetchFn);

      await expect(collectStream(model.streamChat(SIMPLE_PARAMS, CTX))).rejects.toMatchObject({
        code: 'MODEL_REQUEST_FAILED',
        message: expect.stringContaining('server_error - Upstream exploded'),
      });
    });
  });

  describe('AbortSignal propagation', () => {
    test('passes signal to fetch in non-streaming mode', async () => {
      const fetchFn = mockFetch(makeResponseObject());
      const model = createModel(fetchFn);
      const controller = new AbortController();

      await collectStream(model.streamChat(SIMPLE_PARAMS, { executionId: 'test', signal: controller.signal }));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];

      expect(init.signal).toBe(controller.signal);
    });

    test('passes signal to fetch in streaming mode', async () => {
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', item_id: 'msg_1', output_index: 0, content_index: 0, delta: 'ok' } },
        { event: 'response.completed', data: { type: 'response.completed', response: makeResponseObject() } },
      ]);
      const model = createStreamingModel(fetchFn);
      const controller = new AbortController();

      await collectStream(model.streamChat(SIMPLE_PARAMS, { executionId: 'test', signal: controller.signal }));

      const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];

      expect(init.signal).toBe(controller.signal);
    });

    test('an abort mid-stream rejects with the abort reason and stops reading the body', async () => {
      let cancelCalled = false;
      const fetchFn = mock(async () => {
        const body = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(new TextEncoder().encode('event: response.output_text.delta\ndata: {"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"ok"}\n\n'));
          },
          pull: () => new Promise(() => {}),
          cancel() {
            cancelCalled = true;
          },
        });

        return new Response(body, { status: 200, headers: { 'Content-Type': 'text/event-stream' } });
      }) as unknown as FetchFunction;

      const model = createStreamingModel(fetchFn);
      const controller = new AbortController();
      const gen = model.streamChat(SIMPLE_PARAMS, { executionId: 'test', signal: controller.signal });

      const first = await gen.next();
      controller.abort();

      expect(first.done).toBe(false);
      const bound = new Promise((_, reject) => setTimeout(() => reject(new Error('still reading after abort')), 1_000));
      // Events parsed from the first chunk still drain; the next body read must throw.
      async function drain(): Promise<void> {
        for (;;) {
          await gen.next();
        }
      }
      await expect(Promise.race([drain(), bound])).rejects.toMatchObject({ name: 'AbortError' });
      expect(cancelCalled).toBe(true);
    });
  });

  describe('ctx threading: non-streaming path passes ctx', () => {
    test('ExecutionContext passed as 3rd argument to fetch', async () => {
      const response = makeResponseObject();
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);
      const ctx: ExecutionContext = { requestId: 'req-123' } as unknown as ExecutionContext;

      await collectStream(
        model.streamChat(SIMPLE_PARAMS, ctx),
      );

      const call = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as unknown[];
      expect(call[2]).toBe(ctx);
    });
  });

  describe('ctx threading: streaming path passes ctx', () => {
    test('ExecutionContext passed as 3rd argument to fetch in streaming mode', async () => {
      const fetchFn = mockStreamingFetch([
        { event: 'response.output_item.added', data: { type: 'response.output_item.added', item: { type: 'message', id: 'msg_001' } } },
        { event: 'response.output_text.delta', data: { type: 'response.output_text.delta', item_id: 'msg_001', delta: 'ok' } },
        { event: 'response.output_item.done', data: { type: 'response.output_item.done', item: { type: 'message', id: 'msg_001' } } },
        { event: 'response.completed', data: { type: 'response.completed', status: 'completed', output: [{ type: 'message' }], usage: { input_tokens: 5, output_tokens: 1 } } },
      ]);

      const model = createStreamingModel(fetchFn);
      const ctx: ExecutionContext = { requestId: 'req-456' } as unknown as ExecutionContext;

      await collectStream(
        model.streamChat(SIMPLE_PARAMS, ctx),
      );

      const call = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as unknown[];
      expect(call[2]).toBe(ctx);
    });
  });

});

describe('ResponsesModel (tool name sanitization)', () => {
  test('sanitizes dot-separated tool names in request and reverse-maps in non-streaming response', async () => {
    const fetchFn = mockFetch(makeResponseObject({
      output: [{
        type: 'function_call',
        id: 'fc_1',
        call_id: 'call_1',
        // API returns the sanitized name
        name: 'gateway_search_hotels',
        arguments: '{"city":"Paris"}',
      }],
    }));

    const model = createModel(fetchFn);
    const tools: ExecutableSpec[] = [{
      name: 'gateway.search_hotels',
      description: 'Search hotels',
      inputSchema: { type: 'object' },
    }];

    const { events, result } = await collectStream(model.streamChat({ system: 'sys', messages: [], tools, listedTools: tools }, CTX));

    // The request body must use the sanitized name
    const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
    const body = JSON.parse(init.body as string) as { tools: Array<{ name: string }> };
    expect(body.tools[0]!.name).toBe('gateway_search_hotels');

    // Events must restore the original dot name
    const toolStartEvt = events.find((e) => e.type === 'content_block_start' && (e as { contentType: string }).contentType === 'tool_use');
    expect((toolStartEvt as { name: string }).name).toBe('gateway.search_hotels');

    // ContentBlock in result must use original name
    const toolBlock = result.message.content.find((b) => b.type === 'tool_use');
    expect((toolBlock as { name: string }).name).toBe('gateway.search_hotels');
  });

  test('leaves already-valid tool names unchanged', async () => {
    const fetchFn = mockFetch(makeResponseObject({
      output: [{
        type: 'function_call',
        id: 'fc_2',
        call_id: 'call_2',
        name: 'search_hotels',
        arguments: '{}',
      }],
    }));

    const model = createModel(fetchFn);
    const tools: ExecutableSpec[] = [{ name: 'search_hotels', description: 'Search', inputSchema: { type: 'object' } }];

    const { result } = await collectStream(model.streamChat({ system: 'sys', messages: [], tools, listedTools: tools }, CTX));
    const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
    const body = JSON.parse(init.body as string) as { tools: Array<{ name: string }> };

    expect(body.tools[0]!.name).toBe('search_hotels');
    const toolBlock = result.message.content.find((b) => b.type === 'tool_use');
    expect((toolBlock as { name: string }).name).toBe('search_hotels');
  });

  test('throws on collision between valid name and sanitized name', async () => {
    const fetchFn = mockFetch(makeResponseObject());
    const model = createModel(fetchFn);
    const tools: ExecutableSpec[] = [
      { name: 'gateway_search', description: 'A', inputSchema: { type: 'object' } },
      { name: 'gateway.search', description: 'B', inputSchema: { type: 'object' } },
    ];

    await expect(
      collectStream(model.streamChat({ system: 'sys', messages: [], tools, listedTools: tools }, CTX)),
    ).rejects.toThrow('gateway.search');
  });

  test('sanitizes dotted tool name in streaming path and reverse-maps in response', async () => {
    const fetchFn = mockStreamingFetch([
      { event: 'response.output_item.added', data: { item: { type: 'function_call', id: 'fc_s1', name: 'gateway_search_hotels', call_id: 'call_s1', arguments: '' } } },
      { event: 'response.function_call_arguments.delta', data: { item_id: 'fc_s1', delta: '{}' } },
      { event: 'response.output_item.done', data: { item: { type: 'function_call', id: 'fc_s1', name: 'gateway_search_hotels', call_id: 'call_s1', arguments: '{}' } } },
      { event: 'response.completed', data: { response: { status: 'completed', output: [{ type: 'function_call' }], usage: { input_tokens: 5, output_tokens: 5 } } } },
    ]);

    const model = createStreamingModel(fetchFn);
    const tools: ExecutableSpec[] = [{ name: 'gateway.search_hotels', description: 'Search', inputSchema: { type: 'object' } }];

    const { events, result } = await collectStream(model.streamChat({ system: 'sys', messages: [], tools, listedTools: tools }, CTX));

    const toolStart = events.find((e) => e.type === 'content_block_start' && (e as { contentType: string }).contentType === 'tool_use');
    expect((toolStart as { name: string }).name).toBe('gateway.search_hotels');

    const toolBlock = result.message.content.find((b) => b.type === 'tool_use');
    expect((toolBlock as { name: string }).name).toBe('gateway.search_hotels');
  });

  test('sanitizes dotted tool name replayed in function_call history', async () => {
    const fetchFn = mockFetch(makeResponseObject());
    const model = createModel(fetchFn);

    // Turn 2+: a prior dotted-name tool_use is replayed from history. The
    // Responses API validates `name` on input items, so the serialized
    // function_call must carry the sanitized name.
    const messages: Message[] = [
      {
        role: 'assistant',
        content: [{ type: 'tool_use', name: 'gateway.search_hotels', toolUseId: 'call_h1', input: { city: 'Paris' } }],
      },
    ];
    const tools: ExecutableSpec[] = [{ name: 'gateway.search_hotels', description: 'Search', inputSchema: { type: 'object' } }];

    await collectStream(model.streamChat({ system: 'sys', messages, tools, listedTools: tools }, CTX));

    const [, init] = (fetchFn as unknown as ReturnType<typeof mock>).mock.calls[0] as [string, RequestInit];
    const body = JSON.parse(init.body as string) as { input: Array<{ type?: string; name?: string }> };
    const functionCall = body.input.find((item) => item.type === 'function_call');

    expect(functionCall!.name).toBe('gateway_search_hotels');
  });
});

describe('ResponsesModel — reasoning items', () => {
  describe('non-streaming: reasoning item in output', () => {
    test('parses reasoning item and emits thinking events', async () => {
      const response = makeResponseObject({
        output: [
          {
            type: 'reasoning',
            id: 'rs_001',
            encrypted_content: 'enc_xyz',
            summary: [{ type: 'summary_text', text: 'I think the answer is Paris.' }],
          },
          {
            type: 'message',
            role: 'assistant',
            content: [{ type: 'output_text', text: 'The answer is Paris.' }],
          },
        ],
      });

      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      // thinking block events emitted
      const thinkingStart = events.find((e) => e.type === 'content_block_start' && (e as { contentType: string }).contentType === 'thinking');
      expect(thinkingStart).toBeDefined();

      const thinkingDelta = events.find((e) => e.type === 'thinking_delta');
      expect(thinkingDelta).toBeDefined();
      expect((thinkingDelta as { thinking: string }).thinking).toBe('I think the answer is Paris.');

      // reasoning block in content with id + encrypted_content in provider
      const thinkingBlock = result.message.content.find((b) => b.type === 'thinking');
      expect(thinkingBlock).toBeDefined();
      expect((thinkingBlock as ThinkingBlock).text).toBe('I think the answer is Paris.');
      expect((thinkingBlock as ThinkingBlock).provider?.['id']).toBe('rs_001');
      expect((thinkingBlock as ThinkingBlock).provider?.['encrypted_content']).toBe('enc_xyz');
    });

    test('interleaved reasoning + function_call parses correctly (stop-reason fixture)', async () => {
      // This fixture represents gpt5.4 reasoning model interleaved output that was
      // previously dropping the reasoning item because there was no reasoning branch.
      const response = makeResponseObject({
        output: [
          {
            type: 'reasoning',
            id: 'rs_interleaved',
            encrypted_content: 'enc_interleaved',
            summary: [],
          },
          {
            type: 'function_call',
            call_id: 'call_fc1',
            name: 'search',
            arguments: '{"q":"test"}',
          },
        ],
        status: 'completed',
      });

      const fetchFn = mockFetch(response);
      const tools: ExecutableSpec[] = [{ name: 'search', description: 'Search', inputSchema: { type: 'object' } }];
      const model = createModel(fetchFn);
      const { result } = await collectStream(model.streamChat({ ...SIMPLE_PARAMS, tools, listedTools: tools }, CTX));

      // Both reasoning block and tool_use block should be in content
      const thinkingBlock = result.message.content.find((b) => b.type === 'thinking');
      const toolBlock = result.message.content.find((b) => b.type === 'tool_use');

      expect(thinkingBlock).toBeDefined();
      expect(toolBlock).toBeDefined();
      expect((toolBlock as ToolUseBlock).name).toBe('search');

      // stop reason is tool_use because there is a function_call
      expect(result.stopReason).toBe('tool_use');
    });

    test('reasoning block is threaded back as reasoning input item on next turn', async () => {
      // Verify that convertMessages serializes a ThinkingBlock with a Responses provider
      // back as a reasoning input item for store:false continuity.
      const { convertMessages } = await import('./serialize.js');

      const messages: Message[] = [
        {
          role: 'assistant',
          content: [
            {
              type: 'thinking',
              text: 'I need to search.',
              provider: { id: 'rs_continuity', encrypted_content: 'enc_cont' },
            },
            {
              type: 'tool_use',
              name: 'search',
              toolUseId: 'call_c1',
              input: { q: 'test' },
            },
          ],
        },
      ];

      const { items } = convertMessages(messages);

      // reasoning item threaded first
      expect(items[0]).toEqual({ type: 'reasoning', id: 'rs_continuity', encrypted_content: 'enc_cont' });

      // function_call follows
      expect((items[1] as { type: string }).type).toBe('function_call');
    });

    test('non-reasoning run emits no thinking blocks or events', async () => {
      const response = makeResponseObject({
        output: [{
          type: 'message',
          role: 'assistant',
          content: [{ type: 'output_text', text: 'Hello!' }],
        }],
      });

      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const thinkingEvents = events.filter(
        (e) => e.type === 'thinking_delta' || (e.type === 'content_block_start' && (e as { contentType?: string }).contentType === 'thinking'),
      );

      expect(thinkingEvents).toHaveLength(0);
      expect(result.message.content.some((b) => b.type === 'thinking')).toBe(false);
    });
  });

  describe('streaming: reasoning item via SSE', () => {
    test('streaming path parses reasoning output_item.added/done and emits thinking events', async () => {
      const sseEvents = [
        {
          event: 'response.output_item.added',
          data: {
            item: { type: 'reasoning', id: 'rs_stream', encrypted_content: undefined },
          },
        },
        {
          event: 'response.reasoning_summary_text.delta',
          data: {
            item_id: 'rs_stream',
            delta: 'Let me think.',
          },
        },
        {
          event: 'response.output_item.done',
          data: {
            item: { type: 'reasoning', id: 'rs_stream', encrypted_content: 'enc_s', summary: [{ type: 'summary_text', text: 'Done thinking.' }] },
          },
        },
        {
          event: 'response.output_item.added',
          data: { item: { type: 'message', id: 'msg_1', role: 'assistant' } },
        },
        {
          event: 'response.output_text.delta',
          data: { delta: 'Answer text.' },
        },
        {
          event: 'response.output_item.done',
          data: { item: { type: 'message', id: 'msg_1', role: 'assistant', content: [] } },
        },
        {
          event: 'response.completed',
          data: { response: { status: 'completed', output: [], usage: { input_tokens: 10, output_tokens: 20 } } },
        },
      ];

      const fetchFn = mockStreamingFetch(sseEvents);
      const model = createStreamingModel(fetchFn);
      const { events, result } = await collectStream(model.streamChat(SIMPLE_PARAMS, CTX));

      const thinkingStart = events.find((e) => e.type === 'content_block_start' && (e as { contentType: string }).contentType === 'thinking');
      expect(thinkingStart).toBeDefined();

      const thinkingDelta = events.find((e) => e.type === 'thinking_delta');
      expect(thinkingDelta).toBeDefined();
      expect((thinkingDelta as { thinking: string }).thinking).toBe('Let me think.');

      const thinkingBlock = result.message.content.find((b) => b.type === 'thinking');
      expect(thinkingBlock).toBeDefined();
      expect((thinkingBlock as ThinkingBlock).provider?.['id']).toBe('rs_stream');
      expect((thinkingBlock as ThinkingBlock).provider?.['encrypted_content']).toBe('enc_s');
    });
  });

  describe('conversion cache', () => {
    test('reuses the cached conversion for a stable message reference across calls', async () => {
      const response = makeResponseObject({
        output: [{ type: 'message', role: 'assistant', content: [{ type: 'output_text', text: 'Hello there!' }] }],
      });
      const fetchFn = mockFetch(response);
      const model = createModel(fetchFn);

      let readCount = 0;
      const sharedMessage = {
        role: 'user' as const,
        content: [{
          type: 'text' as const,
          get text() {
            readCount++;
            return 'hello';
          },
        }],
      };

      await collectStream(model.streamChat({ system: 'sys', messages: [sharedMessage], tools: [], listedTools: [] }, CTX));
      await collectStream(model.streamChat({ system: 'sys', messages: [sharedMessage], tools: [], listedTools: [] }, CTX));

      expect(readCount).toBe(1);
    });
  });
});
