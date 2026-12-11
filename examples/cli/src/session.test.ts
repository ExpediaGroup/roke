import { afterEach, beforeEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { RuntimeEvent } from '@expediagroup/roke';
import type { FetchFunction } from 'models';
import { COUNT_WORDS, scriptedModel, selectModel } from './model.js';
import { describeEvent, openSession } from './session.js';
import type { CliSession, DisplayItem } from './session.js';

let dir: string;

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'roke-cli-'));
});

afterEach(() => {
  rmSync(dir, { recursive: true, force: true });
});

async function open(resume?: string): Promise<CliSession> {
  const opened = await openSession({ dir, provider: scriptedModel(), ...(resume === undefined ? {} : { resume }) });

  if (opened.kind !== 'opened') {
    throw new Error(`session ${opened.sessionId} not found`);
  }

  return opened.session;
}

async function collect(items: AsyncIterable<DisplayItem>): Promise<DisplayItem[]> {
  const out: DisplayItem[] = [];

  for await (const item of items) {
    out.push(item);
  }

  return out;
}

function textOf(items: readonly DisplayItem[]): string {
  return items.map((item) => (item.kind === 'text' ? item.text : '')).join('');
}

function withoutEvents(items: readonly DisplayItem[]): DisplayItem[] {
  return items.filter((item) => item.kind !== 'event');
}

describe('openSession', () => {
  test('a turn streams the echo as text and ends in success', async () => {
    const session = await open();
    const items = await collect(session.send('hello there'));
    await session.close();

    expect(textOf(items)).toBe('You said: hello there');
    expect(items.filter((item) => item.kind === 'text').length).toBeGreaterThan(1);
    expect(items.at(-1)).toMatchObject({ kind: 'turn-end', outcome: 'success', stats: { steps: 1 } });
  });

  test('a count message yields the tool call and its result before the reply', async () => {
    const session = await open();
    const items = withoutEvents(await collect(session.send('count one two three')));
    await session.close();

    const [call, result] = items;

    expect(call).toMatchObject({ kind: 'tool-call', name: COUNT_WORDS, input: { text: 'one two three' } });
    expect(result).toMatchObject({ kind: 'tool-result', name: COUNT_WORDS, ok: true, output: '3 words' });
    expect(call?.kind === 'tool-call' && result?.kind === 'tool-result' && call.id === result.id).toBe(true);
    expect(items.at(-1)).toMatchObject({ kind: 'turn-end', stats: { steps: 2 } });
    expect(textOf(items)).toBe(`${COUNT_WORDS} says 3 words.`);
  });

  test('a second harness resuming the session sees the first turn in its history and continues it', async () => {
    const first = await open();
    await collect(first.send('remember me'));
    await first.close();

    const second = await open(first.sessionId);

    expect(second.sessionId).toBe(first.sessionId);
    expect(second.history).toEqual([
      { role: 'user', text: 'remember me' },
      { role: 'assistant', text: 'You said: remember me' },
    ]);

    const items = await collect(second.send('again'));
    await second.close();

    expect(items.at(-1)).toMatchObject({ kind: 'turn-end', outcome: 'success', stats: { steps: 1 } });
  });

  test('resuming an id the store does not hold is reported, not thrown', async () => {
    const opened = await openSession({ dir, provider: scriptedModel(), resume: 'missing' });

    expect(opened).toEqual({ kind: 'not-found', sessionId: 'missing' });
  });

  test('with a key the turn goes to the Responses endpoint and nowhere else', async () => {
    const urls: string[] = [];
    const fetchFn: FetchFunction = async (input) => {
      urls.push(String(input));

      return new Response(JSON.stringify({ id: 'resp_1', status: 'completed', output: [{ type: 'message', role: 'assistant', content: [{ type: 'output_text', text: 'hello' }] }], usage: { input_tokens: 1, output_tokens: 1 } }), { status: 200, headers: { 'Content-Type': 'application/json' } });
    };
    const { provider } = selectModel({ kind: 'responses', host: 'openai', apiKey: 'sk-test', modelId: 'gpt-test', baseUrl: 'https://proxy.example/v1' }, fetchFn);
    const opened = await openSession({ dir, provider });

    if (opened.kind !== 'opened') {
      throw new Error('not opened');
    }

    const items = await collect(opened.session.send('hi'));
    await opened.session.close();

    expect(urls).toEqual(['https://proxy.example/v1/responses']);
    expect(textOf(items)).toBe('hello');
  });

  test('a failed model call ends the turn with the reason the server gave, not only that it failed', async () => {
    const fetchFn: FetchFunction = async () => new Response('{"error":{"message":"no router for requested model"}}', { status: 404 });
    const { provider } = selectModel({ kind: 'responses', host: 'local', modelId: 'missing', baseUrl: 'http://localhost:11434/v1' }, fetchFn);
    const opened = await openSession({ dir, provider });

    if (opened.kind !== 'opened') {
      throw new Error('not opened');
    }

    const end = (await collect(opened.session.send('hi'))).at(-1);
    await opened.session.close();

    expect(end).toMatchObject({ kind: 'turn-end', outcome: 'failure' });
    expect(end?.kind === 'turn-end' ? end.error : undefined).toContain('no router for requested model');
    expect(end?.kind === 'turn-end' ? end.stats.tokens : 'unset').toBeUndefined();
  });

  test('a local model posts to its own server with no key, and names itself by id and host', async () => {
    const seen: Array<{ url: string; authorization: string | null }> = [];
    const fetchFn: FetchFunction = async (input, init) => {
      seen.push({ url: String(input), authorization: new Headers(init?.headers).get('Authorization') });

      return new Response(JSON.stringify({ id: 'resp_1', status: 'completed', output: [{ type: 'message', role: 'assistant', content: [{ type: 'output_text', text: 'local hello' }] }], usage: { input_tokens: 1, output_tokens: 1 } }), { status: 200, headers: { 'Content-Type': 'application/json' } });
    };
    const { provider, description } = selectModel({ kind: 'responses', host: 'local', modelId: 'qwen3:8b', baseUrl: 'http://localhost:11434/v1' }, fetchFn);
    const opened = await openSession({ dir, provider });

    if (opened.kind !== 'opened') {
      throw new Error('not opened');
    }

    const items = await collect(opened.session.send('hi'));
    await opened.session.close();

    expect(description).toBe('qwen3:8b @ localhost:11434');
    expect(seen).toEqual([{ url: 'http://localhost:11434/v1/responses', authorization: null }]);
    expect(textOf(items)).toBe('local hello');
  });
});

describe('describeEvent', () => {
  const producer = { id: 'p', name: 'scripted' };

  test('a text delta shows its value', () => {
    const event: RuntimeEvent = { type: 'execution.partial', executionId: 'e', timestamp: 0, producer: { ...producer, kind: 'model' }, value: 'Hi' };

    expect(describeEvent(event)).toBe('model:scripted execution.partial "Hi"');
  });

  test('a tool call shows the tool and its input', () => {
    const event: RuntimeEvent = { type: 'execution.started', executionId: 'e', timestamp: 0, producer: { id: 't', kind: 'action', name: COUNT_WORDS }, input: { text: 'a b' }, actionId: 'tu' };

    expect(describeEvent(event)).toBe(`action:${COUNT_WORDS} execution.started {"text":"a b"}`);
  });

  test('the agent completing is marked as the turn end', () => {
    const event: RuntimeEvent = { type: 'execution.completed', executionId: 'e', timestamp: 0, producer: { id: 'a', kind: 'turn', name: 'cli' }, result: {} };

    expect(describeEvent(event)).toBe('turn:cli execution.completed (turn end)');
  });
});
