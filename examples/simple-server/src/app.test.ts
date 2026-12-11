import { afterAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { openHarness, sqliteStore, chatModel, systemPrompt } from '@expediagroup/roke';
import type { ModelStreamEvent, StreamResult, ChatProvider } from '@expediagroup/roke';
import { createHost } from '@expediagroup/roke/host';
import { inputFraming } from 'input-framing';
import { createApp } from './app.js';
import { chatProcess } from 'shared/process';

const root = mkdtempSync(join(tmpdir(), 'simple-server-'));

afterAll(() => rmSync(root, { recursive: true, force: true }));

const echo: ChatProvider = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
  yield { type: 'message_stop', stopReason: 'end_turn' };

  return { message: { role: 'assistant', content: [{ type: 'text', text: 'hello back' }] }, stopReason: 'end_turn' };
});

async function setup(provider: ChatProvider = echo) {
  const harness = await openHarness({ store: sqliteStore({ dir: mkdtempSync(join(root, 'log-')) }), model: chatModel({ provider, system: systemPrompt('test') }) });
  const host = createHost({ harness });
  const app = createApp({ host, log: harness.log, framing: inputFraming(), defaultUser: 'local', turnTimeoutMs: 5_000 });

  async function chat(message: string): Promise<string> {
    const response = await app.request('/api/agent/chat', { method: 'POST', body: JSON.stringify({ message }), headers: { 'content-type': 'application/json' } });
    return ((await response.json()) as { sessionId: string }).sessionId;
  }

  return { app, chat };
}

describe('DELETE /api/sessions/:id', () => {
  test('deletes the caller\'s conversation: it leaves the list and can no longer be opened', async () => {
    const { app, chat } = await setup();
    const sessionId = await chat('hi');

    const deleted = await app.request(`/api/sessions/${sessionId}`, { method: 'DELETE' });

    expect(deleted.status).toBe(204);
    expect((await app.request(`/api/sessions/${sessionId}`)).status).toBe(404);
    expect(((await (await app.request('/api/sessions')).json()) as { sessions: unknown[] }).sessions).toEqual([]);
  });

  test('refuses another user\'s conversation and leaves it in place', async () => {
    const { app, chat } = await setup();
    const sessionId = await chat('hi');

    const refused = await app.request(`/api/sessions/${sessionId}`, { method: 'DELETE', headers: { 'x-user-id': 'mallory' } });

    expect(refused.status).toBe(404);
    expect((await app.request(`/api/sessions/${sessionId}`)).status).toBe(200);
  });
});

describe('the transport authorizes', () => {
  function as(user: string, init: RequestInit = {}): RequestInit {
    return { ...init, headers: { ...init.headers, 'x-user-id': user, 'content-type': 'application/json' } };
  }

  async function messagesOf(app: Awaited<ReturnType<typeof setup>>['app'], sessionId: string, user: string): Promise<{ status: number; messages?: unknown[] }> {
    const response = await app.request(`/api/sessions/${sessionId}`, as(user));

    return { status: response.status, ...(response.status === 200 ? { messages: ((await response.json()) as { messages: unknown[] }).messages } : {}) };
  }

  test('another user\'s read, delete and chat on a session are 404 and leave it unchanged; the owner\'s succeed', async () => {
    const { app } = await setup();
    const created = await app.request('/api/agent/chat', as('ada', { method: 'POST', body: JSON.stringify({ message: 'hi' }) }));
    const { sessionId } = (await created.json()) as { sessionId: string };
    const before = await messagesOf(app, sessionId, 'ada');

    expect((await messagesOf(app, sessionId, 'bob')).status).toBe(404);
    expect((await app.request(`/api/sessions/${sessionId}`, as('bob', { method: 'DELETE' }))).status).toBe(404);
    expect((await app.request('/api/agent/chat', as('bob', { method: 'POST', body: JSON.stringify({ message: 'mine now', sessionId }) }))).status).toBe(404);
    expect(await messagesOf(app, sessionId, 'ada')).toEqual(before);
    expect(before.messages).toHaveLength(2);

    expect((await app.request('/api/agent/chat', as('ada', { method: 'POST', body: JSON.stringify({ message: 'again', sessionId }) }))).status).toBe(200);
    expect((await messagesOf(app, sessionId, 'ada')).messages).toHaveLength(4);
    expect((await app.request(`/api/sessions/${sessionId}`, as('ada', { method: 'DELETE' }))).status).toBe(204);
  });
});

describe('/theme/:file', () => {
  test('serves allow-listed theme files and refuses traversal or unknown names', async () => {
    const { app } = await setup();

    expect((await app.request('/theme/theme.css')).status).toBe(200);
    expect((await app.request('/theme/theme.js')).status).toBe(200);
    expect((await app.request('/theme/..%2Fpackage.json')).status).toBe(404);
    expect((await app.request('/theme/other.js')).status).toBe(404);
  });
});

describe('a failed turn streams the client phrase, never the error\'s own message', () => {
  const leaking: ChatProvider = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    throw new Error('connect failed: postgres://admin:hunter2@10.0.0.5/prod');
  });

  test('the stream carries an error event without the upstream text', async () => {
    const { app } = await setup(leaking);
    const response = await app.request('/api/agent/chat', { method: 'POST', body: JSON.stringify({ message: 'hi', stream: true }), headers: { 'content-type': 'application/json' } });
    const body = await response.text();

    expect(body).toContain('"type":"error"');
    expect(body).not.toContain('hunter2');
    expect(body).not.toContain('postgres://');
  });
});
