import { describe, it, expect } from 'bun:test';
import { CoreErrors } from '@expediagroup/roke';
import { throwIfNotOk } from './http-error.js';

describe('throwIfNotOk', () => {
  it('does nothing for ok responses', async () => {
    const response = new Response('ok', { status: 200 });
    await expect(throwIfNotOk(response, 'Test', '/test')).resolves.toBeUndefined();
  });

  it('throws RokeError with retryable=true for 429', async () => {
    const response = new Response('rate limited', { status: 429, statusText: 'Too Many Requests' });
    await expect(throwIfNotOk(response, 'Test', '/test')).rejects.toMatchObject({
      code: 'MODEL_REQUEST_FAILED',
      retryable: true,
    });
  });

  it('throws RokeError with retryable=true for 500+', async () => {
    const response = new Response('server error', { status: 503, statusText: 'Service Unavailable' });
    await expect(throwIfNotOk(response, 'Test', '/test')).rejects.toMatchObject({
      code: 'MODEL_REQUEST_FAILED',
      retryable: true,
    });
  });

  it('throws RokeError with retryable=false for 4xx', async () => {
    const response = new Response('bad request', { status: 400, statusText: 'Bad Request' });
    await expect(throwIfNotOk(response, 'Test', '/test')).rejects.toMatchObject({
      code: 'MODEL_REQUEST_FAILED',
      retryable: false,
    });
  });

  it('maps a context-overflow body to CONTEXT_OVERFLOW, non-retryable (T5)', async () => {
    const body = JSON.stringify({ error: { code: 'context_length_exceeded', message: "This model's maximum context length is 8192 tokens." } });
    const response = new Response(body, { status: 400, statusText: 'Bad Request' });
    await expect(throwIfNotOk(response, 'OpenAI', '/v1/chat')).rejects.toMatchObject({
      code: 'CONTEXT_OVERFLOW',
      retryable: false,
    });
  });

  it('includes label in error message', async () => {
    const response = new Response('not found', { status: 404, statusText: 'Not Found' });

    try {
      await throwIfNotOk(response, 'MyModel', '/api/chat');
      expect.unreachable('should have thrown');
    }
    catch (err: unknown) {
      expect((err as Error).message).toContain('MyModel API error');
      expect((err as Error).message).toContain('404');
    }
  });
  it('rejects with the abort\'s reason when the signal aborts while an error body never ends', async () => {
    const body = new ReadableStream<Uint8Array>({ start: (controller) => controller.enqueue(new TextEncoder().encode('partial')) });
    const response = new Response(body, { status: 503, statusText: 'Service Unavailable' });
    const controller = new AbortController();
    setTimeout(() => controller.abort(CoreErrors.CANCELLED.create('stopped')), 5);

    await expect(throwIfNotOk(response, 'Test', '/test', controller.signal)).rejects.toMatchObject({ code: 'CANCELLED' });
  }, 1000);
});
