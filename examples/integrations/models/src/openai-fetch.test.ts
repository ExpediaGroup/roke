import { expect, test } from 'bun:test';
import { openaiFetch } from './openai-fetch.js';
import type { FetchFunction } from './utils/fetch.js';

function recording(seen: Array<{ url: string; authorization: string | null; accept: string | null }>): FetchFunction {
  return async function (input, init) {
    const headers = new Headers(init?.headers);
    seen.push({ url: String(input), authorization: headers.get('Authorization'), accept: headers.get('Accept') });

    return new Response('{}');
  };
}

test('a relative path resolves against the base URL and carries the key as a bearer token', async () => {
  const seen: Array<{ url: string; authorization: string | null; accept: string | null }> = [];
  const fetchFn = openaiFetch('sk-test', 'https://proxy.example/v1', recording(seen));

  await fetchFn('responses', { headers: { Accept: 'application/json' } });

  expect(seen).toEqual([{ url: 'https://proxy.example/v1/responses', authorization: 'Bearer sk-test', accept: 'application/json' }]);
});

test('a base URL with a trailing slash resolves the same', async () => {
  const seen: Array<{ url: string; authorization: string | null; accept: string | null }> = [];

  await openaiFetch('sk-test', 'https://proxy.example/v1/', recording(seen))('responses');

  expect(seen[0]?.url).toBe('https://proxy.example/v1/responses');
});

test('without a key it sends no Authorization header', async () => {
  const seen: Array<{ url: string; authorization: string | null; accept: string | null }> = [];

  await openaiFetch(undefined, 'http://localhost:11434/v1', recording(seen))('responses');

  expect(seen).toEqual([{ url: 'http://localhost:11434/v1/responses', authorization: null, accept: null }]);
});
