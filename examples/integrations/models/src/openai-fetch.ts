import type { FetchFunction } from './utils/fetch.js';

export const DEFAULT_OPENAI_MODEL = 'gpt-5.4';
export const DEFAULT_OPENAI_BASE_URL = 'https://api.openai.com/v1';

/**
 * The Responses adapter posts to a relative `responses` when it is given a fetch, so this fetch
 * resolves it against the base URL and adds the key as a bearer token. A server that takes no
 * key, such as a local one, gets no `Authorization` header.
 */
export function openaiFetch(apiKey: string | undefined, baseUrl: string, fetchFn: FetchFunction = fetch): FetchFunction {
  const base = baseUrl.endsWith('/') ? baseUrl : `${baseUrl}/`;

  return function (input, init, ctx) {
    const url = typeof input === 'string' ? new URL(input, base) : input;
    const headers = new Headers(init?.headers);

    if (apiKey !== undefined) {
      headers.set('Authorization', `Bearer ${apiKey}`);
    }

    return fetchFn(url, { ...init, headers }, ctx);
  };
}
