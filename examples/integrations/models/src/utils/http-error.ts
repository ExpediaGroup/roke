import { CoreErrors } from '@expediagroup/roke';
import { abortableRead } from './abortable-read.js';
import { isContextOverflowBody } from './overflow.js';
import type { FetchFunction } from './fetch.js';
import type { ExecutionContext } from '@expediagroup/roke';

export async function postModelJson<T>(
  fetchFn: FetchFunction,
  url: string,
  body: Record<string, unknown>,
  label: string,
  ctx?: ExecutionContext,
  signal?: AbortSignal,
): Promise<T> {
  const response = await fetchFn(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
    signal,
  }, ctx);

  await throwIfNotOk(response, label, url, signal);

  return response.json() as Promise<T>;
}

/** Read under the signal: a fetch that drops it would otherwise leave a body that never ends unbounded. */
async function bodyText(response: Response, signal: AbortSignal | undefined): Promise<string> {
  if (!response.body) {
    return '';
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let text = '';

  try {
    for (;;) {
      const { done, value } = await abortableRead(reader, signal);

      if (done) {
        return text + decoder.decode();
      }

      text += decoder.decode(value, { stream: true });
    }
  }
  catch (error) {
    // Releases the connection a hung body holds.
    void reader.cancel().catch(() => undefined);

    if (signal?.aborted) {
      throw error;
    }

    return `[body unreadable: ${String(error)}]`;
  }
}

export async function throwIfNotOk(response: Response, label: string, url: string, signal?: AbortSignal): Promise<void> {
  if (response.ok) {
    return;
  }

  const text = await bodyText(response, signal);

  // Overflow is not retryable as is, but a caller above can compact and retry.
  const definition = isContextOverflowBody(text) ? CoreErrors.CONTEXT_OVERFLOW : CoreErrors.MODEL_REQUEST_FAILED;

  throw definition.create(
    `${label} API error: ${response.status} ${response.statusText} - ${text}`,
    { url, status: response.status, statusText: response.statusText },
  );
}
