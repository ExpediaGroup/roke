import type { ModelWarningEvent } from '@expediagroup/roke';
import { CoreErrors } from '@expediagroup/roke';
import { readSSEStream } from './sse.js';

export type SSEMessage = { type: 'message'; event: string; data: string };
export type SSEWarning = { type: 'warning'; warning: ModelWarningEvent };
export type SSEYield = SSEMessage | SSEWarning;

export async function* readSSEMessages(
  response: Response,
  label: string,
  signal?: AbortSignal,
): AsyncGenerator<SSEYield> {
  if (!response.body) {
    throw CoreErrors.MODEL_REQUEST_FAILED.create(
      `${label} streaming response has no body`,
      { status: response.status, statusText: response.statusText },
    );
  }

  for await (const msg of readSSEStream(response, signal)) {
    // A blank `data:` line is a keepalive; parsing it would warn on every heartbeat.
    if (msg.data === '[DONE]' || msg.data.trim() === '') {
      continue;
    }

    yield { type: 'message', event: msg.event, data: msg.data };
  }
}

function sseParseFailed(data: string, error: string): { warning: ModelWarningEvent } {
  return {
    warning: {
      type: 'warning',
      code: 'SSE_PARSE_FAILED',
      message: 'Failed to parse SSE chunk',
      details: { rawData: data.slice(0, 200), error },
    },
  };
}

// Adapters dereference the payload, so only objects count as a parsed chunk.
export function parseSSEData<T>(data: string): { parsed?: T; warning?: ModelWarningEvent } {
  let parsed: unknown;

  try {
    parsed = JSON.parse(data);
  }
  catch (err) {
    return sseParseFailed(data, String(err));
  }

  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    return sseParseFailed(data, 'SSE payload is not a JSON object');
  }

  return { parsed: parsed as T };
}
