import { CoreErrors } from '@expediagroup/roke';
import { ModelsErrors } from '../errors.js';
import { abortableRead } from './abortable-read.js';

export interface SSEMessage {
  readonly event: string;
  readonly data: string;
}

export interface SSEParser {
  push(chunk: string): SSEMessage[];
  flush(): SSEMessage[];
}

export interface SSEParserOptions {
  /**
   * Bounds a line still waiting for its newline. Keep it at least `maxEventBytes`, or a large
   * single-line event (embedded base64) trips this limit first.
   */
  readonly maxBufferBytes?: number;
  /** Bounds a stream that keeps sending `data:` lines without the blank line ending an event. */
  readonly maxEventBytes?: number;
}

const DEFAULT_MAX_BUFFER_BYTES = 10 * 1024 * 1024;
const DEFAULT_MAX_EVENT_BYTES = 10 * 1024 * 1024;

export function createSSEParser(options?: SSEParserOptions): SSEParser {
  const maxBufferBytes = options?.maxBufferBytes ?? DEFAULT_MAX_BUFFER_BYTES;
  const maxEventBytes = options?.maxEventBytes ?? DEFAULT_MAX_EVENT_BYTES;

  let buffer = '';
  let eventType = '';
  let dataLines: string[] = [];
  let eventBytes = 0;

  function emitIfReady(messages: SSEMessage[]): void {
    if (dataLines.length > 0) {
      messages.push({
        event: eventType || 'message',
        data: dataLines.join('\n'),
      });
    }

    eventType = '';
    dataLines = [];
    eventBytes = 0;
  }

  function processLine(line: string, messages: SSEMessage[]): void {
    if (line === '') {
      emitIfReady(messages);
      return;
    }

    if (line.startsWith(':')) {
      return;
    }

    const colonIndex = line.indexOf(':');

    if (colonIndex === -1) {
      return;
    }

    const field = line.slice(0, colonIndex);
    // Per SSE spec, a single leading space after the colon is stripped
    const valueStart = line[colonIndex + 1] === ' ' ? colonIndex + 2 : colonIndex + 1;
    const value = line.slice(valueStart);

    if (field === 'event') {
      eventType = value;
    }
    else if (field === 'data') {
      // +1 for the joining newline, so endless blank `data:` lines still count.
      eventBytes += value.length + 1;

      if (eventBytes > maxEventBytes) {
        throw ModelsErrors.SSE_EVENT_LIMIT_EXCEEDED.create(
          `SSE event exceeded maxEventBytes (${maxEventBytes})`,
          { maxEventBytes },
        );
      }

      dataLines.push(value);
    }
  }

  function withoutCr(line: string): string {
    return line.endsWith('\r') ? line.slice(0, -1) : line;
  }

  return {
    push(chunk: string): SSEMessage[] {
      // The carried fragment holds no newline, so the scan starts where the chunk begins.
      const scanFrom = buffer.length;
      buffer += chunk;
      const messages: SSEMessage[] = [];
      let lineStart = 0;
      let newline = buffer.indexOf('\n', scanFrom);

      while (newline !== -1) {
        processLine(withoutCr(buffer.slice(lineStart, newline)), messages);
        lineStart = newline + 1;
        newline = buffer.indexOf('\n', lineStart);
      }

      buffer = buffer.slice(lineStart);

      if (buffer.length > maxBufferBytes) {
        throw ModelsErrors.SSE_BUFFER_LIMIT_EXCEEDED.create(
          `SSE parser buffer exceeded maxBufferBytes (${maxBufferBytes})`,
          { maxBufferBytes },
        );
      }

      return messages;
    },

    flush(): SSEMessage[] {
      const messages: SSEMessage[] = [];

      if (buffer.length > 0) {
        processLine(withoutCr(buffer), messages);
        buffer = '';
      }

      emitIfReady(messages);
      return messages;
    },
  };
}

export async function* readSSEStream(response: Response, signal?: AbortSignal): AsyncGenerator<SSEMessage> {
  if (!response.body) {
    throw CoreErrors.MODEL_REQUEST_FAILED.create('Response body is null');
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  const parser = createSSEParser();

  try {
    for (;;) {
      const { done, value } = await abortableRead(reader, signal);

      if (done) {
        const trailing = decoder.decode(new Uint8Array(), { stream: false });

        if (trailing.length > 0) {
          for (const message of parser.push(trailing)) {
            yield message;
          }
        }

        for (const message of parser.flush()) {
          yield message;
        }

        return;
      }

      const chunk = decoder.decode(value, { stream: true });

      for (const message of parser.push(chunk)) {
        yield message;
      }
    }
  }
  finally {
    await reader.cancel().catch(() => {});
  }
}
