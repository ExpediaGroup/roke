import { describe, test, expect } from 'bun:test';
import { RokeError } from '@expediagroup/roke';
import { createSSEParser, readSSEStream } from './sse.js';

describe('createSSEParser', () => {
  test('parses simple event + data', () => {
    const parser = createSSEParser();
    const messages = parser.push('event: message\ndata: hello\n\n');

    expect(messages).toEqual([{ event: 'message', data: 'hello' }]);
  });

  test('handles chunked input', () => {
    const parser = createSSEParser();

    expect(parser.push('event: mes')).toEqual([]);
    expect(parser.push('sage\ndata: hel')).toEqual([]);

    const messages = parser.push('lo\n\n');

    expect(messages).toEqual([{ event: 'message', data: 'hello' }]);
  });

  test('handles multi-line data fields', () => {
    const parser = createSSEParser();
    const messages = parser.push('event: update\ndata: line1\ndata: line2\ndata: line3\n\n');

    expect(messages).toEqual([{ event: 'update', data: 'line1\nline2\nline3' }]);
  });

  test('handles multiple events in one chunk', () => {
    const parser = createSSEParser();
    const messages = parser.push(
      'event: a\ndata: first\n\nevent: b\ndata: second\n\n',
    );

    expect(messages).toEqual([
      { event: 'a', data: 'first' },
      { event: 'b', data: 'second' },
    ]);
  });

  test('defaults event type to message', () => {
    const parser = createSSEParser();
    const messages = parser.push('data: hello\n\n');

    expect(messages).toEqual([{ event: 'message', data: 'hello' }]);
  });

  test('ignores comment lines', () => {
    const parser = createSSEParser();
    const messages = parser.push(': this is a comment\nevent: test\ndata: value\n\n');

    expect(messages).toEqual([{ event: 'test', data: 'value' }]);
  });

  test('handles carriage return line endings', () => {
    const parser = createSSEParser();
    const messages = parser.push('event: test\r\ndata: value\r\n\r\n');

    expect(messages).toEqual([{ event: 'test', data: 'value' }]);
  });

  test('skips space after colon per spec', () => {
    const parser = createSSEParser();
    const messages = parser.push('event: test\ndata: value\n\n');

    expect(messages).toEqual([{ event: 'test', data: 'value' }]);
  });

  test('preserves data when no space after colon', () => {
    const parser = createSSEParser();
    const messages = parser.push('event:test\ndata:value\n\n');

    expect(messages).toEqual([{ event: 'test', data: 'value' }]);
  });

  test('flush emits buffered event', () => {
    const parser = createSSEParser();

    parser.push('event: test\ndata: value');
    const messages = parser.flush();

    expect(messages).toEqual([{ event: 'test', data: 'value' }]);
  });

  test('flush returns empty when no data buffered', () => {
    const parser = createSSEParser();
    const messages = parser.flush();

    expect(messages).toEqual([]);
  });

  test('ignores blank lines without pending data', () => {
    const parser = createSSEParser();
    const messages = parser.push('\n\nevent: test\ndata: value\n\n');

    expect(messages).toEqual([{ event: 'test', data: 'value' }]);
  });

  test('handles JSON data', () => {
    const parser = createSSEParser();
    const json = JSON.stringify({ type: 'execution.partial', value: 'hello' });
    const messages = parser.push(`event: runtime_event\ndata: ${json}\n\n`);

    expect(messages).toEqual([{ event: 'runtime_event', data: json }]);
    expect(JSON.parse(messages[0]!.data)).toEqual({ type: 'execution.partial', value: 'hello' });
  });

  test('throws when an unterminated chunk exceeds maxBufferBytes', () => {
    const parser = createSSEParser({ maxBufferBytes: 16 });

    try {
      parser.push('a'.repeat(17));
      throw new Error('expected push to throw');
    }
    catch (error) {
      expect(error).toBeInstanceOf(RokeError);
      expect((error as RokeError).code).toBe('SSE_BUFFER_LIMIT_EXCEEDED');
    }
  });

  test('does not throw when unterminated input stays within maxBufferBytes', () => {
    const parser = createSSEParser({ maxBufferBytes: 16 });

    expect(() => parser.push('a'.repeat(16))).not.toThrow();
  });

  test('throws when a single event exceeds maxEventBytes', () => {
    const parser = createSSEParser({ maxEventBytes: 16 });

    try {
      parser.push(`data: ${'a'.repeat(17)}\n`);
      throw new Error('expected push to throw');
    }
    catch (error) {
      expect(error).toBeInstanceOf(RokeError);
      expect((error as RokeError).code).toBe('SSE_EVENT_LIMIT_EXCEEDED');
    }
  });

  test('accumulates multiple data lines toward maxEventBytes', () => {
    const parser = createSSEParser({ maxEventBytes: 16 });

    try {
      parser.push('data: aaaaaaaaaa\ndata: aaaaaaaaaa\n');
      throw new Error('expected push to throw');
    }
    catch (error) {
      expect(error).toBeInstanceOf(RokeError);
      expect((error as RokeError).code).toBe('SSE_EVENT_LIMIT_EXCEEDED');
    }
  });

  test('unbounded blank data lines still trip maxEventBytes', () => {
    const parser = createSSEParser({ maxEventBytes: 16 });
    const blankLines = 'data:\n'.repeat(20);

    try {
      parser.push(blankLines);
      throw new Error('expected push to throw');
    }
    catch (error) {
      expect(error).toBeInstanceOf(RokeError);
      expect((error as RokeError).code).toBe('SSE_EVENT_LIMIT_EXCEEDED');
    }
  });

  test('normal-sized events are unaffected by default limits', () => {
    const parser = createSSEParser();
    const json = JSON.stringify({ type: 'execution.partial', value: 'a'.repeat(1000) });
    const messages = parser.push(`event: runtime_event\ndata: ${json}\n\n`);

    expect(messages).toEqual([{ event: 'runtime_event', data: json }]);
  });
});

function createResponse(chunks: Uint8Array[]): Response {
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(chunk);
      }
      controller.close();
    },
  });
  return new Response(stream);
}

const encoder = new TextEncoder();

async function collect(gen: AsyncGenerator<{ event: string; data: string }>) {
  const results: { event: string; data: string }[] = [];
  for await (const msg of gen) {
    results.push(msg);
  }
  return results;
}

describe('readSSEStream', () => {
  test('throws when response body is null', () => {
    const response = new Response(null);
    Object.defineProperty(response, 'body', { value: null });

    expect(() => {
      const gen = readSSEStream(response);
      return gen.next();
    }).toThrow('Response body is null');
  });

  test('basic happy path', async () => {
    const chunks = [encoder.encode('event: foo\ndata: bar\n\n')];
    const response = createResponse(chunks);

    const messages = await collect(readSSEStream(response));

    expect(messages).toEqual([{ event: 'foo', data: 'bar' }]);
  });

  test('multiple messages in one chunk', async () => {
    const chunks = [encoder.encode('event: first\ndata: one\n\nevent: second\ndata: two\n\n')];
    const response = createResponse(chunks);

    const messages = await collect(readSSEStream(response));

    expect(messages).toEqual([
      { event: 'first', data: 'one' },
      { event: 'second', data: 'two' },
    ]);
  });

  test('message split across chunks', async () => {
    const chunks = [
      encoder.encode('event: sp'),
      encoder.encode('lit\ndata: value\n\n'),
    ];
    const response = createResponse(chunks);

    const messages = await collect(readSSEStream(response));

    expect(messages).toEqual([{ event: 'split', data: 'value' }]);
  });

  test('multi-byte UTF-8 codepoint split across read boundaries', async () => {
    // 🎉 is U+1F389, encoded as 4 bytes in UTF-8: F0 9F 8E 89
    const fullMessage = 'event: emoji\ndata: hello 🎉 world\n\n';
    const encoded = encoder.encode(fullMessage);

    // Find the emoji bytes (F0 9F 8E 89) and split in the middle
    const emojiStart = encoded.indexOf(0xf0);
    const splitPoint = emojiStart + 2; // Split between byte 2 and 3 of the emoji

    const chunk1 = encoded.slice(0, splitPoint);
    const chunk2 = encoded.slice(splitPoint);

    const response = createResponse([chunk1, chunk2]);
    const messages = await collect(readSSEStream(response));

    expect(messages).toEqual([{ event: 'emoji', data: 'hello 🎉 world' }]);
  });

  test('cancels the underlying reader when the consumer breaks early', async () => {
    let cancelCalled = false;
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(encoder.encode('event: first\ndata: one\n\n'));
        controller.enqueue(encoder.encode('event: second\ndata: two\n\n'));
      },
      cancel() {
        cancelCalled = true;
      },
    });
    const response = new Response(stream);

    const messages: { event: string; data: string }[] = [];
    for await (const msg of readSSEStream(response)) {
      messages.push(msg);
      if (messages.length === 1) { break; }
    }

    expect(messages).toHaveLength(1);
    expect(cancelCalled).toBe(true);
  });

  test('an abort mid-stream rejects with the abort reason and cancels the reader', async () => {
    let cancelCalled = false;
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(encoder.encode('event: first\ndata: one\n\n'));
      },
      pull: () => new Promise(() => {}),
      cancel() {
        cancelCalled = true;
      },
    });
    const controller = new AbortController();
    const gen = readSSEStream(new Response(stream), controller.signal);

    const first = await gen.next();
    controller.abort('MODEL_TIMEOUT');

    expect(first.value).toEqual({ event: 'first', data: 'one' });
    await expect(gen.next()).rejects.toBe('MODEL_TIMEOUT');
    expect(cancelCalled).toBe(true);
  });
});
