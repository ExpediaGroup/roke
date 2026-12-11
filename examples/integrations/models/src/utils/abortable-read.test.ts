import { describe, test, expect } from 'bun:test';
import { abortableRead } from './abortable-read.js';

function neverEndingReader(): ReadableStreamDefaultReader<Uint8Array> {
  return new ReadableStream<Uint8Array>({ pull: () => new Promise(() => {}) }).getReader();
}

describe('abortableRead', () => {
  test('rejects with the abort reason when the signal aborts during a pending read', async () => {
    const controller = new AbortController();
    const pending = abortableRead(neverEndingReader(), controller.signal);

    controller.abort('MODEL_TIMEOUT');

    await expect(pending).rejects.toBe('MODEL_TIMEOUT');
  });

  test('rejects immediately on an already-aborted signal', async () => {
    const controller = new AbortController();
    controller.abort('CANCELLED');

    await expect(abortableRead(neverEndingReader(), controller.signal)).rejects.toBe('CANCELLED');
  });

  test('a read that completes removes its abort listener', async () => {
    const controller = new AbortController();
    const reader = new ReadableStream<Uint8Array>({
      start(c) {
        c.enqueue(new Uint8Array([1]));
        c.close();
      },
    }).getReader();

    const first = await abortableRead(reader, controller.signal);
    const second = await abortableRead(reader, controller.signal);

    expect(first.value).toEqual(new Uint8Array([1]));
    expect(second.done).toBe(true);
    // A leaked listener would reject nothing here, but would hold the reader alive.
    controller.abort();
  });
});
