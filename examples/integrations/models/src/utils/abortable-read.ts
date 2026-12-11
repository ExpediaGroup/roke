/** A fetch that drops `init.signal` would otherwise park the read past every bound the loop set. */
type ReadResult<T> = Awaited<ReturnType<ReadableStreamDefaultReader<T>['read']>>;

export function abortableRead<T>(
  reader: ReadableStreamDefaultReader<T>,
  signal?: AbortSignal,
): Promise<ReadResult<T>> {
  if (!signal) {
    return reader.read();
  }

  if (signal.aborted) {
    return Promise.reject(signal.reason);
  }

  const abortSignal = signal;

  return new Promise((resolve, reject) => {
    function onAbort(): void {
      reject(abortSignal.reason);
    }

    abortSignal.addEventListener('abort', onAbort, { once: true });
    reader.read()
      .then(resolve, reject)
      .finally(() => abortSignal.removeEventListener('abort', onAbort));
  });
}
