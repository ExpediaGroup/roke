/**
 * Copyright 2026 Expedia, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// `VACUUM INTO` holds the thread for about 4 ms per MB, so it runs on a worker over its own read-only
// connection. Head and epoch are read out of the image itself, so the key names what the bytes hold even
// when commits land during the copy. The source is inline so it resolves the same from `src` and `dist`.
import { rmSync } from 'node:fs';
import { Worker } from 'node:worker_threads';
import { SLOT_BUSY_TIMEOUT_MS } from './sqlite.js';

export interface TakenImage {
  readonly bytes: Uint8Array;
  readonly head: number;
  readonly epoch: number;
}

type WorkerReply =
  | { readonly kind: 'imaged'; readonly buffer: ArrayBuffer; readonly head: number; readonly epoch: number }
  | { readonly kind: 'failed'; readonly message: string };

const SOURCE = `
const { parentPort, workerData } = require('node:worker_threads');
const { readFileSync, rmSync } = require('node:fs');

function openReadOnly(path) {
  if (process.versions.bun) {
    const { Database } = require('bun:sqlite');
    return new Database(path, { readonly: true });
  }

  const { DatabaseSync } = require('node:sqlite');
  return new DatabaseSync(path, { readOnly: true });
}

function metaOf(db, key) {
  return Number(db.prepare('SELECT value FROM meta WHERE key = ?').get(key).value);
}

const { path, tempPath } = workerData;

try {
  const source = openReadOnly(path);

  try {
    source.exec('PRAGMA busy_timeout = ${SLOT_BUSY_TIMEOUT_MS}');
    source.prepare('VACUUM INTO ?').run(tempPath);
  }
  finally {
    source.close();
  }

  const image = openReadOnly(tempPath);
  let head;
  let epoch;

  try {
    image.exec('PRAGMA busy_timeout = ${SLOT_BUSY_TIMEOUT_MS}');
    head = metaOf(image, 'head');
    epoch = metaOf(image, 'epoch');
  }
  finally {
    image.close();
  }

  const bytes = readFileSync(tempPath);
  // A small read can sit in a pool shared with other buffers; transferring that would detach them.
  const whole = bytes.byteOffset === 0 && bytes.byteLength === bytes.buffer.byteLength;
  const buffer = whole ? bytes.buffer : bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
  parentPort.postMessage({ kind: 'imaged', buffer, head, epoch }, [buffer]);
}
catch (error) {
  parentPort.postMessage({ kind: 'failed', message: error instanceof Error ? error.message : String(error) });
}
finally {
  for (const suffix of ['', '-journal', '-wal', '-shm']) {
    rmSync(tempPath + suffix, { force: true });
  }
}
`;

function cleanupTemp(tempPath: string): void {
  for (const suffix of ['', '-journal', '-wal', '-shm']) {
    rmSync(`${tempPath}${suffix}`, { force: true });
  }
}

export function takeImage(path: string, tempPath: string, signal?: AbortSignal): Promise<TakenImage> {
  if (signal?.aborted) {
    return Promise.reject(signal.reason ?? new Error('slot image aborted'));
  }

  const worker = new Worker(SOURCE, { eval: true, workerData: { path, tempPath } });

  return new Promise<TakenImage>(function (resolve, reject) {
    let settled = false;

    function finish(fn: () => void): void {
      if (settled) {
        return;
      }

      settled = true;
      signal?.removeEventListener('abort', onAbort);
      worker.removeListener('message', onMessage);
      worker.removeListener('error', onError);
      worker.removeListener('exit', onExit);
      void worker.terminate().finally(function () {
        cleanupTemp(tempPath);
      });
      fn();
    }

    function onMessage(reply: WorkerReply): void {
      finish(function () {
        if (reply.kind === 'failed') {
          reject(new Error(`slot image failed: ${reply.message}`));
          return;
        }

        resolve({ bytes: new Uint8Array(reply.buffer), head: reply.head, epoch: reply.epoch });
      });
    }

    function onError(error: Error): void {
      finish(function () {
        reject(new Error(`slot image worker failed: ${error.message}`));
      });
    }

    function onExit(code: number): void {
      finish(function () {
        reject(new Error(`slot image worker exited with code ${code} before replying`));
      });
    }

    function onAbort(): void {
      finish(function () {
        reject(signal!.reason ?? new Error('slot image aborted'));
      });
    }

    worker.once('message', onMessage);
    worker.once('error', onError);
    worker.once('exit', onExit);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}
