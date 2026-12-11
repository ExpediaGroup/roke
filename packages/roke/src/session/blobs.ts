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

// A byte sink, not a store: the kernel decides what the bytes are and how they are written; an implementation only where copies go.
import { mkdirSync, renameSync, statSync, utimesSync } from 'node:fs';
import type { BigIntStats } from 'node:fs';
import { mkdir, open, readdir, rm, writeFile } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import { dirname, join, relative } from 'node:path';
import { CoreErrors } from '../core/index.js';

export interface BlobPutOptions {
  /**
   * A mismatch throws `BLOB_PRECONDITION_FAILED` and writes nothing. Check and write are atomic only as far
   * as the implementation says: `DirectoryBlobs` within one process, not across processes.
   */
  ifMatch?: string;
}

export interface Blobs {
  /** Lands whole or not at all. */
  put(key: string, bytes: Uint8Array, options?: BlobPutOptions): Promise<void>;
  /** `tag` changes whenever the object under `key` is replaced; never `NO_BLOB`. */
  get(key: string): Promise<{ bytes: Uint8Array; tag: string } | undefined>;
  /** In no particular order. */
  list(prefix: string): AsyncIterable<string>;
  /** A key with nothing under it is not an error. */
  delete(key: string): Promise<void>;
}

/** The `ifMatch` that means "no object under this key". */
export const NO_BLOB = '';

function preconditionFailed(key: string, expected: string, found: string): never {
  throw CoreErrors.BLOB_PRECONDITION_FAILED.create(`blob "${key}" has tag ${found || 'none'}, expected ${expected || 'none'}`, { key, expected, found });
}

function requirePrecondition(key: string, current: string, options: BlobPutOptions | undefined): void {
  if (options?.ifMatch !== undefined && options.ifMatch !== current) {
    preconditionFailed(key, options.ifMatch, current);
  }
}

export class MemoryBlobs implements Blobs {
  private readonly objects = new Map<string, { bytes: Uint8Array; tag: string }>();

  async put(key: string, bytes: Uint8Array, options?: BlobPutOptions): Promise<void> {
    requirePrecondition(key, this.objects.get(key)?.tag ?? NO_BLOB, options);
    this.objects.set(key, { bytes: new Uint8Array(bytes), tag: crypto.randomUUID() });
  }

  async get(key: string): Promise<{ bytes: Uint8Array; tag: string } | undefined> {
    const stored = this.objects.get(key);

    return stored ? { bytes: new Uint8Array(stored.bytes), tag: stored.tag } : undefined;
  }

  async *list(prefix: string): AsyncIterable<string> {
    for (const key of [...this.objects.keys()]) {
      if (key.startsWith(prefix)) {
        yield key;
      }
    }
  }

  async delete(key: string): Promise<void> {
    this.objects.delete(key);
  }
}

const TEMP_PREFIX = '.put-';

function requireKey(key: string): string[] {
  const segments = key.split('/');

  if (key === '' || segments.some((segment) => segment === '' || segment === '.' || segment === '..' || segment.startsWith(TEMP_PREFIX))) {
    throw new Error(`Not a blob key: "${key}"`);
  }

  return segments;
}

// A put renames a new inode into place and stamps its mtime past the one it replaces.
function versionOf(stats: BigIntStats): string {
  return `${stats.ino}-${stats.mtimeNs}-${stats.size}`;
}

const NS_PER_MS = 1_000_000n;

/**
 * An inode freed by the replaced object can be reused within one coarse timestamp tick, so the inode and
 * the clock alone could repeat a version. Rounding recovers the whole ms `utimes` may store a few ns short.
 */
function stampAfter(replaced: BigIntStats | undefined): number {
  const floor = replaced ? Number((replaced.mtimeNs + NS_PER_MS / 2n) / NS_PER_MS) + 1 : 0;

  return Math.max(Date.now(), floor);
}

async function openIfPresent(path: string): Promise<FileHandle | undefined> {
  try {
    return await open(path, 'r');
  }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
      return undefined;
    }

    throw error;
  }
}

function swapIn(key: string, path: string, temp: string, options: BlobPutOptions | undefined): void {
  const replaced = statSync(path, { bigint: true, throwIfNoEntry: false });
  requirePrecondition(key, replaced ? versionOf(replaced) : NO_BLOB, options);
  const stamp = stampAfter(replaced) / 1000;
  utimesSync(temp, stamp, stamp);
  renameSync(temp, path);
}

/**
 * The `ifMatch` check, the stamp and the rename run in one synchronous step, so the compare-and-swap holds
 * within one process only. Use a store with a conditional write when more than one process images the same slots.
 */
export class DirectoryBlobs implements Blobs {
  constructor(private readonly dir: string) {
    mkdirSync(dir, { recursive: true });
  }

  async put(key: string, bytes: Uint8Array, options?: BlobPutOptions): Promise<void> {
    const path = join(this.dir, ...requireKey(key));
    const temp = join(dirname(path), `${TEMP_PREFIX}${crypto.randomUUID()}`);
    await mkdir(dirname(path), { recursive: true });

    try {
      await writeFile(temp, bytes);
      swapIn(key, path, temp, options);
    }
    catch (error) {
      await rm(temp, { force: true });
      throw error;
    }
  }

  async get(key: string): Promise<{ bytes: Uint8Array; tag: string } | undefined> {
    const handle = await openIfPresent(join(this.dir, ...requireKey(key)));

    if (!handle) {
      return undefined;
    }

    // One handle for both, so a put renamed in between cannot pair one object's bytes with another's tag.
    try {
      const stats = await handle.stat({ bigint: true });
      const read = await handle.readFile();

      return { bytes: new Uint8Array(read.buffer, read.byteOffset, read.byteLength), tag: versionOf(stats) };
    }
    finally {
      await handle.close();
    }
  }

  async *list(prefix: string): AsyncIterable<string> {
    let baseDir = this.dir;
    const lastSlash = prefix.lastIndexOf('/');

    if (lastSlash !== -1) {
      const dirPrefix = prefix.slice(0, lastSlash);

      if (dirPrefix.length === 0) {
        return;
      }

      const segments = dirPrefix.split('/');

      for (let i = 0; i < segments.length; ++i) {
        const segment = segments[i]!;

        if (segment.length === 0 || segment === '.' || segment === '..' || segment.startsWith(TEMP_PREFIX)) {
          return;
        }
      }

      baseDir = join(this.dir, ...segments);
    }

    let entries;

    try {
      entries = await readdir(baseDir, { recursive: true, withFileTypes: true });
    }
    catch (error) {
      const code = (error as NodeJS.ErrnoException).code;

      if (code === 'ENOENT' || code === 'ENOTDIR') {
        return;
      }

      throw error;
    }

    for (const entry of entries) {
      if (!entry.isFile() || entry.name.startsWith(TEMP_PREFIX)) {
        continue;
      }

      const key = relative(this.dir, join(entry.parentPath, entry.name)).split('\\').join('/');

      if (key.startsWith(prefix)) {
        yield key;
      }
    }
  }

  async delete(key: string): Promise<void> {
    await rm(join(this.dir, ...requireKey(key)), { force: true });
  }
}
