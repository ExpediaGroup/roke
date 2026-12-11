import { afterAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, relative } from 'node:path';
import { DirectoryBlobs, MemoryBlobs, NO_BLOB } from './blobs.js';
import type { Blobs } from './blobs.js';

const bytes = (text: string) => new TextEncoder().encode(text);
const dir = mkdtempSync(join(tmpdir(), 'blobs-'));

afterAll(() => rmSync(dir, { recursive: true, force: true }));

async function keys(blobs: Blobs, prefix: string): Promise<string[]> {
  const found: string[] = [];

  for await (const key of blobs.list(prefix)) {
    found.push(key);
  }

  return found.sort();
}

describe.each<[string, () => Blobs]>([
  ['MemoryBlobs', () => new MemoryBlobs()],
  ['DirectoryBlobs', () => new DirectoryBlobs(mkdtempSync(join(dir, 'd-')))],
])('%s', (_name, create) => {
  test('get returns the bytes put under a key, and nothing for a key with nothing under it', async () => {
    const blobs = create();
    await blobs.put('slots/0/a', bytes('hello'));

    expect((await blobs.get('slots/0/a'))?.bytes).toEqual(bytes('hello'));
    expect(await blobs.get('slots/0/missing')).toBeUndefined();
  });

  test('get\'s tag is not NO_BLOB, changes when the key is rewritten, and ifMatch with it passes', async () => {
    const blobs = create();
    await blobs.put('p', bytes('same'));
    const first = (await blobs.get('p'))!.tag;
    await blobs.put('p', bytes('same'));
    const second = (await blobs.get('p'))!.tag;

    expect(first).not.toBe(NO_BLOB);
    expect(second).not.toBe(first);
    await expect(blobs.put('p', bytes('next'), { ifMatch: first })).rejects.toMatchObject({ code: 'BLOB_PRECONDITION_FAILED' });
    await blobs.put('p', bytes('next'), { ifMatch: second });
    expect((await blobs.get('p'))?.bytes).toEqual(bytes('next'));
  });

  test('ifMatch guards the write: the current tag passes, a stale tag or NO_BLOB on an existing key is refused and writes nothing', async () => {
    const blobs = create();
    await blobs.put('p', bytes('one'));
    const first = (await blobs.get('p'))!.tag;

    await expect(blobs.put('p', bytes('two'), { ifMatch: NO_BLOB })).rejects.toMatchObject({ code: 'BLOB_PRECONDITION_FAILED' });
    await expect(blobs.put('p', bytes('two'), { ifMatch: 'stale' })).rejects.toMatchObject({ code: 'BLOB_PRECONDITION_FAILED' });
    expect((await blobs.get('p'))?.bytes).toEqual(bytes('one'));

    await blobs.put('p', bytes('two'), { ifMatch: first });
    expect((await blobs.get('p'))?.bytes).toEqual(bytes('two'));
    await expect(blobs.put('q', bytes('x'), { ifMatch: first })).rejects.toMatchObject({ code: 'BLOB_PRECONDITION_FAILED' });
    await blobs.put('q', bytes('x'), { ifMatch: NO_BLOB });
  });

  test('delete removes the object under a key and is a no-op on a key with nothing under it', async () => {
    const blobs = create();
    await blobs.put('slots/0/1-1.db', bytes('a'));
    await blobs.put('slots/0/1-2.db', bytes('b'));

    await blobs.delete('slots/0/1-1.db');
    await blobs.delete('slots/0/missing');

    expect(await keys(blobs, 'slots/0/')).toEqual(['slots/0/1-2.db']);
    expect(await blobs.get('slots/0/1-1.db')).toBeUndefined();
  });

  test('list yields the keys under a prefix', async () => {
    const blobs = create();
    await blobs.put('slots/0/1-1.db', bytes('a'));
    await blobs.put('slots/0/current', bytes('b'));
    await blobs.put('slots/1/1-1.db', bytes('c'));

    expect(await keys(blobs, 'slots/0/')).toEqual(['slots/0/1-1.db', 'slots/0/current']);
    expect(await keys(blobs, 'slots/')).toHaveLength(3);
    expect(await keys(blobs, 'nothing/')).toEqual([]);
  });
});

test('DirectoryBlobs refuses a key that would leave its directory', async () => {
  const blobs = new DirectoryBlobs(mkdtempSync(join(dir, 'd-')));

  await expect(blobs.put('../escape', bytes('x'))).rejects.toThrow('Not a blob key');
  await expect(blobs.get('/absolute')).rejects.toThrow('Not a blob key');
});

describe.each<[string, (path: string) => string]>([
  ['with a trailing slash', (path) => `${path}/`],
  ['as a ./ path relative to the working directory', (path) => `./${relative(process.cwd(), path)}`],
])('DirectoryBlobs over its directory spelled %s', (_, spell) => {
  test('lists exactly the keys put, and a prefix finds its key', async () => {
    const blobs = new DirectoryBlobs(spell(mkdtempSync(join(dir, 'd-'))));
    await blobs.put('slot-0/image-1', bytes('a'));
    await blobs.put('current', bytes('b'));

    expect(await keys(blobs, '')).toEqual(['current', 'slot-0/image-1']);
    expect(await keys(blobs, 'slot-0/')).toEqual(['slot-0/image-1']);
  });
});

test('DirectoryBlobs.put removes its temp file if writeFile fails', async () => {
  const target = mkdtempSync(join(dir, 'write-fail-'));
  const blobs = new DirectoryBlobs(target);
  const failing = {
    [Symbol.asyncIterator]() {
      let step = 0;

      return {
        next() {
          if (step++ === 0) {
            return Promise.resolve({ done: false, value: new Uint8Array([1, 2, 3]) });
          }

          return Promise.reject(new Error('disk full'));
        },
      };
    },
  } as unknown as Uint8Array;

  await expect(blobs.put('slots/0/a', failing)).rejects.toThrow('disk full');
  expect(readdirSync(join(target, 'slots', '0'))).toEqual([]);
});

test('DirectoryBlobs.list scopes to subdirectory prefixes and handles missing, non-directory, and traversal prefixes safely', async () => {
  const root = mkdtempSync(join(dir, 'list-scope-'));
  const blobs = new DirectoryBlobs(root);
  await blobs.put('slots/0/1-1.db', bytes('a'));
  await blobs.put('slots/0/2-1.db', bytes('b'));
  await blobs.put('slots/1/1-1.db', bytes('c'));
  await blobs.put('single', bytes('d'));

  expect(await keys(blobs, 'slots/0/1-')).toEqual(['slots/0/1-1.db']);
  expect(await keys(blobs, 'slots')).toEqual(['slots/0/1-1.db', 'slots/0/2-1.db', 'slots/1/1-1.db']);
  expect(await keys(blobs, 'slots/99/')).toEqual([]);
  // Prefix treats an existing file (`single`) as a directory -> ENOTDIR yields nothing.
  expect(await keys(blobs, 'single/child')).toEqual([]);
  // Traversal, absolute, empty-segment, and temp-prefix paths yield nothing without reading outside root.
  expect(await keys(blobs, '../')).toEqual([]);
  expect(await keys(blobs, 'slots/../slots/0/')).toEqual([]);
  expect(await keys(blobs, '/etc/')).toEqual([]);
  expect(await keys(blobs, 'slots//0/')).toEqual([]);
  expect(await keys(blobs, './slots/')).toEqual([]);
  expect(await keys(blobs, '.put-tmp/')).toEqual([]);
});
