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

import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { publishManifest } from './pack';
import type { PackageManifest } from './pack';

const repo = resolve(import.meta.dir, '..');
const source = JSON.parse(readFileSync(resolve(repo, 'packages/roke/package.json'), 'utf8')) as PackageManifest;

describe('publishManifest', () => {
  const manifest = publishManifest({ ...source, private: true }, '1.0.0-rc1');

  test('takes the tag version and drops the private guard, scripts and devDependencies', () => {
    expect(manifest.version).toBe('1.0.0-rc1');
    expect(manifest).not.toHaveProperty('private');
    expect(manifest).not.toHaveProperty('scripts');
    expect(manifest).not.toHaveProperty('devDependencies');
  });

  test('keeps what a consumer installs', () => {
    expect(manifest.name).toBe(source.name);
    expect(manifest.files).toEqual(source.files);
    expect(manifest.dependencies).toEqual(source.dependencies);
    expect(Object.keys(manifest.exports)).toEqual(Object.keys(source.exports));
  });

  test('no export points into src, which does not ship', () => {
    for (const conditions of Object.values(manifest.exports)) {
      expect(conditions).not.toHaveProperty('localdev');

      for (const target of Object.values(conditions)) {
        expect(target).toStartWith('./dist/');
      }
    }
  });

  test('every export exposes a default condition so require(esm) resolves it', () => {
    for (const conditions of Object.values(manifest.exports)) {
      expect(conditions.default).toBe(conditions.import);
    }
  });
});

describe('the published package', () => {
  test('ships the license and the consumer docs', () => {
    expect(source.files).toEqual(expect.arrayContaining(['dist', 'LICENSE', 'README.md', 'AGENTS.md']));
  });

  test('ships the repository license unchanged', () => {
    expect(readFileSync(resolve(repo, 'packages/roke/LICENSE'), 'utf8')).toBe(readFileSync(resolve(repo, 'LICENSE'), 'utf8'));
  });

  test('declares what a registry and an installer read', () => {
    expect(source).not.toHaveProperty('private');
    expect(source.license).toBe('Apache-2.0');
    expect(source.author).toBe('Expedia Group <oss@expediagroup.com>');
    expect(source.repository).toEqual({ type: 'git', url: 'git+https://github.com/ExpediaGroup/roke.git', directory: 'packages/roke' });
    expect(source.engines).toEqual({ bun: '>=1.2', node: '>=24' });
  });
});
