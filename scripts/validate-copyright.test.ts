import { describe, expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { hasHeader, headerFor, runCopyrightCheck, withHeader } from './validate-copyright.js';

describe('hasHeader', () => {
  test('accepts the header with any year', () => {
    expect(hasHeader(`${headerFor(2019)}\nexport const a = 1;\n`)).toBe(true);
  });

  test('rejects a file with no header', () => {
    expect(hasHeader('export const a = 1;\n')).toBe(false);
  });

  test('rejects a header whose text was altered', () => {
    const altered = headerFor(2026).replace('Apache License', 'Some License');

    expect(hasHeader(`${altered}\nexport const a = 1;\n`)).toBe(false);
  });

  test('sees the header after a shebang', () => {
    expect(hasHeader(`#!/usr/bin/env bun\n${headerFor(2026)}\nexport {};\n`)).toBe(true);
  });
});

describe('withHeader', () => {
  test('puts the header first, then a blank line, then the original content', () => {
    expect(withHeader('export const a = 1;\n', 2026)).toBe(`${headerFor(2026)}\nexport const a = 1;\n`);
  });

  test('keeps a shebang as the first line', () => {
    const result = withHeader('#!/usr/bin/env bun\nexport {};\n', 2026);

    expect(result).toBe(`#!/usr/bin/env bun\n${headerFor(2026)}\nexport {};\n`);
  });

  test('leaves a file that already has the header, whatever its year, unchanged', () => {
    const content = `${headerFor(2019)}\nexport const a = 1;\n`;

    expect(withHeader(content, 2026)).toBe(content);
  });

  test('is idempotent', () => {
    const once = withHeader('export const a = 1;\n', 2026);

    expect(withHeader(once, 2030)).toBe(once);
  });

  test('an empty file gets the header alone', () => {
    expect(withHeader('', 2026)).toBe(headerFor(2026));
  });
});

describe('runCopyrightCheck', () => {
  function fixtureRepo(): string {
    const root = mkdtempSync(join(tmpdir(), 'copyright-'));
    mkdirSync(join(root, 'packages/a/src'), { recursive: true });
    mkdirSync(join(root, 'scripts'), { recursive: true });
    writeFileSync(join(root, 'packages/a/src/missing.ts'), 'export const a = 1;\n');
    writeFileSync(join(root, 'packages/a/src/done.ts'), `${headerFor(2026)}\nexport const b = 2;\n`);
    writeFileSync(join(root, 'packages/a/src/missing.test.ts'), 'export const t = 1;\n');
    writeFileSync(join(root, 'packages/a/src/missing.fixtures.ts'), 'export const f = 1;\n');
    writeFileSync(join(root, 'packages/a/src/missing.spec.ts'), 'export const s = 1;\n');
    writeFileSync(join(root, 'packages/a/build.ts'), 'export const p = 1;\n');
    writeFileSync(join(root, 'scripts/notes.ts'), 'export const c = 3;\n');
    Bun.spawnSync(['git', 'init', '-q'], { cwd: root });

    return root;
  }

  test('reports only published source that lacks the header, and writes nothing in check mode', () => {
    const root = fixtureRepo();

    expect(runCopyrightCheck(root, false, 2026)).toEqual(['packages/a/src/missing.ts']);
    expect(readFileSync(join(root, 'packages/a/src/missing.ts'), 'utf-8')).toBe('export const a = 1;\n');
  });

  test('write mode adds the header, after which a check is clean', () => {
    const root = fixtureRepo();

    expect(runCopyrightCheck(root, true, 2026)).toEqual(['packages/a/src/missing.ts']);
    expect(runCopyrightCheck(root, false, 2026)).toEqual([]);
    expect(readFileSync(join(root, 'scripts/notes.ts'), 'utf-8')).toBe('export const c = 3;\n');
    expect(readFileSync(join(root, 'packages/a/src/missing.test.ts'), 'utf-8')).toBe('export const t = 1;\n');
  });
});
