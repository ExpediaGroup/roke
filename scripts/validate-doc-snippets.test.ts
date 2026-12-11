import { afterAll, describe, expect, test } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { basename, join, relative, resolve } from 'node:path';
import { collectDocs, extractBlocks, owningWorkspace, reportFailed, runDocSnippetValidation } from './validate-doc-snippets.js';

const ROOT = resolve(import.meta.dir, '..');

// Inside the doc consumer, the workspace that owns the fixture docs, so `roke` resolves from its declared dependencies.
const fixtureDir = mkdtempSync(join(ROOT, 'scripts', 'doc-consumer', '.doc-snippets-test-'));
const fixtureName = basename(fixtureDir);

afterAll(() => {
  rmSync(fixtureDir, { recursive: true, force: true });
});

// One tsc process start, slow beside a validate's other lanes.
const TSC_TIMEOUT_MS = 60_000;

describe('extractBlocks', () => {
  test('a ts and a typescript fence are both blocks; a sh fence is not', () => {
    const doc = [
      '```ts',
      'const a = 1;',
      '```',
      '```sh',
      'echo hi',
      '```',
      '```typescript',
      'const b = 2;',
      '```',
    ].join('\n');

    expect(extractBlocks('doc.md', doc).map((block) => block.text)).toEqual(['const a = 1;', 'const b = 2;']);
  });

  test('the unchecked word keeps the block, flagged', () => {
    const doc = ['```ts unchecked', 'yield note;', '```'].join('\n');

    expect(extractBlocks('doc.md', doc)).toEqual([{ doc: 'doc.md', fenceLine: 1, text: 'yield note;', unchecked: true }]);
  });

  test('each block carries its doc path and fence line', () => {
    const doc = ['# Title', '', '```ts', 'const a = 1;', '```', '', '```ts', 'const b = 2;', '```'].join('\n');

    expect(extractBlocks('packages/roke/README.md', doc).map(({ doc: path, fenceLine }) => `${path}:${fenceLine}`)).toEqual(['packages/roke/README.md:3', 'packages/roke/README.md:7']);
  });
});

describe('collectDocs', () => {
  test('every doc a package ships, but only an example\'s README', () => {
    const root = join(fixtureDir, 'tree');
    const files = ['README.md', 'packages/p/README.md', 'packages/p/AGENTS.md', 'examples/e/README.md', 'examples/e/tasks/01/TASK.md'];

    for (const file of files) {
      mkdirSync(join(root, file, '..'), { recursive: true });
      writeFileSync(join(root, file), '');
    }

    expect(collectDocs(root).sort()).toEqual(['README.md', 'examples/e/README.md', 'packages/p/AGENTS.md', 'packages/p/README.md']);
  });
});

describe('owningWorkspace', () => {
  test('a doc belongs to the nearest workspace above it; a package\'s doc, or one outside every workspace, to the doc consumer', () => {
    const root = join(fixtureDir, 'workspaces');
    const files = ['packages/p/package.json', 'packages/p/docs/guide.md', 'examples/e/package.json', 'examples/e/README.md', 'examples/README.md', 'README.md'];

    for (const file of files) {
      mkdirSync(join(root, file, '..'), { recursive: true });
      writeFileSync(join(root, file), '');
    }

    expect(['packages/p/docs/guide.md', 'examples/e/README.md', 'examples/README.md', 'README.md'].map((doc) => owningWorkspace(root, doc))).toEqual(['scripts/doc-consumer', 'examples/e', 'scripts/doc-consumer', 'scripts/doc-consumer']);
  });
});

describe('runDocSnippetValidation', () => {
  const doc = [
    '# Fixture',
    '',
    '```ts',
    'import { asModel } from \'@expediagroup/roke\';',
    '',
    'export const counter = asModel({ init: () => 0, evolve: (n) => n, async *decide() { return { kind: \'finish\', text: \'done\' }; } }, { id: \'c\', name: \'c\' });',
    '```',
    '',
    '```ts',
    'import { nope } from \'@expediagroup/roke\';',
    '',
    'nope();',
    '```',
    '',
    'A sketch, deliberately not checked:',
    '',
    '```ts unchecked',
    'import { nope } from \'@expediagroup/roke\';',
    '```',
  ].join('\n');
  const docPath = relative(ROOT, join(fixtureDir, 'fixture.md'));

  test('a stale import is one finding at its doc line; the unchecked block is counted, not checked', async () => {
    writeFileSync(join(ROOT, docPath), doc);
    const scratchName = join(fixtureName, 'scratch');
    const report = await runDocSnippetValidation(ROOT, { docs: [docPath], scratchName, maxUnchecked: 1 });

    expect(report.findings).toEqual([{ location: `${docPath}:10`, code: 'TS2305', message: expect.stringContaining('nope') }]);
    expect(report.unchecked.map((block) => block.fenceLine)).toEqual([17]);
    expect(report.blocks).toHaveLength(3);
    expect(existsSync(join(ROOT, 'scripts', 'doc-consumer', scratchName))).toBe(false);
  }, TSC_TIMEOUT_MS);

  test('a workspace with no tsc of its own is one finding naming it, not a spawn error', async () => {
    const root = join(fixtureDir, 'no-tsc');
    const files = { 'scripts/doc-snippets-prelude.d.ts': 'export {};\n', 'examples/e/package.json': '{}\n', 'examples/e/README.md': '```ts\nconst a = 1;\n```\n' };

    for (const [file, content] of Object.entries(files)) {
      mkdirSync(join(root, file, '..'), { recursive: true });
      writeFileSync(join(root, file), content);
    }

    const report = await runDocSnippetValidation(root, { docs: ['examples/e/README.md'] });

    expect(report.findings).toEqual([{ location: 'tsc', code: 'missing', message: 'No tsc in examples/e: declare typescript (and @types/bun) in its devDependencies' }]);
    expect(existsSync(join(root, 'examples', 'e', '.doc-snippets'))).toBe(false);
  });

  test('more unchecked blocks than the cap fail the run on the count alone', async () => {
    const clean = ['```ts', 'import { asModel } from \'@expediagroup/roke\';', '', 'export { asModel };', '```', '', '```ts unchecked', 'yield 1;', '```'].join('\n');
    const cleanPath = relative(ROOT, join(fixtureDir, 'clean.md'));
    writeFileSync(join(ROOT, cleanPath), clean);

    const report = await runDocSnippetValidation(ROOT, { docs: [cleanPath], scratchName: join(fixtureName, 'scratch-cap'), maxUnchecked: 0 });

    expect(report.findings).toEqual([]);
    expect(reportFailed(report)).toBe(true);
    expect(reportFailed({ ...report, maxUnchecked: 1 })).toBe(false);
  }, TSC_TIMEOUT_MS);
});
