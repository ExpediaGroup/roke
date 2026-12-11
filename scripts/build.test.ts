import { afterAll, describe, expect, test } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const build = resolve(import.meta.dir, 'build.ts');
// A fixture package borrows roke's tsc, standing in for its own declared typescript.
const ROKE_TSC = resolve(import.meta.dir, '..', 'packages', 'roke', 'node_modules', '.bin', 'tsc');
const root = mkdtempSync(join(tmpdir(), 'roke-build-'));

afterAll(() => {
  rmSync(root, { recursive: true, force: true });
});

const TSCONFIG = { compilerOptions: { target: 'ES2022', module: 'ESNext', moduleResolution: 'bundler', declaration: true, outDir: 'dist', rootDir: 'src', strict: true, skipLibCheck: true }, include: ['src'], exclude: ['src/**/*.test.ts', 'src/**/*.fixtures.ts'] };

function packageWith(files: Record<string, string>, { withTsc = true }: { withTsc?: boolean } = {}): string {
  const dir = mkdtempSync(join(root, 'pkg-'));
  mkdirSync(join(dir, 'src'));

  if (withTsc) {
    mkdirSync(join(dir, 'node_modules', '.bin'), { recursive: true });
    symlinkSync(ROKE_TSC, join(dir, 'node_modules', '.bin', 'tsc'));
  }

  writeFileSync(join(dir, 'tsconfig.json'), JSON.stringify(TSCONFIG));
  writeFileSync(join(dir, 'src', 'index.ts'), 'export const answer = 42;\n');

  for (const [name, content] of Object.entries(files)) {
    writeFileSync(join(dir, 'src', name), content);
  }

  return dir;
}

// A build is a process start, and slow beside a validate's other lanes.
const BUILD_TIMEOUT_MS = 60_000;

async function runBuild(dir: string): Promise<{ exitCode: number; stderr: string }> {
  const run = Bun.spawn(['bun', 'run', build, dir], { stderr: 'pipe', stdout: 'ignore' });
  const stderr = await new Response(run.stderr).text();

  return { exitCode: await run.exited, stderr };
}

describe('build', () => {
  for (const specifier of ['bun:test', 'node:test', './helpers.fixtures.js', './other.test.js', './other.spec.js']) {
    test(`refuses a shipped file that imports '${specifier}', naming the file and the specifier`, async () => {
      const dir = packageWith({ 'suite.ts': `import { thing } from '${specifier}';\nexport const used = thing;\n` });
      const { exitCode, stderr } = await runBuild(dir);

      expect(exitCode).not.toBe(0);
      expect(stderr).toContain(`src/suite.ts imports '${specifier}'`);
      expect(existsSync(join(dir, 'dist'))).toBe(false);
    }, BUILD_TIMEOUT_MS);
  }

  test('builds a package whose test files and fixtures import the runner and each other', async () => {
    const dir = packageWith({
      'helpers.fixtures.ts': 'import { expect } from \'bun:test\';\nexport const check = expect;\n',
      'index.test.ts': 'import { test } from \'bun:test\';\nimport { check } from \'./helpers.fixtures.js\';\ntest(\'x\', () => check(1).toBe(1));\n',
    });
    const { exitCode, stderr } = await runBuild(dir);

    expect({ exitCode, stderr }).toEqual({ exitCode: 0, stderr: '' });
    expect(existsSync(join(dir, 'dist', 'index.js'))).toBe(true);
    expect(existsSync(join(dir, 'dist', 'helpers.fixtures.js'))).toBe(false);
  }, BUILD_TIMEOUT_MS);

  test('refuses a package with no tsc of its own, before touching dist', async () => {
    const dir = packageWith({}, { withTsc: false });
    const { exitCode, stderr } = await runBuild(dir);

    expect(exitCode).not.toBe(0);
    expect(stderr).toContain('declare typescript');
    expect(existsSync(join(dir, 'dist'))).toBe(false);
  }, BUILD_TIMEOUT_MS);
});
