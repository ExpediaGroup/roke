import { afterAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const pkg = resolve(import.meta.dir, '..', 'packages', 'roke');
const root = mkdtempSync(join(tmpdir(), 'roke-pack-'));

afterAll(() => {
  rmSync(root, { recursive: true, force: true });
});

// A pack is a process start, and slow beside a validate's other lanes.
const PACK_TIMEOUT_MS = 60_000;

const AGENTS_MAX_LINES = 40;

async function packedFiles(): Promise<string[]> {
  const pack = Bun.spawn(['bun', 'pm', 'pack', '--destination', root], { cwd: pkg, stdout: 'ignore', stderr: 'pipe' });
  // Bun prints a timing line to stderr whenever a repo-root `.env*` file is loaded.
  const stderr = (await new Response(pack.stderr).text())
    .split('\n')
    .filter((line) => !/^\[\d+(?:\.\d+)?m?s\] "\.env[^"]*"$/.test(line.trim()))
    .join('\n')
    .trim();

  expect({ exitCode: await pack.exited, stderr }).toEqual({ exitCode: 0, stderr: '' });

  const tarball = readdirSync(root).find(function isTarball(name) {
    return name.endsWith('.tgz');
  });

  expect(tarball).toBeDefined();

  const list = Bun.spawn(['tar', '-tzf', join(root, tarball ?? '')], { stdout: 'pipe' });
  const listing = await new Response(list.stdout).text();

  expect(await list.exited).toBe(0);

  return listing.split('\n').filter(Boolean);
}

function headingsOf(markdown: string): Set<string> {
  const headings = new Set<string>();

  for (const line of markdown.split('\n')) {
    const heading = /^#{2,3} (.+)$/.exec(line);

    if (heading) {
      headings.add(heading[1].trim());
    }
  }

  return headings;
}

describe('package docs', () => {
  test('the tarball carries README.md and AGENTS.md', async () => {
    const files = await packedFiles();

    expect(files).toContain('package/README.md');
    expect(files).toContain('package/AGENTS.md');
  }, PACK_TIMEOUT_MS);

  test('AGENTS.md points into README.md and restates nothing', () => {
    const agents = readFileSync(join(pkg, 'AGENTS.md'), 'utf8');
    const readme = headingsOf(readFileSync(join(pkg, 'README.md'), 'utf8'));
    const quoted = [...agents.matchAll(/README\.md "([^"]+)"/g)].map(function headingOf(match) {
      return match[1];
    });

    expect(agents).not.toContain('```');
    expect(agents.trimEnd().split('\n').length).toBeLessThanOrEqual(AGENTS_MAX_LINES);
    expect(quoted.length).toBeGreaterThan(0);
    expect(quoted.filter(function missing(heading) {
      return !readme.has(heading);
    })).toEqual([]);
  });
});
