/**
 * Every source file a package publishes opens with the Apache-2.0 header the Expedia Group
 * release checklist asks for (`open-source-release`): a `.ts` file under `packages/<name>/src/`
 * that the build ships, so not a test, spec or fixture (`scripts/build.ts` draws the same
 * line). Examples, scripts and tests are not published and need no header. Run without
 * flags it checks and exits 1 listing the files that lack it; with `--write` it adds the header
 * to those files and touches nothing else.
 *
 * A header counts as present when it matches the template with any four-digit year, so a file's
 * original year survives and the script never rewrites a header that is already right. A new
 * header carries the current year. A leading shebang stays the first line.
 *
 * The file list comes from git (tracked and untracked, minus ignored), which keeps
 * `node_modules`, `dist` and worktrees out without a hand-kept ignore list.
 */

import { readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';

const ROOT = resolve(import.meta.dir, '..');
const PUBLISHED_SOURCE = /^packages\/[^/]+\/src\/.+\.ts$/;
const NON_SHIPPING_SUFFIXES = ['.test.ts', '.spec.ts', '.fixtures.ts'];
const YEAR_SLOT = '{year}';

const HEADER_TEMPLATE = `/**
 * Copyright ${YEAR_SLOT} Expedia, Inc.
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
`;

function escapeRegExp(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

const HEADER_PATTERN = new RegExp(
  `^${HEADER_TEMPLATE.split(YEAR_SLOT).map(escapeRegExp).join('\\d{4}')}`,
);

export function headerFor(year: number): string {
  return HEADER_TEMPLATE.replace(YEAR_SLOT, String(year));
}

/** Splits a leading shebang line off, since it must stay the first line of the file. */
function splitShebang(content: string): { readonly shebang: string; readonly body: string } {
  if (!content.startsWith('#!')) {
    return { shebang: '', body: content };
  }

  const end = content.indexOf('\n') + 1;

  if (end === 0) {
    return { shebang: `${content}\n`, body: '' };
  }

  return { shebang: content.slice(0, end), body: content.slice(end) };
}

export function hasHeader(content: string): boolean {
  return HEADER_PATTERN.test(splitShebang(content).body);
}

/** Returns `content` unchanged when it already has the header. */
export function withHeader(content: string, year: number): string {
  if (hasHeader(content)) {
    return content;
  }

  const { shebang, body } = splitShebang(content);
  const separator = body === '' ? '' : '\n';

  return `${shebang}${headerFor(year)}${separator}${body}`;
}

function isScannedFile(path: string): boolean {
  return PUBLISHED_SOURCE.test(path) && !NON_SHIPPING_SUFFIXES.some((suffix) => path.endsWith(suffix));
}

function listSourceFiles(root: string): string[] {
  const result = Bun.spawnSync(
    ['git', 'ls-files', '--cached', '--others', '--exclude-standard', '-z'],
    { cwd: root },
  );

  return result.stdout
    .toString()
    .split('\0')
    .filter(isScannedFile);
}

/** Files under `root` that lack the header. With `write`, adds it and returns the files it changed. */
export function runCopyrightCheck(root: string, write: boolean, year: number): string[] {
  const missing: string[] = [];

  for (const file of listSourceFiles(root)) {
    const path = resolve(root, file);
    const content = readFileSync(path, 'utf-8');

    if (hasHeader(content)) {
      continue;
    }

    missing.push(file);

    if (write) {
      writeFileSync(path, withHeader(content, year));
    }
  }

  return missing;
}

if (import.meta.main) {
  const write = process.argv.includes('--write');
  const missing = runCopyrightCheck(ROOT, write, new Date().getFullYear());

  if (write) {
    console.log(`Added the copyright header to ${missing.length} file(s).`);
    process.exit(0);
  }

  if (missing.length > 0) {
    console.error('Files missing the Apache-2.0 copyright header:\n');

    for (const file of missing) {
      console.error(`  ${file}`);
    }

    console.error(`\n${missing.length} file(s). Run \`bun run fix:copyright\` to add it.`);
    process.exit(1);
  }

  console.log('Every source file has the copyright header.');
}
