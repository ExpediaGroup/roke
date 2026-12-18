import { expect, test } from 'bun:test';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { extractBlocks } from './validate-doc-snippets.js';

const root = resolve(import.meta.dir, '..');
const readme = readFileSync(join(root, 'README.md'), 'utf8');
const quickstart = extractBlocks('README.md', readme).find((block) => block.text.includes('page_oncall'))!.text;

test('the copyable sensor rule on Usage matches the typechecked quickstart', () => {
  const usage = readFileSync(join(root, 'docs/usage.html'), 'utf8');
  const sample = /<pre id="rule-code">([\s\S]*?)<\/pre>/.exec(usage)?.[1];

  expect(sample?.replaceAll('&lt;', '<').replaceAll('&gt;', '>').replaceAll('&amp;', '&')).toBe(quickstart);
});

test('the quickstart finishes both at and above the paging threshold', () => {
  const cwd = mkdtempSync(join(import.meta.dir, 'doc-consumer', '.triage-'));

  try {
    for (const [reading, answer] of [[95, 'On-call paged.'], [80, 'No page needed.']] as const) {
      writeFileSync(join(cwd, 'triage.ts'), quickstart.replace('celsius: 95', `celsius: ${reading}`));
      const result = Bun.spawnSync([process.execPath, 'triage.ts'], { cwd, timeout: 5_000 });

      expect({ exitCode: result.exitCode, stderr: result.stderr.toString() }).toEqual({ exitCode: 0, stderr: '' });
      expect(result.stdout.toString().trim()).toBe(answer);
    }
  }
  finally {
    rmSync(cwd, { recursive: true, force: true });
  }
}, 15_000);
