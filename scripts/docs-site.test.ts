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

for (const runtime of ['bun', 'node']) {
  test(`the ${runtime} quickstart streams the paging action only above the threshold`, () => {
    const cwd = mkdtempSync(join(import.meta.dir, 'doc-consumer', '.triage-'));

    try {
      writeFileSync(join(cwd, 'package.json'), JSON.stringify({ type: 'commonjs' }));
      for (const [reading, output] of [[95, 'Running page_oncall\nOn-call paged.'], [80, 'No page needed.']] as const) {
        writeFileSync(join(cwd, 'triage.mts'), quickstart.replace('celsius: 95', `celsius: ${reading}`));
        const result = Bun.spawnSync([runtime, 'triage.mts'], { cwd, timeout: 5_000 });

        expect(result.exitCode, result.stderr.toString()).toBe(0);
        expect(result.stdout.toString().trim()).toBe(output);
      }
    }
    finally {
      rmSync(cwd, { recursive: true, force: true });
    }
  }, 15_000);
}
