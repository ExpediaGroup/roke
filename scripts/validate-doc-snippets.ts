/**
 * Axiom 6 (`docs/axioms.md`) calls a document that disagrees with the code a bug, and the
 * snippets a reader copies are where that bites first: an agent copies them literally. This
 * typechecks every ```ts (or ```typescript) block in the consumer docs against the built package,
 * the surface a consumer installs (axiom 8), never `src/`.
 *
 * Each block becomes its own module, verbatim plus a trailing `export {};`, in one tsc program.
 * Nothing is injected: a block imports what it uses and declares its placeholders, so a reader
 * who copies it gets one that compiles. The five names the prose treats as the reader's own are
 * declared once, in `scripts/doc-snippets-prelude.d.ts`. A block opts out with
 * ```ts unchecked; the opt-outs are counted against `MAX_UNCHECKED`, which only ever goes down.
 * The blocks are typechecked, not run: they have nothing to run against.
 *
 * Two setup facts, so nobody rediscovers them. The scratch files are `.mts`: a `.ts` with no
 * `package.json` is CommonJS under `NodeNext`, and every top-level `await` fails with TS1309.
 * Each doc is checked from a scratch dir inside the workspace that owns it, with that workspace's
 * tsc: the install is isolated, so only what the workspace declares resolves (`roke`, `zod`,
 * `@types/bun`, its sibling examples), and the prelude is copied in so its `roke` resolves too.
 * A package's docs, and a doc outside every workspace (the root README), are checked from
 * `scripts/doc-consumer`: they import examples, which the package cannot declare without a cycle.
 */

import { existsSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { basename, dirname, join, relative, resolve } from 'node:path';

const ROOT = resolve(import.meta.dir, '..');
const PRELUDE = 'scripts/doc-snippets-prelude.d.ts';
const BUILT_TYPES = 'packages/roke/dist/index.d.ts';
const DOC_CONSUMER = 'scripts/doc-consumer';
const SCRATCH_DIR = '.doc-snippets';
const SCANNED_FILES = ['README.md'];
// Every doc a package ships, but only an example's README: its other `.md` files (an eval's task
// statements) are inputs, not docs a consumer copies from.
const SCANNED_DIRS: readonly { readonly dir: string; readonly isDoc: (name: string) => boolean }[] = [
  { dir: 'packages', isDoc: (name) => name.endsWith('.md') },
  { dir: 'examples', isDoc: (name) => name === 'README.md' },
];
const SKIPPED_DIRS = new Set(['node_modules', 'dist', '.data']);
const CHECKED_LANGUAGES = new Set(['ts', 'typescript']);
const UNCHECKED_MARKER = 'unchecked';
const FENCE = '```';
const TSC_LINE = /^(.+)\((\d+),(\d+)\): error (TS\d+): (.*)$/;

export const MAX_UNCHECKED = 0;

export interface DocBlock {
  readonly doc: string;
  /** The doc line of the opening fence; the block's line `n` is the doc's line `fenceLine + n`. */
  readonly fenceLine: number;
  readonly text: string;
  readonly unchecked: boolean;
}

export interface SnippetFinding {
  readonly location: string;
  readonly code: string;
  readonly message: string;
}

export interface SnippetReport {
  readonly blocks: readonly DocBlock[];
  readonly unchecked: readonly DocBlock[];
  readonly findings: readonly SnippetFinding[];
  readonly maxUnchecked: number;
}

export interface SnippetOptions {
  readonly docs?: readonly string[];
  /** The scratch dir's path inside each owning workspace. */
  readonly scratchName?: string;
  readonly maxUnchecked?: number;
}

/** Every `ts`/`typescript` block in one doc's already-read content. */
export function extractBlocks(doc: string, content: string): DocBlock[] {
  const blocks: DocBlock[] = [];
  const lines = content.split('\n');
  let open: { fenceLine: number; checked: boolean; unchecked: boolean; body: string[] } | undefined;

  for (let i = 0; i < lines.length; i++) {
    const line = lines[i]!;
    const trimmed = line.trim();

    if (!trimmed.startsWith(FENCE)) {
      open?.body.push(line);
      continue;
    }

    if (open) {
      if (trimmed !== FENCE) {
        open.body.push(line);
        continue;
      }

      if (open.checked) {
        blocks.push({ doc, fenceLine: open.fenceLine, text: open.body.join('\n'), unchecked: open.unchecked });
      }

      open = undefined;
      continue;
    }

    const [language = '', marker] = trimmed.slice(FENCE.length).trim().split(' ').filter(Boolean);
    open = { fenceLine: i + 1, checked: CHECKED_LANGUAGES.has(language.toLowerCase()), unchecked: marker === UNCHECKED_MARKER, body: [] };
  }

  return blocks;
}

export function collectDocs(root: string): string[] {
  const docs = SCANNED_FILES.filter((file) => existsSync(join(root, file)));

  function walk(dir: string, isDoc: (name: string) => boolean): void {
    for (const entry of readdirSync(join(root, dir), { withFileTypes: true })) {
      const rel = join(dir, entry.name);

      if (entry.isDirectory()) {
        if (!SKIPPED_DIRS.has(entry.name)) {
          walk(rel, isDoc);
        }

        continue;
      }

      if (isDoc(entry.name)) {
        docs.push(rel);
      }
    }
  }

  for (const { dir, isDoc } of SCANNED_DIRS) {
    walk(dir, isDoc);
  }

  return docs;
}

/** The nearest directory above the doc with a `package.json`, short of the repo root; a package's docs go to the doc consumer. */
export function owningWorkspace(root: string, doc: string): string {
  for (let dir = dirname(doc); dir !== '.'; dir = dirname(dir)) {
    if (existsSync(join(root, dir, 'package.json'))) {
      return dir.startsWith('packages/') ? DOC_CONSUMER : dir;
    }
  }

  return DOC_CONSUMER;
}

function snippetFile(block: DocBlock, index: number): string {
  return `${block.doc.replaceAll('/', '-').replaceAll('.', '-')}-${index + 1}.mts`;
}

function writeProgram(root: string, scratchDir: string, checked: readonly DocBlock[]): Map<string, DocBlock> {
  rmSync(scratchDir, { recursive: true, force: true });
  mkdirSync(scratchDir, { recursive: true });

  const byFile = new Map<string, DocBlock>();
  const perDoc = new Map<string, number>();

  for (const block of checked) {
    const index = perDoc.get(block.doc) ?? 0;
    const file = snippetFile(block, index);
    perDoc.set(block.doc, index + 1);
    byFile.set(file, block);
    writeFileSync(join(scratchDir, file), `${block.text}\nexport {};\n`);
  }

  writeFileSync(join(scratchDir, basename(PRELUDE)), readFileSync(join(root, PRELUDE), 'utf-8'));

  const tsconfig = {
    extends: join(relative(scratchDir, root), 'tsconfig.base.json'),
    compilerOptions: {
      types: ['bun'],
      noEmit: true,
      declaration: false,
      declarationMap: false,
      sourceMap: false,
      noUnusedLocals: false,
      noUnusedParameters: false,
    },
    files: [basename(PRELUDE), ...byFile.keys()],
  };
  writeFileSync(join(scratchDir, 'tsconfig.json'), `${JSON.stringify(tsconfig, null, 2)}\n`);

  return byFile;
}

async function runTsc(tsc: string, scratchDir: string): Promise<{ exitCode: number; output: string }> {
  const proc = Bun.spawn([tsc, '-p', join(scratchDir, 'tsconfig.json'), '--pretty', 'false'], { cwd: scratchDir, stdout: 'pipe', stderr: 'pipe' });
  const [exitCode, stdout, stderr] = await Promise.all([proc.exited, new Response(proc.stdout).text(), new Response(proc.stderr).text()]);

  return { exitCode, output: `${stdout}${stderr}` };
}

/** Rewrites tsc's `file(line,col): error TSnnnn: message` lines to the doc line each came from. */
function mapFindings(output: string, scratchDir: string, root: string, byFile: ReadonlyMap<string, DocBlock>): SnippetFinding[] {
  const findings: SnippetFinding[] = [];

  for (const line of output.split('\n')) {
    const match = TSC_LINE.exec(line);

    if (!match) {
      const last = findings.at(-1);

      if (last && line.trim() !== '') {
        findings[findings.length - 1] = { ...last, message: `${last.message}\n    ${line.trim()}` };
      }

      continue;
    }

    const [, file = '', fileLine = '0', , code = '', message = ''] = match;
    const block = byFile.get(file);
    const location = block
      ? `${block.doc}:${block.fenceLine + Number(fileLine)}`
      : `${relative(root, resolve(scratchDir, file))}:${fileLine}`;
    findings.push({ location, code, message });
  }

  return findings;
}

async function checkWorkspace(root: string, workspace: string, scratchName: string, checked: readonly DocBlock[]): Promise<SnippetFinding[]> {
  const workspaceDir = join(root, workspace);
  const tsc = join(workspaceDir, 'node_modules', '.bin', 'tsc');

  if (!existsSync(tsc)) {
    return [{ location: 'tsc', code: 'missing', message: `No tsc in ${relative(root, workspaceDir)}: declare typescript (and @types/bun) in its devDependencies` }];
  }

  const scratchDir = join(workspaceDir, scratchName);

  try {
    const byFile = writeProgram(root, scratchDir, checked);
    const { exitCode, output } = await runTsc(tsc, scratchDir);
    const findings = mapFindings(output, scratchDir, root, byFile);

    if (exitCode !== 0 && findings.length === 0) {
      return [{ location: 'tsc', code: `exit ${exitCode}`, message: output.trim() }];
    }

    return findings;
  }
  finally {
    rmSync(scratchDir, { recursive: true, force: true });
  }
}

/** Walks the real tree, or the `docs` given. Exported so the test can point it at a fixture. */
export async function runDocSnippetValidation(root: string = ROOT, options: SnippetOptions = {}): Promise<SnippetReport> {
  const scratchName = options.scratchName ?? SCRATCH_DIR;
  const maxUnchecked = options.maxUnchecked ?? MAX_UNCHECKED;
  const blocks = (options.docs ?? collectDocs(root)).flatMap((doc) => extractBlocks(doc, readFileSync(join(root, doc), 'utf-8')));
  const checked = blocks.filter((block) => !block.unchecked);
  const byWorkspace = new Map<string, DocBlock[]>();

  for (const block of checked) {
    const workspace = owningWorkspace(root, block.doc);
    const group = byWorkspace.get(workspace) ?? [];
    group.push(block);
    byWorkspace.set(workspace, group);
  }

  const perWorkspace = await Promise.all([...byWorkspace].map(([workspace, group]) => checkWorkspace(root, workspace, scratchName, group)));
  const findings = perWorkspace.flat();

  return { blocks, unchecked: blocks.filter((block) => block.unchecked), findings, maxUnchecked };
}

export function reportFailed(report: SnippetReport): boolean {
  return report.findings.length > 0 || report.unchecked.length > report.maxUnchecked;
}

function isSyntactic(finding: SnippetFinding): boolean {
  return Number(finding.code.slice(2)) < 2000;
}

if (import.meta.main) {
  if (!existsSync(join(ROOT, BUILT_TYPES))) {
    console.error(`${BUILT_TYPES} is missing: run bun run build first`);
    process.exit(1);
  }

  const report = await runDocSnippetValidation();
  const checkedCount = report.blocks.length - report.unchecked.length;
  const uncheckedList = report.unchecked.map((block) => `${block.doc}:${block.fenceLine}`).join(', ');

  for (const finding of report.findings) {
    console.error(`${finding.location}: error ${finding.code}: ${finding.message}`);
  }

  if (report.findings.length > 0 && report.findings.every(isSyntactic)) {
    console.error('\nEvery finding is syntactic: tsc stops at syntax errors, and the semantic pass runs once they are fixed.');
  }

  const docs = [...new Set(report.blocks.map((block) => block.doc))].join(', ');

  console.log(`${report.blocks.length} ts blocks in ${docs}.`);
  console.log(`${checkedCount} checked, ${report.unchecked.length} unchecked${uncheckedList ? `: ${uncheckedList}` : ''}.`);

  if (report.unchecked.length > report.maxUnchecked) {
    console.error(`${report.unchecked.length} unchecked block(s), over MAX_UNCHECKED (${report.maxUnchecked}): make a block whole instead of marking it.`);
  }

  if (reportFailed(report)) {
    console.error('\nA doc snippet fails to typecheck against the built package. Fix the block: import what it uses, declare what the reader supplies.');
    process.exit(1);
  }
}
