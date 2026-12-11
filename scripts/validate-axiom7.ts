/**
 * Axiom 7 (`docs/axioms.md`) says `core` and `runtime` hold the SDK's own
 * generic vocabulary — no vendor, product, or integration name. This is a deliberately
 * simple line-by-line text scan, not an AST walk: every line of every non-test `.ts`
 * file under `packages/roke/src/core` and `packages/roke/src/runtime` is checked against a
 * fixed list of vendor/product/integration names.
 *
 * Comments are scanned too, not skipped — telling "comment" apart from "code" needs a
 * parser, which is exactly the complexity this script avoids. A line that legitimately
 * needs to name a vendor (e.g. explaining why a shared concept is generic: "core never
 * inspects this (axiom #7)") silences the check with an inline `axiom7-allow` marker on
 * that same line.
 *
 * Matching is plain case-insensitive substring search, not a word-boundary regex: a vendor
 * name leaks just as much from `bedrockConfig` or `mcpLoader` as it does from `Bedrock` or
 * `MCP` on their own, and camelCase/PascalCase identifiers have no word boundary between the
 * leaked name and its neighbor for a regex `\b` to find.
 *
 * `skill` is additionally required to be non-lowercase (`Skill`, `SKILL_INIT_FAILED`, ...) rather
 * than matched on casing alone like the rest of the list: it is an ordinary English word that turns
 * up in prose unrelated to any integration, and matching it regardless of case would make the allow
 * marker mandatory on doc comments that use the word normally.
 */

import { readdirSync, readFileSync } from 'node:fs';
import { join, resolve } from 'node:path';

const ROOT = resolve(import.meta.dir, '..');
const ALLOW_MARKER = 'axiom7-allow';
const SCANNED_DIRS = ['packages/roke/src/core', 'packages/roke/src/runtime'];

interface VendorPattern {
  readonly name: string;
  readonly needle: string;
  /** True for a name that collides with an ordinary English word (`skill`): an all-lowercase match is prose, not a leak, and is skipped. */
  readonly requireNonLowercase?: boolean;
}

const VENDOR_PATTERNS: readonly VendorPattern[] = [
  { name: 'MCP', needle: 'mcp' },
  { name: 'Bedrock', needle: 'bedrock' },
  { name: 'OpenAI', needle: 'openai' },
  { name: 'Anthropic', needle: 'anthropic' },
  { name: 'Okta', needle: 'okta' },
  { name: 'HarnessCore', needle: 'agentcore' },
  { name: 'Langfuse', needle: 'langfuse' },
  { name: 'LangSmith', needle: 'langsmith' },
  { name: 'Skill', needle: 'skill', requireNonLowercase: true },
  // A provider's wire field, not a name: prompt caching is spelled this way by one model API, and
  // the chat module, which speaks to providers, is where it belongs.
  { name: 'cache_control', needle: 'cache_control' },
];

export interface Axiom7Finding {
  readonly file: string;
  readonly line: number;
  readonly vendor: string;
  readonly text: string;
}

/** Every case-preserved occurrence of `needle` in `line`, matched case-insensitively. */
function findOccurrences(line: string, needle: string): string[] {
  const lower = line.toLowerCase();
  const occurrences: string[] = [];
  let index = lower.indexOf(needle);

  while (index !== -1) {
    occurrences.push(line.slice(index, index + needle.length));
    index = lower.indexOf(needle, index + 1);
  }

  return occurrences;
}

function matchesPattern(line: string, { needle, requireNonLowercase }: VendorPattern): boolean {
  const occurrences = findOccurrences(line, needle);

  if (!requireNonLowercase) {
    return occurrences.length > 0;
  }

  return occurrences.some((o) => o !== o.toLowerCase());
}

/** Scans one file's already-read content. Exported so the test can use a fixture, not a real file. */
export function scanFileContent(relPath: string, content: string): Axiom7Finding[] {
  const findings: Axiom7Finding[] = [];
  const lines = content.split('\n');

  for (let i = 0; i < lines.length; i++) {
    const line = lines[i]!;

    if (line.includes(ALLOW_MARKER)) {
      continue;
    }

    for (const pattern of VENDOR_PATTERNS) {
      if (matchesPattern(line, pattern)) {
        findings.push({ file: relPath, line: i + 1, vendor: pattern.name, text: line.trim() });
      }
    }
  }

  return findings;
}

function isScannedSourceFile(fileName: string): boolean {
  return fileName.endsWith('.ts')
    && !fileName.endsWith('.test.ts')
    && !fileName.endsWith('.spec.ts')
    && !fileName.endsWith('.fixtures.ts');
}

function collectSourceFiles(dir: string): string[] {
  const files: string[] = [];

  function walk(d: string): void {
    for (const entry of readdirSync(d, { withFileTypes: true })) {
      const full = join(d, entry.name);

      if (entry.isDirectory()) {
        walk(full);
        continue;
      }

      if (isScannedSourceFile(entry.name)) {
        files.push(full);
      }
    }
  }

  walk(dir);

  return files;
}

/** Walks the real tree. Exported so a caller other than the CLI entry point (e.g. a future check) can reuse it. */
export function runAxiom7Validation(root: string = ROOT): Axiom7Finding[] {
  const findings: Axiom7Finding[] = [];

  for (const dir of SCANNED_DIRS) {
    for (const file of collectSourceFiles(join(root, dir))) {
      const content = readFileSync(file, 'utf-8');
      findings.push(...scanFileContent(file.slice(root.length + 1), content));
    }
  }

  return findings;
}

if (import.meta.main) {
  const findings = runAxiom7Validation();

  if (findings.length > 0) {
    console.error('Axiom 7 violations found (vendor/product/integration name in core/runtime):\n');

    for (const f of findings) {
      console.error(`  ${f.file}:${f.line} — ${f.vendor}: ${f.text}`);
    }

    console.error(
      `\n${findings.length} violation(s). Move the leak to its owning package, or, for a `
      + `legitimate mention (e.g. documenting the axiom itself), silence it with an inline `
      + `\`${ALLOW_MARKER}\` marker on the same line.`,
    );
    process.exit(1);
  }

  console.log('No Axiom 7 violations found in packages/roke/src/core or packages/roke/src/runtime.');
}
