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

// Packs `packages/roke` into the tarball `npm publish` would upload and installs it the way a
// consumer would, importing every entry point under Node and Bun. `bun run validate` runs it
// after the build (`validate:node`).
// Usage: bun run scripts/pack.ts
import { execFileSync } from 'node:child_process';
import { cpSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

type Conditions = Record<string, string>;

export interface PackageManifest {
  name: string;
  version: string;
  private?: boolean;
  files: string[];
  exports: Record<string, Conditions>;
  scripts?: Record<string, string>;
  devDependencies?: Record<string, string>;
  [field: string]: unknown;
}

const DEV_ONLY_CONDITION = 'localdev';

function withoutDevCondition(conditions: Conditions): Conditions {
  return Object.fromEntries(Object.entries(conditions).filter(([condition]) => condition !== DEV_ONLY_CONDITION));
}

// The manifest a consumer installs: the given version, no `private` guard, no workspace-only
// scripts or devDependencies, and no `localdev` condition pointing at a `src/` that does not ship.
export function publishManifest(source: PackageManifest, version: string): PackageManifest {
  const manifest: PackageManifest = { ...source, version };
  delete manifest.private;
  delete manifest.scripts;
  delete manifest.devDependencies;
  manifest.exports = Object.fromEntries(Object.entries(source.exports).map(([path, conditions]) => [path, withoutDevCondition(conditions)]));

  return manifest;
}

export function run(command: string, args: string[], cwd: string): string {
  return execFileSync(command, args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] });
}

export function step(message: string): void {
  console.log(`\n▸ ${message}`);
}

export function pack(packageDir: string, version: string, stage: string, outDir: string): string {
  step(`Packing roke@${version}`);
  const source = JSON.parse(readFileSync(join(packageDir, 'package.json'), 'utf8')) as PackageManifest;
  const manifest = publishManifest(source, version);

  for (const entry of manifest.files) {
    cpSync(join(packageDir, entry), join(stage, entry), { recursive: true });
  }

  writeFileSync(join(stage, 'package.json'), `${JSON.stringify(manifest, null, 2)}\n`);
  mkdirSync(outDir, { recursive: true });
  const [packed] = JSON.parse(run('npm', ['pack', '--json', '--pack-destination', outDir], stage)) as { filename: string }[];

  return join(outDir, packed.filename);
}

function exportSpecifiers(manifest: PackageManifest): string[] {
  return Object.keys(manifest.exports).map((path) => (path === '.' ? manifest.name : `${manifest.name}/${path.slice(2)}`));
}

// Installs the tarball the way a consumer would and imports every entry point by package name.
export function verifyInstall(tarball: string, consumer: string): void {
  step('Installing the tarball into an empty project');
  writeFileSync(join(consumer, 'package.json'), '{ "name": "roke-pack-check", "private": true, "type": "module" }\n');
  run('npm', ['install', '--ignore-scripts', '--prefer-offline', '--no-audit', '--no-fund', tarball], consumer);
  const installed = join(consumer, 'node_modules', '@expediagroup', 'roke');
  const maps = readdirSync(installed, { recursive: true, encoding: 'utf8' }).filter((path) => path.endsWith('.map'));

  if (maps.length > 0) {
    throw new Error(`The tarball ships source maps, which point into a src/ it does not ship: ${maps.join(', ')}`);
  }

  const manifest = JSON.parse(readFileSync(join(installed, 'package.json'), 'utf8')) as PackageManifest;
  const specifiers = exportSpecifiers(manifest);
  const imports = specifiers.map((specifier) => `await import('${specifier}');`).join(' ');
  const requires = specifiers.map((specifier) => `require('${specifier}');`).join(' ');
  writeFileSync(join(consumer, 'check.mjs'), `${imports}\nconsole.log('ok');\n`);
  writeFileSync(join(consumer, 'check.cjs'), `${requires}\nconsole.log('ok');\n`);

  for (const runtime of ['node', 'bun']) {
    run(runtime, ['check.mjs'], consumer);
    run(runtime, ['check.cjs'], consumer);
    console.log(`  ${runtime}: imported and required ${specifiers.join(', ')}`);
  }
}

function main(): void {
  const packageDir = resolve(import.meta.dir, '..', 'packages', 'roke');
  const { version } = JSON.parse(readFileSync(join(packageDir, 'package.json'), 'utf8')) as PackageManifest;
  const scratch = mkdtempSync(join(tmpdir(), 'roke-pack-'));
  const stage = join(scratch, 'stage');
  const consumer = join(scratch, 'consumer');
  mkdirSync(stage);
  mkdirSync(consumer);

  try {
    verifyInstall(pack(packageDir, version, stage, scratch), consumer);
  }
  finally {
    rmSync(scratch, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  main();
}
