// Builds a package: ESM via Bun, declarations via tsc. Test files and fixtures never ship.
// Usage: bun run scripts/build.ts <package-dir>
import { Glob } from 'bun';
import { execSync } from 'node:child_process';
import { existsSync, readFileSync, rmSync } from 'node:fs';
import { join, relative, resolve } from 'node:path';

const pkgDir = process.argv[2];

if (!pkgDir) {
  console.error('Usage: bun run scripts/build.ts <package-dir>');
  process.exit(1);
}

const root = resolve(pkgDir);
const srcDir = join(root, 'src');
const distDir = join(root, 'dist');
// The package's own tsc: under the isolated linker only a package that declares typescript has one.
const tsc = join(root, 'node_modules', '.bin', 'tsc');

if (!existsSync(srcDir)) {
  console.error(`No src/ directory in ${root}`);
  process.exit(1);
}

function ships(file: string): boolean {
  return !file.endsWith('.test.ts') && !file.endsWith('.spec.ts') && !file.endsWith('.fixtures.ts');
}

const entrypoints: string[] = [];

for await (const file of new Glob('**/*.ts').scan({ cwd: srcDir, absolute: true })) {
  if (ships(file)) {
    entrypoints.push(file);
  }
}

if (entrypoints.length === 0) {
  console.error(`No entrypoints in ${srcDir}`);
  process.exit(1);
}

// By content, not by name: a shipped file that reaches a test runner or a non-shipping file ships test code.
function shipsTestCode(specifier: string): boolean {
  return specifier === 'bun:test' || specifier === 'node:test' || /\.(fixtures|test|spec)\.js$/.test(specifier);
}

const transpiler = new Bun.Transpiler({ loader: 'ts' });
const refused: string[] = [];

for (const file of entrypoints) {
  for (const { path } of transpiler.scanImports(readFileSync(file, 'utf8'))) {
    if (shipsTestCode(path)) {
      refused.push(`${relative(root, file)} imports '${path}'`);
    }
  }
}

if (refused.length > 0) {
  console.error(`Shipped files may not import a test runner or a non-shipping file:\n  ${refused.join('\n  ')}`);
  process.exit(1);
}

if (!existsSync(tsc)) {
  console.error(`No tsc in ${relative(process.cwd(), tsc)}: declare typescript in the package's devDependencies`);
  process.exit(1);
}

rmSync(distDir, { recursive: true, force: true });

const esm = await Bun.build({ entrypoints, outdir: distDir, target: 'node', format: 'esm', splitting: true, root: srcDir, external: ['*'] });

if (!esm.success) {
  for (const log of esm.logs) {
    console.error(log);
  }

  process.exit(1);
}

execSync(`${tsc} --build --emitDeclarationOnly --force`, { cwd: root, stdio: 'inherit' });
