// `bun run example <name>`: finds examples/<name>/package.json with a `start` script, loads
// .env.local from the repo root when present, and refuses to start an example that needs
// credentials without it.
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';

const root = resolve(import.meta.dir, '..');
const examplesDir = resolve(root, 'examples');
const envFile = resolve(root, '.env.local');

interface RunnableExample {
  name: string;
  description: string;
  needsCreds: boolean;
}

interface ExampleManifest {
  scripts?: Record<string, string>;
  description?: string;
  needsCreds?: boolean;
}

function readManifest(name: string): ExampleManifest | undefined {
  const path = resolve(examplesDir, name, 'package.json');

  if (!existsSync(path)) {
    return undefined;
  }

  return JSON.parse(readFileSync(path, 'utf8')) as ExampleManifest;
}

function discover(): RunnableExample[] {
  return readdirSync(examplesDir, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .flatMap((entry) => {
      const manifest = readManifest(entry.name);

      if (!manifest?.scripts?.start) {
        return [];
      }

      return [{ name: entry.name, description: manifest.description ?? '', needsCreds: manifest.needsCreds ?? true }];
    });
}

export const BUILD_ARGS: readonly string[] = ['bun', 'run', 'build', '--output-logs=errors-only'];

export function startArgs(envPath: string | undefined, exampleArgs: readonly string[]): string[] {
  const args = ['bun', 'run'];

  if (envPath !== undefined) {
    args.push('--env-file', envPath);
  }

  args.push('start', ...exampleArgs);
  return args;
}

async function main(): Promise<void> {
  const runnable = discover();
  const name = process.argv[2];

  if (!name) {
    console.log('Usage: bun run example <name> [arguments...]\n\nRunnable examples:\n');
    const width = Math.max(...runnable.map((example) => example.name.length));

    for (const example of runnable) {
      console.log(`  ${example.name.padEnd(width + 2)}${example.description}`);
    }

    process.exit(0);
  }

  const example = runnable.find((candidate) => candidate.name === name);

  if (!example) {
    console.error(`Unknown example: ${name}\n\nAvailable examples:`);

    for (const candidate of runnable) {
      console.error(`  ${candidate.name}`);
    }

    process.exit(1);
  }

  const hasEnvFile = existsSync(envFile);

  if (example.needsCreds && !hasEnvFile) {
    console.error('No .env.local found. Create one first:\n\n  cp .env.example .env.local\n\nThen fill in the credentials it lists.');
    process.exit(1);
  }

  // An example runs without the localdev condition, so it resolves roke to dist, which must be current.
  const build = Bun.spawn([...BUILD_ARGS], { cwd: root, stdio: ['inherit', 'inherit', 'inherit'] });
  const built = await build.exited;

  if (built !== 0) {
    process.exit(built);
  }

  const args = startArgs(hasEnvFile ? envFile : undefined, process.argv.slice(3));
  const proc = Bun.spawn(args, { cwd: resolve(examplesDir, name), stdio: ['inherit', 'inherit', 'inherit'] });

  process.exit(await proc.exited);
}

if (import.meta.main) {
  await main();
}
