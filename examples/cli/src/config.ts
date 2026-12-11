// The command line and the environment, turned into one value. Only the entry point reads
// `process.argv` and `process.env`; it hands them here.
import { DEFAULT_OPENAI_BASE_URL, DEFAULT_OPENAI_MODEL } from 'models';

export type CliEnv = Readonly<Record<string, string | undefined>>;

/** Who serves a Responses model: OpenAI, or a server of your own that speaks the same API. */
export type ResponsesHost = 'openai' | 'local';

export type ModelChoice =
  | { readonly kind: 'scripted' }
  | { readonly kind: 'responses'; readonly host: ResponsesHost; readonly modelId: string; readonly baseUrl: string; readonly apiKey?: string };

export interface CliConfig {
  readonly dir: string;
  /** Unset: a new session. */
  readonly resume?: string;
  readonly events: boolean;
  readonly model: ModelChoice;
}

export type Parsed =
  | { readonly kind: 'run'; readonly config: CliConfig }
  | { readonly kind: 'help' }
  | { readonly kind: 'error'; readonly message: string };

export const DEFAULT_DIR = '.data/cli';
/** Ollama's OpenAI-compatible endpoint. */
export const DEFAULT_LOCAL_BASE_URL = 'http://localhost:11434/v1';

export const USAGE = `Usage: bun run example cli [options]

Talk to a Roke harness from the terminal. Sessions are kept in a local SQLite store.

Options:
  --dir <path>     where the store keeps its files (default ${DEFAULT_DIR})
  --resume <id>    continue a session; quitting prints its id
  --events         show each stream event beside the transcript
  --model <spec>   which model answers:
                     scripted          offline; echoes, and calls count_words on "count ..."
                     openai[:<id>]     OpenAI's Responses API; needs OPENAI_API_KEY
                                       (default id OPENAI_MODEL, else ${DEFAULT_OPENAI_MODEL})
                     local:<id>        any server that speaks the Responses API, no key, at
                                       LOCAL_BASE_URL (default ${DEFAULT_LOCAL_BASE_URL}, Ollama)
                   default: openai when OPENAI_API_KEY is set, scripted otherwise
  --base-url <url> the endpoint for openai or local, over OPENAI_BASE_URL / LOCAL_BASE_URL
  --help           print this message

Examples:
  bun run example cli --model local:qwen3:8b
  bun run example cli --model local:gpt-oss-120b --base-url http://my-box:8080/v1`;

// `bun run example cli -- --events` can hand the separator through.
const SEPARATOR = '--';
const VALUE_FLAGS = new Set(['--dir', '--resume', '--model', '--base-url']);

type ModelResult = { readonly kind: 'ok'; readonly model: ModelChoice } | { readonly kind: 'error'; readonly message: string };

function openai(modelId: string | undefined, baseUrl: string | undefined, env: CliEnv): ModelResult {
  if (!env.OPENAI_API_KEY) {
    return { kind: 'error', message: '--model openai needs OPENAI_API_KEY (in .env.local, or the environment)' };
  }

  return {
    kind: 'ok',
    model: {
      kind: 'responses',
      host: 'openai',
      apiKey: env.OPENAI_API_KEY,
      modelId: modelId || env.OPENAI_MODEL || DEFAULT_OPENAI_MODEL,
      baseUrl: baseUrl || env.OPENAI_BASE_URL || DEFAULT_OPENAI_BASE_URL,
    },
  };
}

function local(modelId: string | undefined, baseUrl: string | undefined, env: CliEnv): ModelResult {
  if (!modelId) {
    return { kind: 'error', message: '--model local needs a model id, as in local:qwen3:8b' };
  }

  return { kind: 'ok', model: { kind: 'responses', host: 'local', modelId, baseUrl: baseUrl || env.LOCAL_BASE_URL || DEFAULT_LOCAL_BASE_URL } };
}

/** `spec` is `scripted`, `openai[:<id>]` or `local:<id>`; an id may itself hold colons (Ollama's `qwen3:8b`). */
function chosenModel(spec: string | undefined, baseUrl: string | undefined, env: CliEnv): ModelResult {
  if (spec === undefined) {
    return env.OPENAI_API_KEY ? openai(undefined, baseUrl, env) : { kind: 'ok', model: { kind: 'scripted' } };
  }

  const colon = spec.indexOf(':');
  const name = colon === -1 ? spec : spec.slice(0, colon);
  const modelId = colon === -1 ? undefined : spec.slice(colon + 1);

  if (name === 'scripted' && modelId === undefined) {
    return { kind: 'ok', model: { kind: 'scripted' } };
  }

  if (name === 'openai') {
    return openai(modelId, baseUrl, env);
  }

  if (name === 'local') {
    return local(modelId, baseUrl, env);
  }

  return { kind: 'error', message: `Unknown model ${spec}: use scripted, openai[:<id>] or local:<id>` };
}

function isHttpUrl(value: string): boolean {
  const url = URL.parse(value);

  return url !== null && (url.protocol === 'http:' || url.protocol === 'https:');
}

function modelOf(spec: string | undefined, baseUrl: string | undefined, env: CliEnv): ModelResult {
  const chosen = chosenModel(spec, baseUrl, env);

  if (chosen.kind === 'error') {
    return chosen;
  }

  if (chosen.model.kind === 'scripted') {
    return baseUrl === undefined ? chosen : { kind: 'error', message: '--base-url needs --model openai[:<id>] or local:<id>' };
  }

  if (!isHttpUrl(chosen.model.baseUrl)) {
    return { kind: 'error', message: `Base URL ${chosen.model.baseUrl} is not an http(s) URL, as in ${DEFAULT_LOCAL_BASE_URL}` };
  }

  return chosen;
}

function valueAfter(argv: readonly string[], index: number): string | undefined {
  const value = argv[index + 1];

  if (value === undefined || value.startsWith('--')) {
    return undefined;
  }

  return value;
}

export function parseArgs(argv: readonly string[], env: CliEnv): Parsed {
  let dir = DEFAULT_DIR;
  let resume: string | undefined;
  let events = false;
  let spec: string | undefined;
  let baseUrl: string | undefined;

  for (let i = 0; i < argv.length; ++i) {
    const arg = argv[i]!;

    if (arg === SEPARATOR) {
      continue;
    }

    if (arg === '--help') {
      return { kind: 'help' };
    }

    if (arg === '--events') {
      events = true;
      continue;
    }

    if (!VALUE_FLAGS.has(arg)) {
      return { kind: 'error', message: `Unknown argument: ${arg}` };
    }

    const value = valueAfter(argv, i);

    if (value === undefined) {
      return { kind: 'error', message: `${arg} needs a value` };
    }

    if (arg === '--dir') {
      dir = value;
    }
    else if (arg === '--resume') {
      resume = value;
    }
    else if (arg === '--model') {
      spec = value;
    }
    else {
      baseUrl = value;
    }

    ++i;
  }

  const model = modelOf(spec, baseUrl, env);

  if (model.kind === 'error') {
    return model;
  }

  const config: CliConfig = { dir, events, model: model.model, ...(resume === undefined ? {} : { resume }) };

  return { kind: 'run', config };
}
