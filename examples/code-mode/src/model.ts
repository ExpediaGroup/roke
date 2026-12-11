// Durable Code Mode built on Roke's non-chat Model + durable branch primitives.
// Each `await tools.<name>(args)` in a model-authored JS script yields a Roke ActDecision,
// and `evolve` replays recorded answers from the spine in order without re-running completed tools.
// No bespoke journal is needed: the session log IS the journal.
import vm from 'node:vm';
import { z } from 'zod';
import { asModel, memoryStore, openHarness } from '@expediagroup/roke';
import type { Executable, ExecutableSpec, JsonObject, JsonValue, Model, OnConfig } from '@expediagroup/roke';

const DEFAULT_SEED = 1;
const DEFAULT_TIMEOUT_MS = 5_000;
const VIRTUAL_EPOCH_MS = 1_700_000_000_000;

export const codeModeInputSchema = z.object({
  code: z.string().min(1),
  seed: z.number().int().optional(),
});

export type CodeModeInput = z.infer<typeof codeModeInputSchema>;

export type CodeModeDetail =
  | { readonly phase: 'act'; readonly step: number; readonly calls: number }
  | { readonly phase: 'done'; readonly steps: number; readonly logs: number }
  | { readonly phase: 'diverged'; readonly step: number; readonly error: string }
  | { readonly phase: 'error'; readonly steps: number; readonly logs: number; readonly error: string };

export interface CodeModeOptions {
  /** Timeout for synchronous script execution per replay step. */
  readonly timeoutMs?: number;
}

interface RecordedCall {
  readonly id: string;
  readonly name: string;
  readonly input: JsonObject;
  readonly answered: boolean;
  readonly status: 'success' | 'error';
  readonly output: JsonValue | undefined;
}

export interface ScriptState {
  readonly code: string | undefined;
  readonly seed: number;
  readonly calls: readonly RecordedCall[];
}

interface CallSignature {
  readonly name: string;
  readonly input: JsonObject;
}

type StepOutcome =
  | { readonly kind: 'yield'; readonly actions: readonly { readonly name: string; readonly input: JsonObject }[] }
  | { readonly kind: 'diverged'; readonly step: number; readonly expected: CallSignature; readonly actual: CallSignature }
  | { readonly kind: 'done'; readonly value: unknown }
  | { readonly kind: 'error'; readonly message: string };

function initialState(): ScriptState {
  return {
    code: undefined,
    seed: DEFAULT_SEED,
    calls: [],
  };
}

/** Deterministic PRNG (mulberry32) so scripts using `Math.random()` replay identically. */
function seededRandom(seed: number): () => number {
  let state = seed >>> 0;

  return function next(): number {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4_294_967_296;
  };
}

/** Deterministic Date constructor pinned to a virtual instant derived from `seed`. */
function createVirtualDate(epochMs: number): DateConstructor {
  const RealDate = Date;

  function VirtualDate(this: unknown, ...args: unknown[]): Date | string {
    if (!(this instanceof VirtualDate)) {
      return new RealDate(epochMs).toString();
    }

    if (args.length === 0) {
      return new RealDate(epochMs);
    }

    return Reflect.construct(RealDate, args, RealDate) as Date;
  }

  VirtualDate.now = function now(): number {
    return epochMs;
  };

  VirtualDate.parse = RealDate.parse;
  VirtualDate.UTC = RealDate.UTC;
  VirtualDate.prototype = RealDate.prototype;

  return VirtualDate as unknown as DateConstructor;
}

/** Canonical JSON string with sorted object keys for deterministic replay comparison. */
function canonicalJson(value: JsonValue): string {
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value);
  }

  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalJson(item)).join(',')}]`;
  }

  const keys = Object.keys(value).sort();
  const pairs = keys
    .filter((key) => value[key] !== undefined)
    .map((key) => `${JSON.stringify(key)}:${canonicalJson(value[key] as JsonValue)}`);

  return `{${pairs.join(',')}}`;
}

function normalizeArgs(raw: unknown): JsonObject {
  if (raw === undefined) {
    return {};
  }

  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    throw new TypeError('Tool arguments must be a plain JSON object.');
  }

  const roundTripped = JSON.parse(JSON.stringify(raw)) as unknown;

  if (typeof roundTripped !== 'object' || roundTripped === null || Array.isArray(roundTripped)) {
    throw new TypeError('Tool arguments must serialize to a JSON object.');
  }

  return roundTripped as JsonObject;
}

function cloneJson(value: JsonValue | undefined): JsonValue | undefined {
  if (value === undefined) {
    return undefined;
  }

  return JSON.parse(JSON.stringify(value)) as JsonValue;
}

function errorFromOutput(output: JsonValue | undefined): Error {
  if (typeof output === 'string') {
    return new Error(output);
  }

  if (typeof output === 'object' && output !== null && !Array.isArray(output) && typeof output.message === 'string') {
    const err = new Error(output.message);

    if (typeof output.code === 'string') {
      (err as Error & { code?: string }).code = output.code;
    }

    return err;
  }

  return new Error(output === undefined ? 'Tool call failed.' : JSON.stringify(output));
}

function formatLogArg(value: unknown): string {
  if (typeof value === 'string') {
    return value;
  }

  try {
    return JSON.stringify(value);
  }
  catch {
    return String(value);
  }
}

function formatResult(value: unknown, logs: readonly string[]): string {
  const sections: string[] = [];

  if (logs.length > 0) {
    sections.push(`Logs:\n${logs.join('\n')}`);
  }

  if (value !== undefined) {
    const rendered = typeof value === 'string' ? value : formatLogArg(value);
    sections.push(rendered);
  }

  return sections.length > 0 ? sections.join('\n\n') : 'Script completed with no output.';
}

function formatError(message: string, logs: readonly string[], calls: readonly RecordedCall[]): string {
  const lines = [`Script error: ${message}`];

  if (calls.length > 0) {
    const summary = calls.map((call, idx) => `${idx + 1}. ${call.name} (${call.status})`).join(', ');
    lines.push(`Completed calls before error: ${summary}`);
  }

  if (logs.length > 0) {
    lines.push(`Logs:\n${logs.join('\n')}`);
  }

  return lines.join('\n');
}

function runScriptStep(
  code: string,
  seed: number,
  executables: readonly ExecutableSpec[],
  calls: readonly RecordedCall[],
  timeoutMs: number,
): Promise<{ readonly outcome: StepOutcome; readonly logs: readonly string[]; readonly cursor: number }> {
  const logs: string[] = [];
  let cursor = 0;
  let settled = false;
  let flushScheduled = false;
  const pendingYields: { readonly name: string; readonly input: JsonObject }[] = [];

  let resolveStep!: (outcome: StepOutcome) => void;
  const stepReady = new Promise<StepOutcome>((resolve) => {
    resolveStep = resolve;
  });

  function finishStep(outcome: StepOutcome): void {
    if (settled) {
      return;
    }

    settled = true;
    resolveStep(outcome);
  }

  const tools: Record<string, (args?: unknown) => Promise<unknown>> = Object.create(null) as Record<string, (args?: unknown) => Promise<unknown>>;

  for (const spec of executables) {
    tools[spec.name] = function invokeTool(rawArgs?: unknown): Promise<unknown> {
      const input = normalizeArgs(rawArgs);

      if (cursor < calls.length) {
        const step = cursor;
        const recorded = calls[cursor]!;
        cursor += 1;

        if (recorded.name !== spec.name || canonicalJson(recorded.input) !== canonicalJson(input)) {
          finishStep({
            kind: 'diverged',
            step,
            expected: { name: recorded.name, input: recorded.input },
            actual: { name: spec.name, input },
          });
          // Never settle so the script cannot catch or proceed past a divergence.
          return new Promise(() => { });
        }

        if (recorded.status === 'error') {
          return Promise.reject(errorFromOutput(recorded.output));
        }

        return Promise.resolve(cloneJson(recorded.output));
      }

      // New unrecorded call: batch every call issued in this synchronous turn (e.g. Promise.all)
      // and return a never-settling promise so `try / catch` in the script never catches a yield.
      pendingYields.push({ name: spec.name, input });

      if (!flushScheduled) {
        flushScheduled = true;
        queueMicrotask(() => {
          finishStep({ kind: 'yield', actions: pendingYields });
        });
      }

      return new Promise(() => { });
    };
  }

  Object.freeze(tools);

  const deterministicMath = Object.create(Math) as typeof Math;
  deterministicMath.random = seededRandom(seed);

  const captureLog = function captureLog(...args: unknown[]): void {
    logs.push(args.map(formatLogArg).join(' '));
  };

  const sandboxConsole = Object.freeze({
    log: captureLog,
    info: captureLog,
    warn: captureLog,
    error: captureLog,
  });

  const context = vm.createContext({
    tools,
    console: sandboxConsole,
    Math: deterministicMath,
    Date: createVirtualDate(VIRTUAL_EPOCH_MS + seed),
    JSON,
    Object,
    Array,
    Map,
    Set,
    Promise,
    Error,
    TypeError,
    RangeError,
    Number,
    String,
    Boolean,
    RegExp,
    parseInt,
    parseFloat,
    isNaN,
    isFinite,
  });

  const wrapped = `(async () => {\n${code}\n})()`;

  let scriptPromise: Promise<unknown>;

  try {
    scriptPromise = vm.runInContext(wrapped, context, { timeout: timeoutMs }) as Promise<unknown>;
  }
  catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return Promise.resolve({ outcome: { kind: 'error', message }, logs, cursor });
  }

  const scriptDone: Promise<StepOutcome> = Promise.resolve(scriptPromise).then(
    (value): StepOutcome => ({ kind: 'done', value }),
    (err): StepOutcome => ({ kind: 'error', message: err instanceof Error ? err.message : String(err) }),
  );

  return Promise.race([stepReady, scriptDone]).then((outcome) => ({ outcome, logs, cursor }));
}

/**
 * A Roke `Model` that executes a deterministic JS script step-by-step.
 * Completed tool calls are replayed from the session spine; the next unrecorded call(s)
 * are yielded as a Roke `ActDecision`.
 */
export function codeModeModel(options: CodeModeOptions = {}): Model<CodeModeDetail, ScriptState> {
  const timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS;

  return asModel<CodeModeDetail, ScriptState>({
    input: codeModeInputSchema,
    init: initialState,
    evolve(state, entry) {
      if (entry.kind === 'opening' && entry.resume === undefined) {
        const parsed = entry.input as CodeModeInput;
        return {
          code: parsed.code,
          seed: parsed.seed ?? DEFAULT_SEED,
          calls: [],
        };
      }

      if (entry.kind === 'decision' && entry.op === 'act' && entry.actions !== undefined) {
        // Reserve slots in decision order so parallel answers replay in the script's call order.
        const added: RecordedCall[] = [];

        for (let i = 0; i < entry.actions.length; ++i) {
          const action = entry.actions[i]!;
          added.push({
            id: action.id,
            name: action.name,
            input: action.input,
            answered: false,
            status: 'error',
            output: undefined,
          });
        }

        return { ...state, calls: [...state.calls, ...added] };
      }

      if (entry.kind === 'answer' && entry.actionId !== undefined) {
        const idx = state.calls.findIndex((call) => call.id === entry.actionId);

        if (idx === -1) {
          return state;
        }

        const next = state.calls.slice();
        next[idx] = {
          ...next[idx]!,
          answered: true,
          status: entry.status ?? 'error',
          output: entry.output,
        };
        return { ...state, calls: next };
      }

      return state;
    },
    async *decide({ state, executables }) {
      if (state.code === undefined) {
        return { kind: 'finish', text: 'No script was provided.', detail: { phase: 'error', steps: 0, logs: 0, error: 'missing-code' } };
      }

      const answered = state.calls.filter((call) => call.answered);
      const { outcome, logs, cursor } = await runScriptStep(state.code, state.seed, executables, answered, timeoutMs);

      if (outcome.kind === 'yield') {
        yield { type: 'execution.progress', message: `script yielded ${outcome.actions.length} tool call(s) at step ${cursor}` };
        return {
          kind: 'act',
          actions: [...outcome.actions],
          detail: { phase: 'act', step: cursor, calls: outcome.actions.length },
        };
      }

      if (outcome.kind === 'diverged') {
        const message = `Non-deterministic replay at step ${outcome.step}: expected ${outcome.expected.name}(${canonicalJson(outcome.expected.input)}), got ${outcome.actual.name}(${canonicalJson(outcome.actual.input)}).`;
        return {
          kind: 'finish',
          text: message,
          detail: { phase: 'diverged', step: outcome.step, error: message },
        };
      }

      if (outcome.kind === 'error') {
        return {
          kind: 'finish',
          text: formatError(outcome.message, logs, state.calls),
          detail: { phase: 'error', steps: cursor, logs: logs.length, error: outcome.message },
        };
      }

      return {
        kind: 'finish',
        text: formatResult(outcome.value, logs),
        detail: { phase: 'done', steps: cursor, logs: logs.length },
      };
    },
  }, { id: 'code-mode:vm', name: 'code-mode' });
}

/** Compact catalog of callable `tools.<name>` functions to include in a parent prompt or tool description. */
export function formatToolsForPrompt(executables: readonly Executable[]): string {
  return executables
    .map((executable) => `- await tools.${executable.name}(args): ${executable.description}`)
    .join('\n');
}

export interface CodeModeExecutableOptions extends CodeModeOptions {
  readonly name?: string;
  readonly description?: string;
  readonly executables: readonly Executable[];
  readonly on?: OnConfig;
}

/**
 * Wraps `codeModeModel` as a durable sub-agent executable (`asExecutable`) for a parent agent.
 * The script runs in a branch of the parent's session log; only its final output returns to the parent.
 */
export async function createCodeModeExecutable(options: CodeModeExecutableOptions): Promise<Executable> {
  const name = options.name ?? 'run_code';
  const catalog = formatToolsForPrompt(options.executables);
  const description = options.description ?? `Run an async JavaScript snippet with access to:\n${catalog}\nReturn a value or use console.log().`;

  // The child's memoryStore is unused once invoked via `asExecutable`: Roke runs it as a branch
  // inside the parent's durable store.
  const runner = await openHarness({
    store: memoryStore(),
    model: codeModeModel({ timeoutMs: options.timeoutMs }),
    executables: [...options.executables],
    on: options.on,
  });

  return runner.asExecutable({
    name,
    description,
    schema: codeModeInputSchema,
    input: ({ code, seed }): JsonObject => (seed === undefined ? { code } : { code, seed }),
  });
}
