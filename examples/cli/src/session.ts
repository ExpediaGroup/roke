// One session over a harness: open it (new or resumed), read its history from the log, and run a
// turn as a stream of display items. No terminal here; the view renders what this yields.
import { z } from 'zod';
import { chatModel, createExecutable, createTurnAnswer, messagesOf, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import type { Harness, TurnOutcome, TurnResult, ChatProvider, ChatDetail, Executable, Message, RuntimeEvent, SqliteStore } from '@expediagroup/roke';
import { COUNT_WORDS } from './model.js';

const AGENT_ID = 'cli';
const OWNER_ID = 'local';
const SYSTEM = 'You are a helpful assistant in a terminal. Answer clearly and briefly.';

export type DisplayItem =
  | { readonly kind: 'text'; readonly text: string }
  | { readonly kind: 'tool-call'; readonly id: string; readonly name: string; readonly input: unknown }
  /** `output` is the tool's result as text, or its error's message when `ok` is false. */
  | { readonly kind: 'tool-result'; readonly id: string; readonly name: string; readonly ok: boolean; readonly output: string; readonly ms: number }
  | { readonly kind: 'turn-end'; readonly outcome: TurnOutcome; readonly error?: string; readonly stats: TurnStats }
  /** Every stream event, as `describeEvent` puts it, with its type and time; the view shows these in its event pane. */
  | { readonly kind: 'event'; readonly line: string; readonly type: RuntimeEvent['type']; readonly at: number };

export interface TurnStats {
  /** Model calls the turn made. */
  readonly steps: number;
  readonly ms: number;
  /** Absent when the model reported no usage. */
  readonly tokens?: number;
}

export interface HistoryMessage {
  readonly role: 'user' | 'assistant';
  readonly text: string;
}

export interface CliSession {
  readonly sessionId: string;
  readonly history: readonly HistoryMessage[];
  send(text: string): AsyncGenerator<DisplayItem>;
  close(): Promise<void>;
}

export interface OpenOptions {
  readonly dir: string;
  readonly provider: ChatProvider<ChatDetail>;
  /** Unset: a new session. */
  readonly resume?: string;
}

export type Opened =
  | { readonly kind: 'opened'; readonly session: CliSession }
  | { readonly kind: 'not-found'; readonly sessionId: string };

function countWordsTool(): Executable {
  return createExecutable({
    name: COUNT_WORDS,
    kind: 'action',
    description: 'Count the words in a text.',
    schema: z.object({ text: z.string() }),
    execute: ({ text }) => `${text.split(/\s+/).filter((word) => word.length > 0).length} words`,
  });
}

function blockText(message: Message): string {
  return message.content
    .map((block) => {
      if (block.type === 'text') {
        return block.text;
      }

      if (block.type === 'tool_use') {
        return `[${block.name}]`;
      }

      return '';
    })
    .join('');
}

function historyOf(messages: readonly Message[]): HistoryMessage[] {
  return messages
    .map((message) => ({ role: message.role, text: blockText(message) }))
    .filter((message) => message.text.length > 0);
}

function inputOf(input: unknown): string {
  return input === undefined ? '' : JSON.stringify(input);
}

/** The one line `--events` prints for a stream event. */
export function describeEvent(event: RuntimeEvent): string {
  const { kind, name } = event.producer;
  const head = `${kind}:${name} ${event.type}`;

  switch (event.type) {
    case 'execution.started':
      return kind === 'action' ? `${head} ${inputOf(event.input)}` : head;
    case 'execution.partial':
      return `${head} ${JSON.stringify(event.value)}`;
    case 'execution.progress':
      return `${head} ${event.message}`;
    case 'execution.completed':
      return kind === 'turn' ? `${head} (turn end)` : head;
    case 'execution.failed':
      return `${head} ${event.error.code}: ${event.error.message}`;
    case 'control.warning':
      return `${head} ${event.guardName}: ${event.message}`;
    case 'control.terminated':
      return `${head} ${event.guardName}: ${event.error.code}`;
    case 'control.suspended':
      return `${head} ${event.reason}`;
  }
}

function textOf(value: unknown): string {
  return typeof value === 'string' ? value : JSON.stringify(value);
}

function toolItemOf(event: RuntimeEvent, startedAt: Map<string, number>): DisplayItem | undefined {
  if (event.producer.kind !== 'action') {
    return undefined;
  }

  const id = event.executionId;
  const name = event.producer.name;

  if (event.type === 'execution.started') {
    startedAt.set(id, event.timestamp);

    return { kind: 'tool-call', id, name, input: event.input };
  }

  const ms = event.timestamp - (startedAt.get(id) ?? event.timestamp);

  if (event.type === 'execution.completed') {
    return { kind: 'tool-result', id, name, ok: true, output: textOf(event.result), ms };
  }

  if (event.type === 'execution.failed') {
    return { kind: 'tool-result', id, name, ok: false, output: event.error.message, ms };
  }

  return undefined;
}

function statsOf(result: TurnResult): TurnStats {
  const { iterations, elapsedMs, tokenUsage } = result.metadata;

  return { steps: iterations, ms: elapsedMs, ...(tokenUsage === undefined || tokenUsage.totalTokens === 0 ? {} : { tokens: tokenUsage.totalTokens }) };
}

/**
 * The turn's result says only that the model call failed; the model's own failed event says why
 * (a refused connection, the server's 404), which is what a person testing a model needs to see.
 */
function errorOf(result: TurnResult, cause: string | undefined): string | undefined {
  if (result.error === undefined) {
    return undefined;
  }

  return cause === undefined ? result.error.message : `${result.error.message}: ${cause}`;
}

async function* turnItems(harness: Harness<SqliteStore>, sessionId: string, text: string): AsyncGenerator<DisplayItem> {
  const turn = harness.turn({ input: text, sessionId });
  const answer = createTurnAnswer();
  const startedAt = new Map<string, number>();
  let cause: string | undefined;

  for await (const event of turn.events) {
    yield { kind: 'event', line: describeEvent(event), type: event.type, at: event.timestamp };

    if (event.type === 'execution.failed' && event.producer.kind === 'model') {
      cause = event.error.message;
    }

    const delta = answer.observe(event).delta;

    if (delta?.kind === 'text') {
      yield { kind: 'text', text: delta.value };
      continue;
    }

    const tool = toolItemOf(event, startedAt);

    if (tool) {
      yield tool;
    }
  }

  const result = await turn.result;

  const error = errorOf(result, cause);

  yield { kind: 'turn-end', outcome: result.outcome, stats: statsOf(result), ...(error === undefined ? {} : { error }) };
}

export async function openSession(options: OpenOptions): Promise<Opened> {
  const harness = await openHarness({
    store: sqliteStore({ dir: options.dir }),
    model: chatModel({ provider: options.provider, system: systemPrompt(SYSTEM) }),
    executables: [countWordsTool()],
    defaultHarnessId: AGENT_ID,
    loopConfig: { budget: { maxIterations: 10, maxDurationMs: 120_000 } },
  });
  const existing = options.resume === undefined ? undefined : await harness.log.get(options.resume);

  if (options.resume !== undefined && existing === undefined) {
    await harness.close();

    return { kind: 'not-found', sessionId: options.resume };
  }

  const data = existing ?? (await harness.log.create(AGENT_ID, OWNER_ID)).session;
  const sessionId = data.sessionId;

  return {
    kind: 'opened',
    session: {
      sessionId,
      history: historyOf(messagesOf(data.spine)),
      send(text) {
        return turnItems(harness, sessionId, text);
      },
      async close() {
        await harness.close();
      },
    },
  };
}
