// A three-turn conversation on an in-memory log, for the window tests: two turns with a lookup
// each, then a question. The third turn's model call (`seen[4]`) is the one a window shapes.
import { z } from 'zod';
import type { RuntimeEvent, SpineEntry } from '../core/index.js';
import type { ContentBlock } from './content-block.js';
import type { Message } from './message.js';
import { createExecutable, createSpine } from '../runtime/index.js';
import type { SessionLog } from '../session/index.js';
import { memoryStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import type { HarnessConfig, Harness } from '../harness/index.js';
import { bodiesOf } from '../loop/test-helpers.fixtures.js';
import type { ToolCall } from '../loop/test-helpers.fixtures.js';
import { chatModel } from './chat-model.js';
import { SYSTEM, scriptedProvider } from './chat.fixtures.js';
import type { ChatCompactionOptions } from './compaction.js';
import type { TokenEstimator } from './token-estimator.js';
import type { MessageProjection, WindowPolicy, WindowShaping } from './window.js';

export const lookup = createExecutable({
  name: 'lookup',
  kind: 'action',
  description: 'Look up a topic.',
  schema: z.object({ topic: z.string() }),
  execute: (input) => `notes on ${input.topic}: the lighthouse keeper kept a log`,
});

export const TURNS: Array<string | ToolCall[]> = [
  [{ name: 'lookup', toolUseId: 't1', input: { topic: 'lisbon' } }],
  'Lisbon is lovely.',
  [{ name: 'lookup', toolUseId: 't2', input: { topic: 'porto' } }],
  'Porto too.',
  'The lighthouse keeper.',
];

export const MESSAGES = ['Tell me about Lisbon.', 'Tell me about Porto.', 'Which lisbon notes did we read?'];

export interface Run {
  harness: Harness;
  log: SessionLog;
  seen: Message[][];
  /** The last turn's events. */
  events: RuntimeEvent[];
  sessionId: string;
}

/** `capacity` is read only with a `window`, as `chatModel` takes it. */
export interface ConversationOptions extends Partial<Omit<HarnessConfig, 'store' | 'model'>> {
  window?: WindowPolicy;
  capacity?: number;
  compaction?: ChatCompactionOptions;
  estimateTokens?: TokenEstimator;
  project?: MessageProjection;
}

export async function runConversation(options: ConversationOptions = {}, messages: readonly string[] = MESSAGES): Promise<Run> {
  const seen: Message[][] = [];
  const { window, capacity, compaction, estimateTokens, project, ...overrides } = options;
  const chat = { provider: scriptedProvider(TURNS, seen), system: SYSTEM, compaction, estimateTokens, project };
  const harness = await openHarness({
    store: memoryStore(),
    model: window ? chatModel({ ...chat, window, capacity }) : chatModel(chat),
    executables: [lookup],
    ...overrides,
  });
  const { log } = harness;
  const sessionId = (await log.create('agent', 'u1')).session.sessionId;
  const events: RuntimeEvent[] = [];

  for (const message of messages) {
    events.length = 0;

    for await (const event of harness.turn({ input: message, sessionId, ownerId: 'u1' }).events) {
      events.push(event);
    }
  }

  return { harness, log, seen, events, sessionId };
}

export function windowEvents(events: RuntimeEvent[]): Array<{ message: string; details: Record<string, unknown> }> {
  return events.flatMap((event) => (event.type === 'execution.progress' && event.message.startsWith('window') ? [{ message: event.message, details: event.details as Record<string, unknown> }] : []));
}

/** Text blocks and tool-result text, joined, so a transcript reads as a list of strings. */
export function text(message: Message): string {
  return message.content.flatMap((block) => {
    if (block.type === 'text') {
      return [block.text];
    }

    return block.type === 'tool_result' ? block.content.flatMap((item) => (item.type === 'text' ? [item.text] : [])) : [];
  }).join('');
}

export function holds(message: { readonly content: readonly ContentBlock[] }, type: 'tool_use' | 'tool_result', toolUseId: string): boolean {
  return message.content.some((block) => block.type === type && block.toolUseId === toolUseId);
}

/** No projection and no capacity: `projectWindow` as a chat model with neither calls it. */
export const UNSHAPED: WindowShaping = { project: (messages) => messages };

/** `turns` plain exchanges: twice as many entries. */
export function dialogue(turns: number): readonly SpineEntry[] {
  const spine = createSpine();

  for (let i = 0; i < turns; ++i) {
    spine.append({ kind: 'entry', entry: 'opening', requestId: `r${i}`, input: `q${i}` });
    spine.append(bodiesOf({ role: 'assistant', content: [{ type: 'text', text: `a${i}` }] })[0]!);
  }

  return spine.entries;
}
