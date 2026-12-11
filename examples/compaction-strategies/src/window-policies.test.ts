import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { ChatProvider, EntryId, JsonObject, Message, SpineEntry, WindowAsk, WindowBudget } from '@expediagroup/roke';
import { chatModel, createExecutable, memoryStore, openHarness, transcript, validateMessageStructure } from '@expediagroup/roke';
import { chatProcess } from 'shared/process';
import { drain } from 'shared/turn';
import { recentExchanges, recentWithinBudget, relevantTo } from './window-policies.js';

function user(text: string): Message {
  return { role: 'user', content: [{ type: 'text', text }] };
}

function assistant(text: string): Message {
  return { role: 'assistant', content: [{ type: 'text', text }] };
}

function call(toolUseId: string): Message {
  return { role: 'assistant', content: [{ type: 'tool_use', toolUseId, name: 'notes', input: {} }] };
}

function result(toolUseId: string, text: string): Message {
  return { role: 'user', content: [{ type: 'tool_result', toolUseId, status: 'success', content: [{ type: 'text', text }] }] };
}

const spine: Message[] = [
  user('Tell me about Lisbon.'), call('t1'), result('t1', 'notes on lisbon'), assistant('Lisbon is lovely.'),
  user('Tell me about Porto.'), call('t2'), result('t2', 'notes on porto'), assistant('Porto too.'),
  user('Which lisbon notes did we read?'),
];

function entryOf(message: Message, i: number): SpineEntry {
  const block = message.content[0]!;
  const calls = message.content.flatMap((b) => (b.type === 'tool_use' ? [b] : []));
  const kind = message.role === 'user' ? (block.type === 'tool_result' ? 'answer' : 'opening') : 'decision';

  return {
    id: `m${i}`,
    seq: i + 1,
    kind,
    op: kind === 'decision' ? (calls.length > 0 ? 'act' : 'finish') : undefined,
    actions: kind === 'decision' ? calls.map((call) => ({ id: call.toolUseId, name: call.name, input: call.input as JsonObject })) : undefined,
    text: kind === 'decision' && calls.length === 0 ? (block as { text: string }).text : undefined,
    structured: undefined,
    body: undefined,
    actionId: block.type === 'tool_result' ? block.toolUseId : undefined,
    status: block.type === 'tool_result' ? block.status : undefined,
    output: block.type === 'tool_result' ? (block.content[0] as { text: string }).text : undefined,
    cut: undefined,
    input: kind === 'opening' ? (block as { text: string }).text : undefined,
    requestId: undefined,
    steer: undefined,
    resume: undefined,
  };
}

const entries = spine.map(entryOf);

function ask(search: WindowAsk['search'] = async () => []): WindowAsk {
  return { state: transcript.init({ kind: 'request', input: 'lisbon notes' }), executables: [], listedExecutables: [], data: [], iteration: 1, spine: () => entries, search };
}

const ctx = { executionId: 'e' };

/** A selection's ids in spine order, the order the composition sends it in. */
async function ids(selection: Iterable<SpineEntry> | Promise<Iterable<SpineEntry>>): Promise<EntryId[]> {
  const chosen = new Set(await selection);

  return entries.filter((entry) => chosen.has(entry)).map((entry) => entry.id);
}

describe('recentExchanges', () => {
  test('keeps the dialogue and only the last n tool exchanges', async () => {
    expect(await ids(recentExchanges(1)(ask(), ctx))).toEqual(['m0', 'm3', 'm4', 'm5', 'm6', 'm7', 'm8']);
  });

  test('refuses a negative count', () => {
    expect(() => recentExchanges(-1)).toThrow('recentExchanges(n) must be a non-negative integer');
  });
});

describe('relevantTo', () => {
  test('adds the full-text hits for the request to the recent window', async () => {
    const policy = relevantTo({ recent: 0, matches: 1 });
    const selected = await ids(policy(ask(async () => [entries[2]!]), ctx));

    expect(selected).toEqual(['m0', 'm2', 'm3', 'm4', 'm7', 'm8']);
  });
});

/** One token an entry, and `remaining` to spend. */
function budget(remaining: number): WindowBudget {
  return { remaining, estimate: (handed) => [...handed].length };
}

describe('recentWithinBudget', () => {
  test('with room for the dialogue and one exchange, keeps the dialogue and the latest exchange', async () => {
    expect(await ids(recentWithinBudget()(ask(), ctx, budget(7)))).toEqual(['m0', 'm3', 'm4', 'm5', 'm6', 'm7', 'm8']);
  });

  test('when the dialogue alone is over, keeps the newest entries that fit and skips the rest', async () => {
    expect(await ids(recentWithinBudget()(ask(), ctx, budget(2)))).toEqual(['m7', 'm8']);
  });

  test('without a budget it throws, naming capacity', () => {
    expect(() => recentWithinBudget()(ask(), ctx)).toThrow('recentWithinBudget() needs chatModel({ capacity })');
  });

  test('through chatModel, every call it shapes under a small capacity is a valid one', async () => {
    const sent: Message[][] = [];
    const script: Array<string | 'call'> = ['call', 'Lisbon is lovely.', 'call', 'Porto too.', 'The lighthouse keeper.'];
    const provider: ChatProvider = chatProcess(async function* (params) {
      sent.push([...params.messages]);
      const step = script[sent.length - 1] ?? 'done';

      if (step === 'call') {
        const toolUseId = `t${sent.length}`;
        yield { type: 'content_block_start', contentType: 'tool_use', name: 'notes', toolUseId };
        yield { type: 'content_block_stop' };
        yield { type: 'message_stop', stopReason: 'tool_use' };

        return { message: { role: 'assistant', content: [{ type: 'tool_use', name: 'notes', toolUseId, input: { topic: 'x' } }] }, stopReason: 'tool_use' };
      }

      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: step }] }, stopReason: 'end_turn' };
    }, 'recording');
    const notes = createExecutable({ name: 'notes', kind: 'action', description: 'Notes.', schema: z.object({ topic: z.string() }), execute: () => 'notes on the topic' });
    const harness = await openHarness({ store: memoryStore(), model: chatModel({ provider, system: 'You are terse.', window: recentWithinBudget(), capacity: 200 }), executables: [notes] });
    const { session: { sessionId } } = await harness.log.create('agent', 'ada');

    for (const message of ['Tell me about Lisbon.', 'Tell me about Porto.', 'Which lisbon notes did we read?']) {
      await drain(harness.turn({ input: message, sessionId, ownerId: 'ada' }));
    }

    expect(sent).toHaveLength(5);
    expect(sent.map((messages) => validateMessageStructure(messages))).toEqual([[], [], [], [], []]);
    expect(sent[4]!.length).toBeLessThan(9);
    await harness.close();
  });
});
