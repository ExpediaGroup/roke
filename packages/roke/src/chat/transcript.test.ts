import { describe, expect, test } from 'bun:test';
import type { Answer, JsonValue, SpineEntry, TurnOpening } from '../core/index.js';
import type { ContentBlock, ToolResultBlock, ToolUseBlock, ToolResultContent } from './content-block.js';
import type { Message } from './message.js';
import { createSpine } from '../runtime/index.js';
import type { EntryBody } from '../runtime/index.js';
import { chatSummaryOf } from './chat.fixtures.js';
import { messagesBuiltDuring } from '../runtime/session-fold.fixtures.js';
import { foldModelState } from '../loop/model-call.js';
import { chatContent } from './chat-content.js';
import { chatIndex, messageOf, messagesOf, transcript } from './transcript.js';

const REQUEST: TurnOpening = { kind: 'request', input: null };

const TEXT = (text: string): ContentBlock => ({ type: 'text', text });

const ITEM = (text: string): ToolResultContent => ({ type: 'text', text });

function opening(text: string): EntryBody {
  return { kind: 'entry', entry: 'opening', input: text };
}

function finish(text: string): EntryBody {
  return { kind: 'entry', entry: 'decision', op: 'finish', text };
}

function act(...toolUseIds: string[]): EntryBody {
  return { kind: 'entry', entry: 'decision', op: 'act', actions: toolUseIds.map((id) => ({ id, name: 'lookup', input: {} })) };
}

function answer(actionId: string): EntryBody {
  return { kind: 'entry', entry: 'answer', actionId, status: 'success', output: `result ${actionId}` };
}

function entriesOf(...bodies: EntryBody[]): SpineEntry[] {
  const spine = createSpine();

  for (const body of bodies) {
    spine.append(body);
  }

  return [...spine.entries];
}

function shape(messages: readonly Message[]): Array<[string, string[]]> {
  return messages.map((message) => [message.role, message.content.map((block) => block.type)]);
}

describe('the transcript model', () => {
  test('consecutive answers join into one user message', () => {
    const messages = messagesOf(entriesOf(opening('go'), act('t1', 't2'), answer('t1'), answer('t2')));

    expect(shape(messages)).toEqual([['user', ['text']], ['assistant', ['tool_use', 'tool_use']], ['user', ['tool_result', 'tool_result']]]);
  });

  test('an opening right after an answer joins it', () => {
    const messages = messagesOf(entriesOf(opening('go'), act('t1'), answer('t1'), opening('and copy Ana')));

    expect(shape(messages)).toEqual([['user', ['text']], ['assistant', ['tool_use']], ['user', ['tool_result', 'text']]]);
  });

  test('an opening after a decision does not join it', () => {
    const messages = messagesOf(entriesOf(opening('go'), finish('done'), opening('again')));

    expect(shape(messages)).toEqual([['user', ['text']], ['assistant', ['text']], ['user', ['text']]]);
  });

  test('an entry with no content sends nothing and does not reset the join', () => {
    const [first, call, one, two] = entriesOf(opening('go'), act('t1', 't2'), answer('t1'), answer('t2'));
    const empty: SpineEntry = { ...two!, kind: 'opening', actionId: undefined, status: undefined, output: undefined, input: chatContent([]) };
    const messages = messagesOf([first!, call!, one!, empty, two!]);

    expect(shape(messages)).toEqual([['user', ['text']], ['assistant', ['tool_use', 'tool_use']], ['user', ['tool_result', 'tool_result']]]);
  });

  test('folding the same entries twice returns the identical joined message, and a different previous message rebuilds it', () => {
    const entries = entriesOf(opening('go'), act('t1', 't2', 't3'), answer('t1'), answer('t2'), answer('t3'));
    const joined = messagesOf(entries)[2]!;

    expect(messagesOf(entries)[2]).toBe(joined);

    const other: SpineEntry = { ...entries[2]!, output: 'another first' };
    const rebuilt = messagesOf([entries[0]!, entries[1]!, other, entries[3]!, entries[4]!])[2]!;

    expect(rebuilt).not.toBe(joined);
    expect(rebuilt.content[0]).toEqual({ type: 'tool_result', toolUseId: 't1', status: 'success', content: [ITEM('another first')] });
    expect(rebuilt.content).toHaveLength(3);
  });

  test('a refold builds messages only for the entries added since and keeps every one it folded before, and a third builds none', async () => {
    const spine = createSpine();

    for (const body of [opening('go'), act('t1'), answer('t1'), finish('done')]) {
      spine.append(body);
    }

    const before = foldModelState(transcript, REQUEST, spine.entries).messages;

    for (const body of [opening('again'), act('t2', 't3'), answer('t2'), answer('t3'), finish('done again')]) {
      spine.append(body);
    }

    let after: readonly Message[] = [];
    let again: readonly Message[] = [];

    // The opening, the act, both answers and the finish: the second answer joins the first, and its
    // tool_result is built inside its own message so the join and that message share one block.
    expect(await messagesBuiltDuring(() => {
      after = foldModelState(transcript, REQUEST, spine.entries).messages;
    })).toBe(5);
    before.forEach((message, i) => {
      expect(after[i]).toBe(message);
    });
    expect(await messagesBuiltDuring(() => {
      again = foldModelState(transcript, REQUEST, spine.entries).messages;
    })).toBe(0);
    expect(again[after.length - 2]).toBe(after[after.length - 2]!);
  });

  test('a second fold asks a tagged opening and a layout decision nothing: no read of either body\'s kind', () => {
    const entries = entriesOf(
      { kind: 'entry', entry: 'opening', input: chatContent([{ type: 'text', text: 'look' }]) },
      { kind: 'entry', entry: 'decision', op: 'act', actions: [{ id: 't1', name: 'lookup', input: {} }], body: { kind: 'chat.layout', blocks: [{ type: 'text', text: 'first' }, { type: 'action', index: 0 }] } },
    );
    const values = [entries[0]!.input, entries[1]!.body] as Array<Record<string, unknown>>;
    let reads = 0;

    expect(values.map(Object.isFrozen)).toEqual([false, false]);
    expect(shape(messagesOf(entries))).toEqual([['user', ['text']], ['assistant', ['text', 'tool_use']]]);

    for (const value of values) {
      const kind = value.kind;

      Object.defineProperty(value, 'kind', {
        get() {
          ++reads;

          return kind;
        },
      });
    }

    expect(shape(messagesOf(entries))).toEqual([['user', ['text']], ['assistant', ['text', 'tool_use']]]);
    expect(reads).toBe(0);
  });

  test('a fold with no joined answer keys no table by an entry', () => {
    const entries = entriesOf(opening('go'), act('t1'), answer('t1'), finish('done'), opening('again'), finish('done again'));
    const keys = new Set<object>(entries);
    const weakSet = WeakMap.prototype.set;
    const mapSet = Map.prototype.set;
    let keyed = 0;

    function countingWeak<K extends WeakKey, V>(this: WeakMap<K, V>, key: K, value: V): WeakMap<K, V> {
      keyed += keys.has(key) ? 1 : 0;

      return weakSet.call(this, key, value) as WeakMap<K, V>;
    }

    function countingMap<K, V>(this: Map<K, V>, key: K, value: V): Map<K, V> {
      keyed += keys.has(key as object) ? 1 : 0;

      return mapSet.call(this, key, value) as Map<K, V>;
    }

    WeakMap.prototype.set = countingWeak;
    Map.prototype.set = countingMap;

    try {
      messagesOf(entries);
    }
    finally {
      WeakMap.prototype.set = weakSet;
      Map.prototype.set = mapSet;
    }

    expect(keyed).toBe(0);
    expect(messagesOf(entries)).toHaveLength(6);
  });

  test('messagesOf is the transcript fold', () => {
    const entries = entriesOf(opening('go'), act('t1', 't2'), answer('t1'), answer('t2'), opening('more'), finish('done'));
    let state = transcript.init({ kind: 'request', input: 'go' });

    for (const entry of entries) {
      state = transcript.evolve(state, entry);
    }

    expect(messagesOf(entries)).toEqual([...state.messages]);
  });
});

describe('messageOf', () => {
  const [summaryEntry, assistantSummary, start, decision, reply, wordless] = entriesOf(
    { kind: 'entry', entry: 'summary', ...chatSummaryOf('user', 'earlier', { compactionSummary: true }) },
    { kind: 'entry', entry: 'summary', ...chatSummaryOf('assistant', 'answered') },
    opening('go'),
    { kind: 'entry', entry: 'decision', op: 'act', actions: [{ id: 't1', name: 'lookup', input: {} }], body: { tenant: 'acme' } },
    answer('t1'),
    { kind: 'entry', entry: 'decision', op: 'finish', structured: { ok: true } },
  );

  test('a decision is the assistant\'s, an opening and an answer the user\'s, and a summary its own side', () => {
    expect([summaryEntry, assistantSummary, start, decision, reply].map((entry) => messageOf(entry!)!.role)).toEqual(['user', 'assistant', 'user', 'assistant', 'user']);
  });

  test('a summary\'s metadata rides its message, and a decision\'s body stays off it', () => {
    expect(messageOf(summaryEntry!)).toEqual({ role: 'user', content: [TEXT('earlier')], metadata: { compactionSummary: true } });
    expect(messageOf(decision!)).toEqual({ role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId: 't1', input: {} }] });
  });

  test('a decision\'s message is built from its actions, frozen itself and each block, and its blocks array not', () => {
    const message = messageOf(decision!)!;

    expect(Object.isFrozen(message)).toBe(true);
    expect(message.content.every(Object.isFrozen)).toBe(true);
    expect(Object.isFrozen(message.content)).toBe(false);
    expect((message.content[0] as ToolUseBlock).input).toBe(decision!.actions![0]!.input);
  });

  test('a second read is the same message', () => {
    expect(messageOf(reply!)).toBe(messageOf(reply!)!);
  });

  test('an entry with no content has no message', () => {
    expect(messageOf(wordless!)).toBeUndefined();
  });

  test('a chat summary of no blocks sends nothing, and any other summary body is sent as an input is', () => {
    const [empty, emptyContent, words, value] = entriesOf(
      { kind: 'entry', entry: 'summary', body: { kind: 'chat.summary', side: 'assistant', blocks: [] } },
      { kind: 'entry', entry: 'summary', body: { kind: 'chat.content', blocks: [] } },
      { kind: 'entry', entry: 'summary', body: '' },
      { kind: 'entry', entry: 'summary', body: { windows: 12 } },
    );

    expect(messageOf(empty!)).toBeUndefined();
    expect(messageOf(emptyContent!)).toBeUndefined();
    expect(messageOf(words!)).toEqual({ role: 'user', content: [TEXT('')] });
    expect(messageOf(value!)).toEqual({ role: 'user', content: [TEXT('{"windows":12}')] });
  });
});

describe('an opening as a chat model is sent it', () => {
  const PNG = { type: 'base64', media_type: 'image/png', data: 'iVBORw0KGgo=' } as const;

  function openingOf(input: JsonValue): SpineEntry {
    return entriesOf({ kind: 'entry', entry: 'opening', input })[0]!;
  }

  test('a string is one text block with no other key, frozen in a message that is the same on every read', () => {
    const entry = openingOf('look');
    const message = messageOf(entry)!;

    expect(message).toEqual({ role: 'user', content: [{ type: 'text', text: 'look' }] });
    expect(Object.isFrozen(message)).toBe(true);
    expect(messageOf(entry)).toBe(message);
  });

  test('chat content is its own blocks array, and of no blocks sends nothing', () => {
    const tagged = chatContent([{ type: 'text', text: 'look at this' }, { type: 'image', source: PNG }]);
    const entry = openingOf(tagged);

    const message = messageOf(entry)!;

    expect(message.content).toEqual([{ type: 'text', text: 'look at this' }, { type: 'image', source: PNG }]);
    expect(messageOf(entry)).toBe(message);
    expect(messageOf(openingOf(chatContent([])))).toBeUndefined();
    expect(shape(messagesOf(entriesOf(opening('go'), { kind: 'entry', entry: 'opening', input: chatContent([]) }, finish('done'))))).toEqual([['user', ['text']], ['assistant', ['text']]]);
  });

  test('a key a provider does not take on a tagged opening\'s block never reaches the message', () => {
    const entry = openingOf({ kind: 'chat.content', blocks: [{ type: 'text', text: 'look', provider: { cache_control: 'x' } }, { type: 'image', source: { ...PNG, width: 8 }, citations: [] }] });

    expect(messageOf(entry)!.content).toEqual([{ type: 'text', text: 'look' }, { type: 'image', source: PNG }]);
  });

  test('any other value is its compact JSON as one text block, with no other words', () => {
    for (const [input, text] of [[{ sensor: 'boiler', celsius: 95 }, '{"sensor":"boiler","celsius":95}'], [null, 'null'], [5, '5'], [['a'], '["a"]'], [{ kind: 'chat.content', blocks: 'x' }, '{"kind":"chat.content","blocks":"x"}']] as const) {
      expect(messageOf(openingOf(input as JsonValue))!.content).toEqual([{ type: 'text', text }]);
    }
  });

  test('a steer after an answer joins that answer\'s message, and a second fold returns the identical joined message', () => {
    const entries = entriesOf(opening('go'), act('t1'), answer('t1'), { kind: 'entry', entry: 'opening', steer: true, requestId: 's1', input: 'and copy Ana' });
    const joined = messagesOf(entries)[2]!;

    expect(shape([joined])).toEqual([['user', ['tool_result', 'text']]]);
    expect(joined.content[1]).toEqual({ type: 'text', text: 'and copy Ana' });
    expect(messagesOf(entries)[2]).toBe(joined);
  });
});

describe('an answer as a chat model is sent it', () => {
  const PNG = { type: 'base64', media_type: 'image/png', data: 'iVBORw0KGgo=' } as const;

  function sent(fields: Omit<Answer, 'actionId'>): ToolResultBlock {
    const [, , reply] = entriesOf(opening('go'), act('t1'), { kind: 'entry', entry: 'answer', actionId: 't1', ...fields });

    return messageOf(reply!)!.content[0] as ToolResultBlock;
  }

  test('a string output is one text item', () => {
    expect(sent({ status: 'success', output: 'found it' })).toEqual({ type: 'tool_result', toolUseId: 't1', status: 'success', content: [ITEM('found it')] });
  });

  test('an object, a number and null are their compact JSON', () => {
    expect(sent({ status: 'success', output: { rows: [1, 2], ok: true } }).content).toEqual([ITEM('{"rows":[1,2],"ok":true}')]);
    expect(sent({ status: 'success', output: 42 }).content).toEqual([ITEM('42')]);
    expect(sent({ status: 'success', output: null }).content).toEqual([ITEM('null')]);
  });

  test('no output is an empty result, and the answer still sends', () => {
    const [, , reply] = entriesOf(opening('go'), act('t1'), { kind: 'entry', entry: 'answer', actionId: 't1', status: 'success' });

    expect(messageOf(reply!)).toEqual({ role: 'user', content: [{ type: 'tool_result', toolUseId: 't1', status: 'success', content: [] }] });
    expect(shape(messagesOf(entriesOf(opening('go'), act('t1'), { kind: 'entry', entry: 'answer', actionId: 't1', status: 'success' })))).toEqual([['user', ['text']], ['assistant', ['tool_use']], ['user', ['tool_result']]]);
  });

  test('chatContent is its blocks, keeping only what a provider is sent', () => {
    const output: JsonValue = { kind: 'chat.content', blocks: [{ type: 'text', text: 'a chart', note: 'x' }, { type: 'image', source: { ...PNG, width: 8 }, provider: { id: 'p' } }] };

    expect(sent({ status: 'success', output }).content).toEqual([ITEM('a chart'), { type: 'image', source: PNG }]);
    expect(sent({ status: 'success', output: chatContent([{ type: 'text', text: 'hi' }]) }).content).toEqual([ITEM('hi')]);
  });

  test('a block chat cannot send is its JSON text', () => {
    const bad = { type: 'video', source: PNG };

    expect(sent({ status: 'success', output: { kind: 'chat.content', blocks: [bad, 'plain'] } }).content).toEqual([ITEM(JSON.stringify(bad)), ITEM('"plain"')]);
  });

  test('an array of blocks returned bare is its JSON, not blocks', () => {
    const bare = [{ type: 'text', text: 'hi' }];

    expect(sent({ status: 'success', output: bare }).content).toEqual([ITEM(JSON.stringify(bare))]);
  });

  test('a kernel error is its message, and a success shaped like one is its JSON', () => {
    const output = { code: 'POLICY_DENIED', message: 'Action "send" is denied by policy' };

    expect(sent({ status: 'error', output }).content).toEqual([ITEM(output.message)]);
    expect(sent({ status: 'success', output }).content).toEqual([ITEM(JSON.stringify(output))]);
  });

  test('a cut is one more text item: after a clipped head, alone after a drop, naming its bound', () => {
    const result = { kind: 'clipped', cap: 'result', bytes: 900, limit: 4 } as const;
    const record = { kind: 'dropped', cap: 'record', bytes: 900, limit: 512 } as const;

    expect(sent({ status: 'success', output: 'head', cut: result }).content).toEqual([ITEM('head'), ITEM('[truncated -- result exceeded maxOutputBytes of 4 bytes]')]);
    expect(sent({ status: 'success', output: 'head', cut: { ...record, kind: 'clipped' } }).content).toEqual([ITEM('head'), ITEM('[truncated -- result exceeded the session record cap of 512 bytes]')]);
    expect(sent({ status: 'success', cut: { ...result, kind: 'dropped' } }).content).toEqual([ITEM('[dropped -- result exceeded maxOutputBytes of 4 bytes]')]);
    expect(sent({ status: 'error', cut: record }).content).toEqual([ITEM('[dropped -- result exceeded the session record cap of 512 bytes]')]);
  });

  test('the result block is frozen and the same object in its own message, in a message it joined, and across folds', () => {
    const entries = entriesOf(opening('go'), act('t1', 't2'), answer('t1'), answer('t2'));
    const own = messageOf(entries[3]!)!.content[0]!;
    const joined = messagesOf(entries)[2]!;

    expect(Object.isFrozen(own)).toBe(true);
    expect(joined.content[1]).toBe(own);
    expect(messagesOf(entries)[2]!.content[1]).toBe(own);
    expect(joined.content[0]).toBe(messageOf(entries[2]!)!.content[0]!);
  });
});

describe('chatIndex', () => {
  const PNG = { type: 'base64', media_type: 'image/png', data: 'iVBORw0KGgo=' } as const;

  function answered(fields: Omit<Answer, 'actionId'>): string | undefined {
    const [, , reply] = entriesOf(opening('go'), act('t1'), { kind: 'entry', entry: 'answer', actionId: 't1', ...fields });

    return chatIndex(reply!);
  }

  test('an opening is its string, its text blocks without media, or the JSON chat sends', () => {
    const [text, content, value] = entriesOf(
      opening('look at this'),
      { kind: 'entry', entry: 'opening', input: chatContent([{ type: 'text', text: 'a chart' }, { type: 'image', source: PNG }, { type: 'text', text: 'and a table' }]) },
      { kind: 'entry', entry: 'opening', input: { sensor: 'kiln', celsius: 900 } },
    );

    expect(chatIndex(text!)).toBe('look at this');
    expect(chatIndex(content!)).toBe('a chart\nand a table');
    expect(chatIndex(value!)).toBe('{"sensor":"kiln","celsius":900}');
  });

  test('an act is its interleaved words, without thinking or an action\'s input; a finish is its text', () => {
    const [, decided, , , finished] = entriesOf(
      opening('go'),
      {
        kind: 'entry',
        entry: 'decision',
        op: 'act',
        actions: [{ id: 'a', name: 'lookup', input: { q: 'secret input' } }, { id: 'b', name: 'lookup', input: {} }],
        body: { kind: 'chat.layout', blocks: [{ type: 'thinking', text: 'private' }, { type: 'text', text: 'first' }, { type: 'action', index: 0 }, { type: 'text', text: 'then' }, { type: 'action', index: 1 }] },
      },
      answer('a'),
      answer('b'),
      finish('all done'),
    );

    expect(chatIndex(decided!)).toBe('first\nthen');
    expect(chatIndex(finished!)).toBe('all done');
  });

  test('an answer is its string, its text items, a kernel error\'s message, or any other value\'s JSON', () => {
    expect(answered({ status: 'success', output: 'found it' })).toBe('found it');
    expect(answered({ status: 'success', output: chatContent([{ type: 'text', text: 'a chart' }, { type: 'image', source: PNG }]) })).toBe('a chart');
    expect(answered({ status: 'error', output: { code: 'POLICY_DENIED', message: 'denied by policy' } })).toBe('denied by policy');
    expect(answered({ status: 'success', output: { rows: [1, 2], ok: true } })).toBe('{"rows":[1,2],"ok":true}');
  });

  test('a cut answer is its head and chat\'s note, and a dropped one the note alone', () => {
    const clipped = { kind: 'clipped', cap: 'result', bytes: 900, limit: 4 } as const;

    expect(answered({ status: 'success', output: 'head', cut: clipped })).toBe('head\n[truncated -- result exceeded maxOutputBytes of 4 bytes]');
    expect(answered({ status: 'success', cut: { ...clipped, kind: 'dropped' } })).toBe('[dropped -- result exceeded maxOutputBytes of 4 bytes]');
  });

  test('a summary is the text blocks chat reads from its body', () => {
    const spine = createSpine();
    spine.append(opening('go'));
    spine.compaction({ insert: [{ before: spine.entries[0]!.id, summaries: [chatSummaryOf('assistant', 'answered earlier')] }] }, 'test');

    expect(chatIndex(spine.entries[0]!)).toBe('answered earlier');
  });

  test('an entry that sends nothing, or sends no text, has no words', () => {
    const [, structured, , media] = entriesOf(
      opening('go'),
      { kind: 'entry', entry: 'decision', op: 'finish', structured: { done: true } },
      { kind: 'entry', entry: 'opening', input: chatContent([]) },
      { kind: 'entry', entry: 'opening', input: chatContent([{ type: 'image', source: PNG }]) },
    );
    const [, , silent] = entriesOf(opening('go'), act('t1'), { kind: 'entry', entry: 'answer', actionId: 't1', status: 'success' });

    expect(chatIndex(structured!)).toBeUndefined();
    expect(chatIndex(media!)).toBeUndefined();
    expect(chatIndex(silent!)).toBeUndefined();
    expect(chatIndex(entriesOf(opening('go'), act('t1'))[1]!)).toBeUndefined();
  });
});
