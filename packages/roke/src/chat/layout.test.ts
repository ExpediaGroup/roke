import { describe, expect, test } from 'bun:test';
import type { RecordedAction } from '../core/index.js';
import type { ContentBlock } from './content-block.js';
import { CoreErrors } from '../core/index.js';
import { chatBody, decisionBlocks, decisionText, laidOut } from './layout.js';

function recorded(content: readonly ContentBlock[], op: 'act' | 'finish'): { actions: RecordedAction[]; text: string | undefined; body: unknown } {
  const { actions, text, body } = laidOut(content, op);

  return { actions: actions.map((action) => ({ id: action.id!, name: action.name, input: action.input as RecordedAction['input'] })), text: text || undefined, body };
}

function roundTrip(content: readonly ContentBlock[], op: 'act' | 'finish'): string {
  const { actions, text, body } = recorded(content, op);

  return JSON.stringify(decisionBlocks(actions, text, body));
}

function failureOf(run: () => unknown): [string | undefined, unknown] {
  try {
    run();
  }
  catch (error) {
    const failure = error as { code?: string; details?: { reason?: unknown } };

    return [failure.code, failure.details?.reason];
  }

  return [undefined, undefined];
}

const call = (toolUseId: string, provider?: Record<string, unknown>): ContentBlock => (provider === undefined ? { type: 'tool_use', name: 'lookup', toolUseId, input: { q: toolUseId } } : { type: 'tool_use', name: 'lookup', toolUseId, input: { q: toolUseId }, provider });
const action = (id: string): RecordedAction => ({ id, name: 'lookup', input: { q: id } });

describe('laidOut', () => {
  test('one plain text block and a reply of plain calls record no layout', () => {
    expect(laidOut([{ type: 'text', text: 'done' }], 'finish')).toEqual({ actions: [], text: 'done', body: undefined });
    expect(laidOut([call('a'), call('b')], 'act')).toEqual({ actions: [{ name: 'lookup', input: { q: 'a' }, id: 'a' }, { name: 'lookup', input: { q: 'b' }, id: 'b' }], text: '', body: undefined });
    expect(laidOut([], 'finish')).toEqual({ actions: [], text: '', body: undefined });
  });

  test('thinking, interleaved words and a provider bag are a layout', () => {
    expect(laidOut([{ type: 'thinking', text: 'hm' }, { type: 'text', text: 'first' }, call('a', { id: 'fc_1' })], 'act').body).toEqual({
      kind: 'chat.layout',
      blocks: [{ type: 'thinking', text: 'hm' }, { type: 'text', text: 'first' }, { type: 'action', index: 0, provider: { id: 'fc_1' } }],
    });
    expect(laidOut([{ type: 'text', text: 'done', provider: { id: 'm1' } }], 'finish').body).toEqual({ kind: 'chat.layout', blocks: [{ type: 'text_ref', provider: { id: 'm1' } }] });
  });

  test('a finish\'s words are its text once, and its layout refers to them: each ref ends where its block did, the last at the end', () => {
    expect(laidOut([{ type: 'text', text: 'ab' }, { type: 'thinking', text: 'hm' }, { type: 'text', text: 'cde' }], 'finish')).toEqual({
      actions: [],
      text: 'abcde',
      body: { kind: 'chat.layout', blocks: [{ type: 'text_ref', end: 2 }, { type: 'thinking', text: 'hm' }, { type: 'text_ref' }] },
    });
  });

  test('an empty text block keeps a layout, so it is still sent', () => {
    expect(laidOut([{ type: 'text', text: '' }], 'finish')).toEqual({ actions: [], text: '', body: { kind: 'chat.layout', blocks: [{ type: 'text_ref' }] } });
  });

  test('a call in a reply that did not stop for tools fails the call as invalid-decision', () => {
    expect(failureOf(() => laidOut([{ type: 'text', text: 'half' }, call('a')], 'finish'))).toEqual([CoreErrors.MODEL_REQUEST_FAILED.code, 'invalid-decision']);
  });
});

describe('decisionBlocks', () => {
  const replies: Array<[string, ContentBlock[], 'act' | 'finish']> = [
    ['one text block', [{ type: 'text', text: 'done' }], 'finish'],
    ['plain calls', [call('a'), call('b')], 'act'],
    ['thinking and interleaved words with bags', [{ type: 'thinking', text: 'hm', provider: { signature: 's' } }, { type: 'text', text: 'first' }, call('a', { id: 'fc_1' }), { type: 'text', text: 'then' }, call('b')], 'act'],
    ['two text blocks around thinking', [{ type: 'text', text: 'ab' }, { type: 'thinking', text: 'hm' }, { type: 'text', text: 'cde', provider: { id: 'm1' } }], 'finish'],
    ['an empty text block', [{ type: 'text', text: '' }], 'finish'],
  ];

  for (const [name, content, op] of replies) {
    test(`sends ${name} back as it came, byte for byte`, () => {
      expect(roundTrip(content, op)).toBe(JSON.stringify(content));
    });
  }

  test('every block it builds is frozen, and a call\'s input is the action\'s own', () => {
    const actions = [action('a')];
    const blocks = decisionBlocks(actions, undefined, { kind: 'chat.layout', blocks: [{ type: 'thinking', text: 'hm' }, { type: 'action', index: 0 }] });

    expect(blocks.every(Object.isFrozen)).toBe(true);
    expect((blocks[1] as { input: unknown }).input).toBe(actions[0]!.input);
  });

  test('whatever a body holds, every action is sent once and every word once', () => {
    const actions = [action('a'), action('b')];
    const bodies: unknown[] = [
      { kind: 'chat.layout', blocks: [{ type: 'action', index: 5 }, { type: 'action', index: -1 }] },
      { kind: 'chat.layout', blocks: [{ type: 'action', index: 0 }, { type: 'action', index: 0 }] },
      { kind: 'chat.layout', blocks: [{ type: 'action', index: 1 }] },
      { kind: 'chat.layout', blocks: ['junk', null, { type: 'mystery' }, { type: 'text', text: 7 }] },
      { kind: 'chat.layout', blocks: [] },
      { not: 'a layout' },
      'words',
    ];

    for (const body of bodies) {
      const ids = decisionBlocks(actions, undefined, body).flatMap((block) => (block.type === 'tool_use' ? [block.toolUseId] : []));

      expect(ids.sort()).toEqual(['a', 'b']);
    }

    const tiled: unknown[] = [
      { kind: 'chat.layout', blocks: [{ type: 'text_ref', end: 99 }, { type: 'text_ref', end: 2 }] },
      { kind: 'chat.layout', blocks: [{ type: 'text_ref', end: 3 }, { type: 'text_ref', end: 1 }] },
      { kind: 'chat.layout', blocks: [{ type: 'text_ref', end: 'two' }] },
      { kind: 'chat.layout', blocks: [{ type: 'text_ref', end: 2 }] },
      { kind: 'chat.layout', blocks: [] },
      undefined,
    ];

    for (const body of tiled) {
      const words = decisionBlocks([], 'abcde', body).flatMap((block) => (block.type === 'text' ? [block.text] : [])).join('');

      expect(words).toBe('abcde');
    }
  });
});

describe('decisionText', () => {
  test('a finish\'s words are its text, an act\'s the text blocks of its layout', () => {
    expect(decisionText({ kind: 'finish', text: 'done', body: { kind: 'chat.layout', blocks: [{ type: 'thinking', text: 'hm' }, { type: 'text_ref' }] } })).toBe('done');
    expect(decisionText({ kind: 'act', actions: [{ name: 'a', input: {} }], body: { kind: 'chat.layout', blocks: [{ type: 'thinking', text: 'hm' }, { type: 'text', text: 'first' }, { type: 'action', index: 0 }, { type: 'text', text: ' then' }] } })).toBe('first then');
    expect(decisionText({ kind: 'act', actions: [{ name: 'a', input: {} }] })).toBe('');
  });
});

describe('chatBody', () => {
  test('takes a layout the encoder builds, and refuses an unknown block type or key', () => {
    expect(chatBody.safeParse(laidOut([{ type: 'thinking', text: 'hm' }, { type: 'text', text: 'a' }, call('a', { id: 'x' })], 'act').body).success).toBe(true);
    expect(chatBody.safeParse({ kind: 'chat.layout', blocks: [{ type: 'image', text: 'x' }] }).success).toBe(false);
    expect(chatBody.safeParse({ kind: 'chat.layout', blocks: [{ type: 'text', text: 'x', cache_control: {} }] }).success).toBe(false);
    expect(chatBody.safeParse({ kind: 'chat.layout', blocks: [], extra: 1 }).success).toBe(false);
    expect(chatBody.safeParse({ tenant: 'acme' }).success).toBe(false);
  });
});
