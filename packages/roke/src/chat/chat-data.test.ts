import { describe, expect, test } from 'bun:test';
import type { Message } from './message.js';
import { carriedMessages, chatContext, chatGuidance, isChatContext } from './chat-data.js';

function said(text: string): Message {
  return { role: 'user', content: [{ type: 'text', text }] };
}

describe('carriedMessages', () => {
  test('no data reads as the one shared empty result', () => {
    const none = carriedMessages([]);

    expect(none).toEqual({ guidance: [], context: [] });
    expect(carriedMessages([])).toBe(none);
    expect(Object.isFrozen(none)).toBe(true);
  });

  test('tagged values split by their tag, in the order they came, whatever their source', () => {
    const data = [chatGuidance([said('g1')]), chatContext([said('c1'), said('c2')]), chatGuidance([said('g2')]), chatContext([said('c3')])];

    expect(carriedMessages(data)).toEqual({ guidance: [said('g1'), said('g2')], context: [said('c1'), said('c2'), said('c3')] });
  });

  test('a value chat did not tag is another model\'s and is left', () => {
    const data = [{ kind: 'triage.shift', oncall: 'ana' }, 'a string', null, 7, { messages: [said('untagged')] }, chatContext([said('kept')])];

    expect(carriedMessages(data)).toEqual({ guidance: [], context: [said('kept')] });
  });

  test('a tagged value whose messages is not an array throws a TypeError', () => {
    expect(() => carriedMessages([{ kind: 'chat.context', messages: said('one') }])).toThrow(TypeError);
    expect(() => carriedMessages([{ kind: 'chat.guidance' }])).toThrow(TypeError);
  });
});

describe('chatContext and chatGuidance', () => {
  test('each copies its messages, and only chatContext\'s value reads as chat context', () => {
    const messages = [said('a')];
    const context = chatContext(messages);

    messages.push(said('b'));

    expect(context.messages).toEqual([said('a')]);
    expect(isChatContext(context)).toBe(true);
    expect(isChatContext(chatGuidance([said('a')]))).toBe(false);
    expect(isChatContext({ kind: 'note' })).toBe(false);
  });
});
