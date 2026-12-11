import { describe, expect, expectTypeOf, test } from 'bun:test';
import type { TurnRequest, Answer, EntryId, JsonValue, SpineEntry, Steer, ActionExecutionOutcome, TurnOpening } from '../core/index.js';
import { chatContent } from './chat-content.js';
import { chatModel } from './chat-model.js';
import type { ChatModelOptions } from './chat-model.js';
import { scriptedProvider } from './chat.fixtures.js';
import { unchanged } from './compaction.js';
import type { ChatSummary } from './summary.js';
import type { CompactionStrategy } from './compaction.js';
import { systemPrompt } from './message.js';
import { estimateMessageTokens } from './token-estimator.js';
import type { WindowBudget, WindowPolicy } from './window.js';

describe('the chat module, by type', () => {
  test('a spine entry carries no chat message: chat projects one', () => {
    const noMessage: 'message' extends keyof SpineEntry ? never : true = true;

    expect(noMessage).toBe(true);
  });

  test('an answer is a value: an action id, an output of JSON and a cut, and the hook is handed the Answer', () => {
    const noCallId: 'callId' extends keyof SpineEntry ? never : true = true;

    expect(noCallId).toBe(true);
    expectTypeOf<SpineEntry['actionId']>().toEqualTypeOf<string | undefined>();
    expectTypeOf<SpineEntry['output']>().toEqualTypeOf<JsonValue | undefined>();
    expectTypeOf<ActionExecutionOutcome['answer']>().toEqualTypeOf<Answer>();
  });

  test('an opening is a value: a request, a steer and the entry carry input of JSON, and chat content is one', () => {
    const noMessage: 'message' extends keyof TurnRequest ? never : true = true;
    const hasInput: 'input' extends keyof SpineEntry ? true : never = true;
    const noContent: 'content' extends keyof Extract<TurnOpening, { kind: 'request' }> ? never : true = true;
    const request: TurnRequest = { input: chatContent([{ type: 'text', text: 'look' }, { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'AA' } }]) };

    expect([noMessage, hasInput, noContent, request.input !== undefined]).toEqual([true, true, true, true]);
    expectTypeOf<TurnRequest['input']>().toEqualTypeOf<JsonValue>();
    expectTypeOf<Steer['input']>().toEqualTypeOf<JsonValue>();
    expectTypeOf<SpineEntry['input']>().toEqualTypeOf<JsonValue | undefined>();
    expectTypeOf<Extract<TurnOpening, { kind: 'request' }>['input']>().toEqualTypeOf<JsonValue>();
  });

  test('chatContent is a JSON value, so a tool, an answer and an opening can hold it', () => {
    const value: JsonValue = chatContent([{ type: 'text', text: 'a chart' }, { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'AA' } }]);

    expect(value).toEqual({ kind: 'chat.content', blocks: [{ type: 'text', text: 'a chart' }, { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'AA' } }] });
  });

  test('a chat summary is a JSON value, so a compaction can insert it as a body', () => {
    const summary: ChatSummary = { kind: 'chat.summary', side: 'assistant', blocks: [{ type: 'text', text: 'earlier', provider: { id: 'b1' } }], metadata: { strategy: 's' } };
    const body: JsonValue = summary;
    const entryBody: SpineEntry['body'] = body;

    expect(entryBody).toBe(summary);
    expectTypeOf<SpineEntry['body']>().toEqualTypeOf<JsonValue | undefined>();
  });

  test('chatModel says what of an entry is searchable', () => {
    expectTypeOf(chatModel({ provider: scriptedProvider([], []), system: 'x' }).index).toEqualTypeOf<((entry: SpineEntry) => string | undefined) | undefined>();
    expect(typeof chatModel({ provider: scriptedProvider([], []), system: 'x' }).index).toBe('function');
  });

  test('a policy\'s ask holds the spine, never undefined', () => {
    expectTypeOf<Parameters<WindowPolicy>[0]['spine']>().toEqualTypeOf<() => readonly SpineEntry[]>();
  });

  test('a policy returns entries, not ids', () => {
    const ids: EntryId[] = ['1'];
    // @ts-expect-error a policy returns entries, and an id is a string
    const byId: WindowPolicy = () => ids;

    expect(typeof byId).toBe('function');
  });

  test('chatModel requires system, and takes a string or blocks', () => {
    const provider = scriptedProvider([], []);
    // @ts-expect-error `system` is required
    const missing = () => chatModel({ provider });

    expect(typeof missing).toBe('function');
    expect(chatModel({ provider, system: 'x' }).identity).toEqual({ id: 'roke.chat', version: 1 });
    expect(chatModel({ provider, system: systemPrompt('Answer.') }).identity).toEqual({ id: 'roke.chat', version: 1 });
  });

  test('a policy is handed a budget third, which may be absent, and a policy that ignores it still fits', () => {
    const ignoring: WindowPolicy = (ask) => [ask.spine()[0]!];

    expectTypeOf<Parameters<WindowPolicy>[2]>().toEqualTypeOf<WindowBudget | undefined>();
    expect(typeof ignoring).toBe('function');
  });

  test('capacity needs a window, and the estimator is the model\'s, not compaction\'s', () => {
    const provider = scriptedProvider([], []);
    const strategy: CompactionStrategy = { compact: unchanged };
    // @ts-expect-error `capacity` is the window's to spend
    const unwindowed = () => chatModel({ provider, system: 'x', capacity: 1 });
    // @ts-expect-error the estimator is `ChatModelOptions.estimateTokens`
    const moved = () => chatModel({ provider, system: 'x', compaction: { strategy, estimateTokens: estimateMessageTokens } });

    expect(typeof unwindowed).toBe('function');
    expect(typeof moved).toBe('function');
    expect(chatModel({ provider, system: 'x', window: () => [], capacity: 1, compaction: { strategy }, estimateTokens: estimateMessageTokens }).identity).toEqual({ id: 'roke.chat', version: 1 });
  });

  test('chatModel takes no prompt or assembler', () => {
    expectTypeOf<ChatModelOptions>().not.toHaveProperty('prompt');
    expectTypeOf<ChatModelOptions>().not.toHaveProperty('assembler');
  });
});
