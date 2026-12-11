import { describe, test, expect } from 'bun:test';
import type { CompactionAsk, CompactionOp, CompactionProgress, RuntimeEvent, SpineEntry, Usage } from '../core/index.js';
import type { ContentBlock, ToolResultBlock } from './content-block.js';
import type { Message } from './message.js';
import { transcript } from './transcript.js';
import type { Transcript } from './transcript.js';
import { SessionLog, memoryStore } from '../session/index.js';
import type { SessionWriter } from '../session/index.js';
import { foldModelState } from '../loop/model-call.js';
import { bodiesOf, spineOf, testRequest } from '../loop/test-helpers.fixtures.js';
import { compactTranscript, noteCall, notePrompt, sameContent, unchanged } from './compaction.js';
import type { ChatCompactionOptions, CompactionContext, CompactionStrategy } from './compaction.js';
import { chatSummaryOf } from './chat.fixtures.js';
import { MESSAGE_COST, keepRecent } from './compaction.fixtures.js';
import type { TokenEstimator } from './token-estimator.js';
import { assistantText, userText } from '../runtime/session-fold.fixtures.js';

const zeroUsage: Usage = { inputTokens: 0, outputTokens: 0, totalTokens: 0, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };

function toolCalls(...ids: string[]): Message {
  return { role: 'assistant', content: ids.map((toolUseId) => ({ type: 'tool_use' as const, name: 'probe', toolUseId, input: { q: 'a long argument' } })) };
}

function answers(...ids: string[]): Message {
  return { role: 'user', content: ids.map((toolUseId): ToolResultBlock => ({ type: 'tool_result', toolUseId, status: 'success', content: [{ type: 'text', text: `result of ${toolUseId}` }] })) };
}

/** Ids 1 to 6, the last (the final decision) pinned, so a strategy sees the first five. */
function sixMessages(): Message[] {
  return [userText('u1'), assistantText('a1'), userText('u2'), assistantText('a2'), userText('u3'), assistantText('a3')];
}

/** An exchange with two calls answered one entry each, then a final text decision: ids 1 to 5, the last pinned. */
function twoCallExchange(): Message[] {
  return [userText('go'), toolCalls('c1', 'c2'), answers('c1', 'c2'), assistantText('all done')];
}

function returning(output: (messages: readonly Message[]) => Message[]): CompactionStrategy {
  return { compact: (context) => ({ messages: output(context.messages) }) };
}

async function logged(messages: readonly Message[]): Promise<{ log: SessionLog; sessionId: string; records: SessionWriter }> {
  const log = new SessionLog(memoryStore());
  const { session } = await log.create('agent', 'u1');
  const records = (await log.open(session.sessionId))!.writer();

  for (const message of messages) {
    for (const body of bodiesOf(message)) {
      records.append(body);
    }
  }

  await records.flush('commit');

  return { log, sessionId: session.sessionId, records };
}

interface Source {
  readonly entries: readonly SpineEntry[];
  readonly pinned: ReadonlySet<string>;
}

function bare(messages: readonly Message[]): Source {
  const spine = spineOf(messages);

  return { entries: spine.entries, pinned: spine.pinned() };
}

function foldedOver(entries: readonly SpineEntry[]): Transcript {
  return foldModelState(transcript, testRequest, entries);
}

interface Consulted {
  readonly op: CompactionOp | undefined;
  readonly events: RuntimeEvent[];
}

/** `options` as a chat model takes them: its compaction, and the estimator beside it. Unset, both are `MESSAGE_COST`'s. */
async function consult(source: Source, strategy: CompactionStrategy, options: Partial<ChatCompactionOptions> & { readonly estimateTokens?: TokenEstimator; readonly systemTokens?: number } = {}, ask: Partial<CompactionAsk<Transcript>> = {}): Promise<Consulted> {
  const { estimateTokens, systemTokens, ...compaction } = options;
  const events: RuntimeEvent[] = [];
  const full: CompactionAsk<Transcript> = {
    state: foldedOver(source.entries),
    entries: source.entries,
    pinned: source.pinned,
    trigger: 'in-loop',
    tokenUsage: zeroUsage,
    iteration: 1,
    request: testRequest,
    ...ask,
  };
  const op = await compactTranscript({ strategy, ...compaction }, { estimate: estimateTokens ?? MESSAGE_COST.estimate, system: systemTokens ?? MESSAGE_COST.system }, full, { emit: (event) => events.push(event), parentExecutionId: 'compaction-exec' });

  return { op, events };
}

function seeing(into: { context?: CompactionContext }): CompactionStrategy {
  return {
    compact(context) {
      into.context = context;

      return unchanged(context);
    },
  };
}

describe('compactTranscript derives the op the transcript rewrite stands for', () => {
  test('a front drop names the dropped entries and keeps the kept exchanges\' ids', async () => {
    const { op, events } = await consult(bare(sixMessages()), keepRecent({ maxMessages: 4, keepExchanges: 1 }));

    expect(op).toEqual({ drop: ['1', '2', '3', '4'] });
    expect(events).toEqual([]);
  });

  test('inserted summaries anchor before the first kept entry after them', async () => {
    const { op } = await consult(bare(sixMessages()), returning((input) => [userText('summary'), assistantText('noted'), ...input.slice(4)]));

    expect(op).toEqual({ drop: ['1', '2', '3', '4'], insert: [{ before: '5', summaries: [chatSummaryOf('user', 'summary'), chatSummaryOf('assistant', 'noted')] }] });
  });

  test('summaries with nothing kept after them anchor on the pinned entry, and with nothing pinned at the end', async () => {
    const pinned = await consult(bare(sixMessages()), returning(() => [userText('summary')]));
    // No decision, so nothing is pinned: the drops empty the spine, which is the one case 'end' is legal.
    const unpinned = await consult(bare([userText('u1'), userText('u2')]), returning(() => [userText('summary')]));

    expect(pinned.op).toEqual({ drop: ['1', '2', '3', '4', '5'], insert: [{ before: '6', summaries: [chatSummaryOf('user', 'summary')] }] });
    expect(unpinned.op).toEqual({ drop: ['1', '2'], insert: [{ before: 'end', summaries: [chatSummaryOf('user', 'summary')] }] });
  });

  test('a rewritten message is a drop and a summary insert', async () => {
    const { op } = await consult(bare(sixMessages()), returning((input) => input.map((message, i) => (i === 1 ? assistantText('A1') : message))));

    expect(op).toEqual({ drop: ['2'], insert: [{ before: '3', summaries: [chatSummaryOf('assistant', 'A1')] }] });
  });

  test('a strategy\'s metadata is recorded in the summary\'s body and rides its message on the next transcript', async () => {
    const { log, sessionId, records } = await logged(sixMessages());
    const tagged: Message = { ...userText('summary'), metadata: { compactionSummary: true } };
    const { op } = await consult({ entries: records.entries, pinned: records.pinned() }, returning((input) => [tagged, ...input.slice(4)]));

    expect(op).toEqual({ drop: ['1', '2', '3', '4'], insert: [{ before: '5', summaries: [chatSummaryOf('user', 'summary', { compactionSummary: true })] }] });

    records.compaction(op!, 'compaction (test)');
    await records.flush('commit');

    expect(foldedOver((await log.inspect(sessionId))!.entries).messages[0]).toEqual(tagged);
  });

  test('a block-identical copy is kept: nothing names it', async () => {
    const { op } = await consult(bare(sixMessages()), returning((input) => input.slice(4).map((message) => ({ ...message }))));

    expect(op).toEqual({ drop: ['1', '2', '3', '4'] });
  });

  test('a summary-only output drops whole exchanges and inserts the summary with its side', async () => {
    const { op } = await consult(bare(twoCallExchange()), returning(() => [userText('the user asked to go; two probes ran')]));

    expect(op).toEqual({ drop: ['1', '2', '3', '4'], insert: [{ before: '5', summaries: [chatSummaryOf('user', 'the user asked to go; two probes ran')] }] });
  });

  test('a strategy that returns its input is a decline, with no event', async () => {
    const { op, events } = await consult(bare(sixMessages()), { compact: (context) => unchanged(context) });

    expect(op).toBeUndefined();
    expect(events).toEqual([]);
  });

  test('a derived op is one the fold accepts through writer.compaction', async () => {
    const { log, sessionId, records } = await logged(sixMessages());
    const { op } = await consult({ entries: records.entries, pinned: records.pinned() }, keepRecent({ maxMessages: 4, keepExchanges: 1 }));

    const staged = records.compaction(op!, 'r');
    await records.flush('commit');

    expect(staged.kind).not.toBe('refused');
    expect((await log.inspect(sessionId))!.entries.map((entry) => entry.id)).toEqual(['5', '6']);
  });
});

describe('compactTranscript skips what is not words, and says so', () => {
  function skipOf(events: RuntimeEvent[]): RuntimeEvent | undefined {
    return events.find((event) => event.type === 'execution.progress' && event.details?.kind === 'compaction' && event.details.status === 'skipped');
  }

  test('kept entries out of input order are skipped as reordered', async () => {
    const { op, events } = await consult(bare(sixMessages()), returning((input) => [input[2]!, input[3]!, input[0]!, input[1]!]));

    expect(op).toBeUndefined();
    expect(events).toHaveLength(1);
    expect(skipOf(events)).toMatchObject({
      type: 'execution.progress',
      executionId: 'compaction-exec',
      producer: { id: 'model:chat-compaction', kind: 'model' },
      details: { kind: 'compaction', status: 'skipped', trigger: 'in-loop', reason: 'reordered' },
    });
  });

  test('a structurally invalid output is skipped with its errors', async () => {
    const { op, events } = await consult(bare(sixMessages()), returning((input) => [input[1]!]), {}, { trigger: 'turn-entry' });

    expect(op).toBeUndefined();
    // The kept assistant message opens the transcript and sits against the pinned final decision.
    expect(skipOf(events)).toMatchObject({ details: { kind: 'compaction', trigger: 'turn-entry', reason: 'invalid structure', errors: [expect.objectContaining({ index: 0 }), expect.objectContaining({ index: 1 })] } });
  });

  test('an output that truncates a decision\'s arguments is skipped as rewriting a fact', async () => {
    const truncate = returning((input) => input.map((message) => ({
      ...message,
      content: message.content.map((block) => (block.type === 'tool_use' ? { ...block, input: {} } : block)),
    })));

    const { op, events } = await consult(bare(twoCallExchange()), truncate);

    expect(op).toBeUndefined();
    expect(skipOf(events)).toMatchObject({ details: { reason: 'rewrites a fact' } });
  });

  test('an output that changes an answer is skipped as rewriting a fact', async () => {
    const shorten = returning((input) => input.map((message) => ({
      ...message,
      content: message.content.map((block) => (block.type === 'tool_result' ? { ...block, content: [{ type: 'text' as const, text: '[elided]' }] } : block)),
    })));

    const source = bare(twoCallExchange());
    const { op, events } = await consult(source, shorten);
    const count = source.entries.length;
    const expected: CompactionProgress = { kind: 'compaction', status: 'skipped', trigger: 'in-loop', entries: { before: count, after: count }, reason: 'rewrites a fact' };

    const skip = skipOf(events);

    expect(op).toBeUndefined();
    expect(skip?.type === 'execution.progress' ? skip.details : undefined).toEqual(expected);
  });
});

describe('compactTranscript shows the strategy the droppable transcript', () => {
  test('a strategy never sees a pinned entry, as a message or as an entry', async () => {
    const seen: { context?: CompactionContext } = {};
    const source = bare(twoCallExchange());

    await consult(source, seeing(seen));

    expect([...source.pinned]).toEqual(['5']);
    expect(seen.context!.entries.map((entry) => entry.id)).toEqual(['1', '2', '3', '4']);
    expect(seen.context!.messages.flatMap((message) => message.content.flatMap((block) => (block.type === 'text' ? [block.text] : [])))).not.toContain('all done');
  });

  test('a two-call exchange is one results message, and dropping it drops both answers', async () => {
    const seen: { context?: CompactionContext } = {};
    const strategy: CompactionStrategy = {
      compact(context) {
        seen.context = context;

        return { messages: [context.messages[0]!] };
      },
    };

    const { op } = await consult(bare(twoCallExchange()), strategy);

    expect(seen.context!.messages.map((message) => message.role)).toEqual(['user', 'assistant', 'user']);
    expect(seen.context!.messages[2]).toEqual(answers('c1', 'c2'));
    expect(op).toEqual({ drop: ['2', '3', '4'] });
  });

  test('an answer with no output is not wordless: it is its own results message, and dropping it drops the answer', async () => {
    const seen: { context?: CompactionContext } = {};
    const spine = spineOf([userText('go'), toolCalls('c1')]);
    spine.answer({ actionId: 'c1', status: 'success' });
    spine.append(bodiesOf(assistantText('all done'))[0]!);
    const strategy: CompactionStrategy = {
      compact(context) {
        seen.context = context;

        return { messages: [context.messages[0]!] };
      },
    };

    const { op } = await consult({ entries: spine.entries, pinned: spine.pinned() }, strategy);

    expect(seen.context!.messages[2]).toEqual({ role: 'user', content: [{ type: 'tool_result', toolUseId: 'c1', status: 'success', content: [] }] });
    expect(op).toEqual({ drop: ['2', '3'] });
  });

  test('entries are the droppable log entries over a writer and over a bare spine', async () => {
    const { records } = await logged(sixMessages());
    const written: { context?: CompactionContext } = {};
    const unwritten: { context?: CompactionContext } = {};

    await consult({ entries: records.entries, pinned: records.pinned() }, seeing(written));
    await consult(bare(sixMessages()), seeing(unwritten));

    expect(written.context!.entries.map((entry) => entry.id)).toEqual(['1', '2', '3', '4', '5']);
    expect(unwritten.context!.entries.map((entry) => entry.id)).toEqual(['1', '2', '3', '4', '5']);
  });

  test('the ask\'s trigger, iteration, usage, request and search reach the strategy', async () => {
    const seen: { context?: CompactionContext } = {};
    const search = async () => [];
    const usage: Usage = { ...zeroUsage, inputTokens: 7 };

    await consult(bare(sixMessages()), seeing(seen), {}, { trigger: 'overflow', iteration: 4, tokenUsage: usage, search });

    expect(seen.context).toMatchObject({ trigger: 'overflow', iteration: 4, tokenUsage: usage, request: testRequest });
    expect(seen.context!.search).toBe(search);
  });
});

describe('compactTranscript reports occupancy', () => {
  function countingEstimator(): { estimate: (messages: readonly Message[]) => number; sizes: number[] } {
    const sizes: number[] = [];

    return {
      sizes,
      estimate(messages) {
        sizes.push(messages.length);

        return messages.length * 10;
      },
    };
  }

  const conversation = [userText('a'), assistantText('b'), userText('c'), assistantText('d'), userText('e'), assistantText('f'), userText('g')];

  test('with no usage noted the current is the estimate of the transcript, and a second consult on the same state estimates only what was appended since', async () => {
    const { entries } = bare(conversation);
    const state = foldedOver(entries.slice(0, 5));
    const counting = countingEstimator();
    const seen: { context?: CompactionContext } = {};
    const source = { entries, pinned: new Set<string>() };

    await consult(source, seeing(seen), { estimateTokens: counting.estimate }, { state });
    expect(seen.context!.occupancy.current).toBe(50);

    transcript.evolve(state, entries[5]!);
    transcript.evolve(state, entries[6]!);
    await consult(source, seeing(seen), { estimateTokens: counting.estimate }, { state });

    expect(seen.context!.occupancy.current).toBe(70);
    expect(counting.sizes).toEqual([5, 2]);
  });

  test('after a prompt is noted the current is its occupancy plus an estimate of what was appended after', async () => {
    const { entries } = bare(conversation);
    const state = foldedOver(entries.slice(0, 5));
    const counting = countingEstimator();
    const seen: { context?: CompactionContext } = {};

    notePrompt(state, { ...zeroUsage, inputTokens: 1000, outputTokens: 9999, cacheReadInputTokens: 200, cacheWriteInputTokens: 50 });
    transcript.evolve(state, entries[5]!);
    transcript.evolve(state, entries[6]!);
    await consult({ entries, pinned: new Set() }, seeing(seen), { estimateTokens: counting.estimate }, { state });

    expect(seen.context!.occupancy.current).toBe(1250 + 20);
    expect(counting.sizes).toEqual([2]);
  });

  test('an answer joined onto the last message measured is counted, though it adds no message', async () => {
    const { entries } = bare(twoCallExchange());
    const state = foldedOver(entries.slice(0, 3));
    const seen: { context?: CompactionContext } = {};
    const perBlock = (messages: readonly Message[]) => messages.reduce((sum, message) => sum + message.content.length * 10, 0);

    notePrompt(state, { ...zeroUsage, inputTokens: 1000 });
    transcript.evolve(state, entries[3]!);
    await consult({ entries, pinned: new Set() }, seeing(seen), { estimateTokens: perBlock }, { state });

    // The second answer joins the first one's message: the count stays 3, the message gains a block.
    expect(state.messages).toHaveLength(3);
    expect(seen.context!.occupancy.current).toBe(1010);
  });

  test('a fresh state object misses the anchor and estimates everything', async () => {
    const { entries } = bare(conversation);
    const noted = foldedOver(entries);
    const counting = countingEstimator();
    const seen: { context?: CompactionContext } = {};

    notePrompt(noted, { ...zeroUsage, inputTokens: 1000 });
    await consult({ entries, pinned: new Set() }, seeing(seen), { estimateTokens: counting.estimate }, { state: foldedOver(entries) });

    expect(seen.context!.occupancy.current).toBe(70);
    expect(counting.sizes).toEqual([7]);
  });

  /** The first five of `conversation` folded, the last two to append, and the occupancy a consult sees with a system of 15. */
  function withSystem(): { state: Transcript; appendRest(): void; occupancy(): Promise<number> } {
    const { entries } = bare(conversation);
    const state = foldedOver(entries.slice(0, 5));
    const seen: { context?: CompactionContext } = {};
    const options = { estimateTokens: countingEstimator().estimate, systemTokens: 15 };

    return {
      state,
      appendRest() {
        transcript.evolve(state, entries[5]!);
        transcript.evolve(state, entries[6]!);
      },
      async occupancy() {
        await consult({ entries, pinned: new Set() }, seeing(seen), options, { state });

        return seen.context!.occupancy.current;
      },
    };
  }

  test('with no call over the transcript the system is counted, once however many consults follow', async () => {
    const { appendRest, occupancy } = withSystem();

    expect(await occupancy()).toBe(15 + 50);

    appendRest();

    expect(await occupancy()).toBe(15 + 70);
  });

  test('a call noted over the transcript is counted in place of the system, and a later call\'s parts replace it rather than add to it', async () => {
    const { state, appendRest, occupancy } = withSystem();

    noteCall(state, 40);
    expect(await occupancy()).toBe(40 + 50);

    noteCall(state, 60);
    appendRest();

    expect(await occupancy()).toBe(60 + 70);
  });

  test('a reported prompt already holds the call it measured, so that call\'s parts are not counted again', async () => {
    const { state, appendRest, occupancy } = withSystem();

    noteCall(state, 40);
    notePrompt(state, { ...zeroUsage, inputTokens: 1000 });
    appendRest();
    expect(await occupancy()).toBe(1000 + 20);

    noteCall(state, 60);

    expect(await occupancy()).toBe(1000 - 40 + 60 + 20);
  });

  test('the trigger and target pass through from the options', async () => {
    const seen: { context?: CompactionContext } = {};

    await consult(bare(sixMessages()), seeing(seen), { triggerTokens: 4000, targetTokens: 2000, estimateTokens: () => 5000 });

    expect(seen.context!.occupancy).toEqual({ current: 5000, trigger: 4000, target: 2000 });
  });
});

describe('sameContent', () => {
  const blocks: ContentBlock[] = [{ type: 'text', text: 'a' }, { type: 'text', text: 'b' }];
  const message: Message = { role: 'user', content: blocks, metadata: { span: 'x' } };

  test('a message carrying the same blocks under the same role is the same content, whatever its metadata', () => {
    expect(sameContent({ role: 'user', content: [...blocks] }, message.role, message.content)).toBe(true);
  });

  test('equal blocks that are other objects are not the same content', () => {
    expect(sameContent(structuredClone(message), message.role, message.content)).toBe(false);
  });

  test('another role, another order, or another length is not the same content', () => {
    expect(sameContent({ role: 'assistant', content: blocks }, message.role, message.content)).toBe(false);
    expect(sameContent({ role: 'user', content: [blocks[1]!, blocks[0]!] }, message.role, message.content)).toBe(false);
    expect(sameContent({ role: 'user', content: [blocks[0]!] }, message.role, message.content)).toBe(false);
  });

  const toolUse: ContentBlock = { type: 'tool_use', name: 'lookup', toolUseId: 't1', input: { q: 1 } };
  const toolResult: ContentBlock = { type: 'tool_result', toolUseId: 't1', status: 'success', content: [{ type: 'text', text: 'ok' }] };

  test('tool_use and tool_result blocks compare by reference, nested content included', () => {
    const mixed: ContentBlock[] = [{ type: 'text', text: 'a' }, toolUse, toolResult];

    expect(sameContent({ role: 'assistant', content: [...mixed] }, 'assistant', mixed)).toBe(true);
    expect(sameContent({ role: 'assistant', content: [mixed[0]!, structuredClone(toolUse), toolResult] }, 'assistant', mixed)).toBe(false);
    expect(sameContent({ role: 'assistant', content: [mixed[0]!, toolUse, structuredClone(toolResult)] }, 'assistant', mixed)).toBe(false);
  });

  test('a difference in the last block alone is not the same content', () => {
    const other: ContentBlock = { type: 'text', text: 'b' };

    expect(sameContent({ role: 'user', content: [blocks[0]!, other] }, message.role, message.content)).toBe(false);
  });

  test('a longer message is not the same content as its prefix', () => {
    expect(sameContent({ role: 'user', content: [...blocks, toolUse] }, message.role, message.content)).toBe(false);
  });

  test('two empty messages of one role are the same content, and an empty one is not a non-empty one', () => {
    expect(sameContent({ role: 'user', content: [] }, 'user', [])).toBe(true);
    expect(sameContent({ role: 'user', content: [] }, 'user', blocks)).toBe(false);
    expect(sameContent({ role: 'user', content: blocks }, 'user', [])).toBe(false);
  });
});
