import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { ControlWarningEvent, GuardPolicy, ModelAsk, RuntimeEvent, SpineEntry, ExecutableSpec } from '../core/index.js';
import type { Message, StreamResult } from './message.js';
import { RokeError, CoreErrors } from '../core/index.js';
import { answerBody, createExecutable, createSpine, LoopState } from '../runtime/index.js';
import type { EntryBody } from '../runtime/index.js';
import { messagesOf } from './transcript.js';
import type { Transcript } from './transcript.js';
import { keepRecent } from './compaction.fixtures.js';
import { createLoop, ExecutableRegistry } from '../loop/index.js';
import type { LoopInput } from '../loop/index.js';
import { openHarness } from '../harness/index.js';
import type { Harness } from '../harness/index.js';
import { memoryStore } from '../session/index.js';
import { bodiesOf, drain, spineOf, testAsk, testRequest, testSession, toolResultsIn } from '../loop/test-helpers.fixtures.js';
import { chatModel } from './chat-model.js';
import { chatContext, chatGuidance } from './chat-data.js';
import { SYSTEM, chatSummaryOf, playProvider, scriptedProvider } from './chat.fixtures.js';
import { unchanged } from './compaction.js';
import type { CompactionStrategy } from './compaction.js';
import { validateMessageStructure } from './message-validation.js';
import type { TokenEstimator } from './token-estimator.js';
import { projectWindow } from './window.js';
import type { MessageProjection, WindowAsk, WindowBudget, WindowPolicy } from './window.js';
import { MESSAGES, UNSHAPED, dialogue, holds, lookup, runConversation as run, text, windowEvents } from './window.fixtures.js';
import type { Run } from './window.fixtures.js';

/** Selects the opening message plus whatever `pick` names, so the structural rules are the only variable. */
function picking(pick: (ask: WindowAsk) => SpineEntry[]): WindowPolicy {
  return (ask) => [ask.spine()[0]!, ...pick(ask)];
}

function holdsEntry(entry: SpineEntry, type: 'tool_use' | 'tool_result', toolUseId: string): boolean {
  return type === 'tool_result' ? entry.actionId === toolUseId : entry.actions?.some((action) => action.id === toolUseId) === true;
}

/** The events of a bare loop over `model`, with no session records, run on the one message 'hi'. */
async function bareLoopEvents(model: LoopInput['model']): Promise<RuntimeEvent[]> {
  const events: RuntimeEvent[] = [];
  const input = {
    model,
    spine: spineOf([{ role: 'user' as const, content: [{ type: 'text' as const, text: 'hi' }] }]),
    registry: new ExecutableRegistry([]),
    config: { budget: { maxIterations: 3, maxDurationMs: 10_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } },
    state: new LoopState({}),
    session: testSession,
    request: testRequest,
  };

  for await (const event of createLoop('turn').execute(input, { executionId: 'x' })) {
    events.push(event);
  }

  return events;
}

describe('the model-facing window', () => {
  test('with no window the model input is byte-identical to a harness that never heard of one', async () => {
    const plain = await run();
    const explicit = await run({ window: undefined });

    // Exchange span tags carry per-process execution ids; everything else must match byte for byte.
    const bytes = (seen: Message[][]) => JSON.stringify(seen).replace(/[0-9a-f]{8}-[0-9a-f-]{27}/g, 'exec');

    expect(bytes(explicit.seen)).toBe(bytes(plain.seen));
    expect(windowEvents(explicit.events)).toEqual([]);
  });

  test('with an output schema the turn opens on the user message, not the schema instruction, in later windowed calls', async () => {
    const seen: Message[][] = [];
    const harness = await openHarness({
      store: memoryStore(),
      model: chatModel({ provider: scriptedProvider([[{ name: 'lookup', toolUseId: 't1', input: { topic: 'lisbon' } }], '{"answer":"ok"}'], seen), system: SYSTEM, window: () => [] }),
      executables: [lookup],
    });
    const sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;

    await drain(harness.turn({ input: 'SECRET USER TASK', sessionId, ownerId: 'u1', outputSchema: z.object({ answer: z.string() }) }));

    expect(seen[1]!.map(text)).toContain('SECRET USER TASK');
  });

  test('a selected tool result brings its tool_use, and the final decision, the opening before it and the trailing exchange are always sent', async () => {
    const { seen, events } = await run({ window: picking((ask) => ask.spine().filter((entry) => holdsEntry(entry, 'tool_result', 't1'))) });
    const sent = seen[4]!;

    expect(sent.map(text)).toEqual(['Tell me about Lisbon.', '', 'notes on lisbon: the lighthouse keeper kept a logTell me about Porto.', 'Porto too.', 'Which lisbon notes did we read?']);
    expect(holds(sent[1]!, 'tool_use', 't1')).toBe(true);
    expect(windowEvents(events)).toEqual([{ message: 'window applied', details: { window: { selected: 6, of: 9 } } }]);
  });

  test('the policy is handed the call\'s ask and context, live', async () => {
    const seen: Array<{ entries: number; request: unknown; iteration: number; sessionId: string | undefined; signal: boolean }> = [];
    const watching: WindowPolicy = (ask, ctx) => {
      seen.push({ entries: ask.spine().length, request: ask.state.request, iteration: ask.iteration, sessionId: ctx.sessionId, signal: ctx.signal instanceof AbortSignal });

      return [];
    };
    const { sessionId } = await run({ window: watching });

    expect(seen.at(-1)).toEqual({ entries: 9, request: { kind: 'request', input: 'Which lisbon notes did we read?' }, iteration: 1, sessionId, signal: true });
    expect(seen.map((call) => call.iteration)).toEqual([1, 2, 1, 2, 1]);
  });

  test('a returned entry the spine does not hold is not sent, and the event counts it as unknown', async () => {
    const { seen, events } = await run({ window: (ask) => [ask.spine()[0]!, { ...ask.spine()[1]!, id: 'not-on-the-spine' }] });

    expect(seen[4]!.map(text)).toEqual(['Tell me about Lisbon.', 'Tell me about Porto.', 'Porto too.', 'Which lisbon notes did we read?']);
    expect(windowEvents(events)).toEqual([{ message: 'window applied', details: { window: { selected: 4, of: 9, unknown: 1 } } }]);
  });

  test('a finish selected alone is sent after the request that opened its turn, and the event counts the add', async () => {
    const { seen, events } = await run({ window: (ask) => ask.spine().filter((entry) => entry.kind === 'decision' && entry.op === 'finish').slice(0, 1) });

    expect(seen[4]!.map(text)).toEqual(['Tell me about Lisbon.', 'Lisbon is lovely.', 'Tell me about Porto.', 'Porto too.', 'Which lisbon notes did we read?']);
    expect(windowEvents(events)).toEqual([{ message: 'window applied', details: { window: { selected: 5, of: 9, added: 1 } } }]);
  });

  test('two finishes selected in a row are sent with the request between them', async () => {
    const seen: Message[][] = [];
    const events: RuntimeEvent[] = [];
    const firstTwo: WindowPolicy = (ask) => {
      const decisions = ask.spine().filter((entry) => entry.kind === 'decision');

      return [ask.spine()[0], decisions[0], decisions[1]].flatMap((entry) => (entry ? [entry] : []));
    };
    const harness = await openHarness({ store: memoryStore(), model: chatModel({ provider: scriptedProvider(['a1', 'a2', 'a3', 'a4', 'a5'], seen), system: SYSTEM, window: firstTwo }) });
    const sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;

    for (const message of ['q1', 'q2', 'q3', 'q4', 'q5']) {
      events.length = 0;

      for await (const event of harness.turn({ input: message, sessionId, ownerId: 'u1' }).events) {
        events.push(event);
      }
    }

    expect(seen[4]!.map(text)).toEqual(['q1', 'a1', 'q2', 'a2', 'q4', 'a4', 'q5']);
    expect(windowEvents(events)).toEqual([{ message: 'window applied', details: { window: { selected: 7, of: 9, added: 1 } } }]);
  });

  test('a policy that throws fails the model call with its error, and the turn fails as a failed call does', async () => {
    const seen: Message[][] = [];
    const harness = await openHarness({
      store: memoryStore(),
      model: chatModel({ provider: scriptedProvider(['never sent'], seen), system: SYSTEM, window: () => { throw new Error('the policy broke'); } }),
    });
    const sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;
    const events: RuntimeEvent[] = [];
    const turn = harness.turn({ input: 'hi', sessionId, ownerId: 'u1' });

    for await (const event of turn.events) {
      events.push(event);
    }

    const failedCall = events.find((event) => event.type === 'execution.failed' && event.producer.kind === 'model');
    const result = await turn.result;

    expect(seen).toEqual([]);
    expect(failedCall?.type === 'execution.failed' && failedCall.error.message).toBe('the policy broke');
    expect(result.outcome).toBe('failure');
    expect(result.error?.code).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
  });

  test('a policy that returns a set of the opening and a search hit sends both, the hit with its call', async () => {
    const { seen } = await run({ window: async (ask) => new Set([ask.spine()[0]!, ...(await ask.search!('porto notes', { limit: 1 }))]) });
    const sent = seen[4]!;

    expect(sent.map(text)).toEqual(['Tell me about Lisbon.', 'Tell me about Porto.', '', 'notes on porto: the lighthouse keeper kept a log', 'Porto too.', 'Which lisbon notes did we read?']);
    expect(holds(sent[2]!, 'tool_use', 't2')).toBe(true);
  });

  test('the spine and the log are the same whether or not a window was applied', async () => {
    const plain = await run();
    const windowed = await run({ window: picking(() => []) });
    const fold = async (r: Run) => (await r.log.inspect(r.sessionId))!;

    expect(windowed.seen[4]).toHaveLength(4);
    expect(messagesOf((await fold(windowed)).entries)).toEqual(messagesOf((await fold(plain)).entries));
    expect((await fold(windowed)).entries.map((entry) => entry.id)).toEqual((await fold(plain)).entries.map((entry) => entry.id));
    expect(messagesOf((await windowed.log.get(windowed.sessionId))!.spine)).toEqual(messagesOf((await plain.log.get(plain.sessionId))!.spine));
  });

  test('a policy that selects everything sends what no window sends', async () => {
    const plain = await run();
    const everything = await run({ window: (ask) => ask.spine() });
    const bytes = (seen: Message[][]) => JSON.stringify(seen).replace(/[0-9a-f]{8}-[0-9a-f-]{27}/g, 'exec');

    expect(bytes(everything.seen)).toBe(bytes(plain.seen));
    expect(windowEvents(everything.events)).toEqual([{ message: 'window applied', details: { window: { selected: 9, of: 9 } } }]);
  });

  test('a selected answer brings its decision and that decision\'s other answers', async () => {
    const seen: Message[][] = [];
    const events: RuntimeEvent[] = [];
    const harness = await openHarness({
      store: memoryStore(),
      model: chatModel({
        provider: scriptedProvider([[{ name: 'lookup', toolUseId: 't1', input: { topic: 'a' } }, { name: 'lookup', toolUseId: 't2', input: { topic: 'b' } }], 'Done.', 'ok', 'fine'], seen),
        system: SYSTEM,
        window: (ask) => ask.spine().filter((entry, i) => i === 0 || entry.actionId === 't1'),
      }),
      executables: [lookup],
    });
    const sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;

    for (const message of ['one', 'two', 'three']) {
      events.length = 0;

      for await (const event of harness.turn({ input: message, sessionId, ownerId: 'u1' }).events) {
        events.push(event);
      }
    }

    const sent = seen[seen.length - 1]!;

    expect(sent.map(text)).toEqual(['one', '', 'notes on a: the lighthouse keeper kept a lognotes on b: the lighthouse keeper kept a logtwo', 'ok', 'three']);
    expect(sent[2]!.content.flatMap((block) => (block.type === 'tool_result' ? [block.toolUseId] : []))).toEqual(['t1', 't2']);
    expect(windowEvents(events)).toEqual([{ message: 'window applied', details: { window: { selected: 7, of: 8 } } }]);
  });

  test('a loop run without session records skips the window and says so on the call', async () => {
    const seen: Message[][] = [];
    const events = await bareLoopEvents(chatModel({ provider: scriptedProvider(['ok'], seen), system: SYSTEM, window: () => [] }));

    expect(windowEvents(events)).toEqual([{ message: 'window skipped', details: { reason: 'no session records' } }]);
    expect(seen[0]).toHaveLength(1);
  });
});

describe('window with compaction', () => {
  /** Every message outside a tool exchange: the dialogue alone. */
  function dialogueOnly(ask: WindowAsk): SpineEntry[] {
    return ask.spine().filter((entry) => entry.actions === undefined && entry.actionId === undefined);
  }

  test('compaction drops from the log, then the window selects from what remains', async () => {
    const { seen, events, log, sessionId } = await run({
      compaction: { strategy: keepRecent({ maxMessages: 4, keepExchanges: 3 }) },
      window: dialogueOnly,
    });
    const compacted = events.filter((event) => event.type === 'execution.progress' && event.details?.kind === 'compaction' && event.details.status === 'applied');

    expect(compacted).toHaveLength(1);
    expect(windowEvents(events)).toEqual([{ message: 'window applied', details: { window: { selected: 3, of: 5 } } }]);
    expect(seen[4]!.map(text)).toEqual(['Tell me about Porto.', 'Porto too.', 'Which lisbon notes did we read?']);
    expect(messagesOf((await log.get(sessionId))!.spine).map(text)).toEqual(['Tell me about Porto.', '', 'notes on porto: the lighthouse keeper kept a log', 'Porto too.', 'Which lisbon notes did we read?', 'The lighthouse keeper.']);
  });
});

describe('the window after a steer', () => {
  const NOTHING: WindowPolicy = () => [];

  test('keeps the turn\'s opening message and every steer after it, however far back', async () => {
    const seen: Message[][] = [];
    let sessionId = '';
    let steers = 0;
    const steering = createExecutable({
      name: 'lookup',
      kind: 'action',
      description: 'Looks, while the user changes their mind.',
      schema: z.object({ topic: z.string() }),
      async execute() {
        steers += 1;
        await harness.log.admit(sessionId, { requestId: `s${steers}`, input: { kind: 'input', input: `steer ${steers}` }, deliver: 'steer' });

        return 'looked';
      },
    });
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: chatModel({ provider: scriptedProvider([[{ name: 'lookup', toolUseId: 't1', input: { topic: 'a' } }], [{ name: 'lookup', toolUseId: 't2', input: { topic: 'b' } }], 'done'], seen), system: SYSTEM, window: NOTHING }),
      executables: [steering],
    });
    sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;

    await drain(harness.turn({ input: 'Tell me about Lisbon.', sessionId, ownerId: 'u1' }));

    expect(seen[2]!.map(text)).toEqual(['Tell me about Lisbon.', 'steer 1', '', 'lookedsteer 2']);
  });

  test('a decision selected after a steer of an earlier turn is sent after the steer, not the turn\'s request or the exchange before it', async () => {
    const seen: Message[][] = [];
    const events: RuntimeEvent[] = [];
    let sessionId = '';
    const steering = createExecutable({
      name: 'lookup',
      kind: 'action',
      description: 'Looks, while the user changes their mind once.',
      schema: z.object({ topic: z.string() }),
      async execute(input) {
        if (input.topic === 'a') {
          await harness.log.admit(sessionId, { requestId: 's1', input: { kind: 'input', input: 'steer 1' }, deliver: 'steer' });
        }

        return `looked up ${input.topic}`;
      },
    });
    const afterSteer: WindowPolicy = (ask) => ask.spine().filter((entry) => entry.actions?.some((action) => action.id === 't2') === true);
    const harness: Harness = await openHarness({
      store: memoryStore(),
      model: chatModel({ provider: scriptedProvider([[{ name: 'lookup', toolUseId: 't1', input: { topic: 'a' } }], [{ name: 'lookup', toolUseId: 't2', input: { topic: 'b' } }], 'a1', 'a2', 'a3'], seen), system: SYSTEM, window: afterSteer }),
      executables: [steering],
    });
    sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;

    for (const message of ['q1', 'q2', 'q3']) {
      events.length = 0;

      for await (const event of harness.turn({ input: message, sessionId, ownerId: 'u1' }).events) {
        events.push(event);
      }
    }

    expect(seen[4]!.map(text)).toEqual(['steer 1', '', 'looked up bq2', 'a2', 'q3']);
    expect(holds(seen[4]![1]!, 'tool_use', 't2')).toBe(true);
    expect(windowEvents(events)).toEqual([{ message: 'window applied', details: { window: { selected: 6, of: 10, added: 1 } } }]);
  });

  test('with no steer, a turn after one that ended mid-batch sends the interrupted exchange, whose decision is final, with the new words joined to its result', async () => {
    const seen: Message[][] = [];
    const events: RuntimeEvent[] = [];
    const harness = await openHarness({ store: memoryStore(), model: chatModel({ provider: scriptedProvider(['ok'], seen), system: SYSTEM, window: NOTHING }) });
    const sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;
    const open = (await harness.log.open(sessionId))!;
    const writer = open.writer();
    const bodies = [
      ...bodiesOf({ role: 'user', content: [{ type: 'text', text: 'Tell me about Lisbon.' }] }),
      ...bodiesOf({ role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId: 't1', input: { topic: 'lisbon' } }] }),
      ...bodiesOf({ role: 'user', content: [{ type: 'tool_result', toolUseId: 't1', status: 'error', content: [{ type: 'text', text: 'interrupted' }] }] }),
    ];

    for (const body of bodies) {
      writer.append(body);
    }

    await writer.flush('commit');
    await open.release();
    const turn = harness.turn({ input: 'Porto, then.', sessionId, ownerId: 'u1' });

    for await (const event of turn.events) {
      events.push(event);
    }

    expect(seen[0]!.map(text)).toEqual(['Tell me about Lisbon.', '', 'interruptedPorto, then.']);
    expect(windowEvents(events)).toEqual([{ message: 'window applied', details: { window: { selected: 4, of: 4 } } }]);
  });
});

/** Terminates once in the session, on the first `execution.started` of a `kind` producer, with `code`. */
function terminatesOnce(kind: 'model' | 'action', code: string): GuardPolicy {
  let fired = false;

  return {
    name: `terminatesOnce:${kind}`,
    observe(event, state) {
      if (fired || event.type !== 'execution.started' || event.producer.kind !== kind) {
        return { state };
      }

      fired = true;

      return { state, terminate: { code, message: 'ended by the guard', kind: 'failure' } };
    },
  };
}

async function eventsOf(turn: { readonly events: AsyncIterable<RuntimeEvent> }): Promise<RuntimeEvent[]> {
  const events: RuntimeEvent[] = [];

  for await (const event of turn.events) {
    events.push(event);
  }

  return events;
}

describe('the window after a turn that ended on an answer', () => {
  test('a request after a turn a guard ended during its tools is the turn\'s opening, sent in every call when the policy selects nothing', async () => {
    const seen: Message[][] = [];
    const harness = await openHarness({
      store: memoryStore(),
      model: chatModel({ provider: scriptedProvider([[{ name: 'lookup', toolUseId: 't1', input: { topic: 'lisbon' } }], [{ name: 'lookup', toolUseId: 't2', input: { topic: 'porto' } }], 'done'], seen), system: SYSTEM, window: () => [] }),
      executables: [lookup],
      guards: [terminatesOnce('action', CoreErrors.POLICY_DENIED.code)],
    });
    const sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;
    const ended = await drain(harness.turn({ input: 'Tell me about Lisbon.', sessionId, ownerId: 'u1' }));

    expect(ended.outcome).toBe('failure');

    const events = await eventsOf(harness.turn({ input: 'Porto, then.', sessionId, ownerId: 'u1' }));

    expect(seen[2]!.map(text)).toEqual(['Porto, then.', '', 'notes on porto: the lighthouse keeper kept a log']);
    expect(windowEvents(events).at(-1)).toEqual({ message: 'window applied', details: { window: { selected: 3, of: 6 } } });
  });
});

describe('a resume that brings a person\'s words', () => {
  const NOTHING: WindowPolicy = () => [];
  const send = createExecutable({
    name: 'send',
    kind: 'action',
    description: 'Sends, once a person says so.',
    schema: z.object({}),
    suspend: { willSuspend: () => ({ mode: 'immediate', value: 'Send it?' }), approved: () => true, toInput: () => 'and copy Ana' },
    execute: () => 'sent',
  });

  for (const [name, window] of [['without a window', undefined], ['through a window', NOTHING]] as const) {
    test(`sends the answer and the words as one user message, ${name}`, async () => {
      const seen: Message[][] = [];
      const harness = await openHarness({
        store: memoryStore(),
        model: chatModel({ provider: scriptedProvider([[{ name: 'send', toolUseId: 't1', input: {} }], 'done'], seen), system: SYSTEM, window }),
        executables: [send],
      });
      const paused = await drain(harness.turn({ input: 'Send the note.' }));

      await drain(harness.resume(paused.sessionId, 'yes'));

      expect(seen[1]!.map((message) => [message.role, message.content.map((block) => block.type)])).toEqual([
        ['user', ['text']],
        ['assistant', ['tool_use']],
        ['user', ['tool_result', 'text']],
      ]);
    });
  }

  test('a later turn sends a resume\'s words with the answer they were sent with or not at all, when the policy selects nothing', async () => {
    const seen: Message[][] = [];
    const harness = await openHarness({
      store: memoryStore(),
      model: chatModel({ provider: scriptedProvider([[{ name: 'send', toolUseId: 't1', input: {} }], 'done', 'again'], seen), system: SYSTEM, window: NOTHING }),
      executables: [send],
    });
    const paused = await drain(harness.turn({ input: 'Send the note.' }));

    await drain(harness.resume(paused.sessionId, 'yes'));
    await drain(harness.turn({ input: 'Next.', sessionId: paused.sessionId }));

    expect(seen[2]!.map(text)).toEqual(['Send the note.', 'done', 'Next.']);
  });

  test('a policy that selects a resume\'s words alone brings the answer they were sent with and its call', async () => {
    const seen: Message[][] = [];
    const words: WindowPolicy = (ask) => ask.spine().filter((entry) => entry.kind === 'opening' && entry.input === 'and copy Ana');
    const harness = await openHarness({
      store: memoryStore(),
      model: chatModel({ provider: scriptedProvider([[{ name: 'send', toolUseId: 't1', input: {} }], 'done', 'again'], seen), system: SYSTEM, window: words }),
      executables: [send],
    });
    const paused = await drain(harness.turn({ input: 'Send the note.' }));

    await drain(harness.resume(paused.sessionId, 'yes'));
    await drain(harness.turn({ input: 'Next.', sessionId: paused.sessionId }));

    expect(seen[2]!.map((message) => [message.role, message.content.map((block) => block.type)])).toEqual([
      ['user', ['text']],
      ['assistant', ['tool_use']],
      ['user', ['tool_result', 'text']],
      ['assistant', ['text']],
      ['user', ['text']],
    ]);
  });

  test('a finish selected after a resume\'s words is sent after the turn\'s request, not the suspended exchange or the words', async () => {
    const seen: Message[][] = [];
    const events: RuntimeEvent[] = [];
    const done: WindowPolicy = (ask) => ask.spine().filter((entry) => entry.kind === 'decision' && entry.text === 'done');
    const harness = await openHarness({
      store: memoryStore(),
      model: chatModel({ provider: scriptedProvider([[{ name: 'send', toolUseId: 't1', input: {} }], 'done', 'again', 'last'], seen), system: SYSTEM, window: done }),
      executables: [send],
    });
    const paused = await drain(harness.turn({ input: 'Send the note.' }));

    await drain(harness.resume(paused.sessionId, 'yes'));
    await drain(harness.turn({ input: 'Next.', sessionId: paused.sessionId }));

    for await (const event of harness.turn({ input: 'Last.', sessionId: paused.sessionId }).events) {
      events.push(event);
    }

    expect(seen[3]!.map(text)).toEqual(['Send the note.', 'done', 'Next.', 'again', 'Last.']);
    expect(windowEvents(events)).toEqual([{ message: 'window applied', details: { window: { selected: 5, of: 8, added: 1 } } }]);
  });

  const resumeWords: WindowPolicy = (ask) => ask.spine().filter((entry) => entry.resume);
  const afterNoAnswer = [
    ['selecting nothing', NOTHING, ['Tell me about Lisbon.', '', 'notes on lisbon: the lighthouse keeper kept a log'], { selected: 3, of: 4 }],
    ['selecting the words', resumeWords, ['Tell me about Lisbon.', 'keep going', '', 'notes on lisbon: the lighthouse keeper kept a log'], { selected: 4, of: 4 }],
  ] as const;

  for (const [name, window, sent, counts] of afterNoAnswer) {
    test(`a budget resume's words that follow no answer are not the turn's opening, ${name}`, async () => {
      const seen: Message[][] = [];
      const harness = await openHarness({
        store: memoryStore(),
        model: chatModel({ provider: scriptedProvider([[{ name: 'lookup', toolUseId: 't1', input: { topic: 'lisbon' } }], 'done'], seen), system: SYSTEM, window }),
        executables: [lookup],
        guards: [terminatesOnce('model', CoreErrors.ITERATION_LIMIT.code)],
      });
      const paused = await drain(harness.turn({ input: 'Tell me about Lisbon.' }));

      expect(paused.outcome).toBe('budget_exhausted');

      const events = await eventsOf(harness.resume(paused.sessionId, 'keep going'));

      expect(seen[1]!.map(text)).toEqual([...sent]);
      expect(windowEvents(events).at(-1)).toEqual({ message: 'window applied', details: { window: counts } });
    });
  }
});

function opening(text: string, requestId: string, mark: { steer?: true; resume?: true } = {}): EntryBody {
  return { kind: 'entry', entry: 'opening', requestId, ...mark, input: text };
}

/**
 * A summary pair, a turn whose two-call batch is followed by a steer, a turn whose call was
 * resumed with a person's words, a plain turn, and the next request: every shape a gap can sit beside.
 */
function fixtureSpine(): readonly SpineEntry[] {
  const spine = createSpine();
  const bodies: EntryBody[] = [
    opening('q1', 'r1'),
    ...bodiesOf({ role: 'assistant', content: [{ type: 'tool_use', name: 'lookup', toolUseId: 't1', input: {} }, { type: 'tool_use', name: 'lookup', toolUseId: 't2', input: {} }] }),
    answerBody({ actionId: 't1', status: 'success', output: 'r-t1' }),
    answerBody({ actionId: 't2', status: 'success', output: 'r-t2' }),
    opening('s1', 's1', { steer: true }),
    ...bodiesOf({ role: 'assistant', content: [{ type: 'text', text: 'a1' }] }),
    opening('q2', 'r2'),
    ...bodiesOf({ role: 'assistant', content: [{ type: 'tool_use', name: 'send', toolUseId: 't3', input: {} }] }),
    answerBody({ actionId: 't3', status: 'success', output: 'r-t3' }),
    opening('and copy Ana', 'r2', { resume: true }),
    ...bodiesOf({ role: 'assistant', content: [{ type: 'text', text: 'a2' }] }),
    opening('q3', 'r3'),
    ...bodiesOf({ role: 'assistant', content: [{ type: 'text', text: 'a3' }] }),
    opening('q4', 'r4'),
  ];

  for (const body of bodies) {
    spine.append(body);
  }

  spine.compaction({ insert: [{ before: spine.entries[0]!.id, summaries: [chatSummaryOf('user', 'earlier, Faro'), chatSummaryOf('assistant', 'Faro is sunny')] }] }, 'test');

  return spine.entries;
}

describe('every selection projects to a valid call', () => {
  test('each of the 2^16 subsets of a spine with a steer, a resume\'s words, a two-call batch and a summary passes every structural rule', async () => {
    const entries = fixtureSpine();
    const ask: ModelAsk<Transcript> = { ...testAsk([]), spine: () => entries };
    const failures: Array<{ subset: number; errors: string[] }> = [];
    const outcomes = new Set<string>();

    expect(entries.map((entry) => entry.kind)).toEqual(['summary', 'summary', 'opening', 'decision', 'answer', 'answer', 'opening', 'decision', 'opening', 'decision', 'answer', 'opening', 'decision', 'opening', 'decision', 'opening']);

    for (let subset = 0; subset < 2 ** entries.length; ++subset) {
      const chosen: SpineEntry[] = [];

      for (let i = 0; i < entries.length; ++i) {
        if ((subset & (1 << i)) !== 0) {
          chosen.push(entries[i]!);
        }
      }

      const windowed = await projectWindow(() => chosen, ask, { executionId: 'x' }, UNSHAPED);
      const errors = validateMessageStructure(windowed.messages);

      for (const event of windowed.events) {
        outcomes.add(event.type === 'execution.progress' ? event.message : event.type);
      }

      if (errors.length > 0) {
        failures.push({ subset, errors: errors.map((error) => error.message) });
      }
    }

    expect(failures).toEqual([]);
    expect([...outcomes]).toEqual(['window applied']);
  });
});

/** 100 a message, so every count below is the number of messages times 100. */
const perMessage: TokenEstimator = (messages) => messages.length * 100;
const TOOLS: ExecutableSpec[] = [
  { name: 'lookup', description: 'Look up a topic.', inputSchema: {} },
  { name: 'send', description: 'Send a note.', inputSchema: {} },
];
const GUIDANCE: Message = { role: 'user', content: [{ type: 'text', text: 'tool guidance' }] };
const CONTEXT: Message = { role: 'user', content: [{ type: 'text', text: 'hook context' }] };
const SCHEMA = z.object({ answer: z.string() });

/** An ask over `entries` carrying two tools, one guidance message, one context message and an output schema. */
function sizedAsk(entries: readonly SpineEntry[], overrides: Parameters<typeof testAsk>[1] = {}): ModelAsk<Transcript> {
  return { ...testAsk([], { executables: TOOLS, data: [chatGuidance([GUIDANCE]), chatContext([CONTEXT])], outputSchema: SCHEMA, ...overrides }), spine: () => entries };
}

/** The budget a chat model with the system 'You are terse.' and `capacity` hands its policy on one call over `ask`. */
async function budgetHanded(ask: ModelAsk<Transcript>, capacity: number, estimate: TokenEstimator = perMessage, contextPlacement: 'tail' | 'turnStart' = 'tail'): Promise<WindowBudget> {
  const handed: WindowBudget[] = [];
  const model = chatModel({
    provider: scriptedProvider(['ok'], []),
    system: 'You are terse.',
    window: (_ask, _ctx, budget) => {
      handed.push(budget!);

      return [];
    },
    capacity,
    estimateTokens: estimate,
    contextPlacement,
  });

  for await (const event of model.decide(ask, { executionId: 'x' })) {
    void event;
  }

  return handed[0]!;
}

function warningsIn(events: readonly RuntimeEvent[]): ControlWarningEvent[] {
  return events.filter((event): event is ControlWarningEvent => event.type === 'control.warning' && event.guardName === 'windowCapacity');
}

describe('the window\'s budget', () => {
  test('without a capacity the estimator is never called, the policy is handed no budget, and the event counts entries only', async () => {
    const budgets: Array<WindowBudget | undefined> = [];
    let estimates = 0;
    const { events } = await run({
      window: (ask, _ctx, budget) => {
        budgets.push(budget);

        return [ask.spine()[0]!];
      },
      estimateTokens: (messages) => {
        estimates += 1;

        return messages.length;
      },
    });

    expect(estimates).toBe(0);
    expect(budgets).toEqual([undefined, undefined, undefined, undefined, undefined]);
    expect(windowEvents(events)).toEqual([{ message: 'window applied', details: { window: { selected: 4, of: 9 } } }]);
  });

  test('remaining is the capacity less the system, each tool, the guidance, the context, the instruction and the pinned messages, and the retry message when set', async () => {
    const entries = fixtureSpine();
    // The final decision to the end and the opening before it: q3, a3, q4.
    const pinnedMessages = messagesOf([entries[13]!, entries[14]!, entries[15]!]).length;
    const budget = await budgetHanded(sizedAsk(entries), 10_000);
    const retrying = await budgetHanded(sizedAsk(entries, { validation: { attempt: 1, error: 'no json' } }), 10_000);

    expect(pinnedMessages).toBe(3);
    expect(budget.remaining).toBe(10_000 - 100 - 200 - 100 - 100 - 100 - 100 * pinnedMessages);
    expect(retrying.remaining).toBe(budget.remaining - 100);
  });

  test('remaining is the same whether the context sits at the tail or after the turn\'s last user text', async () => {
    const entries = fixtureSpine();
    const retry = { validation: { attempt: 1, error: 'no json' } };
    const tail = [await budgetHanded(sizedAsk(entries), 10_000), await budgetHanded(sizedAsk(entries, retry), 10_000)];
    const turnStart = [await budgetHanded(sizedAsk(entries), 10_000, perMessage, 'turnStart'), await budgetHanded(sizedAsk(entries, retry), 10_000, perMessage, 'turnStart')];

    expect(turnStart.map((budget) => budget.remaining)).toEqual(tail.map((budget) => budget.remaining));
  });

  test('a narrowed call costs its offered tools, not the ones it lists', async () => {
    const entries = fixtureSpine();
    const full = await budgetHanded(sizedAsk(entries), 10_000);
    const narrowed = await budgetHanded(sizedAsk(entries, { executables: [TOOLS[0]!], listedExecutables: TOOLS }), 10_000);

    expect(narrowed.remaining).toBe(full.remaining + 100);
  });

  test('estimate costs what it is handed less pinned and unknown entries, each once and in spine order', async () => {
    const entries = fixtureSpine();
    const handed: Message[][] = [];
    const recording: TokenEstimator = (messages) => {
      handed.push([...messages]);

      return messages.length * 100;
    };
    const budget = await budgetHanded(sizedAsk(entries), 10_000, recording);
    // A decision with two calls and their two answers; and a call, its answer and a resume's words joined to it.
    const exchange = [entries[3]!, entries[4]!, entries[5]!];
    const resumed = [entries[9]!, entries[10]!, entries[11]!];

    expect(budget.estimate([entries[14]!, entries[12]!])).toBe(100);
    expect(budget.estimate([{ ...entries[12]!, id: 'not-on-the-spine' }])).toBe(0);
    expect(budget.estimate([])).toBe(0);

    handed.length = 0;
    const forward = budget.estimate(exchange);

    expect(budget.estimate([...exchange].reverse())).toBe(forward);
    expect(handed[1]).toEqual(handed[0]);
    expect(budget.estimate([...exchange, ...exchange])).toBe(forward);
    expect(budget.estimate(resumed)).toBe(200);
    expect(budget.estimate([...resumed].reverse())).toBe(200);
  });

  test('what the estimator is handed per call is the same on a 20-entry spine and a 2,000-entry spine', async () => {
    async function handedOver(entries: readonly SpineEntry[]): Promise<number> {
      let handed = 0;
      const counting: TokenEstimator = (messages) => {
        handed += messages.length;

        return messages.length;
      };

      await budgetHanded(sizedAsk(entries), 1_000_000, counting);

      return handed;
    }

    // The system, two tools, the guidance, the context, the instruction, the two pinned messages, and the two sent.
    expect(await handedOver(dialogue(10))).toBe(10);
    expect(await handedOver(dialogue(1_000))).toBe(10);
  });
});

describe('a call over its capacity', () => {
  const RESULT = 'notes on lisbon: the lighthouse keeper kept a log';
  /** Tool-result text alone, so the system and the tools cost nothing and the pins cost the lookup's result. */
  const resultChars: TokenEstimator = (messages) => toolResultsIn(messages).reduce((sum, block) => sum + block.content.reduce((chars, item) => chars + (item.type === 'text' ? item.text.length : 0), 0), 0);
  const NOTHING: WindowPolicy = () => [];
  const clipping: MessageProjection = (messages) => messages.map((message) => ({
    ...message,
    content: message.content.map((block) => (block.type === 'tool_result' ? { ...block, content: [{ type: 'text' as const, text: 'clipped' }] } : block)),
  }));

  /** The details of each 'window applied' and each warning, in order. */
  function sizedDetails(events: readonly RuntimeEvent[]): unknown[] {
    return events.flatMap((event) => {
      if (event.type === 'control.warning') {
        return [event.details];
      }

      return event.type === 'execution.progress' && event.message === 'window applied' ? [event.details] : [];
    });
  }

  test('pinned alone over: the policy sees a negative remaining, the call is sent with the pins and warned once, before the provider streams', async () => {
    const plain = await run({ window: NOTHING }, [MESSAGES[0]!]);
    const { seen, events } = await run({ window: NOTHING, capacity: 10, estimateTokens: resultChars }, [MESSAGES[0]!]);
    const tokens = { capacity: 10, remaining: 10 - RESULT.length, estimated: RESULT.length };
    const warnings = warningsIn(events);
    const [warning] = warnings;
    const at = events.indexOf(warning!);
    const streamed = events.findIndex((event, i) => i > at && event.executionId === warning!.executionId && event.type === 'execution.partial');

    expect(seen).toEqual(plain.seen);
    expect(sizedDetails(events)).toEqual([
      { window: { selected: 1, of: 1, tokens: { capacity: 10, remaining: 10, estimated: 0 } } },
      { window: { selected: 3, of: 3, tokens } },
      tokens,
    ]);
    expect(warnings).toHaveLength(1);
    expect(warning).toMatchObject({ guardName: 'windowCapacity', message: `the call is estimated at ${RESULT.length} tokens against a capacity of 10`, producer: { id: 'turn:window' } });
    expect(events[at - 1]).toMatchObject({ type: 'execution.progress', message: 'window applied', executionId: warning!.executionId });
    expect(streamed).toBeGreaterThan(at);
    expect(events.at(-1)).toMatchObject({ type: 'execution.completed', producer: { kind: 'turn' } });
  });

  test('a projection that clips the pinned result under capacity warns nothing, though remaining stays negative', async () => {
    const { events } = await run({ window: NOTHING, capacity: 10, estimateTokens: resultChars, project: clipping }, [MESSAGES[0]!]);
    const applied = windowEvents(events).at(-1)!;

    expect(applied.details).toEqual({ window: { selected: 3, of: 3, tokens: { capacity: 10, remaining: 10 - RESULT.length, estimated: 'clipped'.length } } });
    expect(warningsIn(events)).toEqual([]);
  });

  test('a policy that overspends is sent everything it chose, and the call warns with a positive remaining', async () => {
    const plain = await run();
    const { seen, events } = await run({ window: (ask) => ask.spine(), capacity: 1_000, estimateTokens: perMessage });
    const bytes = (calls: Message[][]) => JSON.stringify(calls).replace(/[0-9a-f]{8}-[0-9a-f-]{27}/g, 'exec');
    // The system and the lookup tool, 200; the three pinned messages, 300; nine messages sent.
    const tokens = { capacity: 1_000, remaining: 500, estimated: 1_100 };

    expect(bytes(seen)).toBe(bytes(plain.seen));
    expect(windowEvents(events)).toEqual([{ message: 'window applied', details: { window: { selected: 9, of: 9, tokens } } }]);
    expect(warningsIn(events).map((warning) => warning.details)).toEqual([tokens]);
  });

  test('a call within capacity carries its tokens and warns nothing', async () => {
    const { events } = await run({ window: (ask) => [ask.spine()[0]!], capacity: 1_000_000, estimateTokens: perMessage });

    expect(windowEvents(events)).toEqual([{ message: 'window applied', details: { window: { selected: 4, of: 9, tokens: { capacity: 1_000_000, remaining: 1_000_000 - 500, estimated: 600 } } } }]);
    expect(warningsIn(events)).toEqual([]);
  });

  test('an overflow the compaction answers shows one window and one warning, the retry\'s, over the compacted spine', async () => {
    const attempts: Array<{ executionId: string; of: number }> = [];
    const recording: WindowPolicy = (ask, ctx) => {
      attempts.push({ executionId: ctx.executionId, of: ask.spine().length });

      return [];
    };
    const replies = ['a1', 'a2', undefined, 'a3'];
    let call = 0;
    const provider = playProvider(async function* (): AsyncGenerator<never, StreamResult> {
      const reply = replies[call++];

      if (reply === undefined) {
        throw new RokeError('prompt is too long', { kind: 'failure', code: 'CONTEXT_OVERFLOW', retryable: false });
      }

      return { message: { role: 'assistant', content: [{ type: 'text', text: reply }] }, stopReason: 'end_turn' };
    });
    // Drops the first exchange, q1 and a1: what is left still opens on a user message.
    const dropOnOverflow: CompactionStrategy = { compact: (c) => (c.trigger === 'overflow' ? { messages: c.messages.slice(2) } : unchanged(c)) };
    const harness = await openHarness({ store: memoryStore(), model: chatModel({ provider, system: SYSTEM, window: recording, capacity: 1, compaction: { strategy: dropOnOverflow }, estimateTokens: perMessage }) });
    const sessionId = (await harness.log.create('agent', 'u1')).session.sessionId;
    const events: RuntimeEvent[] = [];

    for (const message of ['q1', 'q2', 'q3']) {
      events.length = 0;

      for await (const event of harness.turn({ input: message, sessionId, ownerId: 'u1' }).events) {
        events.push(event);
      }
    }

    const [first, retry] = attempts.slice(-2) as [{ executionId: string; of: number }, { executionId: string; of: number }];
    const applied = events.filter((event) => event.type === 'execution.progress' && event.message === 'window applied');
    const warnings = warningsIn(events);

    expect(call).toBe(4);
    expect(first.executionId).not.toBe(retry.executionId);
    expect(retry.of).toBeLessThan(first.of);
    expect(applied).toHaveLength(1);
    expect(warnings).toHaveLength(1);
    expect(applied[0]!.executionId).toBe(retry.executionId);
    expect(warnings[0]!.executionId).toBe(retry.executionId);
    expect(applied[0]).toMatchObject({ details: { window: { of: retry.of } } });
  });

  test('with a capacity, a loop without session records still skips the window, counts nothing, and sends the projected transcript', async () => {
    const seen: Message[][] = [];
    let estimates = 0;
    let ran = false;
    const shouting: MessageProjection = (messages) => messages.map((message) => ({ role: message.role, content: [{ type: 'text', text: text(message).toUpperCase() }] }));
    const model = chatModel({
      provider: scriptedProvider(['ok'], seen),
      system: SYSTEM,
      window: () => {
        ran = true;

        return [];
      },
      capacity: 1,
      project: shouting,
      estimateTokens: (messages) => {
        estimates += 1;

        return messages.length;
      },
    });
    const built = estimates;
    const events = await bareLoopEvents(model);

    expect(windowEvents(events)).toEqual([{ message: 'window skipped', details: { reason: 'no session records' } }]);
    expect(ran).toBe(false);
    expect(estimates).toBe(built);
    expect(seen[0]!.map(text)).toEqual(['HI']);
  });
});
