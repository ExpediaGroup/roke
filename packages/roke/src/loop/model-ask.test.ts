import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { TurnRequest, CompactionAsk, CompactionStrategyContext, Decision, JsonObject, ModelAsk, OnConfig, RuntimeEvent, SpineEntry, ExecutableSpec, TurnOpening } from '../core/index.js';
import { CoreErrors } from '../core/index.js';
import { compactTranscript } from '../chat/compaction.js';
import { MESSAGE_COST } from '../chat/compaction.fixtures.js';
import { chatContent, unchanged, transcript } from '../chat/index.js';
import type { ChatCompactionOptions, CompactionStrategy } from '../chat/index.js';
import { asModel, createExecutable, createSpine, LoopState } from '../runtime/index.js';
import type { Spine } from '../runtime/index.js';
import type { SessionWriter } from '../session/index.js';
import { memoryStore, SessionLog, sqliteStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import type { HarnessConfig } from '../harness/index.js';
import { createLoop } from './turn-loop.js';
import { liveSpineOf } from './loop-utils.js';
import { ExecutableRegistry } from './executable-registry.js';
import { foldModelState } from './model-call.js';
import { bodiesOf, drain, testRequest, testSession, writeInterruptedTurn } from './test-helpers.fixtures.js';

const TOOL_NOTE = { kind: 'test.note', from: 'tool' };
const CONTEXT = { kind: 'test.note', from: 'hook' };

const guide = createExecutable({ name: 'guide', kind: 'action', description: 'Guides.', schema: z.object({}), transientData: [TOOL_NOTE], execute: () => 'guided' });
const hidden = createExecutable({ name: 'hidden', kind: 'action', description: 'Never shown.', schema: z.object({}), execute: () => 'no' });
const gated = createExecutable({
  name: 'gated',
  kind: 'action',
  description: 'Runs once approved.',
  schema: z.object({}),
  suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'Approve?' }), approved: () => true },
  execute: () => 'ran',
});
const gatedWithWords = createExecutable({
  name: 'gated',
  kind: 'action',
  description: 'Runs once approved, and passes the approver\'s words on.',
  schema: z.object({}),
  suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'Approve?' }), approved: () => true, toInput: () => 'approved by ops' },
  execute: () => 'ran',
});

/** A state that records what it was folded from, so a test can read the fold back. */
interface Folded {
  readonly request: TurnOpening;
  readonly entries: readonly SpineEntry[];
}

function textOf(entry: SpineEntry): string {
  if (entry.kind === 'opening') {
    return typeof entry.input === 'string' ? entry.input : '';
  }

  return entry.text ?? '';
}

/** A model that decides from its ask alone, recording every ask, every seed, and every state `evolve` returns. */
function recording(decide: (ask: ModelAsk<Folded>) => Decision, asks: ModelAsk<Folded>[], seeds: TurnOpening[] = [], folded: Folded[] = [], compaction?: ChatCompactionOptions) {
  return asModel<JsonObject, Folded>({
    init(request) {
      seeds.push(request);

      return { request, entries: [] };
    },
    // Copied, unlike a real model's fold, so each recorded ask keeps the state it was asked with.
    evolve(state, entry) {
      const next = { ...state, entries: [...state.entries, entry] };
      folded.push(next);

      return next;
    },
    async *decide(ask) {
      asks.push(ask);

      return decide(ask);
    },
    // The state is no transcript, so the strategy is shown the one the entries fold to.
    ...(compaction ? { compact: (ask: CompactionAsk<Folded>, ctx: CompactionStrategyContext) => compactTranscript(compaction, MESSAGE_COST, { ...ask, state: ask.entries.reduce(transcript.evolve, transcript.init(ask.request)) }, ctx) } : {}),
  }, { id: 'rules:test', name: 'test' });
}

async function turnOver(config: Omit<HarnessConfig, 'store'>, input: TurnRequest['input'] = 'go', outputSchema?: z.ZodType) {
  const harness = await openHarness({ store: memoryStore(), ...config });
  const events: RuntimeEvent[] = [];
  const turn = harness.turn({ input, ownerId: 'u1', outputSchema });

  for await (const event of turn.events) {
    events.push(event);
  }

  return { events, result: await turn.result, harness };
}

/** A writer that counts how often the loop reads its entries, over a bare spine. */
function countingWriter(): { writer: SessionWriter; reads: { entries: number } } {
  const reads = { entries: 0 };
  const spine = createSpine();
  const writer: SessionWriter = {
    sessionId: 's1',
    get entries() {
      reads.entries += 1;

      return spine.entries;
    },
    callIds: spine.callIds,
    open: spine.open,
    openings: spine.openings,
    final: () => spine.final(),
    append: (body) => spine.append(body),
    answer: (result) => spine.answer(result),
    pinned: () => spine.pinned(),
    compaction: (op, reason) => spine.compaction(op, reason),
    actionIntent: () => 0,
    branchOf: async () => undefined,
    flush: async () => undefined,
  };

  return { writer, reads };
}

function loopInput(model: ReturnType<typeof recording>, records?: SessionWriter) {
  const spine: Spine = records ?? createSpine();

  spine.append(bodiesOf({ role: 'user', content: [{ type: 'text', text: 'hi' }] })[0]!);

  return {
    model,
    registry: new ExecutableRegistry([]),
    config: { budget: { maxIterations: 3, maxDurationMs: 10_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } },
    state: new LoopState({}),
    session: testSession,
    request: testRequest,
    ...(records ? { records } : { spine }),
  };
}

async function runLoop(input: ReturnType<typeof loopInput>): Promise<void> {
  for await (const event of createLoop('loop').execute(input, { executionId: 'x' })) {
    void event;
  }
}

function kindsOf(entries: readonly SpineEntry[]): string[] {
  return entries.map((entry) => entry.kind);
}

function actsOnceWith(tool: string) {
  return function (ask: ModelAsk<Folded>): Decision {
    return ask.state.request.kind === 'request' && ask.iteration === 1 ? { kind: 'act', actions: [{ name: tool, input: {}, id: 'tu-1' }] } : { kind: 'finish', text: 'done' };
  };
}

// Keeps the first message and the last two, so every turn long enough compacts.
const dropOld: CompactionStrategy = {
  compact(context) {
    if (context.messages.length <= 3) {
      return unchanged(context);
    }

    const kept = [context.messages[0]!, ...context.messages.slice(-2)];

    return { messages: kept };
  },
};

describe('the model\'s state', () => {
  test('is seeded from the request, then folds the spine and each entry the loop records, each of its own kind', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const seeds: TurnOpening[] = [];
    const folded: Folded[] = [];
    const model = recording(actsOnceWith('guide'), asks, seeds, folded);

    await turnOver({ model, executables: [guide] });

    const [first, second] = asks as [ModelAsk<Folded>, ModelAsk<Folded>];
    const final = folded.at(-1)!;

    expect(seeds).toEqual([{ kind: 'request', input: 'go' }]);
    expect(kindsOf(first.state.entries)).toEqual(['opening']);
    expect(kindsOf(second.state.entries)).toEqual(['opening', 'decision', 'answer']);
    expect(kindsOf(final.entries)).toEqual(['opening', 'decision', 'answer', 'decision']);
    expect(final.entries[1]!.actions![0]).toMatchObject({ id: 'tu-1' });
    expect(final.entries[2]).toMatchObject({ kind: 'answer', actionId: 'tu-1' });
  });

  test('a string input seeds the request as itself, and the opening holds it', async () => {
    const seeds: TurnOpening[] = [];
    const folded: Folded[] = [];

    await turnOver({ model: recording(() => ({ kind: 'finish', text: 'done' }), [], seeds, folded) }, 'hi');

    expect(seeds).toEqual([{ kind: 'request', input: 'hi' }]);
    expect(folded.at(-1)!.entries[0]!.input).toBe('hi');
  });

  test('text and an image as chat content seed the request with that value, and the opening holds it', async () => {
    const pictured = chatContent([
      { type: 'text', text: 'what is this?' },
      { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'iVBORw0KGgo=' } },
    ]);
    const seeds: TurnOpening[] = [];
    const folded: Folded[] = [];

    const { harness, result } = await turnOver({ model: recording(() => ({ kind: 'finish', text: 'done' }), [], seeds, folded) }, pictured);
    const opening = (await harness.log.inspect(result.sessionId))!.entries[0]!;

    expect(seeds).toEqual([{ kind: 'request', input: pictured }]);
    expect(opening.kind).toBe('opening');
    expect(opening.input).toEqual(pictured);
  });

  test('an empty array is a value like any other: the request and the opening hold it', async () => {
    const seeds: TurnOpening[] = [];

    const { harness, result } = await turnOver({ model: recording(() => ({ kind: 'finish', text: 'done' }), [], seeds) }, []);
    const opening = (await harness.log.inspect(result.sessionId))!.entries[0]!;

    expect(result.outcome).toBe('success');
    expect(seeds).toEqual([{ kind: 'request', input: [] }]);
    expect(opening.kind).toBe('opening');
    expect(opening.input).toEqual([]);
  });

  test('a resume is seeded from the payload it was given, as given, and rebuilt from the spine before its first call', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const seeds: TurnOpening[] = [];
    const folded: Folded[] = [];
    const model = recording(actsOnceWith('gated'), asks, seeds, folded);
    const harness = await openHarness({ store: memoryStore(), model, executables: [gated] });
    const payload = { approve: true, by: 'ops' };

    const paused = await drain(harness.turn({ input: 'go', ownerId: 'u1' }));
    const resumed = await drain(harness.resume(paused.sessionId, payload));
    const spine = (await harness.log.get(paused.sessionId))!.spine;

    expect(paused.outcome).toBe('suspended');
    expect(resumed.outcome).toBe('success');
    expect(seeds).toEqual([{ kind: 'request', input: 'go' }, { kind: 'resume', payload }]);
    expect(asks.map((ask) => ask.state.request)).toEqual(seeds);
    expect(kindsOf(asks[1]!.state.entries)).toEqual(['opening', 'decision', 'answer']);
    expect(folded.at(-1)).toEqual(foldModelState(model, { kind: 'resume', payload }, spine));
  });

  test('a resume\'s words fold after the tool result, as an opening carrying the resume\'s request id', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const harness = await openHarness({ store: memoryStore(), model: recording(actsOnceWith('gated'), asks), executables: [gatedWithWords] });

    const paused = await drain(harness.turn({ input: 'go', ownerId: 'u1' }));
    await drain(harness.resume(paused.sessionId, { approve: true }, { requestId: 'resume-1' }));

    const [answered, reply] = [asks[1]!.state.entries[2]!, asks[1]!.state.entries[3]!];

    expect(kindsOf(asks[1]!.state.entries)).toEqual(['opening', 'decision', 'answer', 'opening']);
    expect(answered).toMatchObject({ kind: 'answer', actionId: 'tu-1' });
    expect(reply).toMatchObject({ kind: 'opening', requestId: 'resume-1', resume: true, steer: undefined, input: 'approved by ops' });
    expect(asks[1]!.state.entries[0]).toMatchObject({ kind: 'opening', resume: undefined });
  });

  test('a budget resume\'s payload folds as a resume\'s words', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const harness = await openHarness({ store: memoryStore(), model: recording(actsOnceWith('guide'), asks), executables: [guide], loopConfig: { budget: { maxIterations: 1, maxDurationMs: 10_000 } } });

    const paused = await drain(harness.turn({ input: 'go', ownerId: 'u1' }));
    await drain(harness.resume(paused.sessionId, 'continue'));

    const openings = asks.at(-1)!.state.entries.filter((entry) => entry.kind === 'opening');

    expect(paused.outcome).toBe('budget_exhausted');
    expect(openings.at(-1)).toMatchObject({ kind: 'opening', resume: true, steer: undefined, input: 'continue' });
  });

  test('an interrupted turn\'s settled calls fold as the answer to the decision that made them', async () => {
    const log = new SessionLog(sqliteStore({ dir: ':memory:' }));
    const { session: { sessionId } } = await log.create('agent', 'u1');
    await writeInterruptedTurn(log, sessionId, { calls: [{ name: 'guide', toolUseId: 'tu-1', input: {} }], intent: ['tu-1'] });
    const asks: ModelAsk<Folded>[] = [];
    const harness = await openHarness({ store: log.store, model: recording(() => ({ kind: 'finish', text: 'done' }), asks), executables: [guide] });

    await drain(harness.turn({ input: 'again', sessionId, ownerId: 'u1' }));

    const entries = asks[0]!.state.entries;

    expect(kindsOf(entries)).toEqual(['opening', 'decision', 'answer', 'opening']);
    expect(entries[2]).toMatchObject({ kind: 'answer', actionId: 'tu-1' });
  });

  test('is seeded again from the turn\'s request when compaction rewrites the spine, and folds the rewritten spine', async () => {
    const seeds: TurnOpening[] = [];
    const folded: Folded[] = [];
    const model = recording((ask) => (ask.iteration < 4 ? { kind: 'act', actions: [{ name: 'guide', input: {}, id: `tu-${ask.iteration}` }] } : { kind: 'finish', text: 'done' }), [], seeds, folded, { strategy: dropOld });
    const input = { ...loopInput(model), registry: new ExecutableRegistry([guide]), config: { budget: { maxIterations: 6, maxDurationMs: 10_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } } };

    await runLoop(input);

    expect(seeds.length).toBeGreaterThan(1);
    expect(seeds.every((seed) => seed === testRequest)).toBe(true);
    expect(folded.at(-1)!.entries).toEqual(liveSpineOf(input).entries);
  });

  test('folded live equals rebuilt from the session\'s spine after a compaction', async () => {
    const seeds: TurnOpening[] = [];
    const folded: Folded[] = [];
    const model = recording((ask) => (ask.iteration < 4 ? { kind: 'act', actions: [{ name: 'guide', input: {}, id: `tu-${ask.iteration}` }] } : { kind: 'finish', text: 'done' }), [], seeds, folded, { strategy: dropOld });
    const harness = await openHarness({ store: memoryStore(), model, executables: [guide] });

    const result = await drain(harness.turn({ input: 'go', ownerId: 'u1' }));
    const spine = (await harness.log.get(result.sessionId))!.spine;

    expect(seeds.length).toBeGreaterThan(1);
    expect(folded.at(-1)).toEqual(foldModelState(model, { kind: 'request', input: 'go' }, spine));
  });
});

// The ask's fields, pinned: it carries no message channel, and a new field is a decision.
const ASK_FIELDS = ['state', 'executables', 'listedExecutables', 'data', 'iteration', 'outputSchema', 'validation', 'spine', 'search'] as const satisfies readonly (keyof ModelAsk)[];
const askFieldsComplete: Exclude<keyof ModelAsk, typeof ASK_FIELDS[number]> extends never ? true : false = true;

void [ASK_FIELDS, askFieldsComplete];

describe('the ask a model is called with', () => {
  test('carries the selected tools, the iteration, and on data the transientData of the tools that succeeded since the last call ahead of the hook data, on that call alone', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const on: OnConfig = {
      beforeExecutableSelection: (ctx) => ({ executables: ctx.executables.filter((tool) => tool.name !== 'hidden') }),
      beforeModelCall: () => ({ data: [CONTEXT] }),
    };
    const failing = createExecutable({ name: 'failing', kind: 'action', description: 'Fails.', schema: z.object({}), transientData: [{ kind: 'test.note', from: 'failed tool' }], execute: () => { throw new Error('no'); } });
    const script: Decision[] = [
      { kind: 'act', actions: [{ name: 'guide', input: {}, id: 'tu-1' }] },
      { kind: 'act', actions: [{ name: 'failing', input: {}, id: 'tu-2' }] },
      { kind: 'finish', text: 'done' },
    ];
    const model = recording((ask) => script[ask.iteration - 1]!, asks);

    await turnOver({ model, executables: [guide, failing, hidden], on });

    const [first, second, third] = asks as [ModelAsk<Folded>, ModelAsk<Folded>, ModelAsk<Folded>];

    expect(asks.map((ask) => ask.iteration)).toEqual([1, 2, 3]);
    expect(second.executables.map((tool) => tool.name)).toEqual(['guide', 'failing']);
    expect(first.data).toEqual([CONTEXT]);
    expect(second.data).toEqual([TOOL_NOTE, CONTEXT]);
    expect(second.data[0]).toBe(TOOL_NOTE);
    expect(third.data).toEqual([CONTEXT]);
  });

  test('after an immediate resume, the first ask\'s iteration is the one hooks see, the deferred tool having been the first', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const seen: number[] = [];
    const model = recording(actsOnceWith('gated'), asks);
    const on: OnConfig = {
      beforeModelCall(ctx) {
        seen.push(ctx.iterations);
      },
    };
    const harness = await openHarness({ store: memoryStore(), model, executables: [gated], on });

    const paused = await drain(harness.turn({ input: 'go', ownerId: 'u1' }));
    await drain(harness.resume(paused.sessionId, { approve: true }));

    expect(asks.map((ask) => ask.iteration)).toEqual([1, 2]);
    expect(asks.map((ask) => ask.iteration)).toEqual(seen);
  });

  test('reads the spine with the ids the log holds when a model asks for it', async () => {
    const spines: string[][] = [];
    const asks: ModelAsk<Folded>[] = [];
    const model = recording((ask) => {
      const entries = ask.spine!();
      spines.push(entries.map((entry) => entry.id));
      expect(entries.map((entry) => textOf(entry))).toEqual(ask.state.entries.map((entry) => textOf(entry)));

      return ask.iteration === 1 ? { kind: 'act', actions: [{ name: 'guide', input: {}, id: 'tu-1' }] } : { kind: 'finish', text: 'done' };
    }, asks);

    await turnOver({ model, executables: [guide] });

    expect(spines.map((ids) => ids.length)).toEqual([1, 3]);
    expect(new Set(spines[1]).size).toBe(3);
  });

  test('never reads the spine on a model\'s behalf: only a model that asks for it adds a read of the entries', async () => {
    // The loop itself takes the live array once and the start event counts it once, whoever the model is.
    const quiet = countingWriter();
    const quietAsks: ModelAsk<Folded>[] = [];
    await runLoop(loopInput(recording(() => ({ kind: 'finish', text: 'ok' }), quietAsks), quiet.writer));

    const asking = countingWriter();
    await runLoop(loopInput(recording((ask) => {
      ask.spine!();

      return { kind: 'finish', text: 'ok' };
    }, []), asking.writer));

    expect(quietAsks).toHaveLength(1);
    expect(quietAsks[0]!.spine).toBeDefined();
    expect(asking.reads.entries).toBe(quiet.reads.entries + 1);
  });

  test('a loop run with no session records hands an ask with no spine and no search', async () => {
    const asks: ModelAsk<Folded>[] = [];

    await runLoop(loopInput(recording(() => ({ kind: 'finish', text: 'ok' }), asks)));

    expect(asks).toHaveLength(1);
    expect(asks[0]!.spine).toBeUndefined();
    expect(asks[0]!.search).toBeUndefined();
    expect(asks[0]!.state.entries.map((entry) => textOf(entry))).toEqual(['hi']);
  });

  test('is frozen: a model that assigns to it throws, and the ask aroundModelCall sees is the object the model receives', async () => {
    const wrapped: ModelAsk[] = [];
    const received: ModelAsk[] = [];
    const model = asModel({
      init: () => undefined,
      evolve: () => undefined,
      async *decide(ask) {
        received.push(ask);
        (ask as { executables: readonly unknown[] }).executables = [];

        return { kind: 'finish', text: 'unreachable' } satisfies Decision;
      },
    }, { id: 'rules:mutating', name: 'mutating' });
    const on: OnConfig = {
      aroundModelCall(_ctx, ask, next) {
        wrapped.push(ask);

        return next(ask);
      },
    };

    const { events } = await turnOver({ model, on, loopConfig: { retry: { maxRetries: 0 } } });
    const failed = events.find((event) => event.type === 'execution.failed' && event.producer.kind === 'model');

    expect(received[0]).toBe(wrapped[0]!);
    expect(Object.isFrozen(received[0])).toBe(true);
    expect(failed?.type === 'execution.failed' && failed.error.message).toContain('readonly');
  });

  test('aroundModelCall may call with an ask it built: the model sees the rewrite, and afterModelCall the ask the model was called with', async () => {
    const received: ModelAsk<Folded>[] = [];
    const observed: ModelAsk[] = [];
    const model = recording(() => ({ kind: 'finish', text: 'ok' }), received);
    const on: OnConfig = {
      aroundModelCall(_ctx, ask, next) {
        return next({ ...ask, data: [CONTEXT] });
      },
      afterModelCall(_ctx, outcome) {
        if (outcome.kind === 'completed') {
          observed.push(outcome.ask);
        }
      },
    };

    await turnOver({ model, on });

    expect(received.map((ask) => ask.data)).toEqual([[CONTEXT]]);
    expect(Object.isFrozen(received[0])).toBe(true);
    expect(observed).toEqual([received[0]!]);
  });
});

describe('the tools an ask lists beside the ones it offers', () => {
  function named(name: string) {
    return createExecutable({ name, kind: 'action', description: name, schema: z.object({}), execute: () => name });
  }

  function namesOf(tools: readonly { readonly name: string }[]): string[] {
    return tools.map((tool) => tool.name);
  }

  test('a turn narrowed to one tool lists every registered tool in registration order and offers that one', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const on: OnConfig = { beforeExecutableSelection: (ctx) => ({ executables: ctx.executables.filter((tool) => tool.name === 'b') }) };

    await turnOver({ model: recording(() => ({ kind: 'finish', text: 'done' }), asks), executables: [named('c'), named('a'), named('b')], on });

    expect(namesOf(asks[0]!.listedExecutables)).toEqual(['c', 'a', 'b']);
    expect(namesOf(asks[0]!.executables)).toEqual(['b']);
  });

  test('is one frozen array across the calls of a turn and the turns of a harness, narrowed or not', async () => {
    const asks: ModelAsk<Folded>[] = [];
    let selections = 0;
    const on: OnConfig = { beforeExecutableSelection: (ctx) => (++selections % 2 === 1 ? { executables: ctx.executables.filter((tool) => tool.name === 'a') } : undefined) };
    const model = recording(actsOnceWith('a'), asks);
    const harness = await openHarness({ store: memoryStore(), model, executables: [named('a'), named('b')], on });

    await drain(harness.turn({ input: 'one', ownerId: 'u1' }));
    await drain(harness.turn({ input: 'two', ownerId: 'u1' }));

    const listed = asks[0]!.listedExecutables;

    expect(asks.map((ask) => namesOf(ask.executables))).toEqual([['a'], ['a', 'b'], ['a'], ['a', 'b']]);
    expect(asks.every((ask) => ask.listedExecutables === listed)).toBe(true);
    expect(Object.isFrozen(listed)).toBe(true);
  });

  test('a tool\'s labels reach the model on the specs it is offered and listed, the ones beforeExecutableSelection was handed', async () => {
    const asks: ModelAsk<Folded>[] = [];
    let handed: readonly ExecutableSpec[] = [];
    const labelled = createExecutable({ name: 'upload', kind: 'action', description: 'upload', schema: z.object({}), labels: { effect: 'upload' }, execute: () => 'ok' });
    const on: OnConfig = {
      beforeExecutableSelection: (ctx) => {
        handed = ctx.executables;

        return { executables: [...ctx.executables] };
      },
    };

    await turnOver({ model: recording(() => ({ kind: 'finish', text: 'done' }), asks), executables: [labelled, named('plain')], on });

    expect(asks[0]!.executables[0]!.labels).toEqual({ effect: 'upload' });
    expect(asks[0]!.listedExecutables[0]!.labels).toEqual({ effect: 'upload' });
    expect(asks[0]!.listedExecutables).toBe(handed);
    expect(asks[0]!.executables[0]).toBe(handed[0]!);
  });

  test('a hook cannot write through the specs it is handed to a tool\'s schema', async () => {
    const schema = { type: 'object', properties: {} };
    const raw = createExecutable({ name: 'raw', kind: 'action', description: 'raw', rawJsonSchema: schema, execute: () => 'ok' });
    let threw = false;
    const on: OnConfig = {
      beforeExecutableSelection: (ctx) => {
        try {
          (ctx.executables[0]!.inputSchema as Record<string, unknown>).type = 'string';
        }
        catch {
          threw = true;
        }

        return undefined;
      },
    };

    await turnOver({ model: recording(() => ({ kind: 'finish', text: 'done' }), []), executables: [raw], on });

    expect(threw).toBe(true);
    expect(schema.type).toBe('object');
  });

  test('with no beforeExecutableSelection, offers the specs it lists, in the same order', async () => {
    const asks: ModelAsk<Folded>[] = [];

    await turnOver({ model: recording(() => ({ kind: 'finish', text: 'done' }), asks), executables: [named('b'), named('a')] });

    expect(asks[0]!.executables).toEqual([...asks[0]!.listedExecutables]);
    expect(namesOf(asks[0]!.listedExecutables)).toEqual(['b', 'a']);
  });

  test('offers a subset of what it lists in the listed order, whatever order the hook returned', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const on: OnConfig = { beforeExecutableSelection: (ctx) => ({ executables: [...ctx.executables].reverse().filter((tool) => tool.name !== 'b') }) };

    await turnOver({ model: recording(() => ({ kind: 'finish', text: 'done' }), asks), executables: [named('a'), named('b'), named('c')], on });

    expect(namesOf(asks[0]!.executables)).toEqual(['a', 'c']);
    expect(asks[0]!.executables.every((spec) => asks[0]!.listedExecutables.includes(spec))).toBe(true);
  });
});

describe('beforeModelCall data on the ask', () => {
  const finish = () => ({ kind: 'finish', text: 'done' }) as const;
  const guideOnce = (ask: ModelAsk<Folded>): Decision => (ask.iteration === 1 ? { kind: 'act', actions: [{ name: 'guide', input: {}, id: 'tu-1' }] } : { kind: 'finish', text: 'done' });

  test('a value a hook returns as data reaches the model on ask.data, the same reference', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const value = { kind: 'memories', texts: ['aisle seats'] };

    await turnOver({ model: recording(finish, asks), on: { beforeModelCall: () => ({ data: [value] }) } });

    expect(asks[0]!.data).toEqual([value]);
    expect(asks[0]!.data[0]).toBe(value);
  });

  test('registrations\' data concatenate in harness-then-request order', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const harness = await openHarness({
      store: memoryStore(),
      model: recording(finish, asks),
      on: [{ beforeModelCall: () => ({ data: ['harness'] }) }, { beforeModelCall: () => ({ data: [CONTEXT] }) }],
    });

    await drain(harness.turn({ input: 'go', on: { beforeModelCall: () => ({ data: ['request', 'request again'] }) } }));

    expect(asks[0]!.data).toEqual(['harness', CONTEXT, 'request', 'request again']);
  });

  test('data is never recorded: no record or spine entry holds it, and a call whose hook returns none has none', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const secret = 'datum-never-recorded';
    let returned = false;
    const on: OnConfig = {
      beforeModelCall() {
        if (returned) {
          return;
        }

        returned = true;

        return { data: [{ kind: 'note', secret }] };
      },
    };
    // A guide that carries no data of its own, so every value on an ask is the hook's.
    const quiet = createExecutable({ name: 'guide', kind: 'action', description: 'Guides.', schema: z.object({}), execute: () => 'guided' });
    const { harness, result } = await turnOver({ model: recording(guideOnce, asks), executables: [quiet], on });
    await drain(harness.turn({ input: 'again', sessionId: result.sessionId, ownerId: 'u1' }));

    const [first, ...later] = asks.map((ask) => ask.data.length);

    expect(first).toBe(1);
    expect(later.length).toBeGreaterThanOrEqual(2);
    expect(later.every((count) => count === 0)).toBe(true);
    expect(JSON.stringify(await harness.log.store.read(result.sessionId))).not.toContain(secret);
    expect(JSON.stringify((await harness.log.get(result.sessionId))!.spine)).not.toContain(secret);
  });

  test('ask.data is a copy, frozen with the ask: changing the array the hook returned after it resolves does not reach it', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const returned: unknown[] = ['first'];
    const on: OnConfig = {
      beforeModelCall: () => ({ data: returned }),
      beforeExecutableSelection(ctx) {
        returned.push('late');

        return { executables: [...ctx.executables] };
      },
    };

    await turnOver({ model: recording(finish, asks), on });

    expect(asks[0]!.data).toEqual(['first']);
    expect(asks[0]!.data).not.toBe(returned);
    expect(Object.isFrozen(asks[0])).toBe(true);
  });
});

describe('structured output, validated on structured', () => {
  const schema = z.object({ answer: z.string() });

  test('a finish whose structured fails the schema is not recorded or folded; the event fires, the next ask carries the failure, and the next finish settles', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const model = recording((ask) => (ask.iteration === 1
      ? { kind: 'finish', text: 'first try', structured: { answer: 1 } }
      : { kind: 'finish', text: 'second try', structured: { answer: 'ok' } }), asks);

    const { events, result, harness } = await turnOver({ model }, 'go', schema);
    const failures = events.filter((event) => event.type === 'execution.progress' && event.message === 'structured output validation failed');
    const recorded = (await harness.log.get(result.sessionId))!.spine;

    expect(result).toMatchObject({ outcome: 'success', text: 'second try', structured: { answer: 'ok' } });
    expect(failures).toHaveLength(1);
    expect(asks[0]!.validation).toBeUndefined();
    expect(asks[1]!.validation).toEqual({ attempt: 1, error: expect.stringContaining('answer') });
    expect(asks[1]!.outputSchema).toBe(schema);
    expect(kindsOf(asks[1]!.state.entries)).toEqual(['opening']);
    expect(recorded.map((entry) => textOf(entry))).toEqual(['go', 'second try']);
  });

  test('a finish with no structured under a schema is invalid like any other', async () => {
    const asks: ModelAsk<Folded>[] = [];
    const model = recording((ask) => (ask.iteration === 1 ? { kind: 'finish', text: '{"answer":"in text"}' } : { kind: 'finish', structured: { answer: 'carried' } }), asks);

    const { result } = await turnOver({ model }, 'go', schema);

    expect(result.structured).toEqual({ answer: 'carried' });
    expect(asks[1]!.validation?.error).toBe('No structured output found in the response');
  });

  test('the iteration bound ends a model that never validates', async () => {
    const model = recording(() => ({ kind: 'finish', structured: { answer: 0 } }), []);

    const { result } = await turnOver({ model, loopConfig: { budget: { maxIterations: 3, maxDurationMs: 10_000 } } }, 'go', schema);

    expect(result.outcome).not.toBe('success');
    expect(result.error?.code).toBe(CoreErrors.ITERATION_LIMIT.code);
    expect(result.structured).toBeUndefined();
  });
});
