import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type { CompactionProgress, RuntimeEvent, ExecutionContext, Model, Usage } from '../core/index.js';
import type { Message, ModelStreamEvent, StreamResult } from '../chat/index.js';
import { RokeError } from '../core/index.js';
import { LoopState, createExecutable } from '../runtime/index.js';
import type { FoldResult, Spine } from '../runtime/index.js';
import { createLoop } from './turn-loop.js';
import type { LoopInput, LoopConfig } from './loop-types.js';
import { ExecutableRegistry } from './executable-registry.js';
import { testRequest, testSession, messagesIn, scriptedModel, spineOf } from './test-helpers.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';
import { openHarness } from '../harness/index.js';
import { memoryStore } from '../session/index.js';
import { chatModel, unchanged } from '../chat/index.js';
import type { ChatCompactionOptions, ChatModelOptions, CompactionStrategy, TokenEstimator } from '../chat/index.js';
import { SYSTEM, compactingModel, playProvider } from '../chat/chat.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';

const ctx: ExecutionContext = { executionId: 'test-exec' };

function config(): LoopConfig {
  return { budget: { maxIterations: 20, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 50, errorThreshold: 50 } };
}

function toolRegistry(): ExecutableRegistry {
  return new ExecutableRegistry([
    createExecutable({ name: 'myTool', kind: 'action', description: 'mock', schema: z.object({}).passthrough(), execute: () => 'result' }),
  ]);
}

type CompactingOptions = Pick<ChatModelOptions, 'compaction' | 'estimateTokens'>;

// A chat model that makes `toolCalls` tool_use turns, then ends. `usage(call)` is what each call
// reports; without it, chat's occupancy self-anchors on its own estimate.
function toolTurnModel(toolCalls: number, options: CompactingOptions = {}, usage?: (call: number) => Usage): Model {
  let call = 0;
  const provider = playProvider(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    call += 1;
    const reported = usage ? { usage: usage(call) } : {};
    if (call <= toolCalls) {
      return { message: { role: 'assistant', content: [{ type: 'tool_use', name: 'myTool', toolUseId: `tu-${call}`, input: { n: call } }] }, stopReason: 'tool_use', ...reported };
    }
    return { message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] }, stopReason: 'end_turn', ...reported };
  });

  return chatModel({ provider, system: SYSTEM, ...options });
}

const estimateByCount: TokenEstimator = (msgs) => msgs.length * 100;

// Keeps the first message (user) and the last two — always structurally valid, drops whenever it can.
function dropOldStrategy(): CompactionStrategy {
  return {
    compact(c) {
      if (c.messages.length <= 3) {
        return unchanged(c);
      }

      const kept = [c.messages[0]!, ...c.messages.slice(-2)];
      return { messages: kept };
    },
  };
}

// What a threshold-driven strategy does with the occupancy the kernel hands it.
function dropOldWhenOverTrigger(): CompactionStrategy {
  const drop = dropOldStrategy();

  return {
    compact(c, strategyCtx) {
      return c.occupancy.trigger !== undefined && c.occupancy.current >= c.occupancy.trigger ? drop.compact(c, strategyCtx) : unchanged(c);
    },
  };
}

/** A bare loop's input: none of these tests runs under a session log. */
function makeInput({ messages, ...overrides }: Partial<Omit<LoopInput, 'spine' | 'records'>> & { messages?: Message[] }): LoopInput & { spine: Spine } {
  return {
    model: toolTurnModel(4, { compaction: { strategy: dropOldStrategy() }, estimateTokens: estimateByCount }),
    spine: spineOf(messages ?? [{ role: 'user', content: [{ type: 'text', text: 'go' }] }]),
    registry: toolRegistry(),
    config: config(),
    state: new LoopState({}),
    session: testSession,
    request: testRequest,
    ...overrides,
  };
}

async function eventsAndMessages(input: LoopInput & { spine: Spine }): Promise<{ events: RuntimeEvent[]; messages: readonly Message[] }> {
  const events = await collect(createLoop('turn').execute(input, ctx));

  return { events, messages: messagesIn(input.spine.entries) };
}

function compactionEvents(events: RuntimeEvent[]): RuntimeEvent[] {
  return events.filter((e) => e.type === 'execution.progress' && e.details?.kind === 'compaction' && e.details.status === 'applied');
}

function skippedDetails(events: RuntimeEvent[]): Record<string, unknown>[] {
  return events.flatMap((e) => (e.type === 'execution.progress' && e.details?.kind === 'compaction' && e.details.status === 'skipped' ? [e.details] : []));
}

/** Records each consultation's trigger and occupancy, and declines. */
function observing(seen: { iteration: number; trigger: string; current: number }[]): CompactionStrategy {
  return {
    compact(c) {
      seen.push({ iteration: c.iteration, trigger: c.trigger, current: c.occupancy.current });

      return unchanged(c);
    },
  };
}

function usageOf(inputTokens: number): Usage {
  return { inputTokens, outputTokens: 1, totalTokens: inputTokens + 1, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };
}

describe('in-loop compaction (T11)', () => {
  test('a turn whose occupancy crosses triggerTokens compacts mid-turn and continues', async () => {
    // triggerTokens is high enough that the first fire happens once the droppable region (the
    // spine minus what it pins) is large enough for dropOldStrategy to actually shrink it — a
    // droppable region of 2-3 messages is a structural no-op for "keep first + last 2" (nothing
    // to drop), which would otherwise make this assertion about the pin's mechanics rather than
    // about a real reduction.
    const seen: { iteration: number; trigger: string; current: number }[] = [];
    const drop = dropOldWhenOverTrigger();
    const strategy: CompactionStrategy = { compact: (c, strategyCtx) => (observing(seen).compact(c), drop.compact(c, strategyCtx)) };
    const { events, messages } = await eventsAndMessages(makeInput({ model: toolTurnModel(4, { compaction: { strategy, triggerTokens: 1000, targetTokens: 400 }, estimateTokens: estimateByCount }) }));

    const applied = compactionEvents(events);
    expect(applied.length).toBe(1);

    const event = applied[0]!;
    const details = (event.type === 'execution.progress' ? event.details : undefined) as CompactionProgress;
    expect(details.trigger).toBe('in-loop');
    expect(details.entries.before).toBeGreaterThan(details.entries.after);
    expect(details).not.toHaveProperty('occupancyBefore');
    expect(details).not.toHaveProperty('occupancyAfter');
    // 100 a message, two a round, 100 the system, and once a call is built 100 its tool: the fifth
    // call's 1100 is the first over 1000.
    expect(seen.map((s) => s.current)).toEqual([200, 500, 700, 900, 1100]);

    // The turn completed (reached the text answer) rather than growing unbounded.
    expect(messages.some((m) => m.content.some((b) => b.type === 'text' && (b as { text: string }).text === 'done'))).toBe(true);
  });

  test('the strategy is handed a parent of its own, never the loop\'s execution', async () => {
    const parents: Array<string | undefined> = [];
    const strategy: CompactionStrategy = {
      compact(c, strategyCtx) {
        parents.push(strategyCtx?.parentExecutionId);
        return dropOldWhenOverTrigger().compact(c, strategyCtx);
      },
    };

    await eventsAndMessages(makeInput({ model: toolTurnModel(4, { compaction: { strategy, triggerTokens: 800, targetTokens: 400 }, estimateTokens: estimateByCount }) }));

    expect(parents.length).toBeGreaterThan(0);
    expect(parents.every((parent) => parent !== undefined && parent !== ctx.executionId)).toBe(true);
  });

  test('a turn below the threshold is untouched', async () => {
    const { events } = await eventsAndMessages(makeInput({ model: toolTurnModel(3, { compaction: { strategy: dropOldWhenOverTrigger(), triggerTokens: 1_000_000, targetTokens: 500_000 }, estimateTokens: estimateByCount }) }));
    expect(compactionEvents(events).length).toBe(0);
  });

  test('the caller-supplied estimator override is honored', async () => {
    let calls = 0;
    const spy: TokenEstimator = (msgs) => { calls += 1; return msgs.length * 100; };
    await eventsAndMessages(makeInput({ model: toolTurnModel(4, { compaction: { strategy: dropOldWhenOverTrigger(), triggerTokens: 500, targetTokens: 200 }, estimateTokens: spy }) }));
    expect(calls).toBeGreaterThan(0);
  });

  test('a model with no reported usage still anchors incrementally, not via a full-transcript re-estimate every iteration', async () => {
    const callSizes: number[] = [];
    const spy: TokenEstimator = (msgs) => { callSizes.push(msgs.length); return msgs.length * 100; };
    // Unreachably high trigger — isolates the anchor bookkeeping itself (no compaction ever
    // applies, so nothing invalidates the anchor and forces a legitimate full re-scan).
    const { messages } = await eventsAndMessages(makeInput({ model: toolTurnModel(6, { compaction: { strategy: dropOldWhenOverTrigger(), triggerTokens: 1_000_000, targetTokens: 500_000 }, estimateTokens: spy }) }));

    // Each tool round appends exactly 2 messages (tool_use + tool_result), so every call after
    // the very first (before any anchor exists) should estimate only that 2-message delta.
    // Without incremental anchoring, call sizes would instead climb with the ever-growing
    // transcript, eventually approaching `messages.length` (13 here: 1 initial + 6 rounds of 2
    // + 1 final text).
    expect(callSizes.length).toBeGreaterThan(1);
    expect(Math.max(...callSizes)).toBeLessThanOrEqual(2);
    expect(messages.length).toBeGreaterThan(10);
  });

  test('the strategy is consulted before every model call, in order, with the in-loop trigger', async () => {
    const seen: Array<{ iteration: number; trigger: string; current: number }> = [];
    await eventsAndMessages(makeInput({ model: toolTurnModel(2, { compaction: { strategy: observing(seen) }, estimateTokens: estimateByCount }) }));

    expect(seen.map((s) => s.iteration)).toEqual([1, 2, 3]);
    expect(seen.every((s) => s.trigger === 'in-loop')).toBe(true);
    // The system alone before any call is built over the transcript, then the system and the tool.
    expect(seen.map((s) => s.current)).toEqual([200, 500, 700]);
  });

  test('occupancy is the prompt the last call reported plus an estimate of what was appended since', async () => {
    const seen: Array<{ iteration: number; trigger: string; current: number }> = [];
    await eventsAndMessages(makeInput({ model: toolTurnModel(2, { compaction: { strategy: observing(seen) }, estimateTokens: estimateByCount }, (call) => usageOf(1000 * call)) }));

    // Nothing reported before the first call, so the message and the system; then each call's 1000s
    // plus its decision and answer at 100 each.
    expect(seen.map((s) => s.current)).toEqual([200, 1200, 2200]);
  });

  test('a model without compact is never consulted, even at an overflow', async () => {
    const model: Model = chatModel({ provider: playProvider(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      throw new RokeError('prompt is too long', { kind: 'failure', code: 'CONTEXT_OVERFLOW', retryable: false });
    }), system: SYSTEM });
    const { events } = await eventsAndMessages(makeInput({ model }));

    expect(model.compact).toBeUndefined();
    expect(events.filter((e) => e.type === 'execution.progress' && (e.details as Record<string, unknown> | undefined)?.kind === 'compaction')).toEqual([]);
    expect(events.filter((e) => e.producer.id === 'middleware:compaction-strategy')).toEqual([]);
  });

  test('an op that drops a pinned entry is skipped naming it, the spine is unchanged, and the turn completes', async () => {
    const named: string[] = [];
    const base = toolTurnModel(1);
    const model: Model = {
      ...base,
      compact(ask) {
        const first = ask.pinned.values().next();

        if (first.done) {
          return undefined;
        }

        named.push(first.value);

        return { drop: [first.value] };
      },
    };
    const { events, messages } = await eventsAndMessages(makeInput({ model }));

    // A bare spine pins nothing before the first decision, then that decision and its answer.
    expect(named).toEqual(['2']);
    expect(skippedDetails(events)).toEqual([expect.objectContaining({ reason: 'pinned', ids: ['2'], trigger: 'in-loop' })]);
    expect(compactionEvents(events)).toHaveLength(0);
    expect(messages.map((m) => m.role)).toEqual(['user', 'assistant', 'user', 'assistant']);
  });

  test('a strategy that compacts far below the configured threshold is honored', async () => {
    const { events } = await eventsAndMessages(makeInput({ model: toolTurnModel(4, { compaction: { strategy: dropOldStrategy(), triggerTokens: 1_000_000, targetTokens: 500_000 }, estimateTokens: estimateByCount }) }));

    expect(compactionEvents(events).length).toBeGreaterThanOrEqual(1);
  });

  test('an invalid strategy result applies nothing, emits the skip event, and the turn completes', async () => {
    const invalid: CompactionStrategy = { compact: (c) => ({ messages: [c.messages[1]!] }) };
    const { events, messages } = await eventsAndMessages(makeInput({ model: toolTurnModel(2, { compaction: { strategy: invalid }, estimateTokens: estimateByCount }) }));

    const skipped = skippedDetails(events);
    expect(skipped.length).toBeGreaterThanOrEqual(1);
    expect(skipped.every((details) => details.reason === 'invalid structure')).toBe(true);
    expect(compactionEvents(events).length).toBe(0);
    expect(messages.length).toBe(6);
  });

  test('a throwing strategy fails open with an event and the turn succeeds', async () => {
    const throwing: CompactionStrategy = { compact: () => { throw new Error('judge down'); } };
    const { events, messages } = await eventsAndMessages(makeInput({ model: toolTurnModel(2, { compaction: { strategy: throwing }, estimateTokens: estimateByCount }) }));

    const failed = events.filter((e) => e.type === 'execution.progress' && e.details?.kind === 'compaction' && e.details.status === 'failed');
    expect(failed.length).toBe(3);
    expect(messages.some((m) => m.content.some((b) => b.type === 'text' && (b as { text: string }).text === 'done'))).toBe(true);
  });

  test('a strategy that outlives hookTimeoutMs fails open with a timeout code and the turn succeeds', async () => {
    const slow: CompactionStrategy = { compact: () => new Promise(() => {}) };
    const { events, messages } = await eventsAndMessages(makeInput({
      model: toolTurnModel(1, { compaction: { strategy: slow }, estimateTokens: estimateByCount }),
      config: { ...config(), hookTimeoutMs: 20 },
    }));

    const failed = events.find((e) => e.type === 'execution.progress' && e.details?.kind === 'compaction' && e.details.status === 'failed') as { details: Record<string, unknown> };
    expect(failed.details.code).toBe('HOOK_TIMEOUT');
    expect(messages.some((m) => m.content.some((b) => b.type === 'text' && (b as { text: string }).text === 'done'))).toBe(true);
  });

  test('a structured-output turn that compacts mid-turn still validates and exits cleanly', async () => {
    // A plain, unmodified drop-oldest strategy (the pin, spec decision 10): the final decision
    // and its answers are hidden before the strategy ever runs, and the schema instruction is
    // never in the spine, so no strategy can drop it.
    const compaction: ChatCompactionOptions = { strategy: dropOldStrategy(), triggerTokens: 500, targetTokens: 200 };

    let call = 0;
    const structuredModel: Model = chatModel({ system: SYSTEM, provider: playProvider(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      call += 1;
      if (call <= 3) {
        return { message: { role: 'assistant', content: [{ type: 'tool_use', name: 'myTool', toolUseId: `tu-${call}`, input: {} }] }, stopReason: 'tool_use' };
      }
      const json = '```json\n{"answer":"ok"}\n```';
      return { message: { role: 'assistant', content: [{ type: 'text', text: json }] }, stopReason: 'end_turn' };
    }), compaction, estimateTokens: estimateByCount });

    const exe = createLoop('turn');
    let result: unknown;
    for await (const event of exe.execute(makeInput({ model: structuredModel, outputSchema: z.object({ answer: z.string() }) }), ctx)) {
      if (event.type === 'execution.completed' && event.producer.kind === 'turn') {
        result = (event as { result: unknown }).result;
      }
    }
    expect(result).toEqual({ text: '```json\n{"answer":"ok"}\n```', structured: { answer: 'ok' } });
  });
});

/** A complete assistant tool_use / user tool_result pair — the exchange-boundary unit every
 * shipped compaction strategy respects, so any prefix cut here stays role-alternating. */
function exchange(toolUseId: string): Message[] {
  return [
    { role: 'assistant', content: [{ type: 'tool_use', name: 'myTool', toolUseId, input: {} }] },
    { role: 'user', content: [{ type: 'tool_result', toolUseId, status: 'success', content: [{ type: 'text', text: 'ok' }] }] },
  ];
}

describe('reactive overflow net (T5)', () => {
  function overflowThenSuccessModel(options: CompactingOptions): { model: Model; calls: () => number } {
    let calls = 0;
    const model = chatModel({ provider: playProvider(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      calls += 1;
      if (calls === 1) {
        throw new RokeError('prompt is too long: 300000 tokens > 200000 maximum', { kind: 'failure', code: 'CONTEXT_OVERFLOW', retryable: false });
      }
      return { message: { role: 'assistant', content: [{ type: 'text', text: 'recovered' }] }, stopReason: 'end_turn' };
    }), system: SYSTEM, ...options });

    return { model, calls: () => calls };
  }

  function alwaysOverflowing(options: CompactingOptions): Model {
    return chatModel({ provider: playProvider(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      throw new RokeError('prompt is too long: 300000 tokens > 200000 maximum', { kind: 'failure', code: 'CONTEXT_OVERFLOW', retryable: false });
    }), system: SYSTEM, ...options });
  }

  test('an overflow triggers exactly one compact-and-retry and shows a single lifecycle', async () => {
    const drop = dropOldStrategy();
    const triggers: string[] = [];
    const onlyOnOverflow: CompactionStrategy = { compact: (c, strategyCtx) => (triggers.push(c.trigger), c.trigger === 'overflow' ? drop.compact(c, strategyCtx) : unchanged(c)) };
    const { model, calls } = overflowThenSuccessModel({ compaction: { strategy: onlyOnOverflow }, estimateTokens: estimateByCount });
    // Tool exchanges throughout, so any prefix cut at an exchange boundary — which is exactly
    // what dropOldStrategy produces from the droppable region once the shared step has hidden
    // the pinned final decision and its answers (decision 10) — stays role-alternating once
    // re-merged with them.
    const history: Message[] = [
      { role: 'user', content: [{ type: 'text', text: 'q1' }] },
      ...exchange('tu-1'),
      ...exchange('tu-2'),
      ...exchange('tu-3'),
    ];

    const { events, messages } = await eventsAndMessages(makeInput({ model, messages: history }));

    expect(calls()).toBe(2); // one overflow, one successful retry
    expect(triggers).toEqual(['in-loop', 'overflow']);

    // Single lifecycle: the withheld overflow attempt yields no model started event.
    const modelStarted = events.filter((e) => e.type === 'execution.started' && e.producer.kind === 'model');
    expect(modelStarted.length).toBe(1);

    // The overflow attempt's failure is not surfaced (axiom 2).
    const overflowFailures = events.filter((e) => e.type === 'execution.failed' && e.error.code === 'CONTEXT_OVERFLOW');
    expect(overflowFailures.length).toBe(0);

    // A compaction fired with the overflow trigger.
    const overflowCompaction = events.find((e) => e.type === 'execution.progress' && (e.details as Record<string, unknown> | undefined)?.trigger === 'overflow');
    expect(overflowCompaction).toBeDefined();

    // The transcript recovered.
    expect(messages.some((m) => m.content.some((b) => b.type === 'text' && (b as { text: string }).text === 'recovered'))).toBe(true);
  });

  test('an overflow that cannot be compacted away surfaces the typed error with exactly one lifecycle', async () => {
    // Always overflows — there is no successful retry to reach.
    // Drops the entire droppable region and keeps nothing — merged with the pinned final
    // decision and its answers (an assistant-first pair), the result fails "first message must be
    // user" and the step rejects: this compaction genuinely cannot help.
    const uncompactable: CompactionStrategy = { compact: () => ({ messages: [] }) };
    const model = alwaysOverflowing({ compaction: { strategy: uncompactable, triggerTokens: 1_000_000, targetTokens: 500_000 }, estimateTokens: estimateByCount });
    const history: Message[] = [
      { role: 'user', content: [{ type: 'text', text: 'q1' }] },
      ...exchange('tu-hist'),
    ];

    const { events } = await eventsAndMessages(makeInput({ model, messages: history }));

    // Exactly one model lifecycle — started and failed paired by executionId, no orphan (this
    // pins the axiom-10 fix: the withheld prefix is flushed before the failure is surfaced).
    const modelStarted = events.filter((e) => e.type === 'execution.started' && e.producer.kind === 'model');
    const modelFailed = events.filter((e) => e.type === 'execution.failed' && e.producer.kind === 'model');
    expect(modelStarted.length).toBe(1);
    expect(modelFailed.length).toBe(1);
    expect(modelFailed[0]!.executionId).toBe(modelStarted[0]!.executionId);
    expect((modelFailed[0] as { error: { code: string } }).error.code).toBe('CONTEXT_OVERFLOW');

    // The failed compaction attempt is also visible (skip-with-event, decision 10 backstop).
    const compactionSkipped = events.find((e) => e.type === 'execution.progress' && (e.details as Record<string, unknown> | undefined)?.trigger === 'overflow');
    expect((compactionSkipped as { details: Record<string, unknown> }).details.status).toBe('skipped');
    expect((compactionSkipped as { details: Record<string, unknown> }).details.reason).toBe('invalid structure');
  });

  test('an op that names nothing is a decline: the overflow fails as an overflow, after one consultation and no retry', async () => {
    const triggers: string[] = [];
    let calls = 0;
    const overflowing = chatModel({ provider: playProvider(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      calls += 1;
      throw new RokeError('prompt is too long: 300000 tokens > 200000 maximum', { kind: 'failure', code: 'CONTEXT_OVERFLOW', retryable: false });
    }), system: SYSTEM });
    const model: Model = {
      ...overflowing,
      compact(ask) {
        triggers.push(ask.trigger);

        return {};
      },
    };
    const history: Message[] = [{ role: 'user', content: [{ type: 'text', text: 'q1' }] }, ...exchange('tu-hist')];

    const { events } = await eventsAndMessages(makeInput({ model, messages: history }));

    expect(triggers).toEqual(['in-loop', 'overflow']);
    expect(calls).toBe(1);
    expect(compactionEvents(events)).toHaveLength(0);
    const modelFailed = events.filter((e) => e.type === 'execution.failed' && e.producer.kind === 'model');
    expect(modelFailed.map((e) => (e as { error: { code: string } }).error.code)).toEqual(['CONTEXT_OVERFLOW']);
  });

  test('a strategy that declines the overflow consultation surfaces the typed error', async () => {
    const consulted: string[] = [];
    const declining: CompactionStrategy = {
      compact(c) {
        consulted.push(c.trigger);

        return unchanged(c);
      },
    };
    const model = alwaysOverflowing({ compaction: { strategy: declining }, estimateTokens: estimateByCount });
    const history: Message[] = [{ role: 'user', content: [{ type: 'text', text: 'q1' }] }, ...exchange('tu-hist')];

    const { events } = await eventsAndMessages(makeInput({ model, messages: history }));

    expect(consulted).toEqual(['in-loop', 'overflow']);
    const modelFailed = events.filter((e) => e.type === 'execution.failed' && e.producer.kind === 'model');
    expect((modelFailed[0] as { error: { code: string } }).error.code).toBe('CONTEXT_OVERFLOW');
  });
});

describe('in-loop compaction under a harness, over a log', () => {
  const PROBE_CALL = { name: 'myTool', toolUseId: 'tu-1', input: {} };

  /** A strategy that, from the second model call on, replaces the compactable region with `message`. */
  function replacingWith(message: Message): CompactionStrategy {
    return { compact: (c) => (c.iteration >= 2 ? { messages: [message] } : unchanged(c)) };
  }

  function compacting(strategy: CompactionStrategy, turns: Array<string | ToolCall[]> = [[PROBE_CALL], 'done']): Model {
    return compactingModel(turns, [], { strategy });
  }

  async function turnUnder(model: Model): Promise<{ events: RuntimeEvent[]; outcome: string; inspect: () => Promise<FoldResult | undefined> }> {
    const harness = await openHarness({
      store: memoryStore(),
      model,
      executables: [createExecutable({ name: 'myTool', kind: 'action', description: 'mock', schema: z.object({}).passthrough(), execute: () => 'result' })],
    });
    const turn = harness.turn({ input: 'go', ownerId: 'u1' });
    const events = await collect(turn.events);

    const result = await turn.result;

    return { events, outcome: result.outcome, inspect: () => harness.log.inspect(result.sessionId) };
  }

  test('a compaction whose record the boundary refuses is skipped naming the code, and the turn succeeds', async () => {
    const { events, outcome } = await turnUnder(compacting(replacingWith({ role: 'user', content: [{ type: 'text', text: 'x'.repeat(300 * 1024) }] })));
    const skipped = events.find((e) => e.type === 'execution.progress' && e.details?.kind === 'compaction' && e.details.status === 'skipped');

    expect(outcome).toBe('success');
    expect(skipped?.type === 'execution.progress' ? skipped.details : undefined).toMatchObject({ reason: 'record refused', code: 'RECORD_TOO_LARGE' });
  });

  test('the model is consulted at turn entry, then before every model call, in order', async () => {
    const triggers: string[] = [];
    const { outcome } = await turnUnder(compacting({ compact: (c) => (triggers.push(c.trigger), unchanged(c)) }, [[PROBE_CALL], [{ ...PROBE_CALL, toolUseId: 'tu-2' }], 'done']));

    expect(outcome).toBe('success');
    expect(triggers).toEqual(['turn-entry', 'in-loop', 'in-loop', 'in-loop']);
  });

  test('over a writer, an op that drops a pinned entry is skipped naming it, nothing is recorded, and the turn succeeds', async () => {
    const named: string[] = [];
    const model: Model = {
      ...scriptedModel([[PROBE_CALL], 'done'], []),
      compact(ask) {
        const first = ask.pinned.values().next();

        if (first.done || ask.trigger !== 'in-loop') {
          return undefined;
        }

        named.push(first.value);

        return { drop: [first.value] };
      },
    };
    const { events, outcome, inspect } = await turnUnder(model);
    const refolded = (await inspect())!;

    expect(outcome).toBe('success');
    // Nothing is pinned before the first decision; then the decision and its answer are.
    expect(named).toEqual(['2']);
    expect(skippedDetails(events)).toEqual([expect.objectContaining({ reason: 'pinned', ids: ['2'] })]);
    expect(refolded.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer', 'decision']);
  });

  test('a compaction that applies mid-turn reaches no rebuild', async () => {
    const { events, outcome } = await turnUnder(compacting(replacingWith({ role: 'user', content: [{ type: 'text', text: 'summary' }] })));

    expect(outcome).toBe('success');
    expect(compactionEvents(events)).toHaveLength(1);
  });

  test('an action id a compaction dropped may be reused, and the refold holds it once', async () => {
    const summary: Message = { role: 'user', content: [{ type: 'text', text: 'summary' }] };
    // At the third call the pinned final decision is tu-2's, so the region replaced holds tu-1.
    const replacingAtThird: CompactionStrategy = { compact: (c) => (c.iteration === 3 ? { messages: [summary] } : unchanged(c)) };
    const { events, outcome, inspect } = await turnUnder(compacting(replacingAtThird, [[PROBE_CALL], [{ ...PROBE_CALL, toolUseId: 'tu-2' }], [PROBE_CALL], 'done']));
    const refolded = (await inspect())!;
    const ids = refolded.entries.flatMap((entry) => (entry.actions ?? []).map((action) => action.id));

    expect(outcome).toBe('success');
    expect(compactionEvents(events)).toHaveLength(1);
    expect(ids).toEqual(['tu-2', 'tu-1']);
  });
});
