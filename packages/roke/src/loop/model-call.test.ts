/**
 * Tests for callModel — focused on the four exit branches that previously lived
 * inline in the agent loop and were only exercised transitively:
 *
 * 1. Success — returns { ok: true, result } and yields no failure event.
 * 2. Abort-before-start — parent signal already aborted: fails fast, never calls
 *    the model, emits CANCELLED (or DEADLINE_EXCEEDED) with an 'aborted before start' message.
 * 3. Timeout — model exceeds modelTimeoutMs: emits MODEL_TIMEOUT.
 * 4. Model error — a throw from the model surfaces as an execution.failed event, not a
 *    throw: adaptModelStream catches it and converts it to an event (returning a
 *    synthetic empty result), which is why callModel needs no catch of its own around
 *    the model stream. callModel watches for that event and reports { ok: false } —
 *    it does not trust the synthetic empty-content result as if it were success.
 */

import { describe, test, expect } from 'bun:test';
import type {
  Decision,
  JsonObject,
  RuntimeEvent,
  ExecutionFailedEvent,
  ExecutionStartedEvent,
  Model,
  SpineEntry,
  TurnOpening,
} from '../core/index.js';
import type { Message, ModelStreamEvent, StreamResult } from '../chat/index.js';
import { RokeError, CoreErrors, eventsFor } from '../core/index.js';
import { adaptModelStream } from '../chat/index.js';
import { asModel } from '../runtime/index.js';
import type { ExecutableContext } from '../runtime/index.js';
import { memoryStore, SessionLog } from '../session/index.js';
import { newTurn } from '../harness/as-executable.js';
import { callModel, foldModelState, modelAsk } from './model-call.js';
import type { ModelCallOptions, ModelCallOutcome } from './model-call.js';
import { streamTurn } from './pipeline.js';
import type { PipelineConfig } from './pipeline.js';
import { ExecutableRegistry } from './executable-registry.js';
import { chatProcess, drain, spineOf, testAsk, transcriptModel } from './test-helpers.fixtures.js';
import { collectWithReturn } from '../runtime/stream/stream.fixtures.js';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function makeCtx(signal?: AbortSignal): ExecutableContext {
  const ctx: ExecutableContext = {
    executionId: 'model-call-test',
    producer: { id: 'turn:model-call-test', kind: 'turn', name: 'model-call-test' },
    signal,
    child() { return { executionId: crypto.randomUUID(), parentExecutionId: this.executionId, signal: this.signal, metadata: this.metadata }; },
    progress(message: string, details?: Record<string, unknown>): RuntimeEvent {
      return {
        type: 'execution.progress',
        executionId: this.executionId,
        timestamp: Date.now(),
        producer: this.producer,
        message,
        details: details ?? {},
      } as RuntimeEvent;
    },
    partial(value: unknown): RuntimeEvent {
      return eventsFor(this.executionId, this.producer).partial(value);
    },
  };
  return ctx;
}

function okModel(text = 'hello'): Model {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    yield { type: 'text_delta', text };
    yield { type: 'message_stop', stopReason: 'end_turn' };
    return { message: { role: 'assistant', content: [{ type: 'text', text }] }, stopReason: 'end_turn' };
  });
}

function slowModel(delayMs: number): Model {
  return chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(resolve, delayMs);
      params.ctx.signal?.addEventListener('abort', () => {
        clearTimeout(timer);
        reject(new Error('aborted'));
      }, { once: true });
    });
    yield { type: 'message_stop', stopReason: 'end_turn' };
    return { message: { role: 'assistant', content: [{ type: 'text', text: 'late' }] }, stopReason: 'end_turn' };
  });
}

// Ignores `signal` entirely and never yields — parked inside the chat generator forever.
// Exercises the wall-clock backstop: modelTimeoutMs must still terminate a
// third-party Model implementation that never observes the abort signal.
function nonCooperativeModel(): Model {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    await new Promise<void>(() => {});
    yield { type: 'text_delta', text: 'never' };
    return { message: { role: 'assistant', content: [] }, stopReason: 'end_turn' };
  });
}

function throwingModel(message: string): Model {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    throw new Error(message);
  });
}

async function callModelOver(
  overrides: Partial<ModelCallOptions> & { ctx: ExecutableContext; model: Model; messages?: Message[] },
): Promise<{ events: RuntimeEvent[]; outcome: ModelCallOutcome }> {
  const { messages = [{ role: 'user', content: [{ type: 'text', text: 'hi' }] }], ...rest } = overrides;
  const options: ModelCallOptions = { ask: testAsk(messages), entryCount: messages.length, ...rest };
  const { events, returned } = await collectWithReturn(callModel(options));
  return { events, outcome: returned };
}

function failureEvent(events: RuntimeEvent[]): ExecutionFailedEvent | undefined {
  return events.find((e) => e.type === 'execution.failed') as ExecutionFailedEvent | undefined;
}

function failureEventWithCode(events: RuntimeEvent[], code: string): ExecutionFailedEvent | undefined {
  return events.find(
    (e) => e.type === 'execution.failed' && (e as ExecutionFailedEvent).error.code === code,
  ) as ExecutionFailedEvent | undefined;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe('modelAsk', () => {
  test('copies data: changing the array it was built from does not reach the ask', () => {
    const data: unknown[] = ['first'];
    const ask = modelAsk({ state: undefined, executables: [], listedExecutables: [], data, iteration: 1 });
    data.push('late');

    expect(ask.data).toEqual(['first']);
    expect(ask.data).not.toBe(data);
  });
});

describe('callModel — success', () => {
  test('returns ok with the StreamResult and yields no failure event', async () => {
    const ctx = makeCtx();
    const { events, outcome } = await callModelOver({ ctx, model: okModel('done') });

    expect(outcome.ok).toBe(true);
    if (outcome.ok) {
      expect(outcome.resolved).toEqual({ kind: 'entry', entry: 'decision', op: 'finish', text: 'done' });
    }
    expect(failureEvent(events)).toBeUndefined();
  });

  test('no modelTimeoutMs means no AbortController is wired (parent signal flows through)', async () => {
    const ctx = makeCtx();
    const { outcome } = await callModelOver({ ctx, model: okModel(), modelTimeoutMs: undefined });
    expect(outcome.ok).toBe(true);
  });

  test('the started event carries the content-free summary, never the messages', async () => {
    const ctx = makeCtx();
    const messages = [{ role: 'user' as const, content: [{ type: 'text' as const, text: 'hi' }] }];
    const { events } = await callModelOver({ ctx, model: okModel(), messages });

    const started = events.find((e) => e.type === 'execution.started' && e.producer.kind === 'model') as ExecutionStartedEvent | undefined;
    if (!started) throw new Error('execution.started for model not found');
    expect(started.input).toEqual({ kind: 'summary', entryCount: 1 });
    expect(JSON.stringify(started)).not.toContain('hi');
  });

  test('a model call\'s started, completed and failed carry no action id', async () => {
    const succeeded = await callModelOver({ ctx: makeCtx(), model: okModel() });
    const failed = await callModelOver({ ctx: makeCtx(), model: throwingModel('boom') });
    const lifecycle = [...succeeded.events, ...failed.events].filter((e) => e.producer.kind === 'model' && ['execution.started', 'execution.completed', 'execution.failed'].includes(e.type));

    expect(lifecycle.map((e) => e.type)).toEqual(['execution.started', 'execution.completed', 'execution.started', 'execution.failed']);
    expect(lifecycle.filter((e) => Object.hasOwn(e, 'actionId'))).toEqual([]);
  });
});

/** A model that is a plain process: it speaks its own lifecycle and puts its own `input` on the start. */
function plainModel(text: string): Model {
  return transcriptModel(async function* (_call, ctx) {
    const emit = eventsFor(ctx.executionId, { id: 'model:plain', kind: 'model', name: 'plain' });

    yield emit.started({ ownInput: 'secret' });
    yield emit.partial(text);
    yield emit.completed({ kind: 'finish', text });
  });
}

describe('callModel — a plain process as the model', () => {
  const messages = [{ role: 'user' as const, content: [{ type: 'text' as const, text: 'hi' }] }];

  function startedOf(events: RuntimeEvent[]): ExecutionStartedEvent[] {
    return events.filter((e): e is ExecutionStartedEvent => e.type === 'execution.started' && e.producer.kind === 'model');
  }

  test('the summary replaces the input the process put on its start, with one start for the call', async () => {
    const { events, outcome } = await callModelOver({ ctx: makeCtx(), model: plainModel('hello'), messages });

    expect(startedOf(events).map((e) => e.input)).toEqual([{ kind: 'summary', entryCount: 1 }]);
    expect(outcome.ok && outcome.resolved.text).toBe('hello');
  });

  test('a raw chat generator wrapped by adaptModelStream runs through callModel', async () => {
    async function* chat(): AsyncGenerator<ModelStreamEvent, StreamResult> {
      yield { type: 'text_delta', text: 'raw' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: 'raw' }] }, stopReason: 'end_turn' };
    }

    const model: Model = transcriptModel((_call, ctx) => adaptModelStream(chat(), ctx));
    const { events, outcome } = await callModelOver({ ctx: makeCtx(), model });

    expect(outcome.ok && outcome.resolved.op).toBe('finish');
    expect(events.filter((e) => e.type === 'execution.partial').map((e) => e.value)).toEqual(['raw']);
  });

  test('a plain process that fails retryably once then completes is retried with one start and one end', async () => {
    let attempts = 0;
    const flaky: Model = transcriptModel(async function* (call, ctx) {
      if (++attempts > 1) {
        yield* plainModel('second').decide(call, ctx);
        return;
      }

      const emit = eventsFor(ctx.executionId, { id: 'model:plain', kind: 'model', name: 'plain' });

      yield emit.started();
      yield emit.failed({ code: CoreErrors.MODEL_REQUEST_FAILED.code, message: 'upstream 503', kind: 'failure', retryable: true });
    });

    const { events, outcome } = await callModelOver({ ctx: makeCtx(), model: flaky, retry: { maxRetries: 2, baseDelayMs: 1, jitter: false } });

    expect(attempts).toBe(2);
    expect(startedOf(events)).toHaveLength(1);
    expect(events.filter((e) => e.type === 'execution.failed')).toHaveLength(0);
    expect(events.filter((e) => e.type === 'execution.completed')).toHaveLength(1);
    expect(outcome.ok).toBe(true);
  });
});

describe('callModel — a raw process that breaks its lifecycle', () => {
  function modelEvents(events: RuntimeEvent[]): RuntimeEvent[] {
    return events.filter((event) => event.producer.kind === 'model');
  }

  function failureCodes(events: RuntimeEvent[]): string[] {
    return modelEvents(events).flatMap((event) => (event.type === 'execution.failed' ? [event.error.code] : []));
  }

  function startsIn(events: RuntimeEvent[]): number {
    return modelEvents(events).filter((event) => event.type === 'execution.started').length;
  }

  function startedThen(rest: (signal: AbortSignal | undefined) => Promise<void>): Model {
    return transcriptModel(async function* (_call, ctx) {
      const emit = eventsFor(ctx.executionId, { id: 'model:plain', kind: 'model', name: 'plain' });

      yield emit.started();
      yield emit.progress('working');
      await rest(ctx.signal);
    });
  }

  test('ending after its start with no terminal fails the call as UNHANDLED', async () => {
    const { events } = await callModelOver({ ctx: makeCtx(), model: startedThen(async () => { }) });

    expect(startsIn(events)).toBe(1);
    expect(failureCodes(events)).toEqual([CoreErrors.UNHANDLED.code]);
  });

  test('throwing after its start fails the call with the thrown error\'s code', async () => {
    const model = startedThen(async () => {
      throw new RokeError('provider down', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: false });
    });
    const { events } = await callModelOver({ ctx: makeCtx(), model });

    expect(startsIn(events)).toBe(1);
    expect(failureCodes(events)).toEqual(['MODEL_REQUEST_FAILED']);
  });

  test('throwing synchronously at call time starts and fails the call', async () => {
    const { events } = await callModelOver({ ctx: makeCtx(), model: transcriptModel(() => { throw new Error('boom'); }) });

    expect(startsIn(events)).toBe(1);
    expect(failureCodes(events)).toEqual([CoreErrors.UNHANDLED.code]);
  });

  test('nothing is passed through after the process\'s own terminal', async () => {
    const model: Model = transcriptModel(async function* (call, ctx) {
      yield* plainModel('first').decide(call, ctx);
      yield eventsFor(ctx.executionId, { id: 'model:x', kind: 'model', name: 'x' }).progress('late');
    });
    const { events } = await callModelOver({ ctx: makeCtx(), model });

    expect(events.at(-1)?.type).toBe('execution.completed');
  });

  test('a process that ignores the signal is closed with MODEL_TIMEOUT after modelTimeoutMs, with one start', async () => {
    const model = startedThen(() => new Promise<void>(() => { }));
    const { events, outcome } = await callModelOver({ ctx: makeCtx(), model, modelTimeoutMs: 30 });

    expect(startsIn(events)).toBe(1);
    expect(failureCodes(events)).toEqual([CoreErrors.MODEL_TIMEOUT.code]);
    expect(outcome.ok).toBe(false);
  });

  test('a process that returns cleanly on abort is closed with MODEL_TIMEOUT, not UNHANDLED', async () => {
    const model = startedThen((signal) => new Promise<void>((resolve) => signal?.addEventListener('abort', () => resolve(), { once: true })));
    const { events } = await callModelOver({ ctx: makeCtx(), model, modelTimeoutMs: 30 });

    expect(startsIn(events)).toBe(1);
    expect(failureCodes(events)).toEqual([CoreErrors.MODEL_TIMEOUT.code]);
  });
});

describe('callModel — retry keys on the call\'s execution id', () => {
  test('a process that labels itself another kind is stamped as the model and its retryable failure is retried', async () => {
    let attempts = 0;
    const offKind: Model = transcriptModel(async function* (_call, ctx) {
      const emit = eventsFor(ctx.executionId, { id: 'custom', kind: 'turn', name: 'custom' });

      attempts += 1;
      yield emit.started();
      yield emit.failed({ code: CoreErrors.MODEL_REQUEST_FAILED.code, message: 'upstream 503', kind: 'failure', retryable: true });
    });

    const { events, outcome } = await callModelOver({ ctx: makeCtx(), model: offKind, retry: { maxRetries: 2, baseDelayMs: 1, jitter: false } });

    expect(attempts).toBe(3);
    expect(outcome.ok).toBe(false);
    expect(events.filter((e) => e.type === 'execution.failed').map((e) => e.producer.kind)).toEqual(['model']);
  });
});

describe('callModel — retry is explicit', () => {
  test('a raw non-RokeError throw is not retried, whatever it says', async () => {
    let attempts = 0;
    const model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      attempts += 1;
      throw new Error('fetch failed: ECONNRESET');
    });
    const { outcome } = await callModelOver({ ctx: makeCtx(), model, retry: { maxRetries: 2, baseDelayMs: 1, jitter: false } });

    expect(attempts).toBe(1);
    expect(!outcome.ok && outcome.retryable).toBe(false);
  });
});

describe('callModel — abort before start', () => {
  test('already-aborted parent signal fails fast without calling the model', async () => {
    let called = false;
    const model: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      called = true;
      yield { type: 'message_stop', stopReason: 'end_turn' };
      return { message: { role: 'assistant', content: [] }, stopReason: 'end_turn' };
    });

    const controller = new AbortController();
    controller.abort();
    const { events, outcome } = await callModelOver({ ctx: makeCtx(controller.signal), model, modelTimeoutMs: 1000 });

    expect(called).toBe(false);
    expect(outcome.ok).toBe(false);
    const failed = failureEvent(events);
    expect(failed?.error.code).toBe(CoreErrors.CANCELLED.code);
    expect(failed?.error.message).toContain('aborted before start');
    expect(failed?.error.retryable).toBe(false);
  });

  test('fails under the model call\'s own execution, never the loop\'s', async () => {
    const controller = new AbortController();
    controller.abort();
    const { events } = await callModelOver({ ctx: makeCtx(controller.signal), model: okModel(), modelTimeoutMs: 1000 });

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.failed']);
    const [started, failed] = events;
    expect(failed!.executionId).toBe(started!.executionId);
    expect(failed!.executionId).not.toBe('model-call-test');
    expect(failed!.producer).toMatchObject({ kind: 'model', parentExecutionId: 'model-call-test' });
    expect((started as ExecutionStartedEvent).input).toEqual({ kind: 'summary', entryCount: 1 });
  });

  test('DEADLINE_EXCEEDED reason is preserved as the error code', async () => {
    const controller = new AbortController();
    controller.abort(CoreErrors.DEADLINE_EXCEEDED.code);
    const { events, outcome } = await callModelOver({ ctx: makeCtx(controller.signal), model: okModel(), modelTimeoutMs: 1000 });

    expect(outcome.ok).toBe(false);
    expect(failureEvent(events)?.error.code).toBe(CoreErrors.DEADLINE_EXCEEDED.code);
  });

  test('without modelTimeoutMs, an already-aborted signal does NOT short-circuit before start', async () => {
    // The fail-fast guard only runs when a timeout controller is in play. Without
    // modelTimeoutMs the parent signal is handed straight to the model.
    const controller = new AbortController();
    controller.abort();
    const { events } = await callModelOver({ ctx: makeCtx(controller.signal), model: okModel() });
    const failed = failureEvent(events);
    // No 'aborted before start' fast-path event was emitted from the guard.
    expect(failed?.error.message?.includes('aborted before start') ?? false).toBe(false);
  });
});

describe('callModel — timeout', () => {
  test('emits MODEL_TIMEOUT when the model exceeds modelTimeoutMs', async () => {
    const { events, outcome } = await callModelOver({ ctx: makeCtx(), model: slowModel(500), modelTimeoutMs: 20 });

    expect(outcome.ok).toBe(false);
    // The model call's own execution.failed carries the classified MODEL_TIMEOUT; nothing
    // is overlaid on top, so it is the only failure for the call.
    const failures = events.filter((e) => e.type === 'execution.failed');
    expect(failures).toHaveLength(1);
    const failed = failureEventWithCode(events, CoreErrors.MODEL_TIMEOUT.code);
    expect(failed?.producer.kind).toBe('model');
    expect(failed?.error.message).toContain('timed out');
  });

  test('model completing before the timeout produces no MODEL_TIMEOUT event', async () => {
    const { events, outcome } = await callModelOver({ ctx: makeCtx(), model: slowModel(5), modelTimeoutMs: 500 });

    expect(outcome.ok).toBe(true);
    const timeouts = events.filter(
      (e) => e.type === 'execution.failed' && (e as ExecutionFailedEvent).error.code === CoreErrors.MODEL_TIMEOUT.code,
    );
    expect(timeouts.length).toBe(0);
  });

  test('a model that ignores signal and never yields is still terminated by modelTimeoutMs (wall-clock backstop)', async () => {
    const { events, outcome } = await callModelOver({
      ctx: makeCtx(),
      model: nonCooperativeModel(),
      modelTimeoutMs: 30,
    });

    expect(outcome.ok).toBe(false);
    const failed = failureEventWithCode(events, CoreErrors.MODEL_TIMEOUT.code);
    expect(failed).toBeDefined();
    expect(failed?.error.message).toContain('timed out');
  });

  test('a non-timeout parent abort (mid-call cancel) reports ok: false, not a false success', async () => {
    // modelTimeoutMs wires up modelController, but the parent signal aborts with a
    // CANCELLED reason well before the timer fires — modelController.signal.aborted
    // is true via onParentAbort, but its reason is not MODEL_TIMEOUT. Before the fix,
    // callModel's ok check only fired on reason === MODEL_TIMEOUT, so this case fell
    // through to `return { ok: true, result: streamResult }` despite the abort.
    const controller = new AbortController();
    setTimeout(() => controller.abort(CoreErrors.CANCELLED.code), 10);

    const { events, outcome } = await callModelOver({
      ctx: makeCtx(controller.signal),
      model: slowModel(500),
      modelTimeoutMs: 5000,
    });

    expect(outcome.ok).toBe(false);
    // No synthetic MODEL_TIMEOUT event — the CANCELLED failure already came from
    // adaptModelStream/withModelRetry; callModel must not add a second one.
    const timeouts = events.filter(
      (e) => e.type === 'execution.failed' && (e as ExecutionFailedEvent).error.code === CoreErrors.MODEL_TIMEOUT.code,
    );
    expect(timeouts.length).toBe(0);
    const failed = failureEventWithCode(events, CoreErrors.CANCELLED.code);
    expect(failed).toBeDefined();
  });

  test('the per-call model timeout interrupts retry backoff immediately, not after the full delay (C4)', async () => {
    // A model that always fails retryably, paired with a long backoff and a short
    // modelTimeoutMs. Regression: callModel used to pass its own outer ctx (parent-
    // scoped) into withModelRetry instead of the model-scoped signal, so the retry
    // backoff slept out its full delay before ever noticing this frame's own timer
    // had already fired.
    const retryableModel: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      throw new RokeError('upstream 503', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
    });

    const start = Date.now();
    const { outcome } = await callModelOver({
      ctx: makeCtx(),
      model: retryableModel,
      modelTimeoutMs: 30,
      retry: { maxRetries: 3, baseDelayMs: 5000, jitter: false },
    });

    expect(outcome.ok).toBe(false);
    expect(Date.now() - start).toBeLessThan(1000);
  });

  test('a parent cancel during retry backoff is reported as CANCELLED and interrupted, not MODEL_REQUEST_FAILED', async () => {
    const retryableModel: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      throw new RokeError('upstream 503', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
    });
    const controller = new AbortController();
    setTimeout(() => controller.abort(), 20);

    const { outcome } = await callModelOver({
      ctx: makeCtx(controller.signal),
      model: retryableModel,
      modelTimeoutMs: 5_000,
      retry: { maxRetries: 3, baseDelayMs: 5000, jitter: false },
    });

    expect(outcome).toMatchObject({ ok: false, code: CoreErrors.CANCELLED.code, kind: 'interrupted' });
  });
});

describe('callModel — model error', () => {
  test('a model throw surfaces as a failure event (converted by the adapter, not re-thrown) and reports ok: false', async () => {
    const { events, outcome } = await callModelOver({
      ctx: makeCtx(),
      model: throwingModel('upstream 500'),
      retry: { maxRetries: 0 },
    });

    // adaptModelStream catches the throw, emits execution.failed, and returns a
    // synthetic empty StreamResult — callModel must not trust that synthetic result
    // as a real success, or a caller falling back to prior transcript text on
    // `!outcome.ok` would never see this as a failure.
    const failed = failureEvent(events);
    expect(failed).toBeDefined();
    expect(failed?.error.message).toContain('upstream 500');
    expect(failed?.producer.kind).toBe('model');
    expect(outcome.ok).toBe(false);
  });
});

describe('foldModelState', () => {
  const REQUEST: Message = { role: 'user', content: [{ type: 'text', text: 'go' }] };
  const DECIDED: Message = { role: 'assistant', content: [{ type: 'tool_use', name: 'probe', toolUseId: 'tu-1', input: {} }] };
  const ANSWERED: Message = { role: 'user', content: [{ type: 'tool_result', toolUseId: 'tu-1', status: 'success', content: [{ type: 'text', text: 'ok' }] }] };

  test('seeds with init(request) and folds every entry in spine order', () => {
    const request: TurnOpening = { kind: 'resume', payload: { approve: true } };
    const entries = spineOf([REQUEST, DECIDED, ANSWERED]).entries;
    const seeds: TurnOpening[] = [];
    const model = {
      init(seed: TurnOpening): SpineEntry[] {
        seeds.push(seed);

        return [];
      },
      evolve(state: SpineEntry[], entry: SpineEntry): SpineEntry[] {
        state.push(entry);

        return state;
      },
    };

    const folded = foldModelState(model, request, entries);

    expect(folded.map((entry) => entry.kind)).toEqual(['opening', 'decision', 'answer']);
    expect(folded.every((entry, i) => entry === entries[i])).toBe(true);
    expect(seeds).toEqual([request]);
  });
});

describe('a JSON opening, live and on refold', () => {
  const READING = { sensor: 'boiler', readings: [95, 96], nested: { ok: true, none: null } };

  // Keeps every request `init` is handed and every opening `evolve` is handed; finishes at once.
  function watching(seeds: TurnOpening[], openings: SpineEntry[]): Model {
    return asModel<JsonObject, null>({
      init(request) {
        seeds.push(request);

        return null;
      },
      evolve(state, entry) {
        if (entry.kind === 'opening') {
          openings.push(entry);
        }

        return state;
      },
      decide: async function* (): AsyncGenerator<never, Decision> {
        return { kind: 'finish', text: 'done' };
      },
    }, { id: 'rules:watching', name: 'watching' });
  }

  function configOver(log: SessionLog, model: Model): PipelineConfig {
    return { model, sessionLog: log, registry: new ExecutableRegistry([]), loopConfig: { budget: { maxIterations: 3, maxDurationMs: 10_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } } };
  }

  test('reaches init and evolve strictly equal to what was sent, live, from a cold fold, and on the next turn', async () => {
    const store = memoryStore();
    const seeds: TurnOpening[] = [];
    const openings: SpineEntry[] = [];
    const first = await drain(streamTurn(configOver(new SessionLog(store), watching(seeds, openings)), newTurn({ input: READING, ownerId: 'u1' })));
    const cold = (await new SessionLog(store).inspect(first.sessionId))!.entries;
    const later: SpineEntry[] = [];

    await drain(streamTurn(configOver(new SessionLog(store), watching([], later)), newTurn({ input: 'again', sessionId: first.sessionId })));

    expect(first.outcome).toBe('success');
    expect(seeds[0]!.kind === 'request' ? seeds[0]!.input : undefined).toStrictEqual(READING);
    expect(openings.map((entry) => entry.input)).toStrictEqual([READING]);
    expect(cold[0]!.input).toStrictEqual(READING);
    expect(later.map((entry) => entry.input)).toStrictEqual([READING, 'again']);
  });
});
