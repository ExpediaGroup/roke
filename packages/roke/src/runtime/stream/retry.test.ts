import { describe, test, expect } from 'bun:test';
import type {
  RuntimeEvent,
  Decision,
  ExecutionContext,
  ControlWarningEvent,
  ExecutionFailedEvent,
  ProducerRef,
  RuntimeError,
} from '../../core/index.js';
import type { ModelStreamEvent, StreamResult } from '../../chat/index.js';
import { RokeError, CoreErrors, eventsFor, toRuntimeError } from '../../core/index.js';
import { CONTENT_DETAIL_KEY, MAX_HELD_BEFORE_CONTENT } from './hold-until-commit.js';
import { asModel, stateless } from './as-model.js';
import { withModelRetry } from './retry.js';
import type { RetryConfig } from './retry.js';
import { adaptModelStream } from '../../chat/index.js';
import { testClock } from '../kernel/clock.fixtures.js';
import { succeed } from '../kernel/exit.js';
import { isWatchedBy } from '../kernel/run.js';
import { FINALIZER_BUDGET_MS, rootScope } from '../kernel/scope.js';
import type { Outcome } from './lifecycle.js';
import { collectWithReturn } from './stream.fixtures.js';

const ctx: ExecutionContext = { executionId: 'test-ctx' };
const owner = { executionId: 'call', producer: { id: 'model:test', kind: 'model', name: 'test' } } as const;

// A consumer that closes the stream early has no outcome to hand back, but `return()` is typed to take one.
const abandonedOutcome: Outcome<Decision> = {
  ok: true,
  value: { kind: 'finish' },
};

/** Narrows an Outcome to its failure branch, failing the test with a clear message otherwise. */
function expectFailed(outcome: Outcome<Decision>): Extract<Outcome<Decision>, { ok: false }> {
  if (outcome.ok) {
    throw new Error('expected a failed Outcome, got ok');
  }
  return outcome;
}

// Backoff delay math and abort-aware sleep now live in `../cancel.js`
// (`exponentialSchedule`, `sleep`) with their own tests in `cancel.test.ts`;
// this file covers only `withModelRetry`'s own streaming/event contract.

const SERVICE_UNAVAILABLE = new RokeError('Bedrock API error: 503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });

// One attempt's model stream: a progress note, then whatever `ending` does.
function noting(note: string, ending: () => Promise<StreamResult> | StreamResult): AsyncGenerator<ModelStreamEvent, StreamResult> {
  return (async function* () {
    yield { type: 'warning', code: 'NOTE', message: note };

    return ending();
  })();
}

function throwsUnavailable(): never {
  throw SERVICE_UNAVAILABLE;
}

function repliedWith(text: string): StreamResult {
  return { message: { role: 'assistant', content: [{ type: 'text', text }] }, stopReason: 'end_turn' };
}

function notesIn(events: readonly RuntimeEvent[]): string[] {
  return events.flatMap((event) => (event.type === 'execution.progress' ? [event.message ?? ''] : []));
}

describe('withModelRetry', () => {
  test('no config = no retry, single attempt', async () => {
    let callCount = 0;

    const { returned } = await collectWithReturn(withModelRetry(
      () => {
        callCount++;
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            yield { type: 'text_delta', text: 'hi' };
            yield { type: 'message_stop', stopReason: 'end_turn' };
            return { message: { role: 'assistant', content: [{ type: 'text', text: 'hi' }] }, stopReason: 'end_turn' };
          })(),
          { executionId: 'call', parentExecutionId: ctx.executionId },
        );
      },
      undefined,
      ctx, { owner }));

    expect(callCount).toBe(1);
    expect(returned.ok).toBe(true);
    expect(returned.ok && returned.value.kind).toBe('finish');
  });

  test('a nested call\'s forwarded failed terminal is not read as the call\'s own: no retry, settled on the owner\'s terminal', async () => {
    let callCount = 0;
    const nested = { id: 'model:nested', kind: 'model', name: 'nested', parentExecutionId: 'call' } as const;
    const own = { id: 'model:test', kind: 'model', name: 'test' } as const;

    const { events, returned } = await collectWithReturn(withModelRetry(
      async function* () {
        callCount++;
        yield eventsFor('call', own).started();
        yield eventsFor('nested-call', nested).started();
        yield eventsFor('nested-call', nested).failed({ code: CoreErrors.MODEL_RETRYABLE.code, message: '503', kind: 'failure', retryable: true });
        yield eventsFor('call', own).completed({ kind: 'finish', text: 'ok' });
      },
      { maxRetries: 2, baseDelayMs: 1, jitter: false },
      ctx,
      { owner },
    ));

    expect(callCount).toBe(1);
    expect(returned.ok && returned.value).toEqual({ kind: 'finish', text: 'ok' });
    expect(events.filter((e) => e.type === 'execution.failed').map((e) => e.executionId)).toEqual(['nested-call']);
  });

  test('retryable error triggers retry, succeeds on second attempt', async () => {
    let callCount = 0;
    const config: RetryConfig = { maxRetries: 2, baseDelayMs: 1, jitter: false };

    const { events } = await collectWithReturn(withModelRetry(
      () => {
        callCount++;
        if (callCount === 1) {
          return adaptModelStream(
            (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
              throw new RokeError('Bedrock API error: 503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
            })(),
            { executionId: 'call', parentExecutionId: ctx.executionId },
          );
        }
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            yield { type: 'text_delta', text: 'ok' };
            yield { type: 'message_stop', stopReason: 'end_turn' };
            return { message: { role: 'assistant', content: [{ type: 'text', text: 'ok' }] }, stopReason: 'end_turn' };
          })(),
          { executionId: 'call', parentExecutionId: ctx.executionId },
        );
      },
      config,
      ctx, { owner }));

    expect(callCount).toBe(2);
    const started = events.filter((e) => e.type === 'execution.started');
    const failed = events.filter((e) => e.type === 'execution.failed');
    const completed = events.filter((e) => e.type === 'execution.completed');
    const warnings = events.filter((e) => e.type === 'control.warning');
    expect(started.length).toBe(1);
    expect(failed.length).toBe(0);
    expect(completed.length).toBe(1);
    expect(warnings.length).toBe(1);
    expect((warnings[0] as ControlWarningEvent).guardName).toBe('modelRetry');
  });

  test('non-retryable error does NOT trigger retry', async () => {
    let callCount = 0;
    const config: RetryConfig = { maxRetries: 3, baseDelayMs: 1, jitter: false };

    const { events } = await collectWithReturn(withModelRetry(
      () => {
        callCount++;
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            throw new Error('Bedrock API error: 400 Bad Request');
          })(),
          { executionId: 'call', parentExecutionId: ctx.executionId },
        );
      },
      config,
      ctx, { owner }));

    expect(callCount).toBe(1);
    const failed = events.filter((e) => e.type === 'execution.failed') as ExecutionFailedEvent[];
    expect(failed.length).toBe(1);
    expect(failed[0]!.error.retryable).toBeFalsy();
  });

  test('never retries a CONTEXT_OVERFLOW failure, even when marked retryable (decision 9)', async () => {
    let callCount = 0;
    const config: RetryConfig = { maxRetries: 3, baseDelayMs: 1, jitter: false };

    const { events } = await collectWithReturn(withModelRetry(
      () => {
        callCount++;
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            // Deliberately retryable:true to prove the code-based exclusion, not the flag.
            throw new RokeError('prompt is too long', { code: 'CONTEXT_OVERFLOW', kind: 'failure', retryable: true });
          })(),
          { executionId: 'call', parentExecutionId: ctx.executionId },
        );
      },
      config,
      ctx, { owner }));

    expect(callCount).toBe(1);
    const failed = events.filter((e) => e.type === 'execution.failed') as ExecutionFailedEvent[];
    expect(failed.length).toBe(1);
    expect(failed[0]!.error.code).toBe(CoreErrors.CONTEXT_OVERFLOW.code);
  });

  test('retry exhaustion emits non-retryable execution.failed with MODEL_REQUEST_FAILED', async () => {
    let callCount = 0;
    const config: RetryConfig = { maxRetries: 2, baseDelayMs: 1, jitter: false };

    const { events, returned } = await collectWithReturn(withModelRetry(
      () => {
        callCount++;
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            throw new RokeError('Bedrock API error: 503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
          })(),
          { executionId: 'call', parentExecutionId: ctx.executionId },
        );
      },
      config,
      ctx, { owner }));

    expect(callCount).toBe(3);
    const started = events.filter((e) => e.type === 'execution.started');
    expect(started.length).toBe(1);
    const failed = events.filter((e) => e.type === 'execution.failed') as ExecutionFailedEvent[];
    expect(failed.length).toBe(1);
    const warnings = events.filter((e) => e.type === 'control.warning');
    expect(warnings.length).toBe(2);

    const terminal = failed[0]!;
    expect(terminal.error.code).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
    expect(terminal.error.retryable).toBe(false);
    expect(terminal.error.details).toEqual(
      expect.objectContaining({ exhaustedRetries: 2 }),
    );
    // The returned Outcome mirrors the terminal event just yielded — no fake
    // empty-success result for a caller to mistake for a real reply.
    expect(expectFailed(returned).error.code).toBe(CoreErrors.MODEL_REQUEST_FAILED.code);
  });

  test('warning events include attempt details', async () => {
    const config: RetryConfig = { maxRetries: 1, baseDelayMs: 1, jitter: false };

    const { events } = await collectWithReturn(withModelRetry(
      () => {
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            throw new RokeError('Bedrock API error: 503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
          })(),
          { executionId: 'call', parentExecutionId: ctx.executionId },
        );
      },
      config,
      ctx, { owner }));

    const warning = events.find((e) => e.type === 'control.warning') as ControlWarningEvent;
    expect(warning).toBeDefined();
    expect(warning.guardName).toBe('modelRetry');
    expect(warning.details).toEqual(expect.objectContaining({
      attempt: 1,
      maxRetries: 1,
      errorCode: 'MODEL_REQUEST_FAILED',
    }));
  });

  test('abort during backoff sleep stops retrying and yields terminal failure', async () => {
    let callCount = 0;
    const controller = new AbortController();
    const ctxWithSignal: ExecutionContext = { executionId: 'test-abort', signal: controller.signal };
    const config: RetryConfig = { maxRetries: 3, baseDelayMs: 5000, jitter: false };

    setTimeout(() => controller.abort(), 20);

    const { events } = await collectWithReturn(withModelRetry(
      () => {
        callCount++;
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            throw new RokeError('Bedrock API error: 503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
          })(),
          { executionId: 'call', parentExecutionId: ctxWithSignal.executionId },
        );
      },
      config,
      ctxWithSignal, { owner }));

    expect(callCount).toBe(1);
    const failed = events.filter((e) => e.type === 'execution.failed') as ExecutionFailedEvent[];
    expect(failed).toHaveLength(1);
    // The attempt's held started goes out before the failure reported on it: no orphan terminal.
    const startedAt = events.findIndex((e) => e.type === 'execution.started' && e.executionId === 'call');
    expect(startedAt).toBeGreaterThanOrEqual(0);
    expect(startedAt).toBeLessThan(events.indexOf(failed[0]!));
    expect(failed[0]!.executionId).toBe('call');
    expect(failed[0]!.error.retryable).toBe(false);
    expect(failed[0]!.error.message).toContain('during retry backoff');
    expect(failed[0]!.error.details).toMatchObject({ abortedAtAttempt: 1 });
    expect(events.some((e) => e.type === 'control.warning')).toBe(true);
  });

  test('abort during backoff is an interrupted failure classified from the signal reason (MODEL_TIMEOUT)', async () => {
    const reason = 'MODEL_TIMEOUT';
    const controller = new AbortController();
    const ctxWithSignal: ExecutionContext = { executionId: 'test-abort-classified', signal: controller.signal };
    const config: RetryConfig = { maxRetries: 3, baseDelayMs: 5000, jitter: false };

    setTimeout(() => controller.abort(reason), 20);

    const { events, returned } = await collectWithReturn(withModelRetry(
      () => {
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            throw new RokeError('Bedrock API error: 503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
          })(),
          { executionId: 'call', parentExecutionId: ctxWithSignal.executionId },
        );
      },
      config,
      ctxWithSignal, { owner }));

    const failed = events.filter((e) => e.type === 'execution.failed') as ExecutionFailedEvent[];
    expect(failed).toHaveLength(1);
    expect(failed[0]!.error).toMatchObject({ code: reason, kind: 'interrupted', reason, scope: 'local', retryable: false });
    expect(expectFailed(returned).error).toMatchObject(failed[0]!.error);
  });

  test('an already-aborted signal pulls no attempt: the owner speaks with a start and the signal\'s own interruption', async () => {
    const controller = new AbortController();
    const ctxWithSignal: ExecutionContext = { executionId: 'test-abort-pre', signal: controller.signal };
    const config: RetryConfig = { maxRetries: 3, baseDelayMs: 5000, jitter: false };
    let pulled = false;

    controller.abort();

    const { events, returned } = await collectWithReturn(withModelRetry(
      () => adaptModelStream(
        (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
          pulled = true;
          throw new Error('unreachable');
        })(),
        { executionId: 'call', parentExecutionId: ctxWithSignal.executionId },
      ),
      config,
      ctxWithSignal, { owner }));

    expect(pulled).toBe(false);
    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.failed']);
    expect(events.every((event) => event.executionId === 'call')).toBe(true);
    expect(expectFailed(returned).error).toMatchObject({ code: CoreErrors.CANCELLED.code, kind: 'interrupted' });
  });

  test('partials arrive live under retry config (commit-point streaming)', async () => {
    const config: RetryConfig = { maxRetries: 2, baseDelayMs: 1, jitter: false };
    let releaseSecondChunk: (() => void) | undefined;
    const secondChunkGate = new Promise<void>((resolve) => { releaseSecondChunk = resolve; });

    const gen = withModelRetry(
      () => adaptModelStream(
        (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
          yield { type: 'text_delta', text: 'first' };
          await secondChunkGate;
          yield { type: 'text_delta', text: 'second' };
          yield { type: 'message_stop', stopReason: 'end_turn' };
          return { message: { role: 'assistant', content: [{ type: 'text', text: 'firstsecond' }] }, stopReason: 'end_turn' };
        })(),
        { executionId: 'call', parentExecutionId: ctx.executionId },
      ),
      config,
      ctx, { owner });

    const first = await gen.next();
    expect(first.done).toBe(false);
    expect(first.value).toMatchObject({ type: 'execution.started' });

    const second = await gen.next();
    expect(second.done).toBe(false);
    expect(second.value).toMatchObject({ type: 'execution.partial' });

    releaseSecondChunk!();
    const { events } = await collectWithReturn(gen);
    expect(events.some((e) => e.type === 'execution.partial')).toBe(true);
  });

  test('mid-stream retryable failure after commit does not retry', async () => {
    let callCount = 0;
    const config: RetryConfig = { maxRetries: 2, baseDelayMs: 1, jitter: false };

    const { events, returned } = await collectWithReturn(withModelRetry(
      () => {
        callCount++;
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            yield { type: 'text_delta', text: 'partial' };
            throw new RokeError('Bedrock API error: 503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
          })(),
          { executionId: 'call', parentExecutionId: ctx.executionId },
        );
      },
      config,
      ctx, { owner }));

    expect(callCount).toBe(1);
    const partials = events.filter((e) => e.type === 'execution.partial');
    const failed = events.filter((e) => e.type === 'execution.failed') as ExecutionFailedEvent[];
    const warnings = events.filter((e) => e.type === 'control.warning') as ControlWarningEvent[];
    expect(partials.length).toBe(1);
    expect(failed.length).toBe(1);
    expect(failed[0]!.error.retryable).toBe(false);
    expect(warnings.length).toBe(1);
    expect(warnings[0]!.guardName).toBe('modelRetry');
    expect(warnings[0]!.details).toEqual(expect.objectContaining({ midStream: true }));
    expect(returned.ok).toBe(false);
  });

  test('a progress event then a retryable 503 retries: the discarded attempt\'s progress is dropped and the succeeding attempt\'s is yielded', async () => {
    let callCount = 0;
    const config: RetryConfig = { maxRetries: 2, baseDelayMs: 1, jitter: false };

    const { events, returned } = await collectWithReturn(withModelRetry(
      () => {
        callCount++;

        return adaptModelStream(
          callCount === 1 ? noting('first attempt', throwsUnavailable) : noting('second attempt', () => repliedWith('ok')),
          { executionId: 'call', parentExecutionId: ctx.executionId },
        );
      },
      config,
      ctx, { owner }));

    expect(callCount).toBe(2);
    expect(notesIn(events)).toEqual(['second attempt']);
    expect(events.filter((event) => event.type === 'execution.started')).toHaveLength(1);
    expect(events.filter((event) => event.type === 'execution.failed')).toHaveLength(0);
    expect(returned.ok).toBe(true);
  });

  test('a control.warning before a retryable failure is held and dropped with the attempt', async () => {
    let callCount = 0;
    const config: RetryConfig = { maxRetries: 2, baseDelayMs: 1, jitter: false };
    const emit = eventsFor('call', owner.producer);

    const { events } = await collectWithReturn(withModelRetry(
      async function* () {
        callCount++;
        yield emit.started();
        yield { type: 'control.warning', executionId: 'call', timestamp: Date.now(), producer: owner.producer, guardName: 'attempt', message: `attempt ${callCount}` } satisfies ControlWarningEvent;

        if (callCount === 1) {
          yield emit.failed(toRuntimeError(SERVICE_UNAVAILABLE));

          return;
        }

        yield emit.completed({ kind: 'finish' });
      },
      config,
      ctx, { owner }));

    const attemptWarnings = events.filter((event): event is ControlWarningEvent => event.type === 'control.warning' && event.guardName === 'attempt');

    expect(callCount).toBe(2);
    expect(attemptWarnings.map((warning) => warning.message)).toEqual(['attempt 2']);
  });

  test('progress then a partial then a retryable failure takes the mid-stream path, with the progress ahead of the partial', async () => {
    let callCount = 0;
    const config: RetryConfig = { maxRetries: 2, baseDelayMs: 1, jitter: false };

    const { events, returned } = await collectWithReturn(withModelRetry(
      () => {
        callCount++;

        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            yield { type: 'warning', code: 'NOTE', message: 'before output' };
            yield { type: 'text_delta', text: 'partial' };
            throw SERVICE_UNAVAILABLE;
          })(),
          { executionId: 'call', parentExecutionId: ctx.executionId },
        );
      },
      config,
      ctx, { owner }));

    const failed = events.filter((event): event is ExecutionFailedEvent => event.type === 'execution.failed');
    const midStream = events.filter((event): event is ControlWarningEvent => event.type === 'control.warning');

    expect(callCount).toBe(1);
    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.progress', 'execution.partial', 'control.warning', 'execution.failed']);
    expect(midStream[0]!.details).toMatchObject({ midStream: true });
    expect(failed[0]!.error.retryable).toBe(false);
    expect(returned.ok).toBe(false);
  });

  test('on exhaustion the final attempt\'s started and progress are yielded, in order, before the failed terminal', async () => {
    const config: RetryConfig = { maxRetries: 1, baseDelayMs: 1, jitter: false };
    let callCount = 0;

    const { events } = await collectWithReturn(withModelRetry(
      () => adaptModelStream(noting(`attempt ${++callCount}`, throwsUnavailable), { executionId: 'call', parentExecutionId: ctx.executionId }),
      config,
      ctx, { owner }));

    const types = events.map((event) => event.type);

    expect(callCount).toBe(2);
    expect(notesIn(events)).toEqual(['attempt 2']);
    expect(types.filter((type) => type !== 'control.warning')).toEqual(['execution.started', 'execution.progress', 'execution.failed']);
    expect(types.at(-1)).toBe('execution.failed');
  });

  test('on a live abort the failed attempt\'s started and progress are yielded, in order, before the failed terminal', async () => {
    const controller = new AbortController();
    const ctxWithSignal: ExecutionContext = { executionId: 'test-abort-live', signal: controller.signal };
    const config: RetryConfig = { maxRetries: 3, baseDelayMs: 5000, jitter: false };

    const { events } = await collectWithReturn(withModelRetry(
      () => adaptModelStream(
        noting('live', () => {
          controller.abort();

          return throwsUnavailable();
        }),
        { executionId: 'call', parentExecutionId: ctxWithSignal.executionId },
      ),
      config,
      ctxWithSignal, { owner }));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.progress', 'execution.failed']);
    expect(notesIn(events)).toEqual(['live']);
    expect((events.at(-1) as ExecutionFailedEvent).error).toMatchObject({ code: 'CANCELLED', details: { abortedAtAttempt: 1 } });
  });

  test('on an abort during backoff the failed attempt\'s started and progress are yielded, in order, before the failed terminal', async () => {
    const controller = new AbortController();
    const ctxWithSignal: ExecutionContext = { executionId: 'test-abort-backoff', signal: controller.signal };
    const config: RetryConfig = { maxRetries: 3, baseDelayMs: 5000, jitter: false };

    setTimeout(() => controller.abort(), 20);

    const { events } = await collectWithReturn(withModelRetry(
      () => adaptModelStream(noting('backoff', throwsUnavailable), { executionId: 'call', parentExecutionId: ctxWithSignal.executionId }),
      config,
      ctxWithSignal, { owner }));

    expect(events.map((event) => event.type).filter((type) => type !== 'control.warning')).toEqual(['execution.started', 'execution.progress', 'execution.failed']);
    expect(notesIn(events)).toEqual(['backoff']);
    expect((events.at(-1) as ExecutionFailedEvent).error).toMatchObject({ details: { abortedAtAttempt: 1 } });
    expect((events.at(-1) as ExecutionFailedEvent).error.message).toContain('during retry backoff');
  });

  test('a tool_use progress commits the attempt: it is not retried after a 503', async () => {
    let callCount = 0;
    const config: RetryConfig = { maxRetries: 2, baseDelayMs: 1, jitter: false };

    const { events } = await collectWithReturn(withModelRetry(
      () => {
        callCount++;
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            yield { type: 'content_block_start', contentType: 'tool_use', name: 'search', toolUseId: 'tu_1' };
            throw new RokeError('Bedrock API error: 503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
          })(),
          { executionId: 'call', parentExecutionId: ctx.executionId },
        );
      },
      config,
      ctx, { owner }));

    expect(callCount).toBe(1);
    const progress = events.filter((e) => e.type === 'execution.progress');
    const failed = events.filter((e) => e.type === 'execution.failed');
    expect(progress.length).toBe(1);
    expect(failed.length).toBe(1);
  });

  // A model built from parts commits on the kernel's mark alone, with no chat stream behind it.
  async function attemptsOf(details: Record<string, unknown>): Promise<number> {
    let callCount = 0;
    const model = asModel({
      ...stateless,
      async *decide() {
        callCount++;
        yield { type: 'execution.progress', message: 'reading the sensor', details };
        throw SERVICE_UNAVAILABLE;
      },
    }, { id: 'model:test', name: 'test' });

    await collectWithReturn(withModelRetry(() => model.decide(undefined as never, { executionId: 'call', parentExecutionId: ctx.executionId }), { maxRetries: 2, baseDelayMs: 1, jitter: false }, ctx, { owner }));

    return callCount;
  }

  test('a progress note marked as content commits an asModel attempt, and one without the mark does not', async () => {
    expect(await attemptsOf({ [CONTENT_DETAIL_KEY]: true })).toBe(1);
    expect(await attemptsOf({ contentType: 'tool_use' })).toBe(3);
  });

  test('pre-first-byte failure retries with attempt 2 streaming live', async () => {
    let callCount = 0;
    const config: RetryConfig = { maxRetries: 2, baseDelayMs: 1, jitter: false };

    const { events } = await collectWithReturn(withModelRetry(
      () => {
        callCount++;
        if (callCount === 1) {
          return adaptModelStream(
            (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
              throw new RokeError('Bedrock API error: 503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
            })(),
            { executionId: 'call', parentExecutionId: ctx.executionId },
          );
        }
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            yield { type: 'text_delta', text: 'live' };
            yield { type: 'message_stop', stopReason: 'end_turn' };
            return { message: { role: 'assistant', content: [{ type: 'text', text: 'live' }] }, stopReason: 'end_turn' };
          })(),
          { executionId: 'call', parentExecutionId: ctx.executionId },
        );
      },
      config,
      ctx, { owner }));

    expect(callCount).toBe(2);
    const started = events.filter((e) => e.type === 'execution.started');
    const partials = events.filter((e) => e.type === 'execution.partial');
    expect(started.length).toBe(1);
    expect(partials.length).toBe(1);
  });

  test('maxRetries === 0 fast path closes the stream when the consumer returns early', async () => {
    // Manual iterator (not `async function*`) so `.return()`'s side effect is
    // observable synchronously — the fast path deliberately does not await it,
    // matching adaptModelStream / runChild's reasoning.
    let streamClosed = false;
    const stream: AsyncGenerator<RuntimeEvent, Outcome<Decision>> = {
      async next() {
        return { done: false, value: { type: 'execution.partial', executionId: 'x', timestamp: Date.now(), producer: owner.producer, value: 'chunk' } as RuntimeEvent };
      },
      async return(value) {
        streamClosed = true;
        return { done: true, value: value as Outcome<Decision> };
      },
      async throw(err) {
        throw err;
      },
      [Symbol.asyncIterator]() { return stream; },
      async [Symbol.asyncDispose]() { },
    };

    const gen = withModelRetry(() => stream, undefined, ctx, { owner });
    const first = await gen.next();
    expect(first.value).toMatchObject({ type: 'execution.partial' });

    await gen.return(abandonedOutcome);

    expect(streamClosed).toBe(true);
  });

  test('retry-loop path (maxRetries >= 1) closes the live attempt stream when the consumer returns early', async () => {
    // Manual iterator (not `async function*`) so `.return()`'s side effect is
    // observable synchronously — mirrors the maxRetries === 0 fast-path test above,
    // exercising the retry loop's own hand-driven `stream` instead.
    let streamClosed = false;
    const stream: AsyncGenerator<RuntimeEvent, Outcome<Decision>> = {
      async next() {
        return { done: false, value: { type: 'execution.partial', executionId: 'x', timestamp: Date.now(), producer: owner.producer, value: 'chunk' } as RuntimeEvent };
      },
      async return(value) {
        streamClosed = true;
        return { done: true, value: value as Outcome<Decision> };
      },
      async throw(err) {
        throw err;
      },
      [Symbol.asyncIterator]() { return stream; },
      async [Symbol.asyncDispose]() { },
    };

    const config: RetryConfig = { maxRetries: 1, baseDelayMs: 1, jitter: false };
    const gen = withModelRetry(() => stream, config, ctx, { owner });
    const first = await gen.next();
    expect(first.value).toMatchObject({ type: 'execution.partial' });

    await gen.return(abandonedOutcome);

    expect(streamClosed).toBe(true);
  });

  test('retry exhaustion stamps the call\'s executionId, not the wrapper\'s (C7)', async () => {
    const config: RetryConfig = { maxRetries: 2, baseDelayMs: 1, jitter: false };

    const { events } = await collectWithReturn(withModelRetry(
      () => {
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            throw new RokeError('Bedrock API error: 503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
          })(),
          { executionId: 'call', parentExecutionId: ctx.executionId },
        );
      },
      config,
      ctx, { owner }));

    const failed = events.filter((e) => e.type === 'execution.failed') as ExecutionFailedEvent[];
    expect(failed).toHaveLength(1);
    // The call's id — never the wrapper's ctx.executionId ('test-ctx').
    expect(failed[0]!.executionId).toBe('call');
  });

  test('abort during backoff stamps the call\'s executionId, not the wrapper\'s (C7)', async () => {
    const controller = new AbortController();
    const ctxWithSignal: ExecutionContext = { executionId: 'test-abort-c7', signal: controller.signal };
    const config: RetryConfig = { maxRetries: 3, baseDelayMs: 5000, jitter: false };

    setTimeout(() => controller.abort(), 20);

    const { events } = await collectWithReturn(withModelRetry(
      () => {
        return adaptModelStream(
          (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
            throw new RokeError('Bedrock API error: 503 Service Unavailable', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
          })(),
          { executionId: 'call', parentExecutionId: ctxWithSignal.executionId },
        );
      },
      config,
      ctxWithSignal, { owner }));

    const failed = events.filter((e) => e.type === 'execution.failed') as ExecutionFailedEvent[];
    expect(failed).toHaveLength(1);
    expect(failed[0]!.executionId).toBe('call');
  });


  describe('a plain process: events only, no return value', () => {
    const modelRef: ProducerRef = { id: 'model:plain', kind: 'model', name: 'plain' };
    const value: Decision = { kind: 'finish' };

    async function* completes(executionId: string): AsyncGenerator<RuntimeEvent> {
      yield { type: 'execution.started', executionId, timestamp: Date.now(), producer: modelRef };
      yield { type: 'execution.completed', executionId, timestamp: Date.now(), producer: modelRef, result: value };
    }

    async function* fails(executionId: string, error: RuntimeError): AsyncGenerator<RuntimeEvent> {
      yield { type: 'execution.started', executionId, timestamp: Date.now(), producer: modelRef };
      yield { type: 'execution.failed', executionId, timestamp: Date.now(), producer: modelRef, error };
    }

    const unavailable: RuntimeError = { code: CoreErrors.MODEL_REQUEST_FAILED.code, message: 'upstream 503', kind: 'failure', retryable: true };

    test('the outcome is the completed terminal\'s result', async () => {
      const { returned } = await collectWithReturn(withModelRetry(() => completes('call'), undefined, ctx, { owner }));

      expect(returned).toMatchObject({ ok: true, value });
    });

    test('a retryable failed terminal is retried once: one start, one end for the call', async () => {
      let attempt = 0;
      const { events, returned } = await collectWithReturn(withModelRetry(
        () => (++attempt === 1 ? fails('call', unavailable) : completes('call')),
        { maxRetries: 2, baseDelayMs: 1, jitter: false },
        ctx, { owner }));

      expect(attempt).toBe(2);
      expect(events.filter((event) => event.type === 'execution.started')).toHaveLength(1);
      expect(events.filter((event) => event.type === 'execution.failed')).toHaveLength(0);
      expect(events.filter((event) => event.type === 'execution.completed')).toHaveLength(1);
      expect(events.filter((event) => event.type === 'control.warning')).toHaveLength(1);
      expect(returned).toMatchObject({ ok: true, value });
    });

    test('a non-retryable failed terminal stops at one attempt and is the outcome', async () => {
      const denied: RuntimeError = { code: CoreErrors.MODEL_REQUEST_FAILED.code, message: 'bad request', kind: 'failure', retryable: false };
      let attempt = 0;
      const { returned } = await collectWithReturn(withModelRetry(
        () => {
          ++attempt;
          return fails('call', denied);
        },
        { maxRetries: 2, baseDelayMs: 1, jitter: false },
        ctx, { owner }));

      expect(attempt).toBe(1);
      expect(returned).toMatchObject({ ok: false, error: denied });
    });

    test('a stream that ends with no terminal fails the call as UNHANDLED', async () => {
      async function* silent(): AsyncGenerator<RuntimeEvent> {
        yield { type: 'execution.started', executionId: 'call', timestamp: Date.now(), producer: modelRef };
      }

      const { returned } = await collectWithReturn(withModelRetry(() => silent(), undefined, ctx, { owner }));

      expect(expectFailed(returned).error.code).toBe(CoreErrors.UNHANDLED.code);
    });
  });
});

describe('withModelRetry: the call bound', () => {
  test('a parked attempt is interrupted at the call timeout and spoken for with MODEL_TIMEOUT (Axiom 4)', async () => {
    const clock = testClock();
    const root = rootScope({ clock });
    const gen = withModelRetry(
      (signal) => adaptModelStream(
        (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
          yield { type: 'text_delta', text: 'partial' };
          await new Promise<void>(() => { });
          throw new Error('unreachable');
        })(),
        { executionId: 'call', parentExecutionId: ctx.executionId, signal },
      ),
      undefined,
      { ...ctx, signal: root.signal },
      { owner, timeout: { ms: 1_000, reason: CoreErrors.MODEL_TIMEOUT.code } },
    );

    const pending = collectWithReturn(gen);
    await clock.advance(1_000);

    for (let i = 0; i < 8; ++i) {
      await clock.advance(FINALIZER_BUDGET_MS);
    }

    const { events, returned } = await pending;
    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.partial', 'execution.failed']);
    const failed = events[2] as ExecutionFailedEvent;
    expect(failed).toMatchObject({ executionId: 'call', error: { code: CoreErrors.MODEL_TIMEOUT.code, kind: 'interrupted', scope: 'local', message: 'Model call timed out' } });
    // The outcome is the attempt's own terminal, not the kernel's generic classification (axiom 2).
    expect(expectFailed(returned).error).toEqual(failed.error);
  });

  test('a committed failure that is not retried returns the same non-retryable error it emitted (axiom 2)', async () => {
    const config: RetryConfig = { maxRetries: 2, baseDelayMs: 1, jitter: false };

    const { events, returned } = await collectWithReturn(withModelRetry(
      () => adaptModelStream(
        (async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
          yield { type: 'text_delta', text: 'partial' };
          throw new RokeError('503', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true });
        })(),
        { executionId: 'call', parentExecutionId: ctx.executionId },
      ),
      config,
      ctx, { owner }));

    const failed = events.find((e) => e.type === 'execution.failed') as ExecutionFailedEvent;
    expect(failed.error.retryable).toBe(false);
    expect(expectFailed(returned).error).toEqual(failed.error);
  });
});

describe('withModelRetry: the held prefix is bounded', () => {
  test('an attempt that holds past the limit fails once with held-prefix-limit: a fresh start and failure, none of the held events, the attempt closed, no second attempt', async () => {
    const limit = MAX_HELD_BEFORE_CONTENT;
    const config: RetryConfig = { maxRetries: 2, baseDelayMs: 1, jitter: false };
    let attempts = 0;
    let pulls = 0;
    let closed = false;

    // Never ends, and throws past `limit + 10` pulls, so a retry that never stops holding fails instead of hanging.
    async function* notesForever(): AsyncGenerator<RuntimeEvent, void> {
      const emit = eventsFor(owner.executionId, owner.producer);

      try {
        yield emit.started();

        while (true) {
          pulls += 1;

          if (pulls > limit + 10) {
            throw new Error(`pulled ${pulls} times`);
          }

          yield emit.progress('note');
        }
      }
      finally {
        closed = true;
      }
    }

    const { events, returned } = await collectWithReturn(withModelRetry(
      () => {
        attempts += 1;

        return notesForever();
      },
      config,
      ctx, { owner }));

    expect(events.map((event) => [event.type, event.executionId])).toEqual([['execution.started', 'call'], ['execution.failed', 'call']]);
    const failed = events[1] as ExecutionFailedEvent;
    expect(failed.error).toMatchObject({ code: CoreErrors.MODEL_REQUEST_FAILED.code, kind: 'failure', retryable: false, details: { reason: 'held-prefix-limit', limit } });
    expect(expectFailed(returned).error).toEqual(failed.error);
    expect(attempts).toBe(1);
    expect(closed).toBe(true);
  });
});

describe('withModelRetry: single-attempt scope and watch branding', () => {
  test('an unpulled maxRetries=0 stream opens no scope or timer; pulling opens one scope and brands delegates', async () => {
    const clock = testClock();
    const parent = rootScope({ clock });
    const scopedCtx: ExecutionContext = { executionId: 'test-ctx', signal: parent.signal };

    const unpulled = withModelRetry(
      async function* () {
        yield eventsFor(owner.executionId, owner.producer).completed({ kind: 'finish', text: 'never' });
      },
      undefined,
      scopedCtx,
      { owner, timeout: { ms: 5_000, reason: CoreErrors.MODEL_TIMEOUT.code } },
    );

    expect(parent.openChildren()).toBe(0);
    expect(clock.pending()).toBe(0);
    await unpulled.return(abandonedOutcome);

    const live = withModelRetry(
      async function* () {
        yield eventsFor(owner.executionId, owner.producer).started();
        yield eventsFor(owner.executionId, owner.producer).completed({ kind: 'finish', text: 'ok' });
      },
      undefined,
      scopedCtx,
      { owner },
    );

    const first = await live.next();
    expect(first.done).toBe(false);
    expect(parent.openChildren()).toBe(1);
    expect(isWatchedBy(parent, live)).toBe(true);

    const { returned } = await collectWithReturn(live);
    expect(returned.ok).toBe(true);
    expect(parent.openChildren()).toBe(0);
    await parent.close(succeed(undefined));
  });

  test('synthesized terminal on maxRetries=0 returns the exact RuntimeError object emitted on the stream', async () => {
    const { events, returned } = await collectWithReturn(withModelRetry(
      async function* () {
        yield eventsFor(owner.executionId, owner.producer).started();
      },
      undefined,
      ctx,
      { owner },
    ));

    const failed = events.find((event) => event.type === 'execution.failed') as ExecutionFailedEvent;
    expect(expectFailed(returned).error).toBe(failed.error);
  });
});
