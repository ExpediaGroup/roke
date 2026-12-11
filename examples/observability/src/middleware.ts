import type { ActionArgs, CallEvents, ExecutionContext, ModelAsk, OnConfig, RuntimeEvent } from '@expediagroup/roke';
import { createTracingHooks } from './tracing.js';

export interface MetricsSnapshot {
  readonly modelCalls: number;
  readonly modelFailures: number;
  readonly modelDurationMs: number;
  readonly actionCalls: number;
  readonly actionFailures: number;
  readonly actionDurationMs: number;
  readonly inputTokens: number;
  readonly outputTokens: number;
}

/**
 * Counts model and action calls, failures, latency totals, and token usage from `aroundModelCall`
 * and `aroundActionCall`.
 */
export function createMetricsHooks(): { on: OnConfig; snapshot(): MetricsSnapshot } {
  let modelCalls = 0;
  let modelFailures = 0;
  let modelDurationMs = 0;
  let actionCalls = 0;
  let actionFailures = 0;
  let actionDurationMs = 0;
  let inputTokens = 0;
  let outputTokens = 0;

  const base = createTracingHooks((span) => {
    if (span.kind === 'model') {
      modelCalls += 1;
      modelDurationMs += span.durationMs;

      if (span.status === 'failed') {
        modelFailures += 1;
      }

      if (span.usage) {
        inputTokens += span.usage.inputTokens;
        outputTokens += span.usage.outputTokens;
      }
    }
    else {
      actionCalls += 1;
      actionDurationMs += span.durationMs;

      if (span.status === 'failed') {
        actionFailures += 1;
      }
    }
  });

  return {
    on: { ...base, name: 'metrics' },
    snapshot() {
      return {
        modelCalls,
        modelFailures,
        modelDurationMs: Math.round(modelDurationMs * 100) / 100,
        actionCalls,
        actionFailures,
        actionDurationMs: Math.round(actionDurationMs * 100) / 100,
        inputTokens,
        outputTokens,
      };
    },
  };
}

export interface RetryActionOptions {
  /** Maximum retry attempts after the initial call fails. */
  readonly maxRetries: number;
  /** Delay before each retry in milliseconds (default 0). */
  readonly delayMs?: number;
  /** Optional filter for which action names may be retried. */
  readonly shouldRetry?: (call: ActionArgs, errorCode: string, attempt: number) => boolean;
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) {
    return Promise.resolve();
  }

  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason ?? new Error('aborted'));
      return;
    }

    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);

    function onAbort(): void {
      clearTimeout(timer);
      reject(signal?.reason ?? new Error('aborted'));
    }

    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

/**
 * Retries transient action failures inside `aroundActionCall` while preserving the `CallEvents`
 * contract (exactly one `execution.started` first and one terminal event last).
 *
 * Only apply to idempotent actions or actions that reconcile by key.
 */
export function createRetryActionMiddleware(options: RetryActionOptions): OnConfig {
  const { maxRetries, delayMs = 0, shouldRetry } = options;

  return {
    name: 'retry-action',
    async *aroundActionCall(ctx: ExecutionContext, call: ActionArgs, next: (call: ActionArgs) => CallEvents): CallEvents {
      let attempt = 0;

      while (true) {
        const buffered: RuntimeEvent[] = [];
        let terminal: RuntimeEvent | undefined;

        for await (const event of next(call)) {
          buffered.push(event);

          if (event.type === 'execution.completed' || event.type === 'execution.failed') {
            terminal = event;
          }
        }

        const retryable =
          terminal?.type === 'execution.failed'
          && attempt < maxRetries
          && !ctx.signal?.aborted
          && (shouldRetry ? shouldRetry(call, terminal.error.code, attempt + 1) : terminal.error.retryable);

        if (!retryable) {
          for (const event of buffered) {
            yield event;
          }

          return;
        }

        attempt += 1;
        await sleep(delayMs, ctx.signal);
      }
    },
  };
}

export interface RateLimitOptions {
  /** Minimum spacing in milliseconds between consecutive model calls. */
  readonly minIntervalMs: number;
}

/**
 * Enforces a minimum interval between model calls via `aroundModelCall`.
 */
export function createRateLimitModelMiddleware(options: RateLimitOptions): OnConfig {
  let nextAllowedAt = 0;

  return {
    name: 'rate-limit-model',
    async *aroundModelCall(ctx: ExecutionContext, ask: ModelAsk, next: (ask: ModelAsk) => CallEvents): CallEvents {
      const now = Date.now();
      const waitMs = Math.max(0, nextAllowedAt - now);
      nextAllowedAt = Math.max(now, nextAllowedAt) + options.minIntervalMs;

      if (waitMs > 0) {
        await sleep(waitMs, ctx.signal);
      }

      yield* next(ask);
    },
  };
}
