# observability

Tracing, metrics, retry, and rate-limiting middleware built on Roke's `aroundModelCall` and
`aroundActionCall` seams, with zero kernel dependencies.

```sh
bun run example observability
```

## Exports

| Export | Seam | What it does |
|---|---|---|
| `createTracingHooks(onSpan)` | `aroundModelCall`, `aroundActionCall` | Wraps each model and action call, measures duration, extracts terminal status/usage/error code, and emits a `SpanRecord` (pipe into OpenTelemetry or any structured logger) |
| `createMetricsHooks()` | `aroundModelCall`, `aroundActionCall` | Aggregates call counts, failure counts, duration totals, and token usage behind `snapshot()` |
| `createRetryActionMiddleware(options)` | `aroundActionCall` | Retries transient failures for idempotent actions while preserving the `CallEvents` contract (one `execution.started`, one terminal event) |
| `createRateLimitModelMiddleware(options)` | `aroundModelCall` | Enforces a minimum interval between model calls |

## Usage

```ts
import { openHarness } from '@expediagroup/roke';
import {
  createMetricsHooks,
  createRateLimitModelMiddleware,
  createRetryActionMiddleware,
  createTracingHooks,
} from 'observability';

const metrics = createMetricsHooks();

const agent = await openHarness({
  store,
  model,
  executables,
  // First registered is outermost.
  on: [
    createTracingHooks((span) => console.log(span.name, span.status, span.durationMs)),
    metrics.on,
    createRateLimitModelMiddleware({ minIntervalMs: 50 }),
    createRetryActionMiddleware({ maxRetries: 2, delayMs: 100 }),
  ],
});
```

`start` (`src/demo.ts`) runs a scripted turn where an idempotent tool fails once with a retryable
error, recovers via `createRetryActionMiddleware`, and prints the recorded spans and metrics.
`bun test` runs the unit suite.
