import { RokeError, asModel, createExecutable, memoryStore, openHarness } from '@expediagroup/roke';
import { z } from 'zod';
import { createMetricsHooks, createRateLimitModelMiddleware, createRetryActionMiddleware, createTracingHooks } from './index.js';
import type { SpanRecord } from './index.js';

let attempts = 0;

// Fails once with a retryable error, then succeeds on retry.
const fetchQuote = createExecutable<{ symbol: string }>({
  name: 'fetch_quote',
  kind: 'action',
  description: 'Fetches a quote from an upstream service.',
  schema: z.object({ symbol: z.string() }),
  idempotent: true,
  execute({ symbol }) {
    attempts += 1;

    if (attempts === 1) {
      throw new RokeError('upstream timed out', { code: 'UPSTREAM_TIMEOUT', kind: 'failure', retryable: true });
    }

    return `${symbol}: 142.50`;
  },
});

const quoteModel = asModel<{ step: number }, { quote?: string }>({
  init: () => ({}),
  evolve(state, entry) {
    if (entry.kind === 'answer' && entry.status === 'success') {
      return { quote: String(entry.output) };
    }

    return state;
  },
  async *decide({ state }) {
    yield { type: 'execution.progress', message: state.quote === undefined ? 'requesting quote' : 'reporting quote' };

    if (state.quote === undefined) {
      return { kind: 'act', actions: [{ name: 'fetch_quote', input: { symbol: 'ROKE' } }], detail: { step: 1 } };
    }

    return { kind: 'finish', text: `Latest quote: ${state.quote}`, detail: { step: 2 } };
  },
}, { id: 'demo:observability', name: 'observability-demo' });

const spans: SpanRecord[] = [];
const metrics = createMetricsHooks();

const agent = await openHarness({
  store: memoryStore(),
  model: quoteModel,
  executables: [fetchQuote],
  // First registered is outermost: tracing wraps metrics, which wraps retry and rate limiting.
  on: [
    createTracingHooks((span) => spans.push(span)),
    metrics.on,
    createRateLimitModelMiddleware({ minIntervalMs: 10 }),
    createRetryActionMiddleware({ maxRetries: 2, delayMs: 5 }),
  ],
});

const turn = agent.turn({ input: 'quote ROKE' });
for await (const event of turn.events) {
  void event;
}
const result = await turn.result;
console.log('Turn result:', result.outcome, '->', result.text);
console.log(`Tool attempts: ${attempts}`);
console.log('\nSpans:');

for (const span of spans) {
  console.log(`  [${span.kind}] ${span.name} status=${span.status} durationMs=${span.durationMs}`, span.attributes);
}

console.log('\nMetrics:', metrics.snapshot());
await agent.close();
