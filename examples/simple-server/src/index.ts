// Entry point: the only place the environment is read. Run from the repo root with
// `bun run example simple-server` so .env.local is loaded.
import { chatModel, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import { createHost } from '@expediagroup/roke/host';
import { inputFraming } from 'input-framing';
import { createApp } from './app.js';
import { selectModel } from './model.js';

const port = Number(process.env.PORT ?? 3000);
const dataDir = process.env.SESSION_DIR ?? '.data/simple-server';
const turnTimeoutMs = Number(process.env.TURN_TIMEOUT_MS ?? 120_000);

const { provider, description } = selectModel(process.env);
const framing = inputFraming();
const { system, on } = framing.wire({ system: 'You are a helpful assistant. Answer clearly and concisely.' });
const harness = await openHarness({
  store: sqliteStore({ dir: dataDir }),
  model: chatModel({ provider, system: systemPrompt(system) }),
  on,
  loopConfig: { budget: { maxIterations: 25, maxDurationMs: 300_000 } },
});
const host = createHost({ harness });

const app = createApp({ host, log: harness.log, framing, defaultUser: 'local', turnTimeoutMs });

const hostname = '127.0.0.1';

console.log(`[simple-server] model: ${description}`);
console.log(`[simple-server] sessions in ${dataDir} · turn timeout ${turnTimeoutMs}ms`);
console.log(`[simple-server] listening on http://${hostname}:${port}`);

// Bun closes a connection that has been silent for 10s by default, which cuts an SSE stream
// while the model is still thinking about its first token. The chat route bounds turns itself.
export default { hostname, port, fetch: app.fetch, idleTimeout: 0 };
