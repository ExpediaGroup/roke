# Roke

**The durable execution kernel for decision loops that outlive their workers: an LLM agent, a rule
engine, a controller.**

A session's continuity lives in its append-only log, not in process memory. When a worker crashes or
is replaced, Roke folds the session's recorded facts, recovers pending work, never re-runs a
settled effect, surfaces uncertain non-idempotent calls as `outcomeUnknown`, and continues.

Roke is deliberately small: one zero-bloat TypeScript package (`roke`, with `zod` as its only
runtime dependency) for Bun (`>=1.2`) and Node (`>=24`). Model adapters, MCP, observability,
compaction strategies, action policies, and transports live outside the kernel on public seams.

## Core guarantees

- **Recorded intent:** non-idempotent actions are durably logged before their body runs.
- **Explicit unknown outcomes:** a non-idempotent call interrupted mid-flight is answered as
  `outcomeUnknown` on recovery rather than silently re-executed; idempotent tools opt in with
  `idempotent: true`.
- **Recovery by fold:** state is a pure fold over recorded facts, so any worker can resume a
  session from its store (`sqliteStore`, `memoryStore`, or a custom `RecordStore`).
- **Fenced writes:** a newer claim on a session fences earlier writers (`SESSION_FENCED`).
- **Scopes and bounds:** every execution runs inside finite iteration, duration, token, and buffer
  bounds, and delegates (`harness.asExecutable`) never loosen their parent's bounds.

## Quickstart

```sh
bun add @expediagroup/roke zod   # or: npm install @expediagroup/roke zod
```

To import it as plain `roke` (`from 'roke'`, `from 'roke/host'`), install it under that name with an
alias: `bun add roke@npm:@expediagroup/roke` or `npm install roke@npm:@expediagroup/roke`.

```ts
import { chatModel, createExecutable, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import { z } from 'zod';

const add = createExecutable<{ a: number; b: number }>({
  name: 'add',
  kind: 'action',
  description: 'Adds two numbers.',
  schema: z.object({ a: z.number(), b: z.number() }),
  idempotent: true,
  execute: ({ a, b }) => String(a + b),
});

const harness = await openHarness({
  store: sqliteStore({ dir: './sessions' }),
  model: chatModel({ provider, system: systemPrompt('You are a concise assistant.') }),
  executables: [add],
});

const turn = harness.turn({ input: 'What is 2 + 3?' });
for await (const _event of turn.events) { /* stream events as they arrive */ }
const result = await turn.result;
await harness.close();
```

Full consumer guide, API index, hook table, and conformance suites:
[`packages/roke/README.md`](packages/roke/README.md).
Visual overview and architecture pages: `docs/index.html`, `docs/concept.html`, `docs/usage.html`.

## For coding agents

Roke's documentation is written for both human engineers and coding agents:

| If you are an agent… | Start here |
|---|---|
| **Building an app, SDK, or integration on `roke`** | [`packages/roke/AGENTS.md`](packages/roke/AGENTS.md) → [`packages/roke/README.md`](packages/roke/README.md) ("I want to…" task index, hook table, and conformance suites `modelConformance`, `recordStoreConformance`, `hostConformance`) |
| **Looking for a reference pattern** | [`examples/README.md`](examples/README.md) (`recipes`, `one-log-host`, `simple-server`, `scale-out`, `tool-reconciliation`, [`flight-watch`](examples/flight-watch/README.md), `code-mode`, `observability`, `mcp-tools`, `action-policy`, `compaction-strategies`, `input-framing`) |
| **Contributing to this repository** | [`AGENTS.md`](AGENTS.md) (symlinked to [`CLAUDE.md`](CLAUDE.md)), [`docs/axioms.md`](docs/axioms.md), [`docs/non-goals.md`](docs/non-goals.md), and [`ARCHITECTURE.md`](ARCHITECTURE.md) |

## Run from the repository

```sh
bun install
bun run validate                  # build, typecheck, package tests, static checks, then perf gates
bun run validate:checks           # same without perf gates, the checks in parallel
bun run validate:ci               # the same checks one at a time, as CI runs them
bun run test:examples             # run every example's test suite
bun run example                   # list all runnable examples
bun run example recipes           # five offline one-file recipes: tool, approval, crash, store, delegate
bun run example one-log-host      # streamed turn, reconnect, history, fork over roke/host
bun run example simple-server     # browser chat UI over Hono + SSE (scripted or OPENAI_API_KEY)
bun run example scale-out         # shared Postgres + routed SQLite slots under Docker Compose
bun run bench                     # stress bench (SCALE=1; SCALE=10 for 50k sessions)
```

## Working here

- [`CONTRIBUTING.md`](CONTRIBUTING.md): how to contribute, what fits in the kernel, and what the
  test suite proves.
- [`CLAUDE.md`](CLAUDE.md) (also [`AGENTS.md`](AGENTS.md)): repository layout, module boundaries,
  verification commands, and house rules for coding agents.
- [`ARCHITECTURE.md`](ARCHITECTURE.md): how the kernel works.
- [`docs/`](docs/): [identity](docs/identity.md), [axioms](docs/axioms.md),
  [non-goals](docs/non-goals.md), [code style](docs/code-style.md),
  [review patterns](docs/review-patterns/README.md), [storage](docs/storage.md), and
  [deployment](docs/deployment.md).
- [`DESIGN_LOG.md`](DESIGN_LOG.md): standing architectural decisions and what was rejected.
- [`CHANGELOG.md`](CHANGELOG.md): release notes.

## Maintainers

Maintained by Expedia Group (<oss@expediagroup.com>). See [`SECURITY.md`](SECURITY.md) for
reporting vulnerabilities and [`LICENSE`](LICENSE) for licensing (Apache-2.0).
