# Examples

```sh
bun run example                      # list the runnable examples
bun run example clockwork-city       # scrub and fork a mechanical railway offline
bun run example one-log-host         # the thesis walkthrough
bun run example simple-server        # chat with the kernel in a browser (scripted by default, or OPENAI_API_KEY)
bun run example cli                  # a terminal REPL over a harness; --model local:<id>, --resume <id>, --events
bun run example scale-out            # routed SQLite slots and a shared Postgres under docker compose: restart, crash, move a slot
bun run example tool-reconciliation  # a charge tool killed at each point and recovered: looked up by key, charged once
bun run example flight-watch --ui    # kill a worker, recover a pending approval and fork the watch
bun run example flight-watch --offline --pause  # resume a Psychoscript fare watcher, then approve or deny a simulated booking
bun run example code-mode            # durable Code Mode as a non-chat Model: JS scripts replayed from the session fold
bun run example process-model        # a non-chat Model: a deterministic sensor-triage rule driving openHarness
bun run example action-policy        # source x sink x volume policy gate, approval pause, and call/export budgets
bun run example observability        # tracing spans, metrics, action retry, and model rate limiting via around* hooks
bun run example mcp-tools            # bridging MCP server tools into Roke executables with @modelcontextprotocol/sdk
bun run example recipes              # five one-file how-tos, offline: a tool, an approval pause, a crash, a store, a delegate
bun run bench                        # the stress bench, SCALE=1 by default
```

An example is any `examples/<name>` with a `start` script. The runner builds roke first, loads
`.env.local` from the repo root when it exists, and refuses to start an example whose
`package.json` has `needsCreds: true` (the default) without it (`cp .env.example .env.local`).

| name | shows | needs creds |
|---|---|---|
| `one-log-host` | `roke/host` over a per-slot SQLite record log: a streamed turn, a subscriber that reconnects, a model-facing window over the log, snowflake-style ids, fork by truncation, and the bench | no |
| `simple-server` | a Hono chat server over `roke/host`: SSE streaming to a browser UI, a user's conversations via `SessionLog.listByOwner`, and OpenAI's Responses API when `OPENAI_API_KEY` is set, a scripted echo otherwise | no |
| `cli` | a terminal REPL over `openHarness` and a `sqliteStore`, drawn with OpenTUI: a welcome screen, streamed Markdown replies, tool cards, a per-turn summary and slash commands, `--resume <id>` to continue a session with its history read from the log, `--events` for a pane of every stream event, and `--model` for a scripted model with one tool, OpenAI's Responses API, or a local server that speaks it (Ollama, llama-swap) | no |
| `scale-out` | Roke across processes two ways, behind one driver and one table: a shared Postgres `RecordStore` with a lease on the session row (pods run a queue consumer with a bare harness per message), and routed SQLite slots (three nodes, a lease service and a router; a slot moves under load and its restarted old owner is fenced); both under docker compose through a rolling restart and a crash, counting every acknowledged turn | no (needs Docker for `start`) |
| `compaction-strategies` | strategies and window policies built on the kernel's contracts: `SlidingWindowCompaction`, `SummarizingCompaction`, `argumentTruncation` (a projection), `recentExchanges`, `relevantTo`, `recentWithinBudget`; a library with no `start` | no |
| `action-policy` | an action policy built on the gate's seams: `createActionPolicy` (source × sink × volume over tool `labels`), `exportVolumeReducer`, `principalOf`, and the guards `exportBudget`, `toolCallBudget` and `strictOutputSchema`; `start` runs allow, approve/resume, and deny scenarios offline | no |
| `input-framing` | advisory input framing from the public seams: `inputFraming()` returns `wire({ system, on })` for your `systemPrompt` text with its input-handling paragraph and your hooks framed, `frame(on)` to tag the text a `beforeModelCall` adds, `frameMessages` for a compaction synopsis, `wrapUntrustedText` and `displayMessages`; a library with no `start` | no |
| `observability` | tracing spans (`createTracingHooks`), metrics (`createMetricsHooks`), idempotent action retry (`createRetryActionMiddleware`), and model rate limiting (`createRateLimitModelMiddleware`) built on `aroundModelCall` and `aroundActionCall` | no |
| `mcp-tools` | bridging Model Context Protocol servers into Roke `Executable`s using `@modelcontextprotocol/sdk`: `rawJsonSchema` passthrough, safe `idempotent: false` defaults, and `ctx.signal` cancellation propagation | no |
| `recipes` | five how-tos, one file each, under `src/<recipe>/`: `01-chat-tool` (`chatModel` + one `createExecutable` tool over `sqliteStore`), `02-approval` (a tool that suspends for approval, resumed from the log by a new harness), `03-crash` (a crash mid-tool, recovered without re-running a settled effect), `04-store` (a `RecordStore` of your own that passes `recordStoreConformance`), `05-sub-agent` (a delegate through `harness.asExecutable`); `start` runs each once against a scripted model | no |
| `shared` | helpers more than one example uses, one entry point each, depending on `roke` alone: `shared/process` (`chatProcess`: a scripted chat generator as a `ChatProvider`), `shared/scripted` (scripted-model pieces), `shared/turn` (`drain`: a turn's result), `shared/measure` (percentiles, the stall probe, `pool`, `printTable`); a library with no `start` | no |
| `process-model` | a model that is not a chat adapter: a rule over a sensor reading, built with `asModel`, that declares its `input` and reads the reading from the opening, folding no text, that returns a `Decision`, driving `openHarness` over a `sqliteStore` | no |
| `tool-reconciliation` | reconciling an external effect by key after a crash: a `charge` tool declared `idempotent` that looks its payment up by `(ctx.sessionId, ctx.actionId)` before acting and returns an error on an inconclusive lookup, killed with SIGKILL before the charge, after it, after its result and with the charge pending, each recovered by a fresh harness; a contrast tool that is not idempotent, answered outcome unknown; the same charge under `commit: { at: 'turn' }`, where nothing committed and a retry charges twice; `lookup_charge` for the model to verify on a later turn; a mocked payment service and a scripted model | no |
| [`flight-watch`](flight-watch/README.md) | Run an LLM-written Psychoscript model. Kill the worker, recover and fork the same approval, then compare the two simulated airline ledgers. The CLI demonstrates a month of checks. | live API only |
| `code-mode` | durable Code Mode built on Roke's non-chat `Model` and `harness.asExecutable`: a sandboxed JS script whose `await tools.<name>(args)` calls yield Roke `ActDecision`s (batching `Promise.all` into one parallel decision), replaying completed calls from the session fold across crashes with zero bespoke journal | no |

Code that a second example needs moves to `examples/shared` rather than being copied or imported
across examples by relative path. What only one example uses stays in that example.

Everything here shows a consumer how to do something in Roke on public dependencies only.

## Integrations

Code that reaches an outside service lives in
`examples/integrations/<name>`, one workspace library each, and never in `examples/shared`:

| name | is |
|---|---|
| `models` | the OpenAI Responses adapter, the one model adapter the repository ships: a `ChatSource` (`streamChat`) over fetch that `chatProvider` turns into the `ChatProvider` a `chatModel` runs, as an example of writing one; `openaiFetch(apiKey, baseUrl)` resolves its requests against an OpenAI-compatible endpoint and adds the key when there is one, with `DEFAULT_OPENAI_MODEL` and `DEFAULT_OPENAI_BASE_URL` (`simple-server` and `cli` use them) |

An example that uses one lists it in its own `package.json`. A public library an example is about
stays with that example: `pg` and `pglite` in `scale-out` (its Postgres `RecordStore` is the
example), `hono` in `simple-server`, `@opentui/core` (with its peer `web-tree-sitter`) in `cli`,
`@modelcontextprotocol/sdk` in `mcp-tools`.

`simple-server` serves `packages/theme` (`theme.css`, `theme.js`), the repo's shared theme, under
`/theme/`.
