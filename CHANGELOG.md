# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- [Clockwork City](examples/clockwork-city/) lets you rewind a railway simulation, raise the bridge
  and compare the original session with a fork side by side in the browser.
- The [flight-watch example](examples/flight-watch/README.md) validates a Psychoscript watcher
  generated from the user request and tool descriptions. The writer defaults to GPT-6.3 Astra
  and requires a single strict tool call per attempt. The UI reveals the script after
  rehearsal. Offline runs a prepared program with local tools and no LLM calls.
  Online generates the program from the editable prompt. Clickable badges
  explain how Roke runs the script as a model, checks fares and pauses for approval.
  The watcher checks fares every three seconds. Approve or deny a
  hold directly, recover it after a worker exit, or fork it to compare simulated bookings.
  The CLI runs up to 30 days of accelerated fare checks.

### Fixed

- If a reducer returns state that cannot be recorded, the turn fails with the known action
  result and the last valid state. This also preserves the original error of a failed handoff.
- A nonpositive search limit returns no hits in both built-in stores.

### Performance

- Small SQLite searches check the most recent live entries first and stop when enough
  ranked hits match.

## [0.1.2]

### Added

- `HostPolicy.maxReplayEvents` controls how many events each session keeps for a reconnect.
  The default stays at 2,048. Set it to zero for live delivery only. `host.configure` applies
  changes to existing sessions immediately.

### Fixed

- A committed action answer now restores its reducer state after a worker dies mid-turn. When a
  reducer is configured, the answer record carries an optional `sessionState` checkpoint. Upgrade
  readers before writers, since older readers reject the extra field.
- Under step commits, a completed side effect can commit while an earlier parallel call is
  still running. The event stream keeps proposal order.
- `merge` bounds the sources waiting behind a stalled head when concurrency is finite.
- A duplicate send to a settled session respects the host's idle residency limit.
- Slot imaging uses the native SQLite driver on both Bun and Node.
- The process-model example asks the operator to check an uncertain page before retrying.

### Performance

- Small SQLite searches check ranked candidates first, falling back to the full live filter
  when needed. The loop resolves hits without building a map of the entire session.
- Each slotted `host.recover()` scan reads up to four slots concurrently, including when
  restoring cold slots from blob storage.
- Saving a resident session skips a scan of its live entries. The memory store also skips
  pruning when the retention floor is unchanged.
- Oversized structured action results skip parsing when the result bound drops them whole.

## [0.1.1]

### Fixed

- Package `exports`: add a `default` condition alongside `import` on every entry point so CommonJS
  consumers on Node 24+ and Bun can load `@expediagroup/roke` via `require(esm)`.
- `sqliteStore`: read `PRAGMA user_version`, `sqlite_master` table count, and `PRAGMA page_size` in
  one deferred read transaction when opening a slot file so two processes initializing a brand-new
  slot concurrently cannot observe `version === 0` beside newly created tables and raise a false
  `SLOT_SCHEMA_MISMATCH`.

## [0.1.0]

Initial open-source release of `roke`, the durable execution kernel for decision loops that outlive
their workers: an LLM agent, a rule engine, a controller.

### Added

- **Primitives (`roke/core`, `roke/runtime`, `roke/loop`):**
  - Structured execution scopes, streams, guards (iteration limit, duration limit, token budget,
    consecutive errors, repeated pattern), retries, and typed `RokeError` / `CoreErrors`.
  - Model-agnostic `Model<D, S>` (`{ init, evolve, decide }`) and bounded turn loop (`TurnRequest`,
    `TurnResult`, `TurnOutcome`, `TurnOpening`) with decision-step and turn-level commit points,
    pause/resume, steering, delegate composition, and crash recovery (`outcomeUnknown` for
    unsettled non-idempotent actions).
  - Pure session fold (`session-fold`) projecting state from recorded spine entries.
- **Chat (`roke/chat`):**
  - `chatModel`, `systemPrompt`, transcript projection, token estimation, sliding/budget windowing,
    and pluggable compaction hooks.
- **Durable session log (`roke/session`):**
  - Append-only `SessionLog` over `RecordStore`, with `memoryStore` and local per-slot
    `sqliteStore` (native `bun:sqlite` / `node:sqlite`), fencing, slot imaging/restore, change
    feeds, full-text search, retention, erasure, and session forking.
- **Harness (`roke/harness`):**
  - `openHarness` returning a `Harness` composing the loop, executables, extensions, hooks, and
    durable session log, plus `asExecutable` for delegate branches.
- **Host (`roke/host`):**
  - Multi-session `Host` with per-session turn mailboxes, in-process replay rings, request status
    folds (`seedRequestView` / `foldRequestView`), idempotent request admission, steering,
    cross-node cancel, and graceful drain.
- **Conformance suites:**
  - `roke/loop/conformance` (`modelConformance`), `roke/session/conformance`
    (`recordStoreConformance`), and `roke/host/conformance` (`hostConformance`).
- **Examples:**
  - Runnable examples covering single-host walkthrough (`one-log-host`), browser SSE server
    (`simple-server`), terminal REPL (`cli`), multi-process Postgres and routed SQLite slots
    (`scale-out`), tool crash reconciliation (`tool-reconciliation`), durable non-chat Code Mode
    (`code-mode`), deterministic non-chat rule model (`process-model`), five one-file recipes
    (`recipes`), action policies (`action-policy`), observability and call middleware
    (`observability`), MCP tool bridging (`mcp-tools`), compaction strategies, input framing, and an
    OpenAI Responses API adapter (`examples/integrations/models`).
