# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
