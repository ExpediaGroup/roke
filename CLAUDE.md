# Agent Instructions

Roke is the durable execution kernel for decision loops that outlive their workers: an LLM agent,
a rule engine, a controller. The loop, the stream, the scope every execution runs in, bounded
execution, and the log a session's state is folded from, plus the defaults it composes from them.
It is deliberately small. Judge every change by whether it keeps the kernel a kernel.

## Read first

| For | Read |
|---|---|
| Whether a change belongs | `docs/identity.md`, `docs/non-goals.md`, `docs/axioms.md` (short; each axiom ends in a test) |
| How code is written | `docs/code-style.md`, then `docs/review-patterns/` before you commit |
| Running things | `bun run example` lists the examples (`examples/README.md`); `bun run bench` is the stress bench |
| How the kernel works | `ARCHITECTURE.md`, by section: grep its `##` headings, don't read it whole |
| The consumer's view | `packages/roke/README.md` (the task index under "I want to…", the hook table under "Extending the loop"); `packages/roke/AGENTS.md`, what a consumer's agent reads |
| What the tests prove | `README.md` and `CONTRIBUTING.md` |
| Why something is the way it is | `DESIGN_LOG.md`, short and by topic, readable whole: one entry per standing decision, with what was rejected; `CHANGELOG.md` for release notes |

## Where things go

| Proposal | Home |
|---|---|
| A primitive, a bound, a record, a fold rule, a seam the kernel lacks | `packages/roke`, if axiom 9 holds: no existing piece, guard or hook already does it |
| Model adapters | `examples/integrations/models` |
| A client for an outside service | `examples/integrations/<name>`, its own package; the examples that use it list it in their `package.json` |
| Compaction strategies, window policies, action policies, input framing | `examples/compaction-strategies`, `examples/action-policy`, `examples/input-framing` |
| Another `RecordStore` (Postgres, remote) | an example that runs `recordStoreConformance`; `examples/scale-out` has the Postgres one |
| MCP, skills, observability exporters, evaluation, scheduling, transports | not the package (non-goal 2); an example at most, built on the public surface |
| A cap a guard can express (actions per turn, export volume) | a guard in `examples/action-policy`, not a new `Bounds` field |
| Rate limits, caching, circuit breakers, retry policy around a call | `aroundModelCall`/`aroundActionCall` or the adapter's `fetch`, in an example |
| Authorization of a caller | the transport or SDK that holds the identity, with `ownerOf`; never the package (axiom 10) |
| Fan-out or replay across workers (Redis, a broker) | the consumer's transport; the host's replay ring is in-process by design |
| Code two examples share | `examples/shared`, which takes no outside dependency |
| Prompt text | nowhere in the kernel; `systemPrompt`'s opt-in preamble is the one exception, and grows only by a DESIGN_LOG entry |

## Package shape

One published package, `packages/roke`, seven modules: `core`, `runtime`, `loop`, `chat`, `session`,
`harness`, `host` (plus the private `packages/theme` for shared HTML styles). The package root exports all but `host`, which is its own entry point,
`roke/host`; the conformance suites are `roke/loop/conformance`, `roke/session/conformance` and
`roke/host/conformance`.
Imports between modules go through the module's `index.js`, and what one module imports from
another is public (axiom 8): a barrel holds nothing that lacks an importer outside its module or a
documented consumer use.

- `core`, `runtime` and `loop` are primitives: they never value-import `chat`, `session`, `host`
  or `harness`. Lint and `import-isolation.test.ts` enforce it.
- `chat` is the chat model (`chatModel`, `systemPrompt`, the window), built on the primitives
  alone: it never value-imports `session`, `host` or `harness`, and nothing in the package imports
  it but the root barrel. Lint enforces both.
- `host` reaches its store only through `HostStore` (the contract plus the optional
  `slotOwnership` capability), never value-imports `session`, and parses no session id: lint
  refuses `split`, `match`, `matchAll`, `parseInt`, `parseFloat`, `Number.parse*`, regex literals
  and `new RegExp` there.
- The loop runs a `Model` (`{ init, evolve, decide }`): it seeds the model's state from the turn's
  request, folds every spine entry into it at turn start, after a compaction and as each entry is
  recorded, and builds nothing per call that grows with the session.
- The session fold is `runtime/session-fold.ts`, not `session/`: the fold is a primitive, the log
  that feeds it is not.
- Test helpers are `*.fixtures.ts` and never ship; the shipped conformance suites import no test
  runner. Tests sit beside their source.

The SQLite store keeps a turn's state local: a change that puts a network call between a turn and
its own state is wrong (non-goal 3).

## Commits

Commit subjects are `type(scope): what changed`, lowercase after the colon, with `type` one of
`feat`, `fix`, `refactor`, `perf`, `test` (tests only), `docs` or `chore`. The scope is a
module or an area (`examples`, `constitution`), and is left out for a change across the repo.

## Verifying

`bun run validate` builds, then runs typecheck, tests and static checks in parallel, then the perf
lane serially. It must pass before anything merges. Its tests are the package's; it typechecks
every example but runs no example's tests. `bun run test:examples` runs those, for a change that
touches an example in a way only its tests show; otherwise check an example by running it
(`bun run example <name>`). The green-check runs validate once in a fresh detached worktree with
the write-only cache, so every task runs and none replays:

```sh
TURBO_CACHE=local:w bun run validate > validate.log 2>&1
```

Green means exit 0, `grep -c '0 cached' validate.log` is 4 (one per turbo run: build, typecheck,
test, perf), and no `(fail)` line. Run one validate at a time on this machine, and never beside a
perf A/B: two at once flake each other.

For a fast loop while working: `bun run lint:fix`, then `bun test <file> --conditions=localdev`
(without the condition, `roke` resolves to the built `dist/`, which may be stale). Package tests
skip `*.perf.test.ts`; `bun run test:perf` runs those. The shell is zsh: quote globs
(`grep -rn x --include='*.ts'`). The package's typecheck covers its tests
(`packages/roke/tsconfig.test.json`), so a type-level test (`satisfies`, an assignment that must
compile) is a real test.

`validate:static` is more than lint: `scripts/validate-axiom7.ts` refuses a vendor name in `core`
and `runtime`, `scripts/validate-doc-snippets.ts` typechecks every `ts` block in the consumer
docs against the built `dist/`, `bun test scripts/` tests the build and the example runner,
`scripts/node-smoke.mjs` loads the built package under Node, `scripts/pack.ts` packs the
tarball `npm publish` would ship and imports every entry point from it under Node and Bun (it
installs `zod` from your registry), and `scripts/validate-copyright.ts` refuses a published
source file (under `packages/<name>/src/`, not a test or fixture) without the Apache header
(`bun run fix:copyright` adds it). A failure there can look unrelated to your change; read it.

Tests known to fail under load (load average above about 8), not in isolation, all under
`packages/roke/src/` unless named:

- `session/change-feed.test.ts` and `session/slot-images.test.ts`: `SQLITE_IOERR_VNODE`;
- `runtime/session-fold.perf.test.ts`: "fold cost";
- `session/session-log.test.ts`: "a release costs the same however many sessions are held";
- `session/crash-recovery.test.ts`: "SIGKILL with one request mid-tool and one queued", the child
  ending with code 0 before its tool marks; the error quotes how the child's turn ended.

Before calling one real, rerun its file alone five times, then the whole validate once. Don't
loosen a bound to make one pass.

## Performance

- Perf guards are `*.perf.test.ts`, in the serial lane. Most take the median of per-round paired
  ratios; none uses a fixed wall-clock threshold. A bound needs headroom over the branch's loaded
  worst and must sit under the regression's best, both measured.
- `session/long-session.perf.test.ts` is a ratchet on cost by session age. A change that removes
  a whole-session pass re-derives its `BOUND` (1.3 × the branch's loaded worst over 10+ quiet and
  10+ loaded runs, only if tighter) and adds a counting guard that fails on `main`.
- An A/B against the baseline in `examples/one-log-host/README.md` runs whenever a change targets
  performance: fresh process per run, interleaved, at least three pairs; a finding is a disjoint
  range and more than 5% past noise.
- The throughput number is per-process streaming capacity at 5,000 in flight (DESIGN_LOG, "The
  throughput number is per-process streaming capacity at a fixed count in flight").

## In the same change

- **A test** that would fail without the change, in the file of the layer that decides the rule.
- **`CHANGELOG.md`** under Unreleased, by hand, for any change to behavior or a contract. No
  changesets. A change to something no barrel exports, with no behavior change, needs none.
- **`DESIGN_LOG.md`**: an entry, or an edit to the standing one, for a directional choice that
  rules out a design someone could reasonably propose: a new seam, invariant, boundary or axiom, or
  a lever deliberately not taken (under that entry's **Rejected**, with its one-line reason). Field
  shapes, renames and contract fixes go in the CHANGELOG only. Prefer editing the standing entry
  over adding one. An axiom amendment's entry puts the new text under **Decision**, the cases that
forced it under **Why**, and the old text under **Rejected**. No dates, SHAs or internal names:
the log ships publicly. A bug fix that
  restores a documented contract needs only the CHANGELOG.
- **Docs that restate what changed**: grep both READMEs (`README.md`, `packages/roke/README.md`),
  `packages/roke/AGENTS.md`, `ARCHITECTURE.md`, `docs/` and the example READMEs for the old name
  or behavior. Axiom 6: a document that disagrees with the code is a bug.

Code comments say why, never what; rationale that outlives the line belongs in the design log.
ESLint enforces the formatting; `bun run lint:fix` fixes most of it. The four that come up most:
never `any`, never `console` outside tests and examples, `function` over arrow where either is
natural, `else` and `catch` on a new line.

Examples are tested far less than the package, and their tests gate nothing: a few smoke tests
per example at most, run by `bun run test:examples`, with every outside service mocked. Edge cases
and rule-by-rule coverage belong in `packages/roke`.

Axioms do not bend inside a change: an amendment is proposed with a DESIGN_LOG entry and merged
only on a human's sign-off (`docs/axioms.md`, "Amending an axiom").
