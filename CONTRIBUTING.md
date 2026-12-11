# Contributing to Roke

Roke is a durable execution kernel, and it is deliberately small. Most of what makes a
contribution land or not is whether it keeps the kernel a kernel, so read the three short
documents that decide that before you write code:

- [`docs/identity.md`](docs/identity.md): what Roke is and what it optimizes for.
- [`docs/non-goals.md`](docs/non-goals.md): what it refuses to become, whatever the technical
  merit.
- [`docs/axioms.md`](docs/axioms.md): the principles a change is judged against. Each ends in a
  test you can apply yourself.

## An AI-first repository

Most of Roke is written by coding agents, directed and reviewed by people, and the repository is
laid out for that. Using an agent on your contribution is expected, not just tolerated. In
practice:

- **The rules are written for an agent to apply.** `CLAUDE.md` (also `AGENTS.md`) is the entry
  point: what to read first, where a change goes, how to verify it. Each axiom ends in a test that
  an agent or a person can answer yes or no. Point your agent at `CLAUDE.md` before it starts.
- **The checks are mechanical wherever they can be.** Lint enforces the module boundaries and the
  formatting, `scripts/validate-axiom7.ts` keeps vendor names out of the kernel, and every
  TypeScript block in the consumer docs is typechecked against the build. If a rule can be
  checked, it is checked, so an agent learns it from a failing command, not from a review
  comment.
- **The docs have two readers.** The consumer docs (`packages/roke/README.md`,
  `packages/roke/AGENTS.md`) are written for an agent building on Roke and for the person
  reading over its shoulder, in the same text. A change to them should keep working for both.
- **You own what you submit.** A pull request is reviewed the same way whoever or whatever wrote
  it. Read your agent's diff before you open it, keep it to one change, and be ready to explain
  any line of it. A large, unfocused agent-generated pull request will be closed and you'll be
  asked to split it.

## What fits

**Bug fixes are the contributions most likely to be accepted.** A pull request that fixes a bug,
adds a test pinning a documented contract, corrects a document that disagrees with the code, or
speeds something up with numbers to show it can go straight to a pull request. For a bug that
isn't obvious, a failing test is the best description of it.

**A feature starts as an issue, not a pull request.** Describe the problem it solves, and we'll
discuss whether it belongs and what shape it should take before anyone writes code. A feature
pull request with no agreed issue behind it will be closed and pointed at the issue tracker,
however good the code is.

That discussion is mostly about fit. A new capability belongs in the package only when it is a
primitive, a bound, a record or a seam the kernel lacks, and no existing piece, guard or hook
already does it (axiom 9). Most good ideas are better built **on** Roke than **in** it: a model
adapter, a compaction strategy, an action policy, an integration with an outside service, a
transport. Those live in `examples/` or in your own package on the public surface. When an idea
doesn't belong in the kernel, the answer will say where it fits instead; that is not a judgement
on the idea.

## How to contribute

1. For a feature, start from an issue the maintainers have agreed to (above). For a fix, go
   ahead.
2. Fork the repository and create a branch from `main`.
3. Make the change. Keep a pull request to one change: a fix and an unrelated cleanup are two
   pull requests.
4. Run `bun install`, then `bun run validate`. It builds, typechecks, runs the package's tests and
   the static checks, then the performance gates. It must pass.
5. Open a pull request against `main`, link the issue if there is one, and fill in the
   template.

A maintainer reviews every pull request. Expect questions about fit as well as code; the
review checks the change against the axioms as much as against the tests.

## What a pull request carries

- **A test that would fail without the change**, beside the source of the layer that decides the
  rule. Tests sit next to their implementation as `*.test.ts`.
- **`CHANGELOG.md`**, under Unreleased, for any change to behavior or to a public contract.
- **`DESIGN_LOG.md`**, for a directional choice that rules out a design someone could reasonably
  propose: a new seam, invariant or boundary, or a lever deliberately not taken.
- **Docs that agree with the code.** Grep both READMEs, `packages/roke/AGENTS.md`,
  `ARCHITECTURE.md` and `docs/` for the old name or behavior. A document that disagrees with the
  code is a bug (axiom 6).
- **Code in the house style**: [`docs/code-style.md`](docs/code-style.md). `bun run lint:fix`
  handles most of the formatting.
- **Commit subjects** as `type(scope): what changed`, with `type` one of `feat`, `fix`,
  `refactor`, `perf`, `test`, `docs` or `chore`.

The axioms do not bend inside a pull request. If one is in your way, propose the amendment in a
pull request of its own, with the old text, the new text and the cases that forced it in
`DESIGN_LOG.md`; a maintainer signs it off or not (`docs/axioms.md`, "Amending an axiom").

## What the tests prove

Beyond each module's unit suite:

- A real `SIGKILL` mid-tool folds back to `outcomeUnknown`, and a queued follow-up killed with its
  process runs exactly once after `recover()` (`packages/roke/src/session/crash-recovery.test.ts`).
  That recovery answers an `outcomeUnknown` call without running its body is proven over a
  written crash state (`packages/roke/src/loop/recovery.test.ts`) and after a real kill, for a
  top-level action and for a delegate's (`crash-recovery.test.ts`).
- Death before or after any flush folds to exactly one of two states
  (`packages/roke/src/session/crash-matrix.test.ts`).
- A `SIGKILL` between the commit and `afterTurn` leaves the whole turn in the change feed, and a
  cursor taken before the turn reads exactly that turn
  (`packages/roke/src/session/crash-recovery.test.ts`). The example's projection resumes from such
  a cursor (`examples/one-log-host/src/memory.crash.test.ts`, run by `bun run test:examples`).
- A store built elsewhere proves itself with `recordStoreConformance`, and served by the host with
  `hostConformance` (`packages/roke/src/host/host.conformance.ts`, run over `memoryStore`,
  `sqliteStore` and a leasing store); a model proves itself with `modelConformance`.

## Conduct and security

Participation is covered by the Expedia Group
[Code of Conduct](https://github.com/ExpediaGroup/.github/blob/main/CODE_OF_CONDUCT.md). Report a
security vulnerability privately, as [`SECURITY.md`](SECURITY.md) describes, never in a public
issue.

## License

Roke is licensed under the [Apache License 2.0](LICENSE). By submitting a contribution you agree
that it is licensed under the same terms (section 5 of the license).
