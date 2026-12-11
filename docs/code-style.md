# Code Style

ESLint enforces the formatting rules (`eslint.config.mjs`); `bun run lint:fix` fixes most of
them. The rest of this document is what a linter cannot check. `docs/axioms.md` holds the
structural invariants; this file holds how code is shaped.

## Formatting

- 2-space indent. Semicolons always. Single quotes.
- `else`, `else if`, and `catch` on a new line.
- `function` keyword over arrow functions where either is natural. Arrows for inline callbacks.
- `const` for single assignment, `let` only when reassigned, never `var`. One declaration per
  statement. camelCase. No numbered names (`item1`, `item2`).
- Every block in braces, even one line.
- One space after control keywords: `if (x) {`, `for (let i = 0; i < n; ++i) {`.
- Object literals `{ key: value }`; empty object `{}`; empty function body `{ }`. Arrays `[a, b]`.
- Space around operators. Never start a wrapped line with an operator.
- `import type { Foo }` for type-only imports. Relative imports between modules, through the
  module's `index.js`; what one module imports from another is public, so a barrel holds nothing
  without an importer outside its module or a documented consumer use.
- Never `any`. Never `console` outside tests and examples.

```typescript
if (condition) {
  const value = computeValue();

  if (!value) {
    return;
  }

  doSomething(value);
}
```

## Shape

- **Small, single-purpose functions.** One responsibility. Separate concerns instead of adding
  parameters.
- **Early return.** When the `if` branch exits, there is no `else`. Avoid nesting three deep.
- **Straightforward conditionals over generic machinery.** No speculative flexibility, no
  registries or factories with one implementation.
- **Mutable state stays local.** No shared or global mutation. Side effects happen at boundaries
  and are visible there. Prefer immutable data.
- **No magic values.** A named constant carries the meaning.
- **Types enforce invariants.** If a type can express the constraint, it does. Union types carry a
  `kind` or `type` discriminant; never `'field' in obj`.
- **Config groups use one unit.** Never mix ratios and absolute values in one config object.
- **Thread `ExecutionContext` explicitly** through signatures. Intermediate layers pass `ctx`
  along without reading it.
- **No circular-dependency workarounds.** A cycle means a file owns too much. Extract the shared
  piece into a leaf module. Never `require()` or lazy `import()` to break one.
- **Layered degradation over hard failure** inside the loop: warn, soft limit, hard stop.
  Boundaries (IO, input) fail fast. Precondition violations are bugs and throw.
- **Clarity over cleverness.** Every time.

## Organization

- One package, modules by capability: `core`, `runtime`, `loop`, `chat`, `session`, `harness`, `host`.
- Inside a module, organize by feature, not by file type. Logic, types, tests, and helpers for one
  feature sit together. No grab-bag `utils/` that grows.
- Tests beside their source, named `*.test.ts`. Fixtures named `*.fixtures.ts` so the build
  excludes them; the build refuses a shipped file that imports a fixture or a test runner, so the
  shipped conformance suites take their runner as an argument.
- Prefer extending an existing file over creating one. Create a file when it separates a
  responsibility, not to make a file shorter.

## Change discipline

- **Minimal change.** Look for code to delete. Improve what you touch; do not widen scope.
- **Duplication is fine until the boundary is stable.** Extract when two call sites share one
  responsibility and the abstraction makes the code easier to read. Never preemptively. Never
  an abstraction that hides control flow or policy.
- **State the contract before changing it.** A public-surface change says what it assumes.
- **Do not preserve poor design because it exists.** Change it, explicitly, with a design-log
  entry. Never as a side effect of other work.
- **Surface a design gap instead of working around it.** If the right fix needs a seam that does
  not exist, say so.
- **No defensive error handling internally.** Strict at boundaries, trusting inside. Failures are
  observable, never swallowed. A `try`/`catch` exists where the failure is handled.
- **Every behavior change gets a test that would fail without it,** and a CHANGELOG line.
- **Comments say why, never what.** Rationale that outlives the line belongs in `DESIGN_LOG.md`.
  No commented-out code.
- **Do not reformat or restyle code you are not changing.**

## Tests

- Test pure logic deterministically; test user-visible behavior realistically.
- One test per rule, not per field. Never test that validation itself works.
- Assert specific values and machine-readable codes, not presence and not message strings.
- A test name says what is verified and no more.
- Exercise the branch that would catch the regression. A new primitive gets its own test, not
  only transitive coverage.
- A rule is tested in the file of the layer that decides it, with one wiring test in each layer
  above that shows it is connected; a layer above does not prove the rule again.
- Scripted models over mocks of the loop. `SessionLog` over `memoryStore` over fakes of a store; a store you write runs `recordStoreConformance`.
