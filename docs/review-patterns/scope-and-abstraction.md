# Scope and abstraction

- **Parallel infrastructure.** A new execution path, event family, or registry that mirrors an
  existing one. Ask whether an `Executable` through the existing path does the job.
- **Premature abstraction.** A registry, factory, or provider pattern with one implementation and
  no second one in this milestone.
- **Public surface ahead of its consumer.** A new export with zero callers in the diff. Keep it
  private, land the consumer, or record it as a deliberate extension point in the design log.
- **Modal flags inside the kernel.** A config field that branches pipeline behavior for one
  deployment shape. It belongs in the consumer's composition around the seams.
- **Config fragmentation.** A new top-level field for a concern that already has a home.
- **Aggregate passed beside its own members.** A function takes `ctx` and also `ctx.config`.
  Collapse to one, or justify the divergence in a comment.
- **Two inputs that must agree, passed side by side.** Two optional parameters whose correctness
  rests on their being the same object, or an `assertAgrees`-style check between parameters. One
  union, resolved once (`records` or `spine`, never both).
- **Re-implemented check beside an existing validator.** A new predicate whose invariant an
  exported helper already owns, or the same predicate spelled in two modules. Grep the key field
  before writing the check.
- **Type-level import cycle.** A imports a value from B while B imports a type from A. Extract
  the shared type to a leaf.
- **Born-dead union variant.** A `kind` member with no producer and no test. Remove it.
- **Primitive imports the composition.** A value import of `chat`, `session`, `host` or
  `harness` from `core`, `runtime` or `loop`, or of `session`, `host` or `harness` from `chat`. It
  makes loading a primitive evaluate chat or storage (axiom 8). Move the shared piece down into
  `core`, or the code that needs both into `harness`. `import type` is erased and fine. ESLint's
  `no-restricted-imports` enforces it for non-test files.
- **Core orphan.** A type in `core` with exactly one producer outside it. It lives there instead.
