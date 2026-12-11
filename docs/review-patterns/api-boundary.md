# API boundary

- **Unbalanced history.** A `tool_use` dropped on an error path with no matching `tool_result`.
  The next model call fails.
- **Remote call without a bound.** No timeout, no `AbortSignal`. Check the calls the main call
  depends on too, such as token fetches.
- **Record keyed by untrusted strings.** `obj[remoteName]` resolves `toString` through the
  prototype. Use `Object.hasOwn`, a `Map`, or remove the key space.
- **Type permits what the runtime rejects.** An optional field the code requires. Make the type
  tell the truth.
- **Positional parameter sprawl.** A new optional after existing optionals. Use an options object.
- **Unbounded cache.** A `Map` that grows with no size or time bound.
- **Boundary input unvalidated.** `Number(query.limit)` reaching a store as `NaN`. Reject with a
  4xx at the edge.
- **`@internal` export for tests only.** Test through the public surface or move the helper to a
  non-exported file.
