# Fail-safe defaults

- **Missing discriminant defaults to the side-effecting arm.** A `?? 'immediate'` that re-runs a
  body when the field is absent. Throw, or default to the arm that never repeats a side effect.
- **`??` on a string that can be empty.** User-facing text or a config prefix with `''` passes
  through `??`. Use `||` or an explicit check at the boundary.
- **Schema transforms, raw value flows on.** The success path returns the input instead of
  `parsed.data`, so `.transform()` is a no-op.
- **Success stamped on a body that never ran.** An invalid resume or rejected approval produces
  `status: 'success'`. The model will report a phantom action as done. Stamp `'error'` and say
  the action did not run.
- **Enum-like config falls through.** `=== 'local'` with an `else` that runs the remote path. A
  typo runs metered traffic. Validate against the closed set and name the bad value.
- **Sub-step result discarded.** A terminal event is emitted without inspecting whether the step
  before it failed.
