# Tests

- **Presence asserted, value not.** `toBeDefined()` where a specific value was the point.
- **Message string asserted, code not.** Assert the machine-readable code.
- **Name overstates scope.** The test checks less than its title says.
- **The regression branch is never exercised.** Add the case that fails on the old code.
- **A perf guard that passes on an empty series or the wrong path.** A bench or `*.perf.test.ts`
  that asserts a mean or percentile without first asserting the sample series is non-empty, or a
  wrapper installed on a method the hot path does not call (a turn saves through `OpenSession`, not
  `SessionLog.save`). A 0 µs save once passed its target.
