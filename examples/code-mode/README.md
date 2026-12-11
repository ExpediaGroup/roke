# Code Mode

Durable Code Mode built on Roke's non-chat `Model` and durable branch (`harness.asExecutable`) primitives, with zero kernel changes.

```sh
bun run example code-mode
```

## How it works

Instead of building a bespoke replay journal, the script itself is a Roke `Model` (`codeModeModel`):

1. **Each `await tools.<name>(args)` yields a Roke `ActDecision`.** Parallel calls issued in the same turn (`Promise.all([tools.a(), tools.b()])`) are batched into one `ActDecision` so Roke executes them concurrently.
2. **The session fold is the journal.** `evolve` records each decided action in call order and attaches its `answer` as it lands on the spine. On every subsequent iteration—or after a crash—the script replays from the top in a fresh sandbox with deterministic `Math.random` and `Date.now`, receiving prior tool outcomes from the spine without re-running any completed tool.
3. **Wrapped as `asExecutable` for a parent agent.** `createCodeModeExecutable` mounts `codeModeModel` as a delegate executable. The parent LLM writes one JS snippet in a single tool call, every inner tool call runs in a durable branch of the parent's log under Roke's bounds, intent-before-effect, and `idempotent` vs `outcomeUnknown` rules, and only the script's final output returns to the parent context.

## Sandbox note

This example uses `node:vm` with deterministic `Math.random` and `Date` so it runs offline with no extra dependencies. `node:vm` is not a security boundary for untrusted code; a production deployment would swap the VM runner for QuickJS, `isolated-vm`, or a remote sandbox while keeping the same `Model` fold.
