# Identity

## What Roke is

The durable execution kernel for decision loops that outlive their workers: an LLM agent, a rule
engine, a controller. The loop that drives a model, the stream every piece of work is, the scope
it runs in, the bounds that keep it finite, the log its state is folded from, and the defaults it
composes from them. One package, deliberately small.

## Why it exists instead of alternatives

A session's continuity lives in its log, not in process memory. When a worker crashes or is
replaced, the runtime folds the session's recorded facts, recovers the work it is owed, never
repeats a settled effect, surfaces effects whose outcome is unknown, and continues. Roke is a deliberately narrow
framework: the kernel that SDKs and larger frameworks are built on.

## What Roke optimizes for

- **Staying a kernel.** Mechanism, not policy; small, and judged by whether a change keeps it a
  kernel.
- **Durability by fold.** All state is a projection of recorded facts; recovery reads what was
  recorded instead of re-running it.
- **Cheap turns.** The shipped log keeps a turn's state local, so a turn costs microseconds before
  the model is called.

## Non-goals

See `non-goals.md`.
