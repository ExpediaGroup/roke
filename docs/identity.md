# Identity

## What Roke is

Roke is a durable execution kernel for decision loops. A rule, a chat agent or a
simulation can drive the same loop. The model defines its state, how it evolves and
how it makes decisions. Roke maintains that state, runs actions within limits and
records what happens.

## Why it exists

Every execution is bounded. A session can outlive its workers. A replacement reads
the committed log, continues unfinished work and flags uncertain outcomes.

## What Roke optimizes for

- **Staying a kernel.** Mechanism, not policy; small, and judged by whether a change keeps it a
  kernel.
- **Durability by fold.** All state is a projection of recorded facts; recovery reads what was
  recorded instead of re-running it.
- **Incremental updates.** Roke rebuilds model state at turn start and after compaction.
  Between rebuilds, the loop applies `evolve` only to new entries. The SQLite store keeps
  session reads and writes local to the worker.

## Non-goals

See `non-goals.md`.
