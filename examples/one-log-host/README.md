# One-Log Host

`roke/host` over the kernel's `SessionLog`, with a walkthrough and a stress bench. One process,
one harness, many resident sessions, each with a serial mailbox, each hydrated from its log in
microseconds.

```sh
bun run example one-log-host      # the walkthrough
bun run bench                     # the stress bench, SCALE=1 (5k sessions); from the repo root or here
SCALE=10 bun run bench            # 50k sessions
```

Both delete their gitignored `.data/` directory before they start: a slot file at another schema
version is refused, never migrated. Delete any other `.data/` an earlier kernel wrote by hand.

## What it shows

| Claim | Where | How to see it |
|---|---|---|
| A session id carries its placement, like a snowflake id | `SessionLog`, `newSessionId` | `<slot>.<random>`. A router reads the slot off the id; nothing in it names the user |
| Every conversation a user has lives in the user's slot | `SessionLog.listByOwner` | Listing a user's history is one indexed read |
| Hydrate is two reads and a fold, whatever the log's age | `SessionLog.get` | Latest `state` record gives the floor, then records from the floor |
| An actor per session is cheap enough to hold tens of thousands | `roke/host` | Three fields and a ring of the last turn's events; a few KB of heap each |
| A serial mailbox per session | `Host.send` | Turns on one session queue; turns on different sessions interleave |
| A turn streams end to end | `Turn.events` | The walkthrough prints each event as the model produces it, then awaits the same turn's `result` |
| A dropped client reconnects | `Host.subscribe({ after })` | The walkthrough replays the last three events from the ring, then continues live |
| A model call sends a selection of the spine, not the spine | `chatModel({ window: relevantTo(...) })` | The streamed turn prints `window applied selected/of`: the last exchange plus full-text hits for the request |
| Long-term memory as a projection of the log | `src/memory.ts` | "remember that ..." user messages are read off the store's `changes` from the projection's own per-slot cursor and filed under the user with the source message's id and seq. `afterTurn` is one `catchUp` call; `beforeModelCall` hands the user's memories to the model on `ask.data` in a new session, never in the spine |
| A projection resumes from the log | `sqliteStore().changes`, `src/memory.ts` | `src/memory.crash.test.ts` kills a real process after the commit and before `afterTurn` files the memory, and again mid catch-up; the restarted consumer catches up from its cursor to what one clean pass builds |
| A queued request outlives its host | `Host.send`, `Turn.admitted`, `Host.recover`, `src/inbox.ts` | A follow-up queued behind a turn that never ends is admitted (the walkthrough prints its position) before the host closes forced; its caller hears `HOST_CLOSED`, and a second host over the same directory finds it with `recover()` and answers it once, as attempt 2. `src/inbox.test.ts` is the smoke test |
| Fork is a file operation | `Host.fork`, `SessionLog.fork` | Records copied through a seq under a new id. `Host.fork` is the operator's: it defaults to the latest `state` record without waiting for a running turn, and leaves the fork resident; `SessionLog.fork` is for code that holds no host. The earliest fork point under the host is the first turn's `state` record (seq 1, the first request's admission, is pruned once it settles). The walkthrough prints the fork's origin: source session and seq |
| A delegate is a branch | `harness.asExecutable`, `SessionLog.branches` | Bench scenario 6: the child runs inline in the parent's turn and writes to the parent's slot file under a branch id digested from the parent's call. `branches(parentId)` lists it, `listByOwner` leaves it out, and deleting the parent deletes it; the package's tests cover those |

## The bench

Six scenarios: 1 resident (create plus one turn per session), 2 hydrate (serial hydrates and
sends, with warm handles and after closing every one), 3 write path (`100 × SCALE` sessions streaming at once), 4 fairness (the same with five
sessions whose tools each hold the loop 50 ms), 5 history (one user's 500 conversations, a fork, a
full ledger), 6 delegate (`100 × SCALE` parent turns whose only tool is an `asExecutable` child making
three lookups). Every row prints its target and `ok` or `MISS`.

### Baseline

The numbers to compare a change against. `bun run bench` at `SCALE=1`, 5 runs, Apple M2 Pro,
Bun 1.4.2; medians with min–max. Flush times await the commit (they timed only its synchronous
part before this date, so older flush figures below do not compare).

| metric | write path (3) | fairness (4) |
|---|---|---|
| create + first turn, per session | 1.4 ms (1.3–1.4) | |
| send → admitted p50, 100 concurrent | 17.7 ms (17.0–20.9) | 20.0 ms (17.2–25.3) |
| turn-end save p50 / p99 | 1.01 ms (0.87–1.23) / 3.11 ms | 0.68 ms / 3.18 ms |
| flush p50 / p99 (12 per turn) | 453 µs (407–506) / 1.70 ms | 248 µs / 1.35 ms |
| max RSS (`/usr/bin/time -l`) | 754 MB (752–776) | |

How to measure: fresh process per run, interleaved pairs (A, B, A, B), at least three pairs,
nothing else running.

## What this does not prove

- **Retention under load.** The bench's turns never compact; a session's floor moves only past its
  first request's admission once it settles.
- **Images and restore.** The bench runs without `blobs`, so the write numbers are the local file
  alone.
- **Leases, routing, more than one process.** See `../scale-out`.
- **Linux.** All numbers are macOS on a laptop.
