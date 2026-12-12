# Storage and Recovery

What a consumer chooses and trades when it stores a session's log: when a turn commits, what a
stop reaches, how recovery treats an action's side effect, how a request is made durable, how a slot
moves between workers, and what a `RecordStore` must do. The shape of the log, the SQLite layout
and slot images are in [`ARCHITECTURE.md`](../ARCHITECTURE.md) ("The record store", "SQLite
layout", "Images and object storage"); operations are in [`deployment.md`](deployment.md).

A session is one conversation and the unit of serial execution. Its transcript and control state
are a fold over its ordered records ("Session records and the fold"). A slot is one SQLite file
holding many sessions: the unit of routing, ownership, imaging and failover.


## The write path

Records are validated, assigned sequence numbers, and staged in memory as work happens. The loop
flushes at each moment recovery can depend on and names it:

| reason | when |
|---|---|
| `intent` | before a batch holding a call that is not idempotent: the flush carries its `action-intent` |
| `batch-start` | before a batch with no such call |
| `result` | a result that settles on its own: a side effect's while its siblings run, a defer body's failure, a superseded re-entry, a resumed or recovered call's |
| `batch-settled` | every call of a batch has settled |
| `commit` | the turn completes, suspends or aborts: messages, settlement and `state` in one append |

Which reasons commit is the session log's commit policy, below; the loop only names them. A
request's admission, a re-run's `attempt` and a settlement the host writes are the log's own
writes and always commit.

A parallel side effect can reach `result` while an earlier call still runs. Its events wait
for that call in proposal order. When a `sessionReducer` runs, the answer record includes the
resulting `sessionState` within the same record cap. The fold restores the checkpoint without
invoking the reducer again. The next turn-end `state` carries it through compaction.

A commit appends a contiguous group of records in one SQLite transaction. The transaction also
updates the session head, pending-request count, retention floor, full-text index, and change
feed as applicable. It commits all of those changes or none of them.

Two values protect an append:

- `expectedHead` ensures the writer is extending the exact record sequence it read. A mismatch
  produces a write conflict rather than a forked history.
- An ownership epoch is obtained by claiming the session. A turn's open claims it, once per turn
  and before any model call, and the claim returns the session's committed head with the epoch:
  a resident cursor behind that head (another writer committed since) is dropped and the session
  read again before the turn does any work. A later claim fences the earlier writer even if its
  expected head still matches. The claim stamps its epoch on the cursor it keeps and no other and
  never below one it holds, the reread reads again while the cursor it finds is behind the claim's
  head, and one claim-and-reread runs at a time per session on a log, so two of them never install
  cursors under each other; a later claim that commits meanwhile makes the write's append
  `SESSION_FENCED`.

**Cancel.** A stop reaches a turn by two layers, so the slow one never slows the fast one:

| layer | path | effective | needs |
|---|---|---|---|
| fast | the `AbortSignal` on the owner, in process or routed to it by a router outside the kernel | at once: the model call and running bodies are aborted | the owner reachable |
| backstop | the halt written on any node that shares the store | at the running turn's next commit | nothing but the store |

A halt on a session no open on its log holds claims the session and reads it fresh before it
writes, the open's own claim and reread, so the cut is the record's seq and the running turn's
next commit fails the epoch check: `SESSION_FENCED`, nothing written. A turn on the halting log
that holds the session is halted under its own claim, with no second claim. Read fresh with
nothing pending, the halt writes nothing, unless it names a `requestId` the log holds neither
admitted nor settled: then it settles that request `CANCELLED` in the same append, so a later turn
for it is refused `DUPLICATE_REQUEST`, and a turn already running for it on the halting log
commits its entries and state, settles nothing of its own, keeps no pause it took, and ends
`CANCELLED`. A fenced turn ends `SESSION_FENCED` uncommitted and saves nothing more: its save goes through its open, and a
cursor whose append was refused never appends again, so it does not claim back what fenced it. Its host settles nothing and lets the
session go, unless a stop on that host reclaimed the session from the turn (its halt took the
claiming path): that host then settles the request `CANCELLED` under the claim its halt took, while
that halt's cursor stays resident (a cursor trimmed from residency in between makes the settlement
claim, as in the pre-open race), and a third writer claiming in between may be
fenced by it, which keeps it exactly-once. A stop whose actor the fence evicted before its halt
landed drains now through a recovering actor, which is evicted once it has settled. The stopping
host settles every request the halt covers `CANCELLED`, the ones another node held included. The fence stops what has not started; a body already running is stopped only by
the fast path.

| policy | the turn's next commit after the halt | between the halt and it | after it |
|---|---|---|---|
| `step` | the next flush of any reason: at most the rest of the in-flight model call, or of the running batch (`actionTimeoutMs`) | no new body of any kind | nothing |
| `turn` | the next `intent`, every n-th `batch-settled` with `checkpointEveryRounds: n`, or the terminal `commit` | model calls and idempotent bodies go on, within the loop's bounds; what they stage never commits | nothing, and no unsafe body at any point |
| either, over a lease | as above, once the lease lapses: one TTL late at most | as above | nothing |

Under `turn` the backstop is as coarse as every `turn` guarantee: no new unsafe side effect, not
no new model call; `checkpointEveryRounds: 1` makes it finer without the fast path. A turn under
`turn` that has committed nothing when the halt lands (no intent yet) leaves no record of the
rounds it ran: the log reads as cancelled before the turn began, which is `turn`'s continuity
trade. Over `sqliteStore` the slot file lives on its owning node, so a canceller elsewhere cannot
claim it: there a cross-node stop is routing, and the fence matters for a store the nodes share.

The host serializes turns within a session. Turns from different sessions can overlap while they
wait on models and executables, although their short synchronous SQLite operations serialize on the
worker's event loop.

## Durability over any store: two axes, one policy

Where a session's state lives and when a turn's records commit trade along two axes, not one
ranking:

- **Recovery granularity: how much of an interrupted turn survives.** `sqliteStore` under `step`
  commits at every flush, each a local transaction well under a millisecond, so an interrupted
  turn continues from its last settled action. A remote store under `turn` commits at each
  intent and at the turn's end (and at checkpoints), so an interrupted turn continues from its last
  intent or checkpoint, and an unsafe call that finished since is reported unknown.
- **Failure domain: what failure the state survives at all.** A remote store's state is already
  off the node: losing the node or its disk costs nothing beyond the turn in flight. `sqliteStore`
  survives a process crash through the WAL, but losing the node costs everything since the last
  slot image, which trails the log by design.

| | `sqliteStore`, `step` | a remote `RecordStore`, `turn` |
|---|---|---|
| **recovery granularity** | the last settled action | the last intent or checkpoint; unsafe calls settled since are reported unknown, idempotent ones re-run if a commit carried their decision, model calls since repeated |
| **failure domain** | a process crash loses nothing committed; node or disk loss loses everything since the last slot image | node or disk loss loses at most the turn in flight |
| cost of a commit | a local transaction | a network round trip |
| appends, a turn of 2 rounds of 1 unsafe call, after admission | 5 | 3 |
| appends, the same turn with every executable idempotent, after admission | 5 | 1 |
| exactly-once settlement of admitted requests | yes | yes |
| at-most-once execution of non-idempotent executables | yes | yes |
| recovery is a fold: no re-run of recorded work | yes | yes |
| fenced writers: no forks, no interleaving | yes | yes |

The correctness guarantees in the last four rows are identical under both policies: the safety
commits (the admission before `Turn.admitted`, the intent before a body that is not safe to re-run,
the terminal commit atomic with the settlement) happen whatever the policy. What a consumer
trades is the recovery point against the failure domain, and the `commit` policy is where it
chooses. SQLite on one node is the finest-grained and cheapest thing Roke offers; choosing a store
over a network means accepting a coarser recovery point to get state that outlives the node.

`SessionLogOptions.commit`, and `commit` on the harness config, is that choice:

- **`{ at: 'step' }`**, the default whatever the store, commits every reason.
- **`{ at: 'turn' }`** commits `intent` and `commit` and stages the rest, which ride the next
  commit. A staged flush writes nothing, so a crash after it folds exactly as a crash before the
  next commit. `checkpointEveryRounds: n` also commits every n-th `batch-settled` of a turn, so a
  crash after round k leaves at most k mod n rounds unknown: a finer recovery point for one more
  round trip every n rounds.

The policy is never inferred from the store. A remote store under `step` gets the finest recovery
point at a round trip per flush, correct and slow; set `turn`. SQLite under `turn` gets a coarser
recovery point and saves well under a millisecond a turn, with the same failure domain.

| deployment | store | policy | a 2-round turn costs, after admission | measured, a 1-round turn |
|---|---|---|---|---|
| stateful workers, local disk (the default) | `sqliteStore` | `step` | one claim statement and 5 local transactions | through the host, admission included: 5 store calls, none over a network; p50 1.1 ms, p99 20 to 25 ms |
| a store over a network, executables mostly unsafe | your `RecordStore` | `turn` | 4 round trips: the claim and 3 appends | the claim and 2 appends, plus `release` and a cold `meta` and `read`: 6 store calls, 15 Postgres round trips through a node-postgres pool (an append is a 5-statement transaction); p50 19 ms, p99 45 to 47 ms, a queue receive and ack included |
| a store over a network, executables idempotent | your `RecordStore` | `turn` | 2 round trips: the claim and 1 append | not measured |
| a store over a network, long multi-round turns | your `RecordStore` | `turn`, `checkpointEveryRounds` | 4 round trips plus one per checkpoint | not measured |
| a store over a network, through the host | your `RecordStore` | `turn` | the admission (a claim, an append and a release) before the ack, then the turn's claim, its appends and a release; a replay adds the attempt's claim, append and release | not measured |

The derived counts are store calls; a store's own round trips per call are its business, and the
measured column shows how far apart the two can be. Measured 2026-10-24 under docker compose on an
Apple M2 Pro with a scripted, unpaced model, so the latency is the store's and the kernel's:
`examples/scale-out/README.md` has the run, its table and how to reproduce it.

A store with `release` pays one more round trip per turn, after the turn's final commit, and one
more after each write the log makes outside a turn's open (an admission, attempt, settlement or
halt that claimed, a no-open `save`, a `claimResume`), which releases that write's claim. In the
measured shared-store turn the first is the one `release` of the 6 calls; a bare-harness turn
makes no write outside its open, so it pays no second.

| choice | gives up |
|---|---|
| `turn` | continuation from the last call; finished but uncommitted side effects reported unknown; repeated model calls after a crash; other processes see records only at commits |
| `step` | a commit at every flush; slow over a store with a network on each commit |
| no lease in the kernel | without a store that refuses a busy session, concurrent writers waste a turn before one is fenced |
| a claim per turn | one statement per turn for SQLite; one round trip per turn for a remote store, where the lazy claim was once per resident cursor |
| checkpoints by rounds | a long single round is still exposed |
| admission kept | one round trip before the acknowledgement |

## Recovery around action side effects

An action's execution has a failure window that a database transaction cannot cover: a remote side
effect can succeed immediately before the process dies, leaving no opportunity to record its
result. Roke represents that uncertainty explicitly.

For a non-idempotent executable, the sequence is:

```text
record and flush action-intent
  → execute the action
  → record and flush its answer
```

After a crash, the fold classifies an unanswered call:

- No intent means no unsafe body started: the call may run once. An intent names only unsafe
  calls, so an idempotent call with no intent may have run; it may run again, as it declared. Either
  runs only while the request that made it is live: once that request has settled or been halted,
  the call is answered as not run again, and never run for a later request. The request that owes
  a resumed exchange is the resume whose claim continued it; the claim stands until a newer opening
  or a newer claim outranks it.
- An intent without a result means its outcome is unknown and it is not silently repeated.
- A recorded result is reused; the action is not run again.
- An executable declared idempotent may opt into safe re-execution.

This deliberately does not claim exactly-once execution of external side effects. When a process
dies between an effect and its recorded result, the only correct durable answer is that the
outcome is unknown.

## The durable request inbox

A host request is admitted to the session log before the host acknowledges it. Its final result,
less its session id and action log, is later stored in a settlement record, in the same commit as
the turn's final state when the turn commits normally.

After a restart, the host scans the store's `pendingSessions()` (by slot over a store with slot
ownership) and folds those sessions to rebuild their queues. A retry using the same request id joins pending work or
returns the stored settlement instead of starting an independent turn, or is refused while the
ledger remembers the id; past that it runs as a new request, on a resident session as on a re-read
one. Before replaying interrupted work, the host writes an attempt record; repeated
process-killing requests are eventually settled as abandoned. Over one store that several hosts
share, each runs `recover()` on boot and then on a cadence the deployment picks; a replay or a turn
refused `SESSION_BUSY` (another host holds the lease) stays pending for that host, settles nothing,
and evicts the actor here, so the next `recover()` or `send` can retry it.

This makes request admission and deduplication durable. It does not erase the separate
unknown-outcome case for an external side effect of an action.

## Ownership boundary

A deployment must route each slot to exactly one active writer. Slot epochs detect a second
handle opening the same file, and image pointer checks prevent stale image publication, but they
do not make concurrent mutation of separate copies of a slot safe. Two nodes that restore the same
image get lineages of their own: the first to image wins and the other is fenced.

Moving a slot is therefore a control-plane operation:

```text
stop routing to the old owner
  → host.release(slot): drain work, publish a final image, close the slot's handle
    (or release, then detach the volume)
  → transfer ownership, with a lease epoch above the old owner's
  → restore or attach on the new owner, opened under that epoch (slotEpoch)
  → resume routing
```

A restarted old owner, which reopens its stale file, is fenced on lineage: the new owner's
restore minted a new lineage, and the host images it as soon as it restores the slot. A slot
opened under `slotEpoch` takes the larger of it and one past the file's epoch, so the lease epoch
keeps image keys unique across lease holders and orders `claimedBy`, and the floor decides between
handles on one disk; a restarted ex-owner can tie on the epoch and is refused by the lineage
check before it writes any blob.

The architecture favors stateful workers with local session storage and asynchronous replication.
A remote `RecordStore` can be supplied, but its network latency then becomes part of the turn's
state path: under `commit: { at: 'turn' }` that path is the admission, the turn's claim, each
intent and the turn's commit.

## Writing a store

A `RecordStore` holds a session's facts and metadata and nothing above them; run
`recordStoreConformance` (`roke/session/conformance`) against one you write, under your test
runner: `recordStoreConformance({ describe, it }, 'my store', () => myStore())` with `bun:test`'s
or `node:test`'s `describe` and `it`. A leasing store runs the suite over its real lease, with a
TTL longer than any case: the suite frees each claim it takes with the store's `release` as soon as
it has the epoch (earlier than the log would, which the fence allows), and its appends under that
epoch still commit; a case that halts a running turn from another log releases the turn's epoch
in place of the TTL lapsing. A store the host serves
also runs `hostConformance` (`roke/host/conformance`) the same way; to offer the host slot routing,
slot events and imaging it exposes `slotOwnership` (`slotOf`, `slotForOwner`, `observe`,
`pendingSessions(slot)`, `closeSlot`, `imageAll?`), as `sqliteStore` does. The host suite asks two
things of the store beyond the contract: one store object serves two harnesses in one process, and
every harness after the first gets a view of it with `close` hidden and its methods bound to the
real store (a `Proxy`), so a store must work through such a view. What the kernel needs of it:

- **`claim(sessionId)`** resolves `{ epoch, head }`: an epoch strictly greater than any it gave
  for the session, and the session's committed head read in the same step. The kernel's claim is
  unconditional. A store with a lease may refuse with `SESSION_BUSY` (in `CoreErrors`,
  retryable) while another writer holds the session; the turn then fails retryably with nothing
  written. Such a store offers **`release?(sessionId, epoch)`**, which the log calls once per turn
  after the turn's final commit, never for a claim that failed. TTLs and renewal are the store's.
  The log also claims outside a turn's open: (i) an admission, attempt or settlement on a cursor
  with no epoch; (ii) an admission or attempt from a cursor no open here holds whose epoch the
  store fenced (a settlement there is refused and claims nothing); (iii) an admission that finds
  its id pending, and an attempt that finds its id missing, on such a cursor that holds an epoch;
  (iv) every halt of a session no open on the log holds, and a halt whose write under a held
  turn's epoch was fenced; (v) a no-open `save` or a `claimResume` on a cursor with no epoch. Each
  such claim is released once its write commits or is refused, or at once when it writes nothing,
  before any claim queued behind it on this log, so the kernel's own next open never waits on its
  own lease. The cursor keeps the epoch: the next admission, attempt or settlement appends under it
  and claims only if the store fenced it, so a store must commit an append under its latest epoch
  whether or not that epoch's lease is held. A release that fails leaves the lease to the store's TTL; the write it
  followed is committed. While a lease is held, a halt from elsewhere
  is refused `SESSION_BUSY`, so over a lease the cancel backstop is late by up to the lease's TTL.
  With nothing admitted, a halt that names the request (`requestId`) settles it `CANCELLED` under
  its claim and returns `settled`, so a redelivery after the fenced process dies is refused
  `DUPLICATE_REQUEST` and runs nothing. Turns
  on one session are serial: the host runs them so, and a log refuses a second open of a session it
  already holds open with `SESSION_BUSY`, before it claims. A write that claims during a turn (a
  halt, an admission) shares the turn's cursor, and the later claim's epoch is the one both commit
  under.
- **`append(sessionId, { epoch, expectedHead, rows, floor?, pending })`** commits every row or
  none, checks the epoch first (`SESSION_FENCED`) and the head second (`SESSION_WRITE_CONFLICT`).
  The log attempts each append once and retries no refusal; a store that retries does so inside
  `append`, which is what idempotent puts are for. It resolves `committed`, `{ slot, position,
  lineage }`, whose position is greater than the session's previous commit's in the same lineage.
  Order across sessions is not asked: `sqliteStore`'s positions are its slot's commit order, a
  property of that store.

A store without multi-row transactions commits an append in two steps:

```text
for each row:  conditional put  rows/(sessionId, epoch, seq)  ← stored
then:          compare-and-set   head/(sessionId)
                 from { owner: epoch, head: expectedHead }
                 to   { owner: epoch, head: last seq, committed: + (expectedHead + 1 → epoch) }
read:          head/(sessionId) first, then each seq ≤ head under the epoch that committed it
```

The puts are idempotent: the same row under the same key is a retry. A crash between the puts
and the compare-and-set leaves rows the head does not cover, and `read` never serves them: it
serves only `seq ≤ head`, each seq from the epoch whose commit covered it, so a row past the head,
or one a writer put under an epoch that never committed its seq, is invisible. The head item
records which epoch committed each range because a writer that claims after another's commit,
from a cursor it has not checked against the claim's head (a write from a resident cursor another
writer moved past is one: it appends under the epoch it holds and learns of the move from the
refusal), can put rows at a seq the head already covers. Nothing is checked before the puts: a real store of this kind cannot
make such a check atomic with them, so the stale writer puts its rows, fails its compare-and-set,
and the ranges keep its rows unread. `claim` is a compare-and-set of the same item that raises
`owner`. Every turn's open claims, so a range is added by about one commit per turn; a floor move
drops the ranges wholly below it, so the item grows with what the session retains. The
conformance suite runs over a memory store built this way, a variant that fails between the puts
and the compare-and-set proves the orphans unread, and a stale writer at a committed seq is a
test of its own.

An executable that hands an idempotency key to the system it calls derives it from its context: no
field carries one.

```text
key = (ctx.sessionId, ctx.intentSeq, ctx.actionId)
```

`intentSeq` is set on a call that is not idempotent, which ran under a committed intent, and keeps
the key unique where an action id repeats after compaction. It is absent on an executable declared
idempotent, so that call's key is `(sessionId, actionId)` and is not unique across compaction: an
action id can come round again once the exchange that used it is compacted away. Within one
exchange it is stable, which is what recovery relies on: an idempotent call whose result was not
committed runs again under the same `sessionId` and `actionId`, so the system it calls sees the
same key and can answer from its own record. This needs the call's decision committed. The
default `step` commits it at `batch-start`. Under `turn` a batch of only idempotent calls is
staged, not committed, until a later commit carries it (a sibling call's intent that is not
idempotent, an admission): after a crash the model call is repeated, the new call carries a new `actionId`, and the lookup misses.
Under `turn`, key the external effect by something the action's input fixes (a merchant reference
the model cannot re-roll), or use `step`.

Declaring an executable not idempotent buys a key unique across compaction and forfeits that rerun: a
call under an intent whose result was lost is answered outcome unknown and never run again.
Reconciliation by rerun and a key unique across compaction are mutually exclusive today, since a
executable that is not idempotent gets no rerun. An executable
that reconciles by rerun owns the lookup: it asks the system it calls for the key's effect before
acting, acts only on an authoritative miss, and returns an error, not an action, when the lookup
is inconclusive. The rerun happens only while the request that made the call is live; a settled
request's call is answered as not run again, and verifying it later is the model's call through a
lookup tool. `examples/tool-reconciliation` builds a charge this way and kills it before the
charge, after it and after its result, and once under `turn` to show the second charge.

The change feed and slot images are `sqliteStore`'s, not the contract's. Another store may offer
a `changes()` of its own over the same types: `Change`, `ChangesCursor`, `ChangesOptions` and
`ChangesPage` are type-only exports of `roke/session` and load no SQLite. A feed read by
`position > cursor` needs positions in commit order across the sessions it covers, which a
position stamped from a sequence under the session's lock does not give: a lower one can commit
after a higher one and be skipped for good.
