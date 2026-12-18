# Deployment

Roke is designed for long-lived processes with local session state. The turn path reads and
writes SQLite on the worker that owns the session; copies leave the worker asynchronously.
Deployments therefore route a session to one owner rather than treating every request as
stateless. A store over a network is the other supported shape: the state moves off the worker and
the exclusion moves into the store.

This guide is a set of deployment patterns, each with what to run and what you still have to
solve. See [`ARCHITECTURE.md`](../ARCHITECTURE.md) for the worker, slot, session, record-log, and
image model it deploys, and [`storage.md`](storage.md) for the durability trades behind the
choices below.

## What every deployment has to answer

The kernel keeps each session's records true and consistent; it does not place work, authenticate
callers or decide when to start. Every deployment answers the same questions, and the patterns
differ in how.

| question | Roke provides | you provide |
|---|---|---|
| Where does a session's state live? | the `RecordStore` seam; `sqliteStore`, `memoryStore` | the choice, and the disk or database behind it |
| Who may write a session now? | an epoch fence on every append, and one per slot file; a store may add a lease (`SESSION_BUSY`) | routing or a lease system that keeps one active owner; consult it when ownership changes, not on every turn |
| How does a request reach its owner? | a session id that names its slot; `SessionLog.ownerOf` | the gateway and router, and forwarding |
| What can a failure cost? | the commit policy; slot images; recovery by fold | the image cadence, replicated blob storage, the store's replication |
| Who is the caller? | `ownerOf`, and nothing else | authentication and authorization, before `send`, `subscribe`, `stop`, `fork` and `delete` |
| How does a client reconnect? | an in-process replay ring per session (the latest turn's events, capped), `subscribe({ after })`, and `ring reset` | sending the client back to the owner, or reloading durable state |
| Who restarts interrupted work? | `host.recover()`, attempt records, `maxAttempts` | calling it at boot, and on a cadence over a shared store |
| How does a process stop? | `host.close()` drains and images | readiness, removing traffic first, a grace period longer than the drain |

## Choosing a pattern

| pattern | store | exclusion | commit | recovery point | choose it when |
|---|---|---|---|---|---|
| [In process](#in-process) | `memoryStore` | the process | n/a | none: state dies with the process | tests, scripts, a session that may die with its process |
| [One durable worker](#one-durable-worker) | `sqliteStore` on a persistent disk | the process and the slot epoch | `step` | the last settled action; node loss costs what trails the last image | one node is enough: the default |
| [Sharded workers](#sharded-workers) | `sqliteStore`, slots spread across nodes | a lease or placement system, plus the slot fence | `step` | as above, per slot | more sessions than one node serves, and you want a turn's state local |
| [Shared store](#shared-store) | your `RecordStore` over a network | a lease in the store | `turn` | the last intent or checkpoint; the state outlives the node | a database you already run, or no stateful pods |

`step` and `turn` are the harness's `commit` policy (`storage.md`, "Durability over any store").
The policy never depends on the store, but a store over a network wants `turn`.

## In process

```text
your code ── openHarness({ store: memoryStore(), model, executables })
```

Nothing is durable: `memoryStore` is the small reference implementation, partitions nothing and
has nothing to close. A restart loses every session, so there is no recovery to plan. Use it for
tests, scripts and anything whose conversation may end with its process. The same `openHarness` call
takes a durable store when that changes.

A bare harness over `sqliteStore` is the same shape with a disk: one process, one writer, no
`Host`. You queue requests yourself, since the mailbox, admission and the boot scan belong to the
host, and a request interrupted by a crash is not replayed at boot. A queue that redelivers a
request with its `requestId` continues the exchange the earlier run committed, and a settled id is
refused `DUPLICATE_REQUEST`.

## One durable worker

The smallest durable deployment puts the transport, one `Host`, and one `SessionLog` over a
`sqliteStore` in the same Bun process:

```text
client
  │ HTTP + SSE or WebSocket
  ▼
API server + Roke Host
  ├── model endpoints
  ├── application executables
  └── local SQLite slot files
           │ images every `imageEveryMs` and at shutdown
           ▼
      object storage
```

The API authenticates the caller and authorizes each call itself, by comparing the principal with
`SessionLog.ownerOf(sessionId)` before `send`, `subscribe`, `stop`, `fork` and `delete`. The kernel
checks no caller, so a session id that reaches `host.send` is already an authorized request. A
session id is routing information, not a credential. A `send` with `resume` approves or denies the
calls a gate paused: authorize it as the approver, not only as the session's owner.

The local session directory lives on persistent disk. The host's policy bounds the process:
`maxInFlight` bounds concurrent turns, `mailboxDepth` (default 64) bounds work queued for one
session, `maxResident` plus `idleMs` (default ten minutes) bound resident actors and open slot
state, `maxAttempts` (default 3) bounds replays of a request that keeps killing its process, and
`imageEveryMs` (default one minute) sets how often each open slot that changed is imaged. The
defaults for `maxInFlight` and `maxResident` are unbounded; set both.

**Startup.** `await openHarness({ store, ...config })` first: it opens every extension (connections to
remote executables and the like) before it resolves, so nothing that follows runs without the executables it
needs. Then `createHost({ harness })`, then `await host.recover()`. Each boot scan reads up to
four slots concurrently. Cold restores may take longer across many slots. The host drains
pending requests so work admitted before the last
process died runs now rather than at each session's next `send`, and the executables those replays call
are already up. It is not run by `createHost`, which is synchronous, and it opens every slot it
scans that has a file (with `Blobs`, restoring one that has only an image) and creates none. A
session whose log cannot be read comes back in `failed` with its error and the scan goes on;
decide there whether startup should stop. Every
session the scan finds owing work becomes resident at once, and `maxResident` cannot evict an
actor with work queued, so after a crash with many owing sessions residency is bounded by how
many sessions owe work until they drain. Give the host a `replayMetadata` provider when executables need
credentials: a replayed request has no caller, and the provider derives its metadata from the
`delegation` the caller chose to persist at `send`.

**Object storage** is optional on a single durable node. When configured, it holds immutable slot
images and each slot's compare-and-swap `current` pointer. Roke ships the `Blobs` contract, not a
cloud implementation; the application supplies an implementation for S3 or an equivalent store.
`DirectoryBlobs` provides compare-and-swap only within one process and is not a coordination
mechanism for multiple workers. Without it, losing the node's disk loses the sessions.

| failure | what happens | what you do |
|---|---|---|
| process crash | the next process folds the WAL-committed records | restart it on the same disk; `host.recover()` runs what was admitted |
| disk or node loss | restore the latest slot image on first touch; the recovery point trails the log by up to `imageEveryMs` | attach a replacement, point `Blobs` at the images |
| object storage down | execution continues; node-loss durability is degraded | alert on `failed` image results |

Reference: `examples/simple-server` (a chat server over `roke/host`) and `examples/one-log-host`
(the host walkthrough).

## Sharded workers

At larger scale, route slots to stateful workers:

```text
                       ┌── worker 0 ── Host ── local slots
client ── gateway ── router
                       ├── worker 1 ── Host ── local slots
                       └── worker N ── Host ── local slots
                                            │
                                 immutable images + CAS pointer
                                            ▼
                                       object storage

                       lease or placement coordinator
                       used only when ownership changes
```

A session id carries its slot, so an existing session routes directly to that slot's owner. New
sessions route by the user's slot hash, keeping a user's conversations together. The configured
slot count (128 by default) is part of the on-disk layout and does not change when workers are
added; scaling changes the assignment of slots to workers.

Each slot has exactly one active writer. Two processes that open the same slot file are fenced by
its epoch: every open claims the file under a new one, and the earlier handle's next write fails
with `SESSION_FENCED` (`details.scope: 'slot'`) before anything lands, so a misrouted second
process fails loudly instead of losing the other's turns. An open that meets the other process's
lock waits up to 250 ms for it, and the drivers are synchronous, so that wait blocks the process.
That covers one disk only. Epochs and pointer CAS fence image publication across nodes, but they do not make concurrent mutation of independent slot copies
safe. Routing or a lease system must enforce exclusive ownership. Consult that system when
assigning or moving a slot, never on each turn. A worker that loses ownership stops accepting
traffic for the slot before it drains and releases it.

A practical topology is one Bun process per stateful pod, disjoint slot assignments, local SSD
or an exclusively attached volume, and active-passive failover. Do not run multiple processes
against the same slot directory or use active-active writers for one slot.

What you build:

- **A lease table** with `{ slot, owner, epoch }`, the epoch growing with every grant: DynamoDB,
  etcd or Postgres. Open each slot under its lease's epoch (`sqliteStore`'s `slotEpoch`), so lease,
  slot and image-pointer epochs are one number.
- **A router** in front of the workers, or in each worker, that sends a request to the slot's
  owner. Treat routing as a hint and the fence as the truth: a worker whose host refuses a slot
  with `SESSION_FENCED` (`details.scope: 'slot'`) has a stale table and should refresh and
  forward, or tell the caller the slot is moving.
- **A boot scan per worker** over the slots it owns: `host.recover({ slots })`.
- **A slot-movement procedure** ("Moving a slot", below) and a blob store with conditional writes.

| failure | what happens | what you do |
|---|---|---|
| worker process crash | restart on its volume; its slots fold from the WAL | restart it, `recover({ slots })` |
| worker node or volume loss | its slots are restored from images on the new owner, losing what trailed the last image | move the leases, then restore, then route |
| a routing mistake | the second handle is fenced: its turns fail `SESSION_FENCED` (`details.scope: 'slot'`) and its image attempts `SLOT_FENCED` | refresh the table; stop routing the slot to the loser |
| a client reconnect to another worker | no replay: the ring is in-process, so a `subscribe` with `after` gets `ring reset`, unless the cursor falls inside that worker's own ring, which replays its events with no notice | route the subscriber to the owner, or reload durable state |

Reference: `examples/scale-out`, the routed SQLite deployment (nodes, a lease service, a router
and a slot move under load), and the `README` there for measured behavior.

## Shared store

```text
client ── gateway ── any worker ── Host (or a bare harness) ──┐
                     any worker ── Host (or a bare harness) ──┼── your RecordStore ── database
                     any worker ── Host (or a bare harness) ──┘     (lease on the session)
```

State lives in a store you supply, so workers hold no local session state and any worker can run
any session. Implement `RecordStore` (`storage.md`, "Writing a store") and run
`recordStoreConformance` over it. A store without `slotOwnership` is served over one virtual slot,
so `host.release(slot)` and `recover({ slots })` do not exist; `recover()` takes no slots.

What changes from a local store:

- **The exclusion is the store's lease.** The kernel's claim is unconditional; a store with a lease
  refuses a busy session with `SESSION_BUSY` (retryable), and the turn fails with nothing written.
  A worker that dies holding a lease blocks its session until the lease's TTL lapses, and that
  wait is the failure mode. The kernel renews and frees nothing: TTLs and renewal are the store's. Without a lease,
  concurrent writers waste a turn before one is fenced.
- **Use `commit: { at: 'turn' }`.** A remote store under `step` is correct and pays a round trip
  per flush. Under `turn` a two-round turn with an unsafe action costs the claim and three
  appends, and one append when every executable is idempotent. Add `checkpointEveryRounds` for long
  multi-round turns.
- **Run `recover()` on boot and on a cadence.** A replay or turn refused `SESSION_BUSY` (another
  host holds the lease) stays pending, settles nothing, and is retried by the next `recover()` or
  `send`. With many workers over one store, no single boot scan covers it.
- **A stop crosses nodes.** `host.stop` on a worker that does not hold the session claims it and
  halts it, so the turn on another worker is fenced at its next commit. Over a lease the halt is
  refused `SESSION_BUSY` while the turn's lease is held, so `stop` resolves `not-durable` and the
  cancel lands only when it is retried after the lease lapses or the turn releases it.
- **The replay ring is in-process.** A client that reconnects to a different worker gets
  `ring reset` when that worker cannot replay from its cursor: its channel for the session has
  not reached the cursor, or its ring starts past it. Sequences are per process, so a cursor that
  falls inside that worker's own ring replays that worker's events with no notice: the kernel
  cannot tell a cursor it issued from one it did not. Sticky routing to the worker that holds the
  turn, or reloading durable state, is yours; fan-out or replay across workers belongs to your
  transport.
- **No images and no change feed.** Both are `sqliteStore`'s, not the contract's. The store's own
  replication is the node-loss layer, and a store may offer a `changes()` of its own over the same
  types. Erasure is the store's.

| failure | what happens | what you do |
|---|---|---|
| worker crash | its leases lapse after the TTL; another worker takes the session; admitted requests run at its next `recover()` or `send` | pick a TTL that bounds the wait you accept |
| store unavailable | turns fail; nothing is half written | the store's availability is the deployment's |
| duplicate delivery | the host joins the running turn or returns the settled result by `requestId`; a bare harness refuses a settled id `DUPLICATE_REQUEST` | send every request with a `requestId` |

Variants: a host per worker over the shared store, or a bare harness behind your own queue that delivers at least once, which is what
`examples/scale-out`'s shared deployment runs (a Postgres `RecordStore` with a lease on the session
row).

## Not a pattern: stateless functions

Stateless functions that restore and upload a slot on every invocation discard the local-state
advantage and make ownership harder. Roke's natural unit of deployment is a stateful worker that
owns a set of slots and keeps active sessions cheap, or a worker over a shared store that holds no
state of its own.

## Request lifecycle

1. The gateway authenticates the caller and checks `ownerOf`.
2. The router derives the worker from the session id's slot (a shared store has one virtual slot:
   any worker serves it).
3. The worker calls `host.send(sessionId, { input, requestId })`
   and acknowledges the client once `Turn.admitted` resolves `admitted`: the request is in the
   log and settles exactly once (`refused` wrote nothing). A client that lost the response retries
   with the same `requestId`; the retry resolves `repeated` and gets the running turn's result or
   the settled one.
4. The transport projects `Turn.events` to SSE or WebSocket frames.
5. The loop commits records at its safety boundaries.
6. A reconnect uses `host.subscribe(sessionId, { after: seq })`, and reads the turn's root from
   each event's `rootExecutionId` rather than from a start it missed.
7. A `ring reset` tells the client that replay is unavailable and durable conversation state
   should be loaded again.

The ring retains up to `maxReplayEvents` events per session from the latest turn (default 2,048).
Smaller rings reduce retained memory and cause more reconnects to need a reload. Use zero when
clients always reload state. A change through `host.configure` applies immediately. Existing
listeners keep their queues. An event can hold the original tool output even if `maxOutputBytes`
clipped its recorded answer, so allow for large events when sizing the host.

## Failure domains and recovery

Three failure domains have different recovery points:

| failure | recovery |
|---|---|
| client connection | the turn continues; reconnect to the owning worker |
| worker process | reopen the local SQLite files and fold their records, or claim the session in the shared store |
| worker node or disk | restore the latest slot image from `Blobs`, or rely on the shared store's replication |

SQLite WAL retains records committed before a process crash. On the next turn, recovery settles
unfinished actions before invoking the model: calls no intent covers may run (unless the
request that made them has since settled or been halted), while
calls with an unknown outcome are reported as interrupted rather than silently repeated.
Requests admitted but not settled are re-attempted, by `recover()` or the session's next `send`:
each re-run first writes an `attempt` record, and a request whose attempts reach
`HostPolicy.maxAttempts` (default 3) settles `REQUEST_ABANDONED` instead of running again, so a
request that kills its process every time stops after that many restarts.

For `sqliteStore`, a node replacement restores the latest published image, so its recovery point
trails the local log by up to `imageEveryMs` (default one minute; lower it for a tighter recovery
point, `Infinity` to run images only at `close` and on request, or run Litestream beside the host
as `examples/scale-out` shows). Imaging stays off the turn path. Monitor it with the store's
`observe`: its `image failed`, `fenced` and `imaged` slot events arrive whether or not any session
is subscribed, the host's background ticks included. A listener that throws is dropped, and the
store reports `observer dropped` to the rest. The host republishes them to a session's
subscribers as `slot image failed`, `slot fenced`, `slot imaged` and `slot observer dropped`, and a direct `imageAll` or
`close` returns them as `SlotImageResult`s; local execution can continue while object storage is
unavailable, but node-loss durability is degraded until imaging succeeds. A `fenced` slot was claimed by another worker: its
turns on this worker now fail with `SESSION_FENCED` (`details.scope: 'slot'`), so stop routing the slot here before this
process restarts. The fence is held by the open handle and by the image pointer: a restarted old
owner, reopening its stale file, is fenced because the new owner's restore minted a new lineage
and the host images a restored slot at once, before the old owner can restart. Open each slot
under its lease's epoch (`sqliteStore`'s `slotEpoch`) as well: the lease epoch keeps image keys
unique across lease holders and orders `claimedBy`, and the epoch floor decides between handles on
one disk; a restarted ex-owner can tie on the epoch and is refused by the lineage check before it
writes any blob.

## Moving a slot

Slot movement is a drain-and-handoff operation:

1. Remove the old owner from routing.
2. Call `host.release(slot)` on the old owner. From the call on it refuses the slot's sessions
   with `SESSION_FENCED`, drains its turns for `closeTimeoutMs`, interrupts the rest, publishes
   the final image and closes the slot's handle; the host's other slots keep serving. Check its
   `image` and `errors` before trusting the recovery point: with `errors` non-empty, a turn still
   running past the bound may reopen the slot's handle locally, which the fence keeps off the new
   owner's image. To detach an exclusive volume instead, release first and detach after.
3. Transfer the lease, with an epoch above the old owner's `claimed` epoch for the slot.
4. Open the slot on the new worker under that epoch; its first touch restores it and the host
   images it.
5. Add the new owner to routing.

Do not perform live migration with two writers.

## Shutdown and rolling deployment

For each worker:

1. Mark it unready so the router sends no new work.
2. Let `host.stats()` reach no in-flight or queued work when the rollout budget permits.
3. Optionally call `log.store.imageAll()` and inspect its results when the deployment must confirm a
   remote recovery point before termination (a `sqliteStore` with `Blobs`).
4. Call `host.close()`. It refuses new sends, waits for an image tick in flight, and closes the
   harness: the harness drains its turns for `closeTimeoutMs` (default 30 seconds), then
   interrupts them and waits one more bound, closes its extensions after the last turn, and then
   the store, whose `sqliteStore.close()` checkpoints WAL files and makes a final image attempt.
   `host.close()` resolves with the harness's close report: `store` holds those `SlotImageResult`s,
   and is absent when the store's close threw, which is then in `errors` beside the extensions'
   close failures and the unwind overrun. Check `errors` before trusting the recovery point. Queued
   turns dequeued after that end with `HOST_CLOSED`. Queued requests are not settled: they stay
   pending in the log, and the next owner's `recover()` runs them. The close interrupts the turns
   in flight with `HARNESS_CLOSED`: one that still commits settles its request with that
   `HARNESS_CLOSED` result, so the next owner does not re-run it and its caller's retry returns it;
   one that does not commit is left owed in the log, and the next owner's `recover()` runs it.

Set the platform's termination grace period above the close's bounded stages, or the close is
cut short: the drain and the unwind (each `closeTimeoutMs`, default 30 seconds), the extensions'
close, and the store's close (another `closeTimeoutMs`). A close whose turns end on their own
takes far less. Over a shared store a rolling restart is the same, and the new worker's
`recover()` picks up what the old one left pending.

Before upgrading, test recovery against an isolated copy of your sessions with external
actions disabled or simulated. Keep the original files and images. Roke has no migration,
rolling upgrade or rollback across schema versions. A kernel that encounters an incompatible
slot schema (`SLOT_SCHEMA_VERSION`) or record version (`SESSION_RECORD_VERSION`) refuses it
with `SLOT_SCHEMA_MISMATCH` or `RECORD_VERSION_UNSUPPORTED`. Use a compatible version to read
the original data. Deleting a slot and its images discards the sessions in it.

## Operational boundaries

- Run CPU-heavy synchronous executables in worker threads or external services. One blocking executable can
  stall unrelated sessions in the process.
- Consume `RuntimeEvent`s for logs, metrics, and traces; the kernel has no side-channel logger.
- Set finite model, action, hook, and pipeline bounds even when an upstream accepts an
  `AbortSignal`.
- Treat blob imaging failures as reduced durability, not as permission to put object storage on
  the turn path.
- Prefer active-passive multi-region recovery through replicated blob storage. Active-active
  ownership of one slot requires coordination Roke deliberately does not provide.
