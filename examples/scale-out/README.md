# Scale Out

Roke across processes, two ways, behind one driver and one table.

- **A shared store.** Every pod opens any session through one Postgres `RecordStore`, and a lease
  on the session row is the exclusion. These pods run a bare harness behind their own queue; a host
  per pod over the shared store is also supported.
- **Routed SQLite slots.** Each node owns some slots on its own volume, a lease service says
  which, and a router in every node sends a session to its owner, so a turn's state stays local.
  A slot moves between nodes without restarting either.

```sh
bun test --conditions=localdev    # from examples/scale-out; in process over PGlite, no Docker
bun run example scale-out         # both deployments under docker compose; ~75 s. KEEP=1 leaves the containers up
DEPLOYMENT=routed bun run example scale-out    # or DEPLOYMENT=shared: one of the two
```

The driver takes `USERS` (sessions, default 48), `THINK_MS` (50) and `STEADY_MS` (10000). It logs
each step with its time, then prints the table below.

## The table

The driver (`src/driver.ts`) runs one workload against each deployment: 48 sessions, each sending a
turn 50 ms after its last answer, every turn with a request id and sent again under the same id
until it is answered. Under load it takes a 10 s steady window, then a rolling restart (SIGTERM,
drain, start) of one process and a crash (`kill -9`, start) of another; on the routed side it then
moves a slot and restarts the slot's old owner on its stale volume. At the end it looks for every
acknowledged request id among the session's settled requests. The model is scripted and unpaced
(`src/model.ts`: one tool call that is not idempotent, then a 20-delta answer), so the latency is
the store's and the kernel's, not a model's.

Measured 2026-10-24 on an Apple M2 Pro (12 cores), Bun 1.4.2, Docker Desktop 25.0.3, two runs:

| deployment | acked | lost | retried | p50 ms | p99 ms | worst wait s | store calls per turn | network round trips per turn |
|---|---|---|---|---|---|---|---|---|
| routed SQLite slots | 19,950 / 19,423 | **0 / 0** | 494 / 471 | 1.1 / 1.1 | 20.2 / 25.1 | 1.60 / 1.61 | 5.01 | 0 |
| shared Postgres | 12,457 / 12,511 | **0 / 0** | 1 / 2 | 19.2 / 18.8 | 45.3 / 46.9 | 5.07 / 5.30 | 6.00 | 15.00 |

- **acked, lost, retried, worst wait** are over the whole run. A request is lost when it was
  answered with success and the log does not hold it as settled. Retried counts sends that were
  not answered with success (a node down or draining, a slot moving, a route corrected) or, for
  the queue, an answer that did not arrive in 20 s. The worst wait is from a request's first send
  to its answer.
- **p50, p99 and the counts per turn** are from the steady window. Latency is taken in the process
  that ran the turn, from taking the request to its result: on the routed side around
  `host.send(...).result` on the owner, after any forwarding hop; on the shared side around the
  queue worker's `next()`, which includes the queue's receive and ack (2 round trips not counted
  in the last column).
- **Store calls** are `RecordStore` calls (`src/counting.ts`), averaged over the window on the
  routed side and counted per turn on the shared side, where each queue loop has its own store.
  **Network round trips** are the Postgres statements the store sends (`src/pool-db.ts`),
  `BEGIN` and `COMMIT` included. A shared-store turn is 6 calls: `meta` and `read` (a pod opens a
  fresh harness per turn, so nothing is resident), `claim`, two `append`s (the intent before the
  unsafe tool and the turn's commit, `commit: { at: 'turn' }`) and `release`. The four
  single-statement calls are 4 round trips. An `append` is a transaction of 5 (`BEGIN`, the
  `SELECT ... FOR UPDATE` guard, the rows' `INSERT`, the session's `UPDATE`, `COMMIT`); one that
  carries a floor adds the prune's `DELETE`, and the turn's commit always carries one because it
  holds the state record, moved or not. So 4 + 5 + 6 = 15 round trips. A routed turn is the
  host's 5 local calls under `step`: the admission and the turn's own; none leaves the node.
- **The worst wait is the failure mode.** Routed: the crashed node's restart, about 1.6 s. Shared:
  the lease's TTL (5 s here) for a session whose pod died holding it, since nothing renews or frees
  a dead pod's lease; the redelivered message is refused `SESSION_BUSY` until it lapses.

## Routed SQLite slots

| piece | here | on a real cluster |
|---|---|---|
| node | `roke-0` … `roke-2`, one Bun process each (`src/routed/node.ts`) | a pod of a StatefulSet |
| node's disk | named volume `data-<n>` at `/data` | a persistent volume that follows the node's identity |
| blob store | shared volume `blobs`, `DirectoryBlobs` | S3 or another store with conditional writes |
| ownership | the lease service (`src/routed/lease.ts`): `{ slot, owner, epoch }`, seeded from `slot % replicas` | a consistent lease table: DynamoDB, etcd, Postgres |
| routing | every node routes (`src/routed/router.ts`): it serves its slots and forwards the rest once | the same, behind a load balancer |
| drain | SIGTERM: refuse new turns, `host.close()`, exit; `stop_grace_period: 60s` | the termination grace period |

The nodes and the lease service are bundled on the host with `bun build --target=bun` and copied
into `oven/bun`, so the image needs no registry access. `DirectoryBlobs` is compare-and-swap within
one process only; that is safe here because each slot has one writer, the node that owns it.

- **Leases own ownership.** The lease service holds each slot's owner and an epoch that grows with
  every grant, and a table version that moves with every change. A node opens each slot under its
  lease's epoch (`sqliteStore({ slotEpoch })`), so lease, slot and image-pointer epochs are one
  number, and opens a slot it holds no lease for one past its file's epoch, as a restarted old
  owner would. The service is consulted when a slot moves, never on a turn. Membership is static
  (compose names the nodes); nothing gossips ownership.
- **Routing is a hint; the fence is the truth.** A node serves what its table says it owns and
  forwards the rest to the owner, once, carrying its table version. A receiver that has an older
  table refreshes before it decides; one that does not own the slot either answers with its own
  view (`misrouted`) instead of forwarding again, and the sender refreshes from that. A node whose
  host refuses the slot with `SESSION_FENCED` (`scope: 'slot'`) has a stale table: it refreshes
  and forwards to the new owner, or answers `moving` while the lease has not moved yet. The
  driver retries every answer that is not a result. Buffering during a handoff is left out: `moving`
  goes back to the driver.
- **A slot moves under load** (`docs/deployment.md`'s slot movement, step by step): the driver
  calls `/admin/release` on the old owner, which runs `host.release(slot)` and returns the epoch
  the slot's file was last claimed under; the lease service transfers the lease with an epoch
  above it; the new owner's `/admin/acquire` refreshes its table and runs
  `host.recover({ slots: [slot] })`, whose first touch restores the slot from its image, and the
  host images it at once. Measured: slot 23, with 3 sessions sending, moved in 238 to 316 ms
  across three runs, the release itself 66 to 113 ms (`drained: true`), with 0 acknowledged turns
  lost and 225 turns acknowledged on the slot's new owner in the 5 s after it.
- **The restarted old owner is fenced.** The old owner restarts on its volume, which still holds
  the slot's file, and is asked to image it. Its image is refused: `SLOT_FENCED` with
  `{ epoch: 2, claimedBy: 2 }` in every run, and the new owner's next image goes through. The
  epochs are equal (the old file reopens one past its epoch 1, and the lease went to 2), so the
  refusal is the pointer's lineage, which the new owner's restore minted fresh: the pointer is
  another copy's, whatever its epoch.

Measurement of a lost volume (300 sessions sending continuously, images every 2 s; the current
driver has no lost-volume step):

| node | scenario | acked | lost | longest outage |
|---|---|---|---|---|
| `roke-0` | rolling restart: SIGTERM, drain (355 ms), start on the same volume | 6,697 | **0** | 2.9 s |
| `roke-1` | crash: `kill -9`, start on the same volume | 6,869 | **0** | 1.7 s |
| `roke-2` | volume lost: `kill -9`, delete the volume, start on an empty one | 6,867 | **198** (2 on each of 99 sessions) | 1.9 s |

- **A crash loses nothing while the volume survives.** Every turn was flushed to the WAL before
  it was acknowledged, so the restarted node folds back to exactly what clients were told.
- **Only a lost volume falls back to the image**, and loses what landed since the slot's last
  image: there up to 2 s of turns per session. The image interval is the recovery point for disk
  loss, not for crashes.
- **The outage is the restart, not the drain.** The drain took 355 ms; most of the 2.9 s is the
  container stopping and starting.

### Litestream instead of kernel images

```sh
REPLICATION=litestream DEPLOYMENT=routed bun run example scale-out    # LITESTREAM_SYNC_INTERVAL=1s by default
```

`entrypoint.sh` restores the node's slots from `/blobs/litestream` when its volume has none, then
runs the node under `litestream replicate -exec`, which watches `/data/slot-*.db` and ships WAL
frames to the blob volume. The kernel's own images are off (the `sqliteStore` gets no `blobs`),
so the driver skips the slot move, which restores from the kernel's image. Measured 2026-10-02
with the earlier driver above:

| replication | rolling restart lost | crash, same volume lost | volume lost: lost turns |
|---|---|---|---|
| kernel images every 2 s | 0 | 0 | 198 (2 on each of 99 sessions) |
| Litestream, sync 1 s (three runs) | 0 | 0 | **0, 1, 5** |
| Litestream, sync 10 s | 0 | 0 | 1,818 (about 18 on each of 101 sessions) |

Incremental frames take the recovery point for a lost disk from "since the last whole-slot
image" to about the sync interval, with no image held in memory and no copy of the slot on any
schedule. The 10 s run is the control: it shows the measurement does see loss when there is some.

## Shared store

Every pod can serve every session; the session's lease decides which one does right now.

- **A pod is a queue loop** (`src/queue-worker.ts`). `queueWorker({ store, model, tools, queue })`
  takes one message per `next()`, opens a bare harness for the turn with the message's
  `requestId`, runs it, and acks. A pod calls `next()` in a loop and sleeps when it returns
  `idle`. The queue is the pod's own (`TurnQueue`; `src/memory-queue.ts` stands in for SQS): at
  least once, so a message taken and never acked comes back once its visibility lapses.
- **A turn refused `SESSION_BUSY` is retried, not acked**: another pod holds the lease and nothing
  was written. Every other result is acked, `SESSION_FENCED` included, since whoever fenced the
  turn owns the session now. An ack from a pod whose message was delivered again since is
  `stale` and deletes nothing.
- **A redelivery continues.** A pod that dies mid-turn leaves what it committed: under `turn`, the
  opening and the intent of the unsafe call it was running. The redelivered message's turn finds
  the opening tagged with its `requestId` and continues that exchange instead of opening a second
  one: the call the dead pod was running is answered as unknown and never run again, and the model
  answers once. The turn's commit settles the request, so a later copy is refused
  `DUPLICATE_REQUEST`. One answer per request, with no admission record.
- **Cancel across processes** (`src/cancel.ts`). Pod B cancels with `SessionLog.halt` through its
  own store. The halt claims the session, and that claim is the cut: pod A's next commit is
  `SESSION_FENCED`, and nothing of A's turn lands after it. A's tool body that was already
  running finishes; nothing interrupts it across processes, but no further unsafe body starts.
- **The cancel holds across a redelivery.** Nothing admitted the request, so the halt names it
  (`requestId: 'req-0'`) and settles it `CANCELLED` in the append its claim makes: it returns
  `{ kind: 'written', settled: 'req-0' }`. If the fenced pod dies before it acks, the queue delivers
  the message again, and the pod that takes it is refused `DUPLICATE_REQUEST` before any model call
  or tool body, and acks. The log holds one settlement for the request, the cancel, and the queue
  needs no help to make it hold.
- **Over a lease a cancel waits for the lapse.** While A's turn holds the lease, B's halt is
  refused `SESSION_BUSY`, and the kernel never renews a lease, so `cancelAcross` polls until it
  lapses: the wait is the TTL minus the turn's age when B asked. Measured with A held in its tool
  right after its claim: 30,000 ms with a 30 s TTL on the injected clock (polling every second),
  and 191 to 203 ms over five wall-clock runs with a 200 ms TTL (polling every 5 ms). Pick the
  TTL to outlast the longest turn, since a turn that runs past it can be taken over; that same TTL
  is the worst case a cancel waits.
- **Use `commit: { at: 'turn' }`**, which the worker sets. Over a network every `append` is 5 or 6
  round trips (above), and `turn` pays only the safety commits: the intent before an unsafe body
  and the turn's end. What it gives up is continuity, and the redelivery shows that is enough: the
  dead run's intent is the point the next run continues from.

### On compose

`compose.yaml`'s `shared` profile: one `postgres:17-alpine` and three pods (`src/pod.ts`), each
running eight queue loops over a node-postgres pool (`pg`, wrapped as a `PostgresDb` by
`src/pool-db.ts`). The queue is a jobs table in the same database (`src/postgres-queue.ts`):
at least once with a 5 s visibility timeout, `FOR UPDATE SKIP LOCKED` so loops never wait on each
other. A pod writes each answer to a results table, which is how the driver hears it. The lease
TTL is 5 s. The driver creates the schema before the pods start.

## The store

`postgresStore({ db, lease?, now? })` (`src/postgres-store.ts`) keeps one `sessions` table and one
`rows` table. Run `postgresSchema(db)` once first; it is idempotent. `db` is anything with
`query(text, params)` and `transaction(body)`: a PGlite instance as it stands, or a thin wrapper
over a node-postgres pool.

- `append` is one transaction: it locks the session row, checks the epoch (`SESSION_FENCED`) and
  then the head (`SESSION_WRITE_CONFLICT`), inserts the rows, moves the head, floor and pending
  count, and prunes below a new floor.
- `claim` without `lease` bumps the epoch unconditionally, as the contract's default. With
  `lease: { ttlMs, holder }` it is taken only when the session is free or its lease lapsed, and is
  refused `SESSION_BUSY` (naming the holder) while held. `release(sessionId, epoch)` frees it only
  if the epoch still matches.
- One slot, no `search`.

## What the tests show

- `recordStoreConformance` passes over a fresh PGlite per store, leaseless and over a 30 s lease:
  the suite frees each claim it takes with `release`, and its resume race accepts the loser's
  `SESSION_BUSY`.
- One harness turn with a tool round runs end to end under `commit: { at: 'turn' }` and under
  `step`, twice on one leased session.
- Two stores with distinct holders over one database: a held claim is `SESSION_BUSY` to the other
  log, and after a release the other log claims it; a turn whose lease lapsed and was taken over
  ends `SESSION_FENCED` with nothing of it committed.
- The queue loop redelivers a request whose pod died mid-turn and the session ends with one answer
  for it and no admission record (`src/queue-worker.test.ts`); a cancel from another pod fences the
  running turn (`src/cancel.test.ts`); the jobs-table queue hides a received message and delivers
  it again after its visibility (`src/postgres-queue.test.ts`).
- Routed, in process (`src/routed/*.test.ts`): a lease transfer's epoch is above both the lease's
  and the old owner's claimed one, and a transfer from a non-owner is refused; a request is
  forwarded once, carrying the table version; a forwarded request its receiver does not own comes
  back as the receiver's view, not forwarded again; a hop with a newer version makes the receiver
  refresh; a stale route lands on the fence and is forwarded to the new owner; the static
  placement splits the slots evenly.
- The compose run is not part of `bun run validate`, which needs no Docker.
