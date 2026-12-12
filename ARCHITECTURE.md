# Architecture

Roke is a stream-first agent kernel with log-derived session state. The store Roke ships keeps it
local: a deployment runs one or more long-lived workers, and each worker owns a set of SQLite slots; each slot contains many
conversation sessions; each session has one serial actor while it is resident.

```text
deployment
  └── workers
        └── slots
              └── sessions
                    └── ordered records
```

The boundaries matter:

- A session is the unit of conversation state and serial execution.
- A slot is the unit of local storage, routing, ownership, imaging, and failover.
- A worker is the unit of process residency and concurrent execution.
- A `RuntimeEvent` stream is the unit of execution and observability.

## Kernel shape

The package has seven modules:

| module | owns |
|---|---|
| `core` | shared types, runtime events, executables, `Model` and what the loop gives it (`SpineEntry`, `ModelAsk`, `CompactionAsk`), the session record schema, and `RecordStore`, the contract under a session (types only) |
| `runtime` | stream operators, bounded execution, and the deterministic session fold, a compaction's rules among it |
| `loop` | the primitives: the loop that runs a model (it holds the model's state, folds the spine into it, asks it for decisions and carries them out), hooks, middleware, suspension, recovery, and the pipeline pieces; no storage |
| `chat` | the chat model: `chatModel` over a `ChatProvider`, its transcript state, the projection of a spine entry to a chat message (an answer to its `tool_result`, `chatContent` as its blocks), `systemPrompt`, the model-facing window and projection, the capacity one call may hold and the window's budget against it, compaction strategies over the transcript and its token estimate, structured output in words; no storage |
| `session` | `SessionLog` (cursors, staging, admission, settlement, resume claims, the fold) over any `RecordStore`; `sqliteStore` (slots, search, images, restore, the change feed); `memoryStore`; the store conformance suite |
| `harness` | `openHarness`, `Extension` and `asExecutable`: the loop's primitives composed with a `SessionLog`, opened as one lifecycle execution whose scope every turn runs in |
| `host` | serving an opened harness: session actors, serial mailboxes, listener fan-out, replay rings, and residency |

The package root exports `core`, `runtime`, `loop`, `chat`, `session` and `harness`. `host` is a
separate entry point so the kernel vocabulary remains independent of deployment. A model adapter is an
extension, built on the public surface; the reference one, for the Responses API, is in
`examples/integrations/models`.

Dependencies point from compositions to primitives, never back: `runtime` imports `core`; `loop`
imports `core` and `runtime`; `chat` imports `core`, `runtime` and `loop`, and nothing in the
package imports it but the root barrel; `session` imports `core` and `runtime` (the `roke/session/conformance` subpath, which is not in the barrel, also composes `loop` and `harness`); `harness` imports `loop`,
`session`, `runtime` and `core`; `host` imports `harness`, `loop`, `runtime` and `core` (the
`roke/host/conformance` subpath, which is not in the `host` barrel, opens harnesses over the store it is given).

`core`, `runtime` and `loop` are primitives. They import no `chat`, `session`, `harness` or
`host` value (`import type` from `session` is erased and allowed), so loading one of them evaluates
no storage and no chat, and they name no chat type, imported or declared: the message, block and
chat stream types are `chat`'s, and the primitives speak entries, actions and answers. `chat` is built on the primitives alone and imports no `session`,
`harness` or `host` value either.
`harness` is the one module that composes `loop` with `session`, and it composes `runtime`'s
scope too: the opened harness is a `lifecycle` execution whose turns run in a child of its scope.
`host` reaches the harness it is given (`createHost({ harness })`), builds on it, and reaches its
store only through `HostStore`: the contract plus one optional capability, `slotOwnership`, which
`sqliteStore` offers. It parses no session id: lint refuses `split`, `match` and `matchAll` calls,
`parseInt`, `parseFloat` and `Number.parse*`, regular-expression literals and `new RegExp` in host
sources.
ESLint rules (`no-restricted-imports`, and `no-restricted-syntax` for a chat type named in a
primitive) enforce these boundaries, and `import-isolation.test.ts` proves the primitives' and the
chat composition's by loading each in a fresh process and listing what evaluated, and reads the
primitives' shipped sources and barrels for a chat import or type, which an erased type import
would hide from the first.

## Execution model

What an action names, agents, and middleware are `Executable`s. An executable transforms input into an
`AsyncIterable<RuntimeEvent>`. A logical execution emits one lifecycle from
`execution.started` to one terminal event.

A **model** makes one decision from a state. It defines that state as a fold over what happened,
but it never holds the state and never acts. The **loop** holds the state, carries out each
decision, and asks again until the model decides to end. A **harness** gives the loop a store,
executables and extensions, and the result is an **agent**, the thing that acts. A model may be an LLM
request and its transcript, a judge and the progress it recorded, or a set of rules and a counter.
The loop running a model is the turn: a turn's own execution is `kind: 'turn'`, and each model
call under it is `kind: 'model'`; which model it is shows in the producer's `id` and `name`
(`model:claude-sonnet`, `classifier:browser`, `rules:triage`), and who serves it in the producer's
optional `provider`, an opaque string the model's source names (`ChatSource.provider`, `asModel`'s
`ref`) and the kernel never reads. The slot is a `Model<D, S>` of three
parts, the Decider pattern's shape with the decision being input/output: `init(request)` seeds
the state from the turn's request alone (`{ kind: 'request', content }`, or `{ kind: 'resume',
payload }` as given); `evolve(state, entry)` folds one spine entry, a `SpineEntry` whose `kind`
(`opening`, `decision`, `answer`, `summary`) the record names, and may mutate and return its
argument, of which the loop keeps only the latest (chat's `transcript.evolve` appends each
entry's message, `messageOf(entry)`, in place, joining an answer, or an opening, right after an
answer onto the user message before it); and `decide` is a `ProcessMethod<ModelAsk<S>, Decision<D, B>>`, a process whose own
terminal carries the `Decision`, either `act` (the actions the model chose) or `finish` (the work is
done, with its text or structured result, `partial` when it stopped short against its own limit).
A decision may bring a `body` for its own fold, any JSON value the kernel never reads;
`resolveDecision` validates the decision, mints a missing action id, takes the body to its record
form and builds the decision record (the loop checks that the ids are fresh against the spine).
The kernel holds no layout: the chat model keeps the order of a reply's blocks, its thinking and an
act's words in its own `body`. A model may declare an `identity`, pinned on the session's `state`
records, and a `body` schema. An action is what the
model decided; the kernel turns it into an execution, or rejects, gates or suspends it.
Suspension is always an executable's effect, never a decision. `asModel` builds a model from its parts
with a decide that is an async generator yielding notes and returning the `Decision`;
chat's `adaptModelStream` drives a chat provider's `ModelStreamEvent` generator; both own the call's one
start and one terminal on one driver, `asProcess`, so a model cannot forge its outcome. A
`decide` that spends tokens of its own reports them as a usage note, which `asModel` sums per call
onto the completed event's metadata, where the bounds and the turn's token stats read it.
`roke/loop/conformance` runs any model against what the slot promises.

The loop holds the model's state and never reads it. It rebuilds the state from the spine
(`foldModelState`: `init(request)`, then `evolve` over every entry) once the turn's opening work is
in it (hydration, outstanding calls, a seeded resume) and again after a compaction rewrites it, and
folds each kept decision and each action phase's answers live, as it records them (an action phase that
pauses ends the turn first, and the next turn's rebuild folds its results), so a rebuild from the
spine and the live fold produce one state; the conformance suite asserts it. It calls `decide` with
one frozen `ModelAsk` per call, whose `executables` and `data` are copies, whose
`listedExecutables` is the registry's own frozen array and whose `state` is the model's own object, which
may be mutable: the `state`, the call's `executables` (after `beforeExecutableSelection`, a subset of
`listedExecutables` in its order), `listedExecutables` (every registered executable in registration order, the same
array on every call of an opened harness, so a source can keep its prompt prefix fixed while `executables`
narrows), its `data` (the `transientData` of the executables that succeeded since the last call, on the
next call alone, then each `beforeModelCall` registration's values in order: one list, never
recorded and never read by the kernel, which a model narrows by its own discriminant; the values
themselves are not copied; a chat model sends the messages of the values it tagged, `chatGuidance`
at the tail of the call and `chatContext` where its `contextPlacement` says), the `iteration`, the request's `outputSchema` and the last `validation` failure,
and `spine()` and `search(query)`, readers of the session's record that read the spine only when a
model calls them. Nothing the loop builds per call grows with the session: the previous design built
a view of the whole spine on every call, synced first, and a 2,000-turn session ran 63% slower until
that was removed (DESIGN_LOG, "A model makes one decision from a state the loop folds from a seed").
The rebuild is the one O(N) step of the loop, at turn start and after a compaction; the spine holds
the set of action ids a model call's response is checked against. The loop appends to its spine,
never edits it, and under a session log that spine is the writer, so nothing compares a transcript
with the log (DESIGN_LOG, "Nothing the loop builds per call grows with the session"). Each entry is
frozen when it is folded, with its blocks (`content` and `calls` are readonly by type only), so
every hook in a turn reads the live entries through one read-only view, and nothing copies the
spine for a hook (DESIGN_LOG, "Hooks read the live spine through one read-only view, and every hook
runs under the turn's scope"). The fold builds no chat message: `chat` projects an entry to one on
first read and keeps it as the entry's `reading`, a place the fold installs before the freeze.
`session/long-session.perf.test.ts` holds a ratchet on a
turn's cost by session age. Those passes set its bound, and each one removed tightens it
(DESIGN_LOG, "A perf guard pairs its samples, bounded between the loaded worst and the regression's
best"). The kernel authors no prompt text: a chat model's system prompt, transcript and tool specs (its provider's word for executables)
are the `chat` module's (`chatModel`, whose state is `transcript` and whose decide sends one
`ChatCall` to a `ChatProvider`), and the opening is the kernel's record of the request's input, a
JSON value as sent, tagged with its request id, which chat reads as blocks. Before the session is
opened a turn takes the input to its record form and checks it against the model's `input`; the
host does the same before it admits. Under an `outputSchema` the loop validates a finish's
`structured` and nothing else; a finish that fails is not recorded or folded, and the next ask
carries the failure. How a chat model is asked for JSON, and reading it out of a reply's text, is
`chatModel`'s.

The loop owns the call's trace (`execution.started.input` is a content-free summary; an action's
`started`, `completed` and `failed` carry its `actionId`, the id its answer, its suspension
and the spine carry, so a terminal names its call without the `started` in hand), and the
kernel owns every child's identity. `execute`'s envelope, which already holds an execution's owner and its one
terminal, also holds the ids the child must not speak as: it stamps the owner's kind and parent on
the child's own events (a model call is `'model'` under the loop whatever the process labels
itself), moves a forwarded event that names the owner's parent under the owner, and ends the child
with a failed terminal when an event claims a forbidden id (the loop's, or its parent's). Model
calls, actions, a model's compaction (its own start and terminal under the loop, bounded by the hook
timeout) and each wrapper layer's output go through the same rule, in one place, rather than each
child kind policing itself. What the turn's own machinery emits under the loop's id (the compaction
step's progress, the orchestrator's `session committed` and the terminals it synthesizes) carries
the loop's parent, so inside a delegate only the top-level turn's turn events have none, and the
root of a turn's stream is its first agent-kind event. Usage is the terminal event's `metadata.usage`, not part of the
decision. `stopReason` on a result (`actions`, `finished` or `partial`) is the kernel's reason the
turn's final model call stopped, the same for every model, and absent when that call gave no
decision. `detail` is the model's own data (the chat model's is `{ providerStopReason }`); the
kernel validates it, carries it to `TurnResult.detail` and the stored result, and never reads it.
It is not on the message record the kernel synthesizes for a decision that brings no message. The fold's spine is still
message-shaped, because recovery reads actions, answers, intents and settlement there, and so
is the message a chat model passes through for the record.

The agent loop lets the model choose actions while the kernel applies bounds:

```text
prepare session
      │
      ▼
call model ──► execute action batch ──► call model ──► ...
      │                 │
      └──── RuntimeEvent stream ─────┘
                        │
                        ▼
                 finalize session
```

Iteration, duration, token, action, hook, model, and pipeline limits keep the loop finite.
Suspension turns approval, handoff, mid-action input and a spent budget into persisted control state
rather than a second workflow system. A reviewer answers a gated call with one of four bounds on it
(allow, deny, edit its input, or answer for it), and the resume records that answer on the pause's
claim before any body runs, so state stays a fold over what was decided. One pause holds every call
of a batch that asked for approval; its ungated calls run in the turn that pauses, and the fold's
unanswered calls of a paused spine are exactly the pause's. A handoff (`defer`) or a re-entry pauses
on its one call. The kernel resumes a suspended call from the log and restores nothing the call
depended on: what a resumed call owes the world is the executable's contract. An executable that suspends works,
on resume, from its suspension `state`, or re-establishes the world from it, never from memory of
the earlier run; `examples/recipes/src/02-approval` resumes one from a new harness.

## Workers

A worker is a long-lived service process or pod, not a thread and not a process per conversation:

```text
worker
  ├── API and streaming transport
  ├── one Host
  ├── one SessionLog, over the worker's sqliteStore
  ├── resident session actors
  ├── assigned local slot files
  └── model and executable clients
```

One worker handles many sessions. The `Host` owns a lightweight actor for each resident session:
a promise-chain mailbox tail, activity and queue metadata, and the controller for its in-flight
turn. A channel beside the actor fans events to the turn and subscribers and retains a bounded
replay ring. `maxReplayEvents` bounds the latest turn's retained events per channel. A resize
keeps the newest events that fit and leaves live listener queues alone. The channel stamps each event with the session id, its sequence and, on a turn's events, the
turn's root execution (`rootExecutionId`), so a subscriber that joins mid-turn tells the root's own
events from a delegate's without having seen the root's start; a host-scope notice has none.

Actors are caches around durable state. Evicting one loses no committed session data. The next
send recreates the actor and hydrates the session from its slot. The mailbox is a projection too:
every request is admitted to the session's log before `send` acknowledges it, so the promise
chain only orders work the log already holds. A new actor loads the session's pending requests
from the fold and queues them ahead of any new send (see "The turn inbox").

The host serializes turns per session. Different sessions execute concurrently up to
`maxInFlight`, even when they share a slot. They overlap while model calls and actions await I/O on
the worker's JavaScript event loop. CPU-heavy synchronous executables block every session in that
worker and belong in a thread or external service.

## The harness lifecycle

A harness is opened, never constructed. `openHarness(config)` validates the consumer's literals
(duplicate executable or extension names, an executable with no description or no input schema, a key
its config, `loopConfig`, a `loopConfig` group or its `on` does not take, `loopConfig.approval`
among them, a bound that is not a positive finite number) and rejects with nothing opened; then it runs one kernel `lifecycle` execution with
producer kind `harness` and resolves once that execution yields `harness opened`. So no turn, and
no boot scan, runs before the extensions settled.

```text
openHarness
  ├── execution.started            { extensions: names }
  ├── extensions open in parallel  each under extensionTimeoutMs, aborted past it
  ├── executables registered       static first, then contributions; a taken name is refused,
  │                                and their on joins the harness's
  ├── harness opened               the turns' scope is open; turns run as its children
  ├── close(): draining            wait for the turns, closeTimeoutMs
  ├──          interrupting        HARNESS_CLOSED through the scope tree, one more bound
  ├──          extensions close    reverse order, each bounded
  ├──          store closes        RecordStore.close, if the store has one
  └── execution.completed          { drained, errors }
```

**The root scope.** The lifecycle's scope owns one child, the turns' scope: every turn's
invocation opens under it (`InvocationBounds.within`, named per call by `harness.turn` and
`harness.resume`), and so does its afterTurn execution, held from before the invocation closes, so
a drain waits for afterTurn observers too. A sub-harness run as an executable
opens under its caller's turn, never under its own harness's turns. Interrupting the turns'
scope reaches every invocation and its afterTurn, and, through them, the models, executables, delegates
and hooks under them; an afterTurn whose signal is already aborted does not start. A turn
that will not unwind past the second bound is recorded (`close unwind exceeded`) and left to the
kernel's bounds; slot imaging is never held by it. `harness.signal` aborts only when the close
interrupts the turns. `harness.closed` is true once the close stops taking turns, at the end of the
drain, and a turn or resume asked for after that, or first pulled after the turns' scope closed, is
refused with `HARNESS_CLOSED`.

**What an extension is.** `{ name, open(context), close(signal) }`: something that must be up
before the first turn and down after the last one, contributing `Executable`s and, optionally, a
registration while it is up. `open` returns `{ executables, on?, errors }`; `on` is one registration,
fired after the harness's own and before the request's, named after the extension unless it sets
a name, and its gating points bind the harness's delegates as the harness's own do. A throw is a
`failed` outcome and the bound a `detached` one, and neither contributes or is closed. A
contribution with a key it does not take, or whose `on` has a key `OnConfig` lacks, is `failed`
with `VALIDATION_FAILED` and contributes nothing, but its `open` resolved, so it is closed. Extensions
name no protocol; one that depends on another is written as one extension.

**Reports, not throws.** Every lifecycle fact is an `execution.progress` on the root execution,
replayed and delivered by `harness.observe`; `harness.opened` and what `close()` resolves are the
same facts as typed reports, for a caller deciding strict mode.

**What stays elsewhere.** The store's slots open in the host's boot scan, not at harness open:
opening a slot claims it under an epoch, and which slots a process owns is the host's knowledge.
`recover` is the host's, since only `host.send` writes admissions; a bare harness owes nothing at
boot.

## The record store

A session's state is a fold over facts, so the storage seam is on the facts. `RecordStore` (in
`core`, types only) holds a session's records and its metadata and nothing above them; `SessionLog`
(in `session`) is everything Roke owns on top, and takes any store.

```text
SessionLog ── cursors, staging, admission, settlement, resume claims, the fold
    │
RecordStore ── create / meta / branches / list / title / delete     (metadata)
               claim / release? / read / append / fork / pendingSessions / search?  (ownership, facts)
    │
sqliteStore · memoryStore · a store a consumer builds
```

- **Facts, not state.** A row is `{ seq, kind, stored }`, `stored` the validated serialized record.
  A store moves strings and never interprets them, so it cannot hold anything but what happened.
  A store whose API is "give me the messages" or "save this state" is a snapshot store: recovery
  cannot tell from one which actions started, so the contract has no way to express one.
- **Ownership, then the append.** `claim(sessionId)` takes the session under a strictly
  increasing epoch and returns it with the session's committed head, `{ epoch, head }`, and the
  one write, `append(sessionId, { epoch, expectedHead, rows, floor?, pending })`, commits every
  row or none at `expectedHead + 1` onward. It is guarded twice, in order: an epoch a later claim
  superseded fails `SESSION_FENCED` and every later append under it does too; a head that is not
  `expectedHead` fails `SESSION_WRITE_CONFLICT`. The head keeps the log linear and the epoch keeps
  ownership right: a stale owner whose head still matches would otherwise append after a
  takeover. `SessionLog` claims at a turn's open, once per turn and before any model call, and
  checks the claimed head against the head the cursor has committed: a cursor behind it is
  dropped and the session read again, so the turn runs on what the other writer committed. The
  claim stamps its epoch on the cursor it keeps and no other and never below one it holds, the
  reread reads again while the cursor it finds is behind the claim's head, and one
  claim-and-reread runs at a time per session on a log, so two of them never install cursors under
  each other; a later claim that commits meanwhile makes the write's append `SESSION_FENCED`. A
  write outside an open appends under the epoch its cursor holds when an open on this log holds
  the cursor, or when it holds one and the store accepts it; otherwise (no epoch, an admission's
  or attempt's epoch the store fenced on a cursor no open here holds, or a repeated or replayed id
  that such a view holds pending or lacks) it claims and reads as the open does, inside the same
  per-session section, and writes once from what it read, so two such writes on one log both
  land. A settlement on a fenced epoch is refused: the claim holder settles. The log drops a
  cursor on any append error; the one thing it does after a refusal is that single
  claim-and-reread, for an admission's or attempt's `SESSION_FENCED` on a cursor no open here
  holds and for a halt whose write under an open's epoch was fenced, and it never retries a
  conflict.
- **Leases are the store's.** The kernel's `claim` is unconditional. A store with a lease may
  refuse one with `SESSION_BUSY`: the open throws, holds nothing, and the bare harness ends the
  turn as a failed retryable result with nothing written. Such a store offers `release?(sessionId,
  epoch)`, which `OpenSession.release` calls once per turn after the turn's final commit, with the
  epoch its open claimed, and never for a claim that failed. A claim the log makes with no open
  is released once its write commits or is refused, or at once when it writes nothing
  (`docs/storage.md`). No TTL, renewal or heartbeat in the kernel: safety is the kernel's,
  liveness the store's.
- **The floor travels with an append.** A `floor` moves the session's floor in
  the same commit and the store may prune the records below it (`sqliteStore` and `memoryStore`
  keep them under `retention: 'all'`; `read` starts at the floor either way); the floor travels as
  metadata and no store parses a record to find it. `pending` is the count of requests the session
  owes, kept with the head for the boot scan (`pendingSessions`).
- **Branches are metadata.** A branch is a session whose metadata names its origin. The store lists
  a session's direct branches; Roke picks the one a call wants (`actionId` matches, the origin
  seq is past the anchor, the latest) and folds it like any session.
- **Settlement is in the fold.** Admissions and settlements are `request` records folded by
  `pendingOf` and `settledOf`; trimming a settlement to fit the record cap is policy against
  `MAX_RECORD_BYTES` in `core`. The store only appends.
- **Search is optional.** `search?` exists on a store that can do it. `ModelAsk.search` (and so
  `WindowAsk.search`) and `CompactionContext.search` are present only then; a store without it
  does not return `[]`.
- **The store's own features stay its own.** Slot routing, images, epochs and lineage fencing, the
  change feed, and full-text indexing are `sqliteStore`'s, on the object and not in the contract.
  The feed's types (`Change`, `ChangesPage`) are type-only exports another store may serve.
  The host runs over any store. Slot ownership (`slotOf`, `slotForOwner`, `observe`,
  `pendingSessions(slot)`, `closeSlot`, `imageAll?`) is one optional member of `HostStore`,
  `slotOwnership`, present whole or absent; `sqliteStore.slotOwnership` is the store itself. Over it
  the host routes, republishes slot events, images and hands slots off (`release(slot)`,
  `recover({ slots })`); without it there is one virtual slot, the boot scan is the contract's
  `pendingSessions()`, nothing is imaged, and `release` is not on the `Host` type (`Host<S>` follows
  the store).
- **The conformance suite is the contract's test.** `recordStoreConformance` (`roke/session/conformance`)
  registers a test for each promise and runs the end-to-end guarantees through `SessionLog` over
  the store; `memoryStore` and `sqliteStore` both run it, and a store built elsewhere runs it too.
  A store the host serves also runs `hostConformance` (`roke/host/conformance`): admission before
  the ack, exactly-once settlement across a close and a reopen, durable `stop`, steer, the
  `SESSION_BUSY` cases, and two hosts over one store.

The SQLite epoch is per session (`sessions.owner_epoch`); the slot's own epoch and
`SLOT_FENCED` fence a second open of a file and images, and a fenced handle's `claim` and `append`
say `SESSION_FENCED` too.

`sqliteStore` keeps a turn's state local. A remote `RecordStore` is its consumer's choice, latency
included; the kernel's contract is that the store commits atomically and refuses a stale head. A
store without multi-row transactions meets it by putting rows under `(sessionId, epoch, seq)` and
then compare-and-setting the head, reading each seq under the epoch that committed it
(`docs/storage.md`). How many commits a turn costs it is the log's commit policy (see "Resident
cursors and flushes").

## Sessions and slots

A session is one conversation. A slot is one physical SQLite database containing many sessions.
With the default configuration, a `sqliteStore` owns up to 128 files, each made the first time a
session in its slot is touched:

```text
slot-0000.db
slot-0001.db
...
slot-0127.db
```

The owner id is hashed to a slot. All conversations for one owner share a slot, while unrelated
users may hash to the same slot. A session id carries its placement:

```text
<slot>.<random>
17.9c4e0b...  (the random part is 32 hex digits)
```

A session created with a caller's handle (`host.create({ ownerId, handle })`) is
`<slot>.<digest>` instead: the same owner's slot, then 32 hex digits of a SHA-256 of the owner and
the handle, so the same pair always names the same session and a race on its first turn settles on
the primary key. A branch's id is likewise a digest of the parent's call.

An existing session routes by the first segment of its id. Creating a session hashes the owner id
to its slot the same way, so listing a user's conversations is one indexed query in one file. No
placement database is required.

The configured slot count is part of the on-disk layout. Every slot file records it and refuses
to open under a different count. Read operations (`pendingSessions`, `meta`, `read`, `branches`,
`list`, `search`) open only the slots that have a file, or with `Blobs` an image to restore, and
create none, so a fresh directory holds no slot file until the first write; each file they open
still checks the count. Scaling changes the assignment of slots to workers, not the number of slots.

## SQLite layout

Each slot file has:

- `sessions`: session ownership, agent id, title, timestamps, record head, `pending`,
  the count of requests the session owes, kept in the record transaction like the head, the
  retention `floor` (and `floored_at`, the head at which it last moved, which a fork may not
  precede under `retention: 'floor'`), `owner_epoch` (the latest `claim`), and a
  branch's link to its origin: `branch_kind` (`fork` or `delegate`), `origin_session_id`,
  `origin_seq` and, for a delegate branch, `origin_action_id`, written with the row and never
  updated, indexed by origin.
- `records`: ordered records keyed by `(session_id, seq)`.
- `entry_text`: an FTS5 index over the text a model gave each entry, with the entry's id, seq and
  kind, and `text_rows`, the map from an entry to its index rows that a compaction retires them by.
- `changes`: the change feed, one row per committed write operation keyed by the head it produced.
- `meta`: schema version, slot count, slot epoch, and image head.

Rows for different sessions share tables but are keyed by session id. Reading one conversation
does not fold every conversation in its slot.

A slot file uses 16 KB pages, and its connection caches 1 MB of them. `records` is keyed by
`(session_id, seq)` without a rowid, so its rows live in an index b-tree, which keeps about a
quarter of a page in place: at SQLite's default 4 KB pages a record over about 1 KB (a 2 KB
answer's) spilled onto overflow pages scattered through the file, and a read whose pages had
left the OS cache paid for each. At 16 KB a record up to about 4 KB stays on its leaf. The page size
is part of the schema: a file at `SLOT_SCHEMA_VERSION` with any other page size is refused with
`SLOT_SCHEMA_MISMATCH`, and an image keeps the page size of the slot it was taken from.

Roke's record log and SQLite's write-ahead log are two logs with two jobs: the record log holds the
application's facts and reconstructs agent state; the WAL gives the file its transactions and
local crash recovery. The file runs in WAL mode with `synchronous=NORMAL`, which survives a process
crash but not necessarily a power or storage failure, so the WAL is not the node-loss layer. A
process that dies loses an incomplete transaction and nothing committed; records still staged in
memory were never durable. Orderly shutdown runs a truncating checkpoint, which moves committed
WAL pages into the main file and changes where pages live, not what the facts are. SQLite permits
one writer per file, which holds up because model calls and actions happen outside transactions and
the transactions are brief.

The runtime event stream is not stored as durable history. A bounded in-memory ring serves a
reconnecting client, and a durable consumer reads the slot's change feed.

One worker opens one `Slot` and SQLite connection for a local slot. SQLite operations are
synchronous and therefore execute one at a time on the JavaScript event loop. Short transactions
from concurrent sessions interleave safely:

```text
Alice model call ───────────── awaiting ──────────────┐
  Bob append transaction                             │
  Bob model call ───────── awaiting ─────────────┐    │
  Alice append transaction                       │    │
                                                 ▼    ▼
```

Alice and Bob have separate actors, cursors, record sequences, and session-keyed rows. Their
model calls can overlap; their brief SQLite operations serialize. A write by either advances the
slot-wide image head because an image contains both conversations.

This safety assumes one active worker owns the slot. The slot, not the individual conversation,
is the ownership and routing unit.

## Session records and the fold

The ordered record log is the source of truth for transcript and control state. Its principal
records are:

- `entry`: one fact added to the spine, labelled by the party that knew it:
  - `opening`: a value entering the exchange, in `input`, opaque JSON: a turn's (with its
    `requestId`), a steer's (`steer: true`), or a resume's (`resume: true`); never both marks.
  - `decision`: the model's, with an explicit `op` (`act` or `finish`), an act's `actions`
    (`{ id, name, input }`, one or more) and a finish's words as `text`, `structured` on a finish
    with no words, and a `body` for its own fold that the kernel never reads. No `tool_use` block is
    recorded: chat builds them from the actions and its layout.
  - `answer`: one action's outcome: its `actionId`, `status`, the value the executable returned as
    `output` (normalized once to JSON) and `cut` when a bound changed it. No `tool_result` block is
    recorded: chat builds one. The kernel's synthesis is an error whose output is
    `{ code, message, details? }`.
  - `summary`: what a compaction inserts in place of what it dropped: a `body` that is the
    model's, which the kernel never reads. Chat records its side, blocks and metadata there.
- `action-intent`: a declaration that a non-idempotent action of the final decision may have started.
- `compaction`: an operation over entry ids: whole entries dropped, summaries inserted before an
  anchor. No entry is rewritten.
- `state`: session state, token usage, pause state, retention floor, the settlement ledger, and
  the `pin` of the model that writes the session (`'none'` for a model with no identity).
  Written whole, except `resume`: a resume's claim of a pause names the resume (`requestId`, when
  it has one) and carries the reviewer's decision for each gated call (`decisions`: allow, deny,
  edit with its input, or respond with its words). The fold reads it as an event, the latest
  claim with its own seq, kept across later `state` records, and refuses a decision for a call the
  final decision does not hold open (`resume-decision-unowned`).
- `request`: a request's `admitted`, `attempt`, and `settled` operations.

There is one fold, and it is incremental: `applyRecord` folds one record into a `SessionFold` (the
live spine, the intents, the inbox, the head, the floor, the latest control state, resume claim and
pin). `foldSession` drives it over a read, checking the range record by record, and
`foldSessionRecords` is that fold as a reader sees it, with the unanswered-action classification and
the next floor. Both deterministically reconstruct state without a model or executable call; hydration,
inspection, recovery, and forking all use that record model. The resident cursor is the same fold:
it folds each record it stages through `applyRecord`, so a save never folds what it just wrote, and
a record the fold would refuse on read is refused before it is staged, with the same
`SESSION_LOG_CORRUPT` and reason. Every rule is per record, as the record lands:

- a decision, an opening or a summary while a call is open (`unanswered-mid-spine`), so only the
  final decision's calls are ever open;
- an action id the live spine already holds (`duplicate-action-id`);
- an answer to no open call (`orphan-answer`);
- a compaction naming an entry the spine still needs (`compaction-names-pinned`): the open calls'
  decision, the final decision and its answers, and the openings of pending requests; one that
  drops a decision and keeps an answer to it, or the reverse (`compaction-splits-exchange`); or an
  insert at `'end'` of a spine that still holds entries;
- an action intent whose anchor is not the final decision or does not own the call
  (`intent-anchor-invalid`);
- a `state` naming another model than the session's (`pin-changed`).

Each entry's facts are read once, as it folds (`SpineEntry`'s `op`, `actions`, `text`, `actionId`,
`status`, `output`, `cut`, `requestId`, `steer`), and every reader after that reads fields, not
blocks. The entry and the place its reading is kept fill one allocation class: sixteen fields, so a
seventeenth costs every folded entry of every model 32 bytes (`session-fold.perf.test.ts` guards it).
`actionExecutionOf` gives the spine the fold's verdict on unanswered calls from the final decision and
the open calls alone (a pause over the wrong calls is refused at save, with nothing read back). A
session another model wrote is refused at open with `MODEL_MISMATCH`, before anything is claimed. The inbox is the pending requests in admission order, each with its
attempt count, and the settled ids, each with its stored `TurnResult` while the log retains its
settlement. An admission names the session it was addressed to, and the fold ignores one
addressed elsewhere, so a fork's copies owe nothing.

The loop installs the reducer's next `sessionState` only after staging it with the answer.
If reduction or checkpoint validation fails, the loop stages the known answer alone and fails
the turn with the previous state. The fold updates only `sessionState` from a checkpoint.
Hooks recover it even before the first turn commits its `state`.
The answer's spine entry omits the checkpoint, so it reaches neither the model nor its index.

The live spine tracks the lowest creating sequence as entries arrive and recomputes it while
installing a compaction. An inserted summary can precede an older entry.
The latest state record carries the oldest sequence needed to reconstruct the live spine and the
pending requests: the floor is the lower of the oldest live entry's creating seq and the oldest
pending admission, lowered to a foreign admission (one a fork copied from its parent) while an
attempt of its request is at or above it, since a fold from above the admission would read that
attempt as one with no admission. Records below it are pruned in the transaction that commits the
state. Compaction therefore changes what the session retains without creating another source of
truth. A settlement is pruned like any other record; the state that prunes it carries its id in
`settledRequests`, the most recent 64, so a retry is still refused after compaction. The ledger
is the latest `state` record's: an id an earlier record carried and the latest does not is
forgotten, so what a fold remembers does not depend on where the read begins. A `state` that raises
the floor makes the fold what a fold from that floor would be, whatever a store still keeps below
it: a settlement keeps its result until the floor passes it and its id while the ledger holds it, a
`action-intent` folds while its anchor's creating seq is at or above the floor, a resume claim below
it is dropped, and a compaction whose insert anchor the floor has passed puts its summaries at the
head of the spine, where the anchor stood before every entry the read still holds, ordered among
such summaries by the anchor's creating seq. The resident cursor folds on from where it loaded, so this is what keeps it
equal to a fresh read; a repeated id is answered the same whether the session is resident or re-read.

### The recovery graph

Recovery reasons over a graph that no table stores. Its nodes are records and session rows; its
edges are keys a record carries or a function recomputes, so the graph exists only when the fold
or a digest rebuilds it. These are all of its edges:

| Edge | Key that makes it | Where |
|---|---|---|
| request to its attempts and settlement | `requestId` on `admitted`, `attempt`, `settled` | `pendingOf`, `settledOf` in `runtime/session-fold.ts` |
| decision to each action | `actions`, the record's own array, each action's `id` | `entryOf` in `runtime/session-fold.ts` |
| action to its intent | `intentKey(anchor, actionId)`: one call from the final decision | `intentKey` in `runtime/session-fold.ts` |
| action to its answer | `actionId`, the answer's field; the fold's `open` and `answerOf` | `liveSpine` in `runtime/session-fold.ts` |
| action to its delegate branch | `branchSessionId(sessionId, intent seq, actionId)`, a digest | `branchSessionId` in `session/ids.ts` |
| fork or branch to its origin | `BranchOrigin { sessionId, seq, actionId? }` on the session row | `fork` in `session/session-log.ts` |
| spine entry to the record that built it | `seq`, its creating record's; an inserted summary's is its compaction's | `SpineEntry` in `core/types/model.ts` |

Three readings of it do all of recovery. `actionExecutionOf` walks the call-to-intent and
call-to-result edges and sorts each unanswered call into `neverStarted` or `outcomeUnknown`.
`loop/recovery.ts` follows the call-to-branch edge for a delegate call, folds the branch's own
log, and answers the parent's call from it. `nextRetentionFloor` takes the lowest seq of any live
entry or pending admission, and of a foreign admission whose attempt is in range, which is why
pruning below it cannot cut an edge recovery still needs.

The branch edge is a digest rather than a stored id so that a parent that died before it wrote
anything about its child still finds the child: the parent's intent seq and the call's id are
enough to name the branch again.

### The durability boundary

The log records what happened at the session's level, not how one process ran it. A fact is a
record when recovery reads it; everything else is an event. That rule draws this line:

| Durable (a record, or on the session row) | Ephemeral (events of one run) |
|---|---|
| requests: admission, attempts, settlement | execution ids and the parent-child tree they form |
| openings, decisions and summaries | scopes with nothing outside them that could recover |
| action intents and answers | outcomes of processes that are not model calls (any model's, not only the chat model's) or actions |
| branch origins: kind, origin session, seq | waits and joins between executions |
| pauses and the retention floor | which work was foreground and which was background |
| session provenance: owner, actor, title | hook registrations and their results |

A scope is durable exactly when something can recover from it. A delegate run as an executable is
one: its branch is written to the parent's slot under an id digested from the parent's call, so
the parent's recovery reads it. A scope opened inside an executable is not: no caller outside the executable
can act on it, so the action's answer is the fact and the scope was how it was reached.

After a crash the fold rebuilds the recovery graph above (which calls started, which settled,
which request is pending, which branch answers which call) and not the execution tree
the process was running. That tree is a view of one run. Persisting it would mean either
replaying it deterministically, which the model and the executables make impossible, or carrying ids
no fold reads. `afterTurn` follows the same rule: it runs once, is not replayed, and anything that
must survive it reads the change feed instead.

Durable tasks (a parent that owns children and waits on them, background work with a lifetime
of its own) are not records. A consumer that needs them builds a store over the change feed,
keyed by `(sessionId, seq)` as the reference memory consumer is. Putting them in the session log
would make the fold depend on task state, and the fold is what every guarantee here rests on.

## The change feed

Every projection of a slot (long-term memory, a search index, analytics) reads the slot's change
feed rather than depending on `afterTurn`, which runs once and is lost to a crash between the
commit and the hook's completion.

- **Position.** (A `sqliteStore` feature.) A change's position is the slot's `meta.head` after the committed write
  operation that wrote it: the same counter image keys carry, so an image named by head `H` holds
  exactly the feed through `H`. Concurrent async writes on one slot (`create`, `claim`, `append`)
  may share a single WAL transaction via microtask group-commit; each still bumps `meta.head` once
  and gets its own strictly increasing position, and WAL snapshot isolation ensures a reader sees
  either all or none of a shared transaction. Positions are per slot and increase strictly in commit
  order; they are not dense.
- **Rows.** Each write operation that bumps the head writes one row in the same transaction: a
  `records` change naming the session and the seq range it committed (every flush that commits
  and every save, a resume claim, a fork under the fork's id), a `title` change (one per session,
  read with the current title), a `branched` change (one per branch at its creation, read with the
  link off the conversation row; a fork's comes before its `records` change), or a `deleted`
  change. A root create, and a title or delete naming a session the slot does not hold, bump the
  head and write no row. `sqliteStore().changes(slot, { after, lineage, seq, limit })` returns
  positions after `after`, each `records` change with its rows parsed to `SessionRecord`s. A page
  holds at most `limit` positions' rows (a few small rows each) and at most `PAGE_RECORDS` (1000)
  parsed records, so neither a long page nor a large fork is buffered whole. The first `records`
  change that would pass the budget is split at a seq boundary: the page carries as many of its
  records as fit, ends at its position with `more: true` and a `cursor` whose `seq` is the last
  seq carried, and the slice's `[from, to]` names exactly the records it carries. A change that
  fits exactly is not split, and a page that ends on a whole position has a cursor with no `seq`.
  The cursor `{ after, lineage, seq }` resumes inside the change: the next page carries the rest
  of it, after any `gap` now at that position, and goes on above it; if a prune took the change
  meanwhile, it reads the gap and goes on. A cursor from a commit is always a whole position and
  carries no `seq`. A stored row the read cannot parse (a null seq range, a title or branch row
  whose session lacks one, an unknown kind) comes back as a `gap` for its session at its
  position, carrying the session's floor, and the store reports `change unreadable` on
  `observe`: the row is the kernel's own data, so the read degrades and says so rather than
  refuse the slot to every reader.
- **Consumers keep cursors.** The log stores none. A consumer advances its cursor to the page's
  `cursor`, stored whole, once the page is applied, so delivery is at least once and a change is
  applied idempotently by `(sessionId, seq)`. `AppendedRecords`, `session records appended`,
  `session committed` and `AfterTurnContext` carry where the slot stands: the events `{ slot, position }`,
  `AppendedRecords` and `AfterTurnContext` a `CommitPosition`, which is a cursor here because a
  slot's positions are its commit order across its sessions. The contract orders a position only
  among one session's commits, so another store's `CommitPosition` is a cursor only if that store
  says so: one stamped from a sequence under the session's lock can commit a lower position after a
  higher one.
- **Retention is the log's.** Under `retention: 'all'` nothing is pruned and no `gap` is written, so
  a cursor from 0 replays the slot whole. Otherwise a prune that deletes a session's records below
  its floor deletes the changes whose records are all gone and leaves one `gap` row for the session,
  naming the floor, at the highest position it cut (first among that position's rows). A cursor
  below that position reads the gap, on whichever page reaches the position, before any surviving
  change of the session, and rebuilds the session from `inspect`; a cursor at or above it is not
  told. A later prune moves the gap to its own highest cut. A cursor past the slot's head, or below
  the slot's purge watermark (`meta.tombstones_purged_through`, below), gets `reset`. `reset` means
  discard everything projected from the slot and read from 0. Position `0` is never a reset: a
  consumer reading from 0 holds nothing from the slot, so it cannot hold what a purged tombstone
  would have erased. One predicate decides it (`cursorIsStale`, `change-feed.ts`).
- **Deletes.** Deleting a session deletes its changes and leaves one `deleted` change, so a
  consumer behind the delete can erase. That row holds the session id, `<slot>.<random>` (or
  `<slot>.<digest>` of the owner and a handle, which a later create with the same pair can bring
  back under the same id: treat its later changes as a new session), whose slot is derived from the
  user id; no record, text or title of the session remains. It expires: a transaction that bumps
  the head, or an image, purges the `deleted` changes older than `tombstoneRetentionMs` (default
  seven days) and raises the watermark to the highest position purged. An erase purges every
  `deleted` change at once and raises the watermark to the erase's own position, since an erasure
  cannot name its subject. A consumer behind a purged delete or an erase gets `reset` and
  rebuilds, so it is told, never left silent.
- **Restore and lineage.** A restore draws a new slot lineage and records its source
  (`restored_from`, the pointer's lineage; `restored_at`, the pointer's head). A cursor carries
  its lineage: a page's `cursor`, or `{ after: position, lineage }` from a `CommitPosition`. A cursor from another lineage gets
  `reset`, unless it comes from the source at or below the image, where the two histories are one;
  that read continues in the current lineage. The lineage is checked first, ahead of the head and
  the watermark. Only one level of source is kept, so a cursor from two restores back is reset
  though it could have been safe. Only `SqliteStore`'s own restore does this: a file-level restore
  (Litestream, a copied file) keeps the source lineage and rewinds the head, so a cursor can read
  across it silently. A deployment that restores by file must restore through `SqliteStore` or
  treat every consumer cursor as reset.

## Resident cursors and flushes

An active session has an in-memory cursor containing its record head, persisted spine with each
entry's creating seq, latest folded control state and pin, the `action-intent` coverage, the request
inbox, and staged records. The cursor is the fold itself, plus what it has staged and not yet committed. Eviction
discards it; hydration rebuilds it; and a floor it stages drops from it what a fold from that floor
would not read.

The cache is bounded: `maxResidentSessions` (default 1024) idle cursors, least recently used out.
A turn opens its session with `SessionLog.open`, which holds the cursor from the open until the
turn's invocation closes; a held cursor, or one with staged rows, is not idle, is passed over by
eviction (`evict` included), and is not counted, so the cursors resident exceed the bound by the
turns in flight. Refusing turns under load is the host's `maxInFlight`, never the log's. The turn
reads its writer and its unanswered calls off the handle, not by id: the open's `session.spine`
is the writer's live array, so a turn copies nothing at its open. Turns on a session through one
log run one at a time: `open` refuses a session the log already holds open with `SESSION_BUSY`,
since the second turn would append to the first's spine. The open
claims the session for the turn and compares the head the claim returns with the head the cursor
has committed; a cursor another writer moved past is dropped there and the session read again,
before the first model call. A failed append drops the session's cursor too, so after a
`SESSION_WRITE_CONFLICT` the next turn folds what the other writer committed. Dropping a cursor
costs one read, never correctness. The open's `release` lets the hold go and, on a store with
`release`, releases the turn's epoch once the commits queued on the cursor have landed.

A per-turn `SessionWriter` is the turn's spine (`runtime/spine.ts`): the loop appends each opening,
decision and answer and each compaction through it, and it validates, numbers and folds the record
as the entry lands, through the fold's own step, then appends staged rows, with the text a store may
index, in one `append`. A loop without a session runs the same rules over `createSpine()`. No entry
is ever edited, and a compaction rewrites the live array in place, so a reference to it stays live.
Staging is synchronous and in memory; `flush` and `branchOf` are async, and every caller awaits
them. A save carries control state only: the writer already staged the turn's entries. Compaction's
step asks the model for a `CompactionOp` (`Model.compact`, whole entries dropped and summaries
inserted before a live entry; chat derives it from its strategy's output, hiding what the spine pins
and skipping an output that rewrites a call or an answer), refuses one that names a pinned entry or
an entry the spine does not hold, or splits an exchange, and hands the rest to `compaction`, which
packs it into as many `compaction` records as the record cap needs, so survivors keep their ids. A
record no split can hold is refused. Each refusal skips the compaction instead of failing the
turn. Every consultation ends in one `CompactionProgress` event whose `status` is the outcome:
`applied`, `skipped` (a refusal, with its `reason`), `declined` (no op, or one naming nothing) or
`failed` (a throw or a timeout), with the spine's entry count before and after.

The loop flushes when recovery semantics can depend on the records and names each moment,
`SessionWriter.flush(reason)`; it never decides whether the flush commits:

1. `intent`: before an action batch with a call that is not idempotent, carrying its `action-intent`.
2. `batch-start`: before a batch with no such call.
3. `result`: a result that settles on its own; a non-idempotent result does not wait for slow
   siblings, and a defer body's failure, a superseded re-entry, and a resumed or recovered call's
   result are the same moment.
4. `batch-settled`: when every call of a batch has settled.
5. `commit`: `SessionLog.save`, at suspension, turn finalization or abort.

The log's commit policy decides (`SessionLogOptions.commit`). `step`, the default whatever the
store, commits every reason. `turn` commits `intent` and `commit` and keeps the rest staged until
the next commit, with every `checkpointEveryRounds`-th `batch-settled` of a turn (counted by the
turn's open) committing too; the staged buffer is bounded by the loop's iteration bound. A staged
flush writes nothing, so a crash after it folds as a crash before the next commit: the safety
commits (admission, the intent before an unsafe body, the terminal commit) are the same under
both, so every correctness guarantee is too. The policy moves only the recovery point: `step`
continues an interrupted turn from its last settled call, `turn` from its last intent or
checkpoint. Paired with the store it is a trade between recovery granularity and failure domain:
local SQLite under `step` is the finest recovery point at the cost of a local transaction, with
state that node loss takes back to the last slot image; a remote store under `turn` is a coarser
recovery point with state that outlives the node. Under `turn` other processes, the change feed
and `search` see a turn's records only at its commits.

The turn's opening is staged before the first model call and normally commits at the next
flush that commits. A request admitted to the same session meanwhile commits it early: the cursor has one
stage and the sequence must stay contiguous, so the admission's transaction carries whatever the
running turn had staged, under either policy. Under `turn` that can be a partial round; it is
recorded work, and recovery reads it rather than re-running it. Death during that first call can
therefore leave the opening with no reply; the re-attempt continues from it rather than
asking again (see "The turn inbox"). Turns on one session are serial: the host runs them so, and a
caller of the bare harness must.

## Crash recovery

The fold classifies unanswered actions:

- A call no intent covers may run once (an idempotent one may have run already, as it declared it
  may), unless its request has since settled or been halted: the settlement, not the intent, says
  that request owes nothing more, so the call is answered as not run again (`recovered.notRun`) and
  never run for a later request. The request that owes a resumed exchange is the resume whose claim
  continued it, not the request that opened it; the claim stands until a newer opening or a newer
  claim outranks it.
- A call with an intent but no result has an unknown outcome and is not silently repeated.
- An idempotent call may opt into safe re-execution.
- A call the claim of a resume decided runs, or is answered, as decided: `allow` and `edit` run it
  once with the decided input (under an intent when it is not idempotent), `deny` and `respond`
  answer it without running a body, and the gate is not asked again, because the approvers
  consented before the claim was written. A decided `deny` or `respond` is in no `recovered`
  bucket: its answer lands on the spine and the claim records the decision. A call that would
  have required approval and has no decision remains gated.

The next turn settles those calls before its first model invocation. Unknown outcomes become
explicit error answers coded `ACTION_OUTCOME_UNKNOWN`, and a call not run again `CANCELLED`, so the
model can verify, retry, or ask the user.
A delegate call's child wrote a branch in the same log, so its interrupted result also reports
what the branch's fold says the child did (see Branches); the child is not run again.

The same idea runs one level up for requests. An admission marks the first attempt; the host
writes an `attempt` record before each re-run, so a request that keeps dying with its process
has a count the fold can read, and the host stops at `maxAttempts`.

## The turn inbox

A request to a session is durable once admitted, and its turn is the only thing that runs for it.

- **Admit.** `host.send` checks that the log holds the session and the mailbox bound, takes the
  input to its record form and checks it against the model's `input` (`Agent.acceptedInput`, a
  steer's too, so a refusal is `INPUT_SCHEMA_INVALID` and writes nothing), then writes one
  `request/admitted` record (the id, the session it was addressed to, the input as
  `{ kind: 'input', input }` or a resume's payload, an optional
  caller-chosen `delegation`, which per-request inputs a replay will run without, and `deliver:
  'steer'` for a steer; a `queue` request's record has no `deliver`) in its own transaction. `Turn.admitted` resolves after that commit; a refusal writes nothing. A repeated id
  writes nothing either: it shares the queued or running turn, or returns the stored settlement.
  An admission publishes `request admitted` (with `deliver`) on the session's channel.
- **Settle.** The pipeline's commit gate folds the turn's events into its `TurnResult` and `save`
  writes the `request/settled` record immediately before the `state` record, in one transaction:
  a committed turn is never pending. The steers the turn absorbed settle in the same transaction
  with the same result, before its own, so a pause attaches to the turn's own settlement; a turn
  with no request of its own writes them after the `state`, so its pause attaches to none. A turn that ends without committing (hydration or save
  failure, abort before the gate) is settled by the host in its own transaction, as are requests
  a `halt` flagged that the host finds before they run; a turn fenced by another writer's claim
  (`SESSION_FENCED`) is not, since a settlement from its node would claim the session back. A save
  refused part way drops the session's cursor, so nothing it staged rides a later flush. The turn
  saves through its `OpenSession`, never by id: once an append through the open was refused, the
  open's save throws that refusal and calls no store. The stored result leaves out the session id and the action log, which a reader
  stamps (its own session's id, an empty log), and is the largest copy that fits a record
  (`structured`, then the head of `text`, go first); the record's `trimmed` says what went, so a
  settlement never fails on size. The gate names each request its commit settled with a `request
  settled` notice, the absorbed steers then the turn's own, after `session committed` and before
  the held terminal; the host publishes the same notice for a settlement it writes.
- **Drain.** A spawned actor reads the session's pending requests and queues each as a replay
  ahead of any new send, so the session runs what it owes: a `queue` request in admission order,
  serially; a `steer` request at the running turn's next boundary (below), or as its own turn when
  none takes it. The host
  does so lazily, at the session's next `send`, and eagerly from `host.recover({ slots? })`, the
  boot scan. Each scan reads `sessions.pending` once per slot in batches of up to four, skipping
  slots released before their batch starts. Every job the host runs, live or
  replayed, publishes `request started` (`requestId`, `attempt`, `deliver`, `executionId`)
  immediately before the turn's root `execution.started`, the first event of the turn's ring
  window, so one `subscribe` stream knows which request each turn runs.
- **Replay.** A replay writes `attempt n` and runs under metadata from the host's
  `replayMetadata` provider, which receives the persisted `delegation` and the session's owner;
  `metadata` itself is never written. The attempt's `request started` carries `replay: { metadata:
  'provider' | 'none', ephemeral }`. Past `maxAttempts` the request settles `REQUEST_ABANDONED`
  without running.
- **Steer.** The inbox is the one mailbox. The running turn reads it through its open session's
  cursor (`OpenSession.steering`, the `SteeringSource` the pipeline hands the loop), so an
  admission is visible to it without a store call and the host marks nothing taken. At the top of
  each loop iteration, after in-loop compaction and before the model call, the loop takes every
  steer admitted after the turn's own request that is durable, not halted and not already in its
  exchange, as one opening entry each, with its `requestId` and `steer: true`, staged and
  not flushed. `pending()` is one comparison of the cursor's count with what the turn cannot take,
  holds or has taken. A batch that has not started when a steer is pending is skipped before its
  hooks and its intent: each call is answered as not run (`CANCELLED`, `interrupted`, details
  `{ reason: 'steered', requestIds }`), and nothing in it runs. A steer is absorbed iff its message
  committed: the carrying turn's commit settles what it handed out and what its exchange holds,
  and the host, at a steer's dequeue, answers a settled one from the log (`request settled
  earlier`). A crash before that commit leaves the steer pending with no message in the spine:
  the replay takes it again or it runs alone, once.
- **Continue.** A re-attempt whose opening (the entry with its `requestId`) is in the live spine
  pushes no second one: recovery settles what the earlier attempt left unanswered and the model
  continues the interrupted exchange. With no live opening the turn opens fresh. An
  exchange the earlier attempt already answered (the spine ends in its final assistant reply) is
  not continued: the turn ends with that reply, calls no model, and settles.
- **Stop and close.** `stop` always halts this process now, and the stop survives a crash once it
  reports `cancelled`. On the actor's intake chain, behind any recovery, it writes one
  `request/halt` record (`action: 'cancel'`, an optional `reason`), whose seq is the cut: the fold
  flags every request pending before it (`PendingRequest.halt`) and settles none. Then it aborts
  the in-flight turn and resolves, without waiting for the unwind. Whoever holds the session's
  claim settles a flagged request exactly once: the running turn in its own commit (`CANCELLED`,
  or its real outcome if it finished first), the host at dequeue or recovery (`CANCELLED` with
  the stop's reason, no attempt record), or the open of a flagged request's turn, which settles it
  `CANCELLED` in its commit and calls no model (`request cancelled before it ran`), whatever the
  host's mirror says, a flagged `new` request on a paused session included (the pause stays: a
  halt covers requests, and only a resume resolves the pause); a flagged resume claims nothing and
  leaves the session paused. The actor mirrors the latest cut as `cancelledAt`, the
  one number a restart rebuilds from the flags. A stop reaches a turn on another node that shares
  the store: a halt on a session no open on this log holds claims it and reads it fresh first, so
  the running turn's next commit is fenced and it starts no further unsafe body, without routing or
  the owner's help (`docs/storage.md`, "Cancel", for the bound per policy). The fenced turn ends
  `SESSION_FENCED` uncommitted, and its host settles nothing and evicts the actor (`actor evicted`,
  `reason: 'fenced'`): the jobs behind it end `replaced` and stay pending. Unless a stop on that
  host reclaimed the session from the turn in flight (its halt took the claiming path, because the
  fence had already refused the turn's cursor): then that host settles the request `CANCELLED`
  under the claim its halt took, while that halt's cursor stays resident, and does not evict. A
  stop whose actor the fence evicted before its halt landed drains now through a recovering
  actor. A third writer that claims between the reclaim and the turn's end may be fenced by that
  settlement; the fence keeps it exactly-once, the loser publishing `request write failed`. The stopping host
  queues every pending request the fresh read names that it holds no job for, so each settles
  `CANCELLED` here, once. Read fresh with nothing pending, the halt writes nothing and `stop`
  resolves `idle`: a turn whose commit landed first keeps its real outcome. A bare-harness caller,
  which admits nothing, names the request in the halt (`RequestHalt.requestId`): one the log holds
  neither admitted nor settled is settled `CANCELLED` in the halt's append, and the host, which
  admits every request, never names one. A stop whose `halt` cannot be written still
  aborts, holds the session's queue in memory until a later stop writes or the host closes,
  publishes `request write failed` with `op: 'halt'`, and resolves `not-durable`; the refused
  halt rode the running turn's cursor, so that turn ends with the refusal rather than `CANCELLED`,
  and the host settles its request with it. The hold is the
  host's one piece of control state the log does not have. A send admitted during the hold joins
  it: it is admitted, and its result waits for that stop (which covers it) or `close`. `close()` closes the harness; a queued turn dequeued once
  the harness stopped taking turns (`harness.closed`) ends `HOST_CLOSED` for its caller and
  writes nothing, and a turn that did not commit because the harness interrupted or refused it
  (`HARNESS_CLOSED`) is not settled, so both stay pending for the next process.
- **Fork.** `host.fork` owns three things `SessionLog.fork` has no business deciding. Where "now"
  is: with `throughSeq` unset, the seq of the latest turn-end `state` record the store holds. A turn
  in flight under `{ at: 'step' }` has committed past it with no `state` of its own, so the default
  is the last consistent point before that turn; none yields `0`, an empty fork. A resume's claim
  also writes a `state`, before the resumed turn runs, with `resume` set and no pause: the
  default skips it, since a fork through it would settle the paused calls as not run. Under
  `retention: 'floor'`, a commit after the pause that moves the floor, such as a resume's compaction
  staged with its claim (`fold-edge-cases` item 2), makes the store refuse the fork
  `SESSION_NOT_FOUND`: it refuses on `floored_at`, the head of the commit that last moved the floor.
  Who may: anyone holding the id; the kernel authorizes no caller, the transport does, with
  `ownerOf`.
  Residency: the fork is spawned idle with a channel, as `create` spawns, and publishes `session
  created` with its `origin`. It takes no claim and no fence and never waits on the actor: the copy
  is committed rows in one store transaction, and the source's turn is untouched. The admissions in
  the copy are addressed to the source, so the fork's fold ignores them and owes nothing; a request
  queued behind the running turn is not the fork's.
- **Bounds.** A send is refused `MAILBOX_FULL`, before anything is written, once `mailboxDepth`
  requests are queued for the session, replays included; each pending request pins the retention
  floor until it settles. A drained turn with nobody listening runs under the
  same loop budget, hook timeout, and in-flight cap as any other.

The bare harness reads the same inbox: a settled id is refused with `DUPLICATE_REQUEST`, and a
turn run with a `requestId` settles in its commit with no admission before it. It steers from the
inbox too, taking steers admitted through `log.admit`; `TurnRequest.steering` replaces that source
with the consumer's own. Continuation is
the spine's, not the attempt count's: a request redelivered to the bare harness (a queue in front
of it redelivering after the process died) finds its tagged opening in the live spine and
continues that exchange, with no admission or attempt record, exactly as a host replay does.

## Search, windows, and compaction

The model says which words an entry is found by: the session log calls `Model.index(entry)` once
as the entry is recorded, over a store that offers search, and stages what it returns as the
row's `searchable` text under the entry's id and kind. A model without `index` indexes nothing,
since the kernel does not guess which strings in a value are words; `chatModel`'s `chatIndex` is
the text chat sends for the entry. The index is not a fold: it is written with the record and never
rebuilt. In a `sqliteStore`, an entry's text enters FTS5 in the same transaction as its record. A
`compaction` retires the text of the entries it drops in its own commit (`StoredRow.unindex`, found
by the `text_rows` map's entry-id index) and indexes each summary it inserted from its folded
entry; an entry compaction kept is never re-indexed. Search is scoped to one session and filtered to
the entries still live in its spine, which the log hands the store, so a drop staged but not yet
flushed is filtered too; a store without `search` offers none and the ask, the window and
compaction contexts carry no `search`.

For small limits SQLite ranks a few extra candidates before checking live ids. When the live
hits fill the request or the candidates exhaust the matches, the search avoids serializing
the full id list. Otherwise it reruns the ranked query with the live filter before the limit.
The loop resolves only the requested hits from the current spine, preserving rank.

A `WindowPolicy` on `chatModel` is given the call's ask, as `WindowAsk` (the `ModelAsk` with
`spine` present), and its `ExecutionContext`, and returns the entries one chat model call sends,
from `ask.spine()`, inside the call and under its bound; a chat model with no window reads none.
The composition resolves them by id (an entry it cannot resolve is counted as `unknown`), puts
them in spine order, and adds what a valid call needs: the trailing exchange, the turn's opening
(the latest opening that is neither a steer nor a resume's words) with every steer after it, each
call's answer and each answer's call, and, before a selected decision with no selected user
message before it, the nearest request, steer or user-side summary (counted as `added`). That
entry pulls nothing in, so one pass adds it, and no selection fails the structural rules: there is
no fallback. A resume's words are never the turn's opening and never the entry added: they are
sent in the trailing exchange or when selected, with the answer they were sent with when one
precedes them. The window changes what one call sees; it does not edit the spine or log. Compaction controls retained state, while the window
controls one chat model's context. `project` on `chatModel` shapes what one call sends: a pure
function over the window's messages, before the ask's guidance and context, never recorded, so
argument truncation clips an older exchange's payloads for the provider while the log keeps them
whole. The window applies it, on the no-spine path too, so what it returns and reports is what is
sent.

The chat model, not the loop, lays the call out: the projected transcript, then the guidance, the
context and the structured-output instruction at the tail (`contextPlacement: 'tail'`, the default),
or, under `'turnStart'`, the instruction then the context right after the anchor, the last user
message of the projected transcript holding text, with the guidance and a validation retry's message
at the tail. The anchor stays put for the rest of a turn's calls unless a steer joins a step's
results or a compaction leaves a user-side summary, so each call's messages start with the previous
call's up to its guidance and any retry. A call with no anchor is built as `'tail'` and one
`'transient anchor lost'` progress joins its prefix events, beside the window's; the chat model
keeps no state across calls, so the signal is per call.

`capacity` on `chatModel` is the chat model's bound on one call, not the kernel's: tokens are the
chat model's vocabulary. It needs a `window`, the one thing that spends it. The model counts by one
estimator (`estimateTokens`) and memoizes the fixed parts of a call by object: the system once at
`chatModel()`, each `ExecutableSpec` and each schema's instruction on first sight, keyed weakly, and the
guidance and context per call, wherever the layout puts them. The pins are computed ahead of the
policy, which is then handed a `WindowBudget` beside the ask (never on it: `WindowAsk` is the
kernel's ask by name): `remaining`, the capacity less the fixed parts and the pinned messages,
before `project`, and `estimate`, which costs entries less pinned and unknown ones in spine order.
After `project`, `'window applied'` carries `tokens: { capacity, remaining, estimated }`, and a call
estimated over its capacity is followed by one `control.warning` (`windowCapacity`) in the call's
held prefix, so an overflow retry discards it with the attempt. The call is sent as chosen: the
composition never trims, and the provider's overflow stays the hard stop. Without a capacity none of
this runs. Compaction's occupancy counts the fixed parts it can know, kept per transcript state,
never in the model, since one model serves every session: the system at a state no call has been
built over, and the last call's tools, guidance, context and instruction once one has; an anchor
holds the transcript's share of a reported prompt alone, so the latest call's fixed parts are added
once, never twice.

### Retention

Records are immutable once written, but they do not have to be retained forever. A `state` record
carries the oldest sequence still needed to reconstruct:

- every live transcript entry;
- unanswered actions;
- pending requests;
- current control state.

That sequence is the retention floor. When the floor advances, SQLite may delete older records
in the same transaction that commits the new state. Compaction therefore changes which facts
must remain without introducing a second source of truth.

A `compaction` is an operation over entry ids, so a front-of-transcript drop moves the floor to
the oldest kept entry's own record, and the records of the kept exchanges stay where they were.
An entry a strategy keeps out of the run (a pinned instruction) holds the floor at its record
until it is dropped, and the records between it and the next survivor stay with it. An operation
larger than the record cap is split across records; one summary too large for any record skips
the compaction with an event, and the turn goes on. The text of dropped entries
leaves the search index in the same commit.

## Fork, delete, and listing

Forking copies a session's records through a requested sequence into a new session in the same owner's
slot, under a random id, and links the copy to its source as a `fork` branch. Under `retention:
'floor'` a fork before the commit that last moved the retention floor is refused
`SESSION_NOT_FOUND`, because those records have been pruned; under `'all'` a fork reaches any seq,
and one before the floor's last move starts at floor 1, so its fold raises the floor as each `state`
record says. A seq above the head, or not an integer, is a `RangeError`. Under the host a fork goes
through `host.fork`, which defaults the seq (see the host's Fork bullet). A
session's first record under the host is its first request's admission, pruned once the request
settles, so under `'floor'` the earliest fork point is that turn's `state` record. A fork owes
nothing: its copies of admissions are addressed to the source.

Deleting removes a session's conversation row, records, FTS rows, and change feed rows locally,
leaving one `deleted` change that names the session id until `tombstoneRetentionMs` has passed.
Whole-slot images may still contain the deleted rows, and the id.

Erasing a user is one call, `erase(ownerId, bound?)` on the `sqliteStore` or on a `SessionLog` over
it, and does not wait for the window. In one transaction in the user's slot it deletes every session
whose row names the owner (forks and delegate branches are minted under the origin's owner, so they
go too) with their records, FTS rows and changes, writes no `deleted` change, and purges every
`deleted` change in the slot, whoever it names; then it images the slot and prunes every older
image. Nothing of the user is then in the slot or the images. The `SessionLog` form also drops the
erased sessions' resident cursors, so a turn still holding one fails its next save with
`SESSION_NOT_FOUND`. A retry after a failed image or prune images the changed head and prunes, but
only on the slot's current owner: if imaging fails with `SLOT_FENCED` after the local commit, the
erasure must be repeated on the node that now owns the slot.

Conversation listing queries the `sessions` index in the user's slot and returns summaries
ordered by activity.

## Branches

A branch is a session with a link to its origin, on its session row: `branch_kind`,
`origin_session_id`, `origin_seq` and, for a delegate, `origin_action_id`. The row is written
with the link and never updated. Lineage is identity, like the owner: the fold rebuilds what
turns produce and has never rebuilt who a session belongs to, so the link is not a record. One
set of rules covers both kinds, and the kind decides only listing and delete.

- **Forks.** A `fork` branch's origin is the source and the seq it copied through. Forking the
  same point twice is two conversations, so a fork's id is random.
- **Delegates.** A `delegate` branch is opened by `asExecutable` for one call: its origin is the parent
  session, the seq of the call's `action-intent`, and the call's `actionId`. Its id is
  `branchSessionId`, a digest of those three in the parent's slot, so `openBranch` is idempotent
  and the same call names the same branch. The intent is written in the `intent` flush that
  carries the call, which commits under every commit policy, so a branch exists only after its
  intent is durable. `openHarness` binds every
  `asExecutable` in its executables to its own log and bounds, recursively, so a tree of delegates writes to
  one log and each child runs under `mergeBounds(parent, own)`, merged once at bind time;
  an unbound or out-of-session run uses a throwaway log and its own bounds, and says so with
  `branch ephemeral`. The
  child runs inline in the parent's turn and for no request: its parent's request covers it, and
  its cursor is evicted when the call settles, since the host never learns a branch's id. A
  pause carries `{ kind: 'delegate-branch', sessionId }` and resume re-enters the branch from the log
  after checking it belongs to the call and its owner.
- **Reading the link.** `get` and listings carry `branch` and `origin`. `branches(sessionId)`
  lists a session's direct branches of both kinds, oldest first; depth is the caller's. The feed
  carries one `branched` change per branch at its creation position.
- **Listing.** `listByOwner` leaves delegate branches out unless `delegates: true`. Forks are the
  user's conversations and stay listed, with their origin.
- **Delete.** Deleting a session deletes its agent branches, transitively, in the same
  transaction and at one head position, one `deleted` change each. Forks stay and keep their link
  to an origin `get` no longer finds.
- **Recovery.** A parent call left with an unknown outcome is looked up from the parent's side:
  the session's agent branch with that `actionId` and an origin seq past the call's anchor. Its
  fold, and nothing else, gives the interrupted result: the actions it settled with their status,
  the ones whose outcome is unknown, and its last text, bounded by `BRANCH_SUMMARY_TEXT_CHARS`
  and `BRANCH_SUMMARY_ACTIONS`. No model is called for the child and nothing of it runs again.

Nothing compacts a branch yet. These invariants keep a future prune or summary from breaking ids
or the fold:

1. **A branch id is final.** It is a function of its origin's `(sessionId, intentSeq,
   actionId)`; nothing renames a branch.
2. **The parent's fold does not depend on the branch.** The link is on the branch's row and the
   parent's result for the call is text, so deleting a branch leaves the parent's fold
   unchanged, and a branch folds without its origin.
3. **Summarizing is a parent-side compaction.** A branch summarized into the parent is a
   `compaction` that drops the parent's exchange and inserts a summary, which compaction already
   has; the kernel interprets no new record.
4. **The row outlives the records.** Pruning a branch's records below its floor never drops its
   row or link; `branches` lists it until it is deleted.
5. **Delete is the only removal, and it cascades.**

The hook point is `branches(sessionId)` and `delete(sessionId)`: a strategy that prunes or
summarizes branches consumes those two from the parent's `afterTurn` or the feed. The kernel adds
no option for it.

## Images and object storage

`Blobs` is the one pluggable storage surface. It stores immutable copies of complete slot files
and a small pointer:

```text
slots/<slot>/<epoch>-<head>.db
slots/<slot>/current
```

For example:

```text
slots/17/4-137.db
slots/17/current → { "key": "slots/17/4-137.db", "epoch": 4, "head": 137 }
```

`VACUUM INTO` creates a consistent standalone image containing committed WAL state. The immutable
image is written first; the pointer is then advanced with compare-and-swap. The epoch increments
when a slot file opens and fences an older handle: a write that finds a newer epoch in the file,
read inside the write's own transaction, or an image attempt that finds one on the pointer, fences
the handle. Its later `claim` and `append` fail with `SESSION_FENCED` (`details.scope: 'slot'`) and its
other writes, images included, with `SLOT_FENCED`. The image head increments whenever a write
operation changes bytes a future image must contain.

A restore starts the slot under a new lineage, so the image's copy and its restores never pass for
one another. A restored copy images over the pointer it was restored from, and over no other: the
pointer must carry the copy's own lineage, or be exactly the one it was restored from. Of two
restores of one image the second to image is fenced, and so is a restored copy whose source has
imaged again.

`DirectoryBlobs` provides conditional writes within one process only. Multi-worker deployments
need a blob implementation with atomic conditional writes.

Object storage is not on the turn path. When a local slot file is missing, the first asynchronous
access reads its pointer, fetches the image, installs SQLite, and increments the epoch. A
restored image at another schema version is refused like a local file. Concurrent first touches
share one restore attempt. Every later turn reads the local file.

The durability layers are:

1. Local SQLite WAL for process-crash recovery.
2. Slot images for node or disk-loss recovery.
3. A future peer-replicated `Blobs` implementation for another byte copy.

The image recovery point may trail the local log by at most `HostPolicy.imageEveryMs`: the host
images every open slot whose head moved on that interval, at `close`, and on request, never
synchronously on a turn. Each image ends as a slot event on the store's `observe`, `imaged`,
`fenced` or `image failed`, whoever asked for it and whether or not any session is subscribed.

## Routing and ownership

A deployment keeps a mapping from slot to worker:

```text
slots   0–31  → worker A
slots  32–63  → worker B
slots  64–95  → worker C
slots 96–127  → worker D
```

For a new session, the gateway computes the user's slot and sends creation to its owner. For an
existing session, it reads the slot from the session id. The worker calls `host.create` or
`host.send` and streams events back through the gateway.

Roke does not implement this router, placement table, or lease system. `sqliteStore` does not
enforce a worker's slot allowlist. They are deployment responsibilities.

Each slot must have exactly one active writer. Epochs and pointer CAS fence image publication;
they do not make concurrent mutation of independent slot copies safe. Ownership changes are
control-plane operations, never network calls made by every turn.

Moving a slot is a drain-and-handoff:

```text
stop routing
  → drain old owner
  → publish image or detach volume
  → transfer ownership
  → restore or attach on new owner
  → resume routing
```

If a process dies but its disk survives, SQLite WAL restores its flushed state. If a node or disk
is lost, a replacement restores the latest published image. The old owner's lease must expire or
be revoked before the replacement accepts traffic.

Many hosts over one store. A store that does not partition (a shared Postgres, say) is served by a
host per pod over the same store, with no slot routing: the lease is the ownership. A leasing store
refuses the loser `SESSION_BUSY` before any model call, and a busy lease evicts the loser's actor
so its next `recover()` can retry; without a lease the epoch fences the earlier claimant at its
first append, and that turn's model calls are wasted. `recover()` is the mechanism and is
idempotent; its cadence is the deployment's (axiom 1): on boot, then every few seconds or on lease
expiry. It is not live on its own: a winner that dies mid-turn leaves the request pending until
some pod's next `recover()` or the client's retry.

## Why slots

Slots trade transfer granularity for bounded residency and efficient indexing:

- A fixed number of files and handles hold many conversations.
- All conversations for a user are listed with one indexed query.
- Placement and routing require no external lookup.
- Migration, FTS, imaging, and failover operate on a fixed set of shards.

The cost is that restore and replication copy a whole slot, and unrelated users sharing it have
the same ownership and failure domain. A database per conversation would reduce transfer and
contention scope, but would require a separate user-conversation index, more files, and a
different routing and replication protocol.

See `docs/axioms.md` for the invariants that constrain this architecture and
`docs/deployment.md` for its operational deployment model.
