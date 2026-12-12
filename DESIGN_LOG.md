# Design Log

The decisions that shape the kernel, by topic. An entry exists for a directional choice that
rules out a design someone could reasonably propose: a seam, an invariant, a boundary, an axiom,
or a lever deliberately not taken. Each says what the kernel does, why, and what was rejected and
why, so the next reader does not re-litigate it. Field shapes, renames and contract fixes are in
`CHANGELOG.md`; how each decision was reached is in git.

## Kernel scope and identity

### Kernel names describe the mechanism, not the use case

**Decision.** Roke's identity is *"The durable execution kernel for decision loops that outlive
their workers: an LLM agent, a rule engine, a controller."* Every kernel type, option, wire value,
and error class names the mechanism (`Harness`, `TurnRequest`, `TurnResult`, `TurnOutcome`,
`TurnOpening`, `RokeError`, `HarnessExecutable`, `delegate`, `harnessId`, producer kind `'turn'`),
never a single use case. Positioning and examples may name LLM agents as the leading example; kernel
types and wire values do not.

**Why.** Roke's contract is already decision-shaped (`Model` is `{ init, evolve, decide }`; the log
records actions and outcomes). Naming kernel primitives after one use case ("agent") mislabels rule
engines and controllers built on Roke and collides with a consumer's own `Agent` type.

**Rejected.**

- Keeping "agent" in kernel names (old identity: *"The durable execution kernel for agents that
  outlive their workers"*): a use case, not a mechanism, and collides with a consumer's own `Agent`.
- `HarnessError` or `TurnError` instead of `RokeError`: errors are minted in every module (`core`,
  `runtime`, `session`, `host`, `loop`, `harness`, `chat`), including where no harness or turn
  exists (`SESSION_FENCED`, `RECORD_TOO_DEEP`, `HOST_CLOSED`), and `core` naming a class after
  `harness` points the layering upward.
- Merging producer kind `'turn'` into `'harness'`: `'turn'` is per turn (the loop, orchestrator,
  compaction, every delegate's loop) and read by `rootExecutionIdOf`, `termination-tracker`,
  `host/channel.ts`, request-notice ownership and the conformance suites; `'harness'` is one
  execution spanning open → close. Merged, a harness lifecycle completion would read as a turn
  terminal and a plain harness failure would end a turn.
- `'loop'` as the producer kind: orchestrator and compaction producers belong to the turn, not the
  loop.
- "Child" for delegates: taken by child executions (`parentExecutionId`).

### The kernel owns what only the loop can see or enforce at the moment it matters

**Decision.** The kernel owns the stream, the scope, the bounds, the fold, and the seams they are
reached through, and nothing that decides what is allowed, what is said, or who may ask. The test
for any piece: can a consumer rebuild it from exported primitives and public seams with the same
guarantee? If yes, it is policy and leaves, and the seam it hooked into stays. If the guarantee
needs the loop's position to hold (a deadline on a parked model, a terminal held until the commit,
an interrupt that must cascade), it is mechanism and stays, exposed as a seam, never as an option
that branches a primitive.

**Why.** Axiom 1 says mechanism, not policy, but not how to tell them apart. Judging each piece
against the axiom alone let an action policy, a rate limiter, input framing and several loop
options into the kernel as defaults, each a flag that branched a primitive for one deployment.

**Rejected.** A kernel default for any of those with an opt-out: a default is a decision made for
the caller, and each one changed event timing or wrapped the loop for everyone. "No caller outside
the package uses it" as the test for what stays exported: axiom 8 needs the loop's own building
blocks public, so the test is whether a composition is built from it or a framework would build
with it.

### The kernel ships no strategy, policy, framing, limiter or memory API

**Decision.** Nothing compacts unless a strategy is configured; nothing frames a message unless a
hook does; admission is decided by whatever wraps `turn` or `send`; what to remember and when it
returns to context is a reducer and a `beforeModelCall` hook; what an action may do is a
`beforeActionExecution` verdict and a guard. Executables carry `labels`, one opaque string map the kernel
copies and never reads, and the loop dispatches an `executed` action to a configured reducer for
every action that settles. The kernel ships no model-facing executable.

**Why.** Which strategy runs, which content counts as outside, who is admitted, what is remembered
for whom, and which source may reach which sink at what volume are the consumer's choices; each
shipped in the kernel read as the kernel's. Moving them out proved axiom 8: they used a few
helpers, now copied beside them.

**Rejected.**

- A slot-level key/value memory outside the fold: state the fold cannot rebuild.
- A control-class tool dispatching reducer actions around the tool seams: a path no gate or audit
  could see.
- A built-in sliding window: it also holds every model call's start until the call commits.
- A slow-commit warning: "slow" is a deployment threshold, and it needed a field forwarded by three
  emitters and a latch an admission would trip and lose.
- Two named label fields and a dispatch only for labelled tools: one departing policy's vocabulary
  in kernel types, and a reducer should not have to label a tool to be told it ran.
- A per-tool `willSuspend` seam as the policy boundary: it cannot deny; the boundary is
  `beforeActionExecution`.
- Framing tool `transientData`: trusted by provenance.
- Wrapping the principal's own message in delimiters, or stripping invisible Unicode: labelling
  cannot change authorship; it degraded a model and added a forgeable envelope, and the strip
  corrupted legitimate text.
- A kernel-authored reminder after the user's text: with the preamble it left the model nothing to
  act on.
- Skill-aware narrowing in the loop: the loop knew one extension's word (axiom 7);
  `beforeExecutableSelection` is the seam.

### Model adapters live beside the kernel, built on its seams

**Decision.** Provider adapters are not in the package. The chat module keeps `adaptModelStream`;
the package keeps the stream-event vocabulary a chat generator speaks, and `chatModel`'s source contract (`modelId` and
`streamChat`); requests, auth, error classification and a classifying `fetch` live in an adapter.
`CONTEXT_OVERFLOW` stays in `core` as the word compaction responds to; mapping a provider's error
to it moves with the adapters.

**Why.** Wire formats change on the providers' schedule, and axiom 7 keeps a vendor out of the
kernel's vocabulary. Retryability is the producer's knowledge: an adapter classifies a network
failure at the fetch boundary from structured fields.

**Rejected.** Adapters as a module of the package: every consumer pays for three wire formats, one
entry point from `core`. Retry decided inside the kernel by matching error messages and class
names: it guessed what only the producer knows; a raw throw is `UNHANDLED` and not retried.
Copying a server's own idempotency annotation into `idempotent`: a claim a server makes about
itself is not a license to re-run its side effects. Exporting the HTTP status predicate behind
`MODEL_REQUEST_FAILED` for producers to share: which statuses retry is each producer's call, in an
integration's vocabulary, and a producer that accepts the kernel's statuses raises that code with
`details.status`.

### One start and one end per execution is part of the stream axiom

**Decision.** Axiom 2 carries the rule that composing executions (retrying, replaying,
multiplexing) shows a consumer one start and one end per logical execution, with discarded
attempts invisible, and its test asks it. The axiom that stood alone for this rule is gone, and the
axiom after it (the kernel checks its own records, not its callers) is now 10.

**Why.** The rule was the stream's own promise (one result per unit of work) applied to the cases
where more than one attempt exists; the cases that cite it (retry, a guard firing on a terminal, a
pause replayed by a retry, a compaction overflow attempt) are all the stream axiom's failure, and
"ends once" was already said in axioms 2, 3 and the records axiom, which made four statements of
it. Its test failed the same way as axiom 2's, so it asked no separate question.

**Rejected.** Leaving it as its own axiom: the list stays eleven long for a rule no judgement call
is made against apart from the stream's. Leaving the number vacant: the list would read 1 to 9
and 11. The old text: "Composition never changes what a consumer sees of one execution.
Retrying, replaying or multiplexing an execution still shows one start and one end for it.
Attempts that didn't count stay invisible. **Test:** Can a consumer see more than one start or
end, or events from a discarded attempt, for one logical execution?" Archived specs citing "axiom
10" or "axioms 2 and 10" keep their numbers; they describe the list as it stood.

### The non-goals name what a narrow framework refuses, not that it is one

**Decision.** Roke is a framework kept deliberately narrow, and its non-goals say what it will not
widen into: integrations (directly or through a dependency), decisions made for the caller by
default, authentication and authorization of callers, coordination of workers, and a promise of
exactly-once effects. A dependency serves the kernel's own mechanism and never supplies a
capability a consumer would reach for.

**Why.** The first non-goal said Roke is not a framework, which it is; what it refuses is breadth.
The other refusals were rejected again and again across the log (a default is a decision made for
the caller; the kernel holds no evidence for who is calling; the ring and the lease are the
consumer's transport; an unknown outcome is surfaced, never re-run) without a statement that
carried them.

**Rejected.** "Not a framework or SDK" as the identity: it described what consumers build, not what
the kernel refuses. Naming the one dependency the package has in the non-goal: it would turn
today's state into a rule.

## The log and the fold

### State is one incremental fold, and the resident cursor is that fold

**Decision.** There is one fold, in the runtime, and it is incremental: one function folds one
record, a record it refuses throws and leaves the fold as it was, and the whole-spine checks run
once after a read. The resident cursor is that fold plus staging fields, and every record the
writer stages is folded before it joins the stage. Every observable the
cursor answers equals a refold of the store at the same head, and a cursor forgets exactly what a
fold from its floor never reads. The cursor cache is a bounded LRU: dropping one costs a read,
never correctness. A turn holds its session by value through its open, never by id.

**Why.** A hand-written cursor beside the fold is two folds that must agree, and they drifted: a
ledger rule and an intent rule each differed, and a record was staged that the next hydrate
refused. With one step a cursor and a refold differ only in their input. A resident shortcut that
remembered more than the fold was a durability claim a restart broke.

**Rejected.** Refolding the store after every save to check the cursor: a round trip and a full read
per turn for an invariant a conformance suite proves once. Refusing a bad spine op as the caller's
mistake with the writer's own liveness check: the second piece of paired code; the writer refuses
with the fold's error. A longer resident settlement window than the fold's: a knob nothing reads.
Finding a turn's cursor by id after the open: eviction pulled it from under a hydrating turn.
Removing the resident-cursor bound: it brings back the unbounded map a bare harness needs bounded.
The log refusing a turn for load: load shedding is admission policy and the host's (`maxInFlight`).

### Axiom 5's fold calls neither a model nor an executable

**Decision.** Axiom 5 reads: "all state (the transcript, control state, what a consumer shows) is a
deterministic projection of them, rebuilt without calling a model or an executable." Its test is
unchanged.

**Why.** The kernel calls what an action names an executable and no longer calls it a tool (the
vocabulary entry), and the axiom said the fold calls no tool: the one place the constitution still
used a chat API's word for the work a rebuild must not redo. A rule judge's pager or a sensor
model's valve is the same case, and "tool" there read as a chat agent's alone.

**Rejected.** Keeping the old text, "rebuilt without calling a model or a tool": the axioms speak
the kernel's vocabulary (axiom 7), and the rest of the kernel no longer says tool.

### The log records what happened, not how one process ran it

**Decision.** A fact is a record when recovery reads it; everything else is an event. Durable:
requests, the spine's entries, action intents, pauses and resume claims, the retention floor, branch
origins and provenance. Ephemeral: execution ids and their tree, scopes nothing recovers from,
outcomes of processes that are not model calls or actions, waits, hook results. A scope is durable
exactly when something can recover from it, which is the delegate branch and nothing else. An
`execution.started` carries data, never machinery.

**Why.** The execution tree is how one process made things happen; replaying it needs deterministic
re-execution of the model and the tools, and persisting it without replaying carries ids no fold
reads. One small record set is what lets recovery without re-running, fork by copy, prune and
fencing all hold.

**Rejected.** A persisted task graph with owners, checkpoints and waits: its fold depends on task
state and its storage is one process's; durable tasks are a store over the change feed, not new
record kinds. A loop start event carrying the model, the registry and the writer: held by every
subscriber and impossible to post to a worker.

### A spine entry is a fact labelled by the party that knew it

**Decision.** Four entry kinds: an `opening` (a turn's, a steer's or a resume's words; a steer and
a resume are each marked on the record, `steer: true` or `resume: true`, never both, so which kind
an opening is is never read from what it follows), a `decision` (the model's, with `op` explicit
as `act` or `finish`), an `answer` (one per action: the action's id, its `status`, the value the
tool returned as `output`, and `cut` when a bound changed it; an answer the kernel authors is an
error whose output is `{ code, message }`) and a `summary` (a compaction's insert: a `body` that
is the model's; the chat model keeps the side, the blocks and its strategy's metadata there).
A decision records `op`, its actions (`id`, `name`, `input`), a finish's `text` and `structured`,
and a `body` that is the model's. The chat model keeps its layout there (thinking, an act's words,
provider bags, refs into the actions and into the finish's `text`), and records none for a reply
that is one text block or only calls. Every entry is one shape, frozen shallow as it is folded, and
it and its reading fill one allocation class. A chat message is not on it: the chat model projects an entry to a message on first read
and keeps it as the entry's reading, a place the fold installs before the freeze and the entry's
first reader keeps, so the message is the same object for as long as the entry is resident.
Fold rules are per record, at stage and at read, under one corruption code. An action with no id
gets one where the decision meets the spine, before the record; recovery, pause and resume read
only the recorded id.

**Why.** Reading facts back out of message shapes took three two-encoding checks and a shape rule
every reader had to agree on, and a non-chat model had to build a chat message and mint ids to be
recorded. The layout's only reader was chat, and it put thinking and text blocks in the kernel's
record. A message built in the fold was paid for by every model and read by one. A result stored as text
made every model that is not a chat model parse it back.

**Rejected.** Recording `structured` beside the words it was read from: it doubled a structured
answer past the record cap; only a wordless finish records it. A deep freeze: a tool's schema parse
writes into its own input, and frozen arrays cost measurably more heap per turn than frozen objects,
so arrays are readonly by type only. A provider's cache directive on content blocks: an adapter's
concern; every block carries an opaque `provider` bag instead. Moving the spine to the chat module
because only chat reads it: the spine is the kernel's record of actions and outcomes, which recovery
reads and any model may decide on. Inferring a resume's words from an opening that follows an
answer: a turn that ends on an answer (a guard's termination, a cancel or a deadline during tools)
leaves the next request in the same shape, and a resume of a pause that left no answer leaves its
words in a request's. One field naming the opening's kind in place of the two marks: it renames
`steer` everywhere for what one schema rule buys. A chat message built on every entry as it is
folded: a chat type on the kernel's record, and a cost for models that never read it. A property on
the entry for a model to fill: it changes the entry's keys and unfreezes it. A `WeakMap` keyed by
the entry: a table bucket per entry (+7% on probe M) and a hash per read. Chat adding its own private
field to the frozen entry: engines are set to refuse a new private field on a non-extensible object.
Reusing the last turn's model state: `init` takes the request, and a subset projection still needs
the message by entry. Saving chat's messages as model state: state is rebuilt through `evolve`. A
`tool_result` block as the answer's record: a chat provider's wire shape in the log. A dropped
output recorded as an error: the tool succeeded, and a model told it failed may repeat a side
effect. Clipping serialized JSON: a clipped JSON string is not a value. A `side` and content
blocks on the summary record: a non-chat compaction had to invent a side, and the kernel froze,
measured and indexed words it does not own. The kernel testing a value's
structure for chat blocks: a discriminant, `chatContent`, tags it. Refusing what `JSON.stringify`
converts (a `NaN`, a class instance): it fails calls that succeeded. Keeping `layout` as kernel
vocabulary: its only reader is chat. A finish's words in both `text` and the layout: it doubles the
answer against the record cap. One text block type told from a ref by its fields: structural, not a
discriminant. A check in the kernel that a layout names each action once: the kernel does not read
the layout, and chat's reading sends every action once whatever it holds. A seventeenth field on the
entry: the entry and its reading fill one allocation class, and one more costs every folded entry 32
bytes.

### A request is a record, and a settlement is written in the turn's commit

**Decision.** Admission, attempts, halts and settlement are `request` records. The host writes the
admission before `send` acknowledges; the pipeline writes the settlement in the transaction that
commits the turn's `state`. A request continues the exchange an earlier run committed whenever the
live spine holds its opening tagged with the id. Settled ids whose records are pruned move into a
bounded ledger on the `state` record, the latest record's and no older one's. A settlement stores
what a retry hands back; the reading session stamps its own id. A settlement always fits its record:
the log stores the largest copy the boundary accepts, dropping `structured`, then the action log,
then halving the text, and `trimmed` names what went. Abandonment is bounded: a request re-attempted
after process deaths settles `REQUEST_ABANDONED` at `maxAttempts`, and a failing delegation provider
settles the request failed rather than running it with no metadata.

**Why.** A request a session accepted is session state the fold must rebuild. A settlement written
after the commit could be lost between the two and the drain would run a committed turn again. A
failure the caller saw is settled as final; re-running it behind their back is a decision.

**Rejected.**

- A per-slot requests table: cheaper, but state the fold would not rebuild, with its own feed kind,
  retention and crash rows.
- Idempotency by id with no durable mailbox: a client that got `send` back and lost the process lost
  its request with no way to tell.
- Gating the continue rule on an attempt count: the opening already says it, and a bare harness
  behind a redelivering queue has no count.
- Results in the ledger: ids are kilobytes, results are transcripts' tails.
- A configurable or larger settled-ids ledger: it rides every `state` record for the rest of a
  compacting session's life; a longer retry horizon deduplicates in front of `send`.
- Raising the record cap for settlements, or storing the result beside the record: the cap is what
  keeps a record within a remote store's item limit, and a retry needs only the outcome and the head
  of the answer.
- Storing the original error code in the settlement: what a retry's caller acts on is the outcome
  and the reason, which the settlement holds.
- A fork re-running the source's pending requests: an admission names the session it was addressed
  to and the fold ignores one addressed elsewhere; a copied settlement stays settled.
- A kernel credential store for replays: the caller persists a `delegation` the kernel copies and
  never reads; request `metadata` is never persisted.

### The retention floor is the fold's, and keeping records below it is a store option

**Decision.** A `state` record carries the fold's floor, the oldest record a live entry was created
by, and the committing transaction prunes below it. The floor is held down by live entries, pending
admissions, and a foreign admission whose attempt is still in range, so a cold fold and the resident
cursor agree. A store may keep records below the floor, in which case the prune is skipped whole:
records, text rows and feed changes stay together. A fork below a pruning store's floor is refused;
below a keeping store's it folds from the first record and raises its own floor.

**Why.** Hydrate reads from the floor, so records below it only grew the file. Retention is what a
store keeps, and the log never reads the option. The prune's effects belong together: a text row
lives exactly as long as its record, and a `gap` would tell a cursor records are gone that are not.

**Rejected.** Retention on the host policy (it owns no records) or per session (nothing asks). An
archive moving pruned records to blobs: a second format and read path. An `inspect(from)`: a fork at
`from` is the one way to replay from a seq. A summarizing strategy that adds a pair after the old
ones: the first pair pins the floor forever, so the spine holds at most one, carried forward.
Treating an orphan attempt as pruned whenever the floor is above the first record: the fold would
stop catching a lost admission for the session's own requests. Rewriting admissions at fork time:
the store copies facts verbatim. Refusing a fork point that lands on a resume claim: the consumer's
choice, and the window exists with no claim at all.

### Records land at named flush points; the loop names the moment, the log decides the commit

**Decision.** Every flush names its moment (`intent`, `batch-start`, `result`, `batch-settled`,
`commit`) and decides nothing. The log's commit policy decides: `step` commits every flush; `turn`
commits the intent before an unsafe body and the terminal commit, staging the rest, with an optional
checkpoint every n rounds. Admission before the caller is told, the intent before an unsafe body,
and the terminal commit atomic with the settlement hold under both. A taken steer is staged, not
committed at its boundary. A record staged and lost in a crash was never observable as durable. A
save refused part way drops the session's cursor, so the rows staged before the refusal cannot ride
the next flush and commit half a turn.

**Why.** The store may be remote, where every flush as a commit is five or more round trips a turn.
Three commit points are safety; the rest buy continuity a local store gets for a millisecond and a
remote one may decline. A result flushes alone when a side effect already happened while a sibling
may run for a long time. It stages in its own source before the ordered merge can block it.
Events and hooks still arrive in proposal order. Each hook sees the counters at its own settlement.

**Rejected.**

- One mode for everyone: a local store losing continuity, or a pluggable store unusable over a
  network.
- Store-declared durability: the store knows the cost, not the intent.
- Choosing the default by sniffing the store kind: no sniffing; a store other than SQLite still
  defaults to `step`, correct and slower, and the docs tell a remote-store deployment to set `turn`.
- Acknowledging before durable: every flush guarantee becomes false.
- Flush as a consumer callback, or a separate checkpoint store: policy in a callback, or a second
  source of truth.
- A local write-ahead cache of a remote store: a second log with no truth after node loss.
- Merging a turn's flush-point appends into fewer commits: each carries recovery semantics.
- Dropping the batch-settled flush under `step`: it is the only flush carrying a batch's last
  result.
- A commit per steer boundary: the admission is already durable, and a steer is absorbed iff its
  tagged opening committed.

### A record is strict at write, schema-checked at read, and never migrated

**Decision.** The write boundary enforces depth, size, no own `__proto__` key and no unknown key on
a record or its envelope. A read is the version check and the schema, nothing else; inside a
content block an unknown key is stripped. A model field (an answer's `output`, an opening's
`input`, a decision's `body`) is JSON by the serializer at write and by the parse a read starts
from; the schema holds its place and does not walk it. A decision's `body` is taken to its record
form where the decision is resolved, so `evolve` reads the same value live and on refold. A slot
file at another schema version is refused with an error that says to delete it. Both versions stay at 1 while nothing is released: shapes change in
place and local databases are deleted.

**Why.** Shape rules are properties of the bytes a conforming writer produces once; a second full
traversal per row was the largest cost of a cold hydrate. The schema stays because a stale database
can be told from a current one only by its shape. Migration steps read only by tests that fabricate
old files are weight a kernel with no consumers should not carry.

**Rejected.** A trust flag skipping validation for rows this kernel wrote: a modal flag in a
primitive, and the file is hand-editable. Keeping unknown message keys: they reach providers past
any redactor. A version bump per change: churn that protects no one until the first consumer, when a
migration path is added as an operation on the log. The per-node JSON schema on a model field: a
second traversal of what the serializer proved, on every write and every cold read.

## The loop and the model

### A model makes one decision from a state the loop folds from a seed

**Decision.** A model is `{ init, evolve, decide }`, with optional `compact`, `identity` and a
`metadata` schema. `init` sees the turn's request and nothing else; `evolve` folds one spine entry;
`decide` is a process whose terminal carries the `Decision`. The model never holds the state and
never acts. The loop seeds the state, folds every entry into it at turn start and after a
compaction, folds each entry live as it is recorded, carries out each decision and asks again. A
harness gives the loop a store, tools and hooks, and the result is an agent, the thing that acts:
"harness" is the kernel's noun, and an agent is a composition, not a kernel concept. The conformance
suite asserts the state folded live equals the state rebuilt from the final spine. The loop's own
reducer state is `sessionState`. A reduced answer carries the resulting state in its record,
outside the model's spine, so every commit that saves the answer also saves its effect on guards
and hooks. The loop stages the answer with the checkpoint before installing the reduction.
Otherwise a refused checkpoint would also break the final save of the known answer. The
turn's `state` keeps the last accepted checkpoint through compaction. The pin is the open's: a turn opens
under `model.identity`, `'none'` being a pin too, a session is pinned at its first `state` record,
and a mismatch fails `MODEL_MISMATCH` before anything is claimed.

**Why.** Two folds, one the model wrote over the start's messages and one the loop drove, had to
agree and did not: a counter folded results twice, a judge read its input from the request's text
and judged nothing on a resume. A model classifying messages by role was the loop's job done in
every model.

**Rejected.** A kernel-built view per call holding every input any model might read: every model
call O(session) for every model. The `Decision` on the fold event: a rebuild has only entries, and
live must equal replay. A `decide` interface beside `Model`: it forwards two rows through a second
name. Versioning a model per session beyond its `identity` pin: records are facts and the projection
is the model's own. The identity pin as a log option: a bound delegate runs its branch on its
parent's log and would write and check the parent's identity. Replaying a reducer from answers
after a crash would lose the input a wrapper actually ran and the original size of a clipped
output. Waiting until turn end to save it loses a committed answer's effect on a quota.

### A model call is a process, and every model has one path into the slot

**Decision.** The model slot is a process over the kernel's own ask, with a typed output: a
phantom type on the terminal its own `execution.completed` carries. A chat generator enters through
chat's `adaptModelStream`; everything else through `asModel`, an async generator that yields only
identity-free notes and returns the `Decision`. The constructor is the sole emitter of the start and
the terminal and checks the abort between yields. Usage from a non-chat model is a note the
constructor consumes and places on the terminal's metadata, totalled per call.

**Why.** Tools, delegates, hooks and the loop were processes and a model call was not; it existed
only to be adapted into the stream the retry and wrappers already worked on. A model must not be
able to forge its own outcome.

**Rejected.** A typed return value instead of the phantom: a process may be wrapped, retried, held
or forged, so the loop takes a result only from the terminal on the stream. Usage on the `Decision`:
provider accounting is not a fact the model's state folds. A `{ decision, usage }` return: it breaks
every author and wraps a model that calls no provider. A usage total in a closure made once: a model
is shared by concurrent turns and by a parent and its children. Widening the generic note so any
process reports usage: a non-model process cannot, and the token budget counts model producers only.
`asModel` taking a promise-returning function: a generator mirrors the chat path, streams notes
while it works, and lets the abort be checked between yields.

### The vocabulary is act or finish; a model adds data, never behaviour

**Decision.** A decision is `act` or `finish`. An action is what the model decided; an execution is
what the kernel ran, which it may reject, gate or suspend. What an action names is an executable:
the harness registers executables, a model is handed their specs, and the kernel runs the one an
action names. The kernel does not call it a tool; that is what a chat model calls an executable
when it shows one to a provider. `partial` is the model's own envelope for
a finish that stopped short, never a kernel bound: a kernel bound that stops a model ends the call
interrupted. `stopReason` is one of three kernel values for every model and absent when the final
call gave no decision; a provider's value rides `detail`. `detail` and per-decision `body` are
the model's, carried and validated by the kernel and read by nothing in it. The loop stamps every
event of a model call with producer kind `model` and its parent; what kind of model it is shows in
the producer's id and name, and who serves it in the producer's optional `provider`, an opaque
string the model's source names and the kernel never reads.

**Why.** The slot had assumed a chat LLM: a rules-based model had to dig its input out of the
first user message, label itself and answer with a provider stop reason. A bound that keys on a
self-label trusts the bounded work, and a retry keyed on kind took a nested call's terminal as its
own. One model id is served by several providers and one agent mixes them, so who serves a call is
its own fact; on the producer it is on the start, every note and the failed terminal too, at no
cost per event, since a call's events share one producer. A rule or a sensor judge names a pager
or a valve, and a registry called `tools` told its author the loop expected a chat API.

**Rejected.** A model-level suspend: no call to resume through and a new pause variant; suspension
is an executable's effect. A default stop reason for a call that never decided: a claim of a decision that
never happened. `detail` copied into the spine as metadata: present for some decisions and not
others, two sources that disagree by model kind. A `finish.outcome` for a model that cannot go on:
it returns a non-retryable failed terminal instead. Rejecting consecutive `user` messages: providers
join same-role turns, and the loop sends that shape on every turn with an output schema. The
provider on the completed terminal's metadata: the failed terminal carries no metadata. The provider
parsed from the model id or the producer id: one model id is served by two providers, and a parsed
string is structural sniffing. A labels bag on the producer: a discriminant by convention.
`tools` for the registry, with the hooks and codes named after it: a chat API's word on every
non-chat model's ask, events and records. `handlers`: the value is an `Executable` already, and the
loop itself is one, so the registry would have two nouns or a primitive would take a name that fits
only its registered use.

### A hook and an executable hand a model data on one channel, and the kernel speaks no prompt text

**Decision.** `beforeModelCall` may return `data`, and an executable may declare `transientData`:
values appended into the ask's one `data` list, an executable's first (for the call after it
succeeds, that call alone), then each registration's, never recorded and never read by the kernel.
A model narrows them by its own discriminant. The ask carries no message: chat's are values it tags, `chatContext` for
what sits where `contextPlacement` says and `chatGuidance` for what stays at the tail of one call,
and it sends nothing it did not tag. `chatModel` requires a `system`, sent as given; the one
kernel-authored text is `systemPrompt(text)`'s execution-environment preamble, which an exported
pure function puts before the caller's text, as given, and which grows only by an entry here.
The opening is the request's input as sent. Under an `outputSchema` the loop validates a
finish's `structured` and nothing else: an invalid finish is not recorded, the event reports it, the
next ask carries `validation`, and the loop asks again under its iteration bound; the chat
composition adds the schema instruction and the retry text to the call it sends, and an answer's
`cut` as a note beside the output, and fills `structured` from the words.

**Why.** A non-chat model had its input serialized into a user message and parsed back out by
prefix. The words a model sees are the model's or the consumer's; a required `system` makes every
`chatModel({...})` say which it is. With `guidance` and `context` typed as messages, the ask, the
hook result and every tool carried a chat type, so `core` held the block and message types for a
loop that never read them. One chat model now narrows; when the rejection of a wider `context` was
written, several would each have had to.

**Rejected.** `guidance` and `context` as typed message lists on the ask beside `data`, with
`context` on the hook result and `transientMessages` on a tool (the old shape): three channels, two
of them one model's, and the reason `Message` lived in `core`. Widening `context` to `unknown[]`
(once rejected because every chat model would narrow what was typed messages; reversed: there is
one chat model, and it narrows one list). `data` from a tool, by widening tool `transientMessages`
(once rejected because nothing needed data from a tool; reversed: the one channel carries it, and
the chat model's tool guidance is a value it tags). One chat tag for both: chat places hook context
and tool guidance differently, and the kernel does not say which source a value came from. A
`source` on each value: a kernel field only chat reads. Merging data by key: a collision policy for
values the kernel does not read. A type parameter tying a hook's data to a model's: hooks and models
are configured apart. A `system?` beside a `prompt` option, or `system?` meaning none: two ways to
set one thing, and a provider contract change for a caller that does not exist. The schema
instruction and retry text as runtime messages kept out of the record by the loop, which then
extracted the JSON: the chat model adds them and fills `structured`; the kernel writes no prompt
text. `systemPrompt({ identity, instructions, sections })`, each part in a tag named for it: three
ways to say tagged text, none of which the kernel reads, and tag names are the consumer's prompt
structure.

### Hooks read the live spine through one read-only view, and every hook runs under the turn's scope

**Decision.** A hook context carries `spine`, the session's entries, behind one read-only proxy
built once per loop run; nothing copies the spine for a hook. Every hook runs through one
per-registration runner under one `TurnScope` (execution, session, owner, agent, metadata, signal);
a throw or timeout is a `HookError` its caller reads, and a call's result is read only from its
wrapped terminal event. `afterTurn` runs as its own execution after the terminal under a hold the
turns scope owns, so a forced close or a stop reaches it, and nothing starts under a scope already
interrupted. Hook counters are the loop's state when the hook is called. Request `metadata` reaches
every hook and tool through that scope, and a resumed turn sees only its own request's. `eachEvent`
is no exception: it is told, beside each event, a scope with the same session, owner, agent,
execution and metadata the phase's other hooks are told, built once per turn, so its `executionId` is the turn's root in the loop and the afterTurn execution's
own in the afterTurn phase. Under a delegate the parent's listener is told the parent's scope, as
the parent's stream stamps the parent's session id; the delegate's own listener runs under the
branch's. A turn settled before its loop starts (paused, cancelled before start, answered earlier)
builds no hooks, so no `eachEvent` sees it.

**Why.** A deep-cloned, deep-frozen transcript per hook context was the last per-call cost that
grew with the session, and the one place the kernel spoke `Message` about its own log. The old
per-hook merge rules were hidden and inconsistent, and
redaction after emission cannot be exactly once: the raw value was already on the stream. An
observer registers once and is fed every concurrent session's events through one function;
without the scope beside each event, any "current session" it kept was a race between turns.

**Rejected.** A transform hook rewriting a result after the fact: the stream operators inside
`aroundModelCall` and `aroundActionCall` are where a rewrite is also what is persisted and sent. A
hook reading the user from request metadata: caller-supplied. A fire-and-forget `afterTurn`: a
detached run can be lost; it is ordered before the session's next turn and bounded. An `afterTurn`
that changes session state: the fold changes through a reducer during the turn; `afterTurn` feeds
projections outside the log. Starting an `afterTurn` under an aborted signal only to fail it: a hook
that never ran shows nothing. `afterIteration` or `continueLoop` hooks, and persistent hook
injection: whether to continue is the model's act-or-finish, and what a hook adds to a call is that
call's. The session id on every event's head: the turn stream and the host already stamp it at the
boundary, every consumer would pay for it on the hottest path, and under a delegate it would
contradict the parent's stamp. A per-turn listener factory: a second registration form for the
job the scope already does, with a failure rule of its own. `host.subscribe` as the observer seam:
lossy under backpressure by design, host-only, and it carries no owner, agent or metadata.
Learning the scope from an early hook such as `beforeModelCall`: it rebuilds what the pipeline
already holds, the root's `started` precedes every hook, and a turn with no model call never says.
`eachEvent` told the turn's root id during the afterTurn phase: a hook is told its phase's scope,
and the root is the `parentExecutionId` on afterTurn's `started`.

### A turn is one stream whose terminal follows the commit, and leaving it never throws

**Decision.** `turn` and `resume` return a streaming turn whose `result` is the last fold of its
events; no promise form ships. A turn that cannot open or commit resolves failed instead of
rejecting, and a consumer that leaves the stream gets a resolved `return()` with the failure on
`result` alone. The root terminal is held until the session is saved. Every event a turn's own
machinery emits runs under the turn's execution id and carries the turn's parent, so the root of a
stream is its first turn-kind event and inside a delegate every turn-kind event has a parent. A
compaction's outcome is a discriminant on one progress shape, and a decline is an event. The loop
owns a model call's start input: a content-free summary it sets, replacing whatever the process
put there; `aroundModelCall` sees the input. A tool call's start and both of its terminals carry
its `actionId`, given once for all three, whichever layer builds the terminal.

**Why.** Execution is a stream ending in one result, and a second form reporting the same failure
by throwing was a second way to run a turn with a fold that had drifted. A terminal on the stream
means the turn is durable. A parentless event inside a child made a consumer show the child's
text as the parent's answer. A terminal is the fact that a call ended, so it names the call: a
transport that resumes a stream after a cut may never see the start, and without the id on the
terminal it drops the tool result.

**Rejected.** Joining a tool call's terminal to its call through the start's execution id alone:
the join breaks where the start is not in hand. The `actionId` on partial and progress events:
neither is a terminal, and it would put a branch on the hot path. A top-level id on a suspension:
one pause can hold several calls, and its details already name each. A layer stamping the id on
terminals: it owns no decision and misses the repairs a guard makes. Token occupancy on a
compaction event: "after" is unknown until the next call reports; entry counts are cheap and true.
A layer stamping a parent on a foreign event: it owns no decision, and the source knows its
parent. A clone of the model's input on every start behind a flag: an O(history) copy held by every
buffer, with two defaults.
Rethrowing a close failure from `return()`: a consumer closing in `finally` would have its own
error replaced.

### A failure on the turn's own execution is the turn's failure, retryable or not

**Decision.** The result fold counts an `execution.failed` on the turn's root execution as the
turn's failure whatever its `retryable` flag says. A refused commit or a busy session ends the turn
failed, with a retryable error the caller can act on.

**Why.** A failure is an outcome, and the result is the fold of the stream: a stream that ends
failed cannot fold to success. Nothing retryable reaches the root except failures that end the
turn, because the loop retries a model call as a child and the fold is scoped to the root.

**Rejected.** Skipping retryable failures when classifying a turn's end: it let a turn whose last
event was a refused commit fold to success with no error. A second guard to exclude a child's
retry: root scoping already does it, and a layer that owns no decision adds nothing.

### The turn's answer is an incremental fold the kernel owns

**Decision.** One fold, `createTurnAnswer`, holds the rule for which model calls in a turn's
stream are the turn's own: those one parent hop below the turn's root. Fed each event, it returns
the answer delta the event carries (text or thinking) and whether the event is the turn's own. The
result fold is built on it, and a consumer that renders the answer as it streams feeds it the
events it already iterates.

**Why.** The rule for which text is the answer is the kernel's, and it has changed with the
identity boundary. An incremental fold exposes the kernel's answer, not the rule, so the scoping
can change and consumers do not move.

**Rejected.** Exporting a predicate such as "is this a turn model event": every consumer would
track the root and call it right, and the next one would write its own copy of the rule. A second
stream of answer deltas on the turn: a turn's events have one consumer, and the answer should come
from the pass that consumer is already making.

### One identity boundary, in the kernel, for every child

**Decision.** The kernel's envelope applies one rule to every event a child yields: an event
claiming a forbidden id (the loop's or an ancestor's) ends the body with a failed terminal and is
not delivered; a forwarded event parented on the owner's parent is moved under the owner; the
owner's own events carry the owner's kind and parent. Model calls, tools, wrapper layers and a
compaction consultation all pass through it, so a wrapper cannot forge an event either.

**Why.** Identity is the same kind of fact as one-terminal-per-execution, and per-child-kind
enforcement left two kinds with weaker rules. One boundary is where a new child kind is policed
without anyone remembering to.

**Rejected.** Re-homing an event that speaks as the loop: it would end the turn or pass a locality
check; it fails the call loudly instead.

### A harness is opened, and it is the scope its turns run in

**Decision.** `openHarness` is the one constructor and it is async: it validates the config, opens
every extension in parallel under a bound, registers what they contribute (a contributed tool whose
name is taken is refused, never shadowed) and resolves already open. The harness is one lifecycle
execution whose root scope owns the turns' scope. `close()` drains the turns for a bound, interrupts
the rest, waits one more bound, then closes extensions in reverse order and the store, each bounded.
A sub-harness given as a tool runs under the caller's turn, never its own harness's turns. An
extension's `open` returns executables, at most one `on` registration and errors, and nothing else.
The registry refuses a tool with no description or no input schema at open, so a consumer's own
tool fails `openHarness` and a contributed one lands in the open's errors. A key the kernel does
not know is refused wherever config enters: the harness config, its `loopConfig` and that
config's groups, and every `on` (the harness's, an extension's, a request's, a delegate's bounds),
as is an extension contribution's own. Each is refused as its place fails: `openHarness` throws for
its own config, an extension fails to open with `VALIDATION_FAILED`, and a request's turn fails
before any model call. Each place's known keys are a set typed over its interface's keys, so a new
field does not compile until the set lists it.

**Why.** Recovery replays turns that call tools; a replay before a tool's connection is up records
the tool as failed, permanently. On the way out a draining turn must not call a tool whose
connection is gone. An unopened harness cannot exist because the factory returns only an open one.
A dropped key is a silent failure: a renamed field or a misspelt gate opens fine and runs an agent
with no tools or with a deny gate that never fires, and a type's excess-property check catches only
a fresh literal, not a config assembled by a spread or read from a file.

**Rejected.** Synchronous construction with a separate lifecycle owner: the order is a behaviour the
runtime depends on, so the kernel enforces it. A default in-memory log when no store is given: a
default is a decision made for the caller, and a service that forgot the option ran on a throwaway
log. Opening the store's slots at harness open: which slots a process owns is the host's knowledge.
A hand-rolled root scope: `lifecycle` already gives one start, one terminal and the repair of
executions that will not stop. Extensions contributing prompt fragments: `open` returns
executables, one `on` and errors until a second extension needs more. `recover` on the harness: a bare harness owes
nothing at boot; only the host writes admissions, and a tool call with an unknown outcome is settled
at the session's next turn. A hot `reload`: it rebuilt the agent synchronously, the construction
this ends. A map of retired names to their replacements, for a "renamed to" message: a
compatibility shim that grows with every rename, when the unknown-key rule already names the key
and the keys its place takes; a consumer that wants the hint keeps its own map. Dropping unknown
keys with a warning: the agent still runs without the gate.

## Actions, approval and recovery

### Recovery is at-most-once: an intent means a body may have started, and unknown is never re-run

**Decision.** Before any call not declared `idempotent`, an `action-intent` is flushed. A new turn on
a session with unanswered calls settles them in the loop before its own message is committed: a
call with no intent runs once through the live action path; a call under an intent is answered as
interrupted, outcome unknown, never re-run. `idempotent` defaults to off and is asserted by the
application that registers the executable, or nobody. A `defer` handoff writes an intent too: its body
runs before the pause is written. A never-started call on a gated executable is answered, not run: its
consent pause was never written. Recovery never pauses the turn.

**Why.** The kernel never guesses whether a mutating action ran. The model has the transcript, the
call and the interrupted result, and verifying, retrying or asking is a task decision. A visible
repeat costs a round trip; a silent double mutation costs whatever the executable does.

**Rejected.** A second re-run opt-in or anything read from the tool's metadata: `idempotent` is
the one field that already means it and is what keeps an intent from being written. Treating a
suspending call as never covered by an intent: true for an immediate pause, not a defer body.
Pausing during recovery: the turn's own message, already in the transcript, would sit after an
unanswered call. A reconciliation hook between hydration and the outcome-unknown answer: a tool
that can establish its effect by key is idempotent, and its body already does the lookup a hook
would, under the same bounds and `aroundActionCall`, so a hook is a second body only recovery reads
(axiom 9); evidence the kernel cannot check is not its record, and unknown stays unknown in the log
(axiom 5).

### An action phase answers every call it leaves open; it never rolls back

**Decision.** Every exit of the action phase that leaves calls without results answers them from one
`finally`: a call that may have started as interrupted, one that never started as "was not run", and
the commit carries them with the turn. A turn left by its consumer or aborted before it answered the
final decision's calls answers each at the commit and then appends its opening. The one decision
still dropped is one the writer refuses for size: never recorded, so removed. An output the writer
refuses for size is answered cut, on the writer's own refusal: a string keeps its head, any other
value is dropped whole, the status stands, the answer's `cut` records it and a warning shows it; the
writer stays strict. The record cap is the
durable log's: a loop with no session log cuts nothing.

**Why.** A decision the log already holds is a fact: answering it keeps what happened, where
cutting the transcript back hid a durable intent and possibly a side effect. A result is the
executable's and the action already ran; refusing it loses a fact, where an oversized decision is the
model's and was never recorded.

**Rejected.** A `catch` instead of a `finally`: a consumer leaving the stream tears the generator
down with `return()`, which runs no `catch`. Leaving a left turn's request pending: its opening
unrecorded is the same hole a turn later, and an opening before the answers splits the exchange. A
writer-side cut: no stream to show it on, and the hook and reducer would hold a different block than
the record. A pre-measure of the record in the executor: new work on every result, inexact where
the serializer is the one exact measure (the output's own bytes are measured once, for the result
bound and the reducer). An annotation written into the output in place of a `cut` field: prose
inside a model's value, which a model that reads values cannot tell from content. Cutting a resume's `answers` or
a failed defer handoff's results: input at a boundary fails fast, and an oversized one is a tool's
defect.

### A reviewer's answer is a decision the claim records, and one pause holds the batch's gated calls

**Decision.** The harness `approval` returns `allow`, `deny`, `edit` (an input the call runs with)
or `respond` (words that answer the call; no body runs). The pause claim, the one record a resume
writes before anything runs, carries one decision per gated call, and one function says what a
decision becomes, live and in recovery. Every call in a batch whose verdict is "pause" is gated by
one pause, the ungated siblings run in the turn that pauses, and on resume the approver is asked
once per gated call. A stacked approval asks innermost first, an edit replaces the input for the
parts after it, and each part that has not allowed the input that will run is asked once more;
anything but `allow` then denies. The tool's own `suspend.approved` stays a boolean, asked after the
harness decides. A pause claim is atomic, so of two concurrent resumes one runs the gated tool, and
the fold refuses a pause beside any other unanswered call.

**Why.** A boolean had nowhere to put an edit or an answer, and a claim recording only who resumed
lost the approval on a crash between claim and body. N gated calls cost N round trips, and every
ungated sibling was failed and re-issued by a model that may not re-issue it the same way.

**Rejected.**

- `respond` as a second `defer`: `defer` is the author's handoff, running the body first; `respond`
  is the reviewer's answer at a gate the author did not choose.
- A per-tool allowed-decisions table: the app's policy.
- Either fixed stack order without a re-ask: one side rewrites what the other approved.
- One shared decision function for the gate's verdict and the resume's call decision: they answer
  different questions over different inputs.
- Running the ungated siblings on resume: it needs a fold state for calls unanswered but ungated,
  and would run them under the resumer's identity.
- A batch of `defer` pauses: the handoff is the pause and its result the payload.
- A failed approver read as a refusal: a bug must never read as a person's decision.
- Telling an approver-failed denial from a reviewer's by object identity: structural sniffing; the
  hook call's own `failed` discriminant already exists at the boundary.
- Guessing a resume rule for a pause with no gated call: it is refused as corrupt, not guessed at.

### The schema is the floor, the gate rules on the proposal, and `ran` says what a layer changed

**Decision.** `beforeActionExecution` and a resume's approval rule on the model's input or a
reviewer's edit. An `aroundActionCall` layer sits at the gate's trust level and may transform the
input it hands on; the gate is not asked again. The schema is the floor: a changed input is parsed
as a fresh call's is, and one the schema refuses ends the call failed under its own execution id,
body never called. The outcome and the reducer's action carry `ran.input` only when a layer changed
the input; `input` stays the proposal the gate saw.

**Why.** The schema is promised on every input a body runs, and the approver's edit path enforced
it while this path did not: a gate approved X, the body ran Y, and only one event said Y.

**Rejected.** Re-running the gate inside the layer: a pause cannot happen mid-call and it would
rerun per retry. Forbidding input changes in a layer: it breaks documented redaction. An
always-present parsed input on the outcome: a doubled clone on the hot path for a field most hooks
never read. Re-measuring `inputBytes` on what ran: a field whose meaning flips with another's
presence is two contracts under one name. `ran` as a session-record field: no fold reads an
`executed` action, and what ran is already durable in the stream and the reducer's state. A deep
compare to catch in-place mutation: a per-call cost for a misuse nothing invites.

### Delegates are branches in the parent's log

**Decision.** A delegate run as an executable opens a branch in the parent's log and slot under an id that
is a digest of the parent's call (session, intent seq, call id), runs inline, and pauses with the
branch id in its state. A branch is a session whose metadata names its origin; listings hide
delegate branches and show forks; delete cascades through delegate branches and stops at forks.
Recovery answers an outcome-unknown delegate call with what the branch's log says it did and runs
nothing. An executable learns which intent declared it through its own execution context, not inherited by
its children. `asExecutable` evicts the branch's cursor when its run ends. Unbound, or run outside a
session, it runs on a throwaway log and says so with `branch ephemeral`.

**Why.** A child on an in-memory log had real side effects and no record. Lineage is identity: no
turn produces it and the fold never rebuilt who owns a session.

**Rejected.**

- A `branch` record: it sits after a fork's copied history where the floor prunes or must pin it,
  and listing needs an indexed read over origins anyway.
- A random branch id: the digest makes opening idempotent and ties "branch may exist" to "intent is
  durable".
- A deterministic id for a fork: forking one point twice is two conversations.
- The log on the execution context: a session type in `core`.
- Running a child on its own harness's log: branches would land in a default in-memory log; every
  `asExecutable` binds to the root's log.
- Passing the intent seq to a tool through a global map or a wrapper around every tool: it is set on
  the tool's own execution context.
- Leaving a branch's cursor resident for the host to evict: the host never learns a branch id, so
  nothing would bound it.
- Recomputing a paused call's branch id in recovery: a re-entry writes a new intent; the parent's
  anchor and `actionId` find the one branch.
- Answering a recovered delegate call as success when the branch completed: the parent's call never
  settled, and whether the child's last text is the answer is the model's decision.
- Stripping a delegate's own `eachEvent` and middleware to avoid a double count: a delegate must
  work as configured; one handler registered on both is the consumer's double count.
- A tool conformance suite for the resumed-call contract (a tool works from its suspension state,
  never from memory of the earlier run): one consumer.
- Branch compaction: the invariants are fixed (a branch id is final, the parent's fold never depends
  on the branch, summarizing is a parent-side spine operation, the row outlives the records, delete
  is the only removal), the hook point is `branches` and `delete`, and no kernel option exists.

## Requests, steering and cancellation

### The inbox is the one mailbox, and a running turn reads steers at its boundary

**Decision.** A request is admitted as `queue` or `steer`. The loop takes steers from a
`SteeringSource` read at the top of every iteration, after compaction and before the model call,
one tagged opening per steer in admission order. The source is built over the open session's
cursor, so an admission is visible without a store call, and a steer is absorbed iff its tagged
opening committed. A batch that has not started when a steer is pending is skipped whole before its
intent: every call gets a synthesized error result naming the steers. There is no user-sent
interrupt that suspends the turn at a boundary the kernel picks: a user steers, or stops and sends.

**Why.** Whether a steer was absorbed is a fact the log decides; an in-memory index of the inbox is
state the facts cannot rebuild. A user who sees the model about to do the wrong thing should not
pay for the side effect. Skipped before the intent, a crash loses the decision and its answers
together; after, recovery would say a skipped call "may have run". An interrupt's promise, "stop
at a clean point", is not one a user can act on from outside, and each shape was a third way to do
what two existing ones do.

**Rejected.** A push design where the host's chain fed the loop and marked jobs taken in memory. A
count of pending steers as `pending()`: it stays above zero once one is taken and the skip would
skip every later batch. Cutting a batch after some calls started: every plan's stream is created
together, so inside a batch there is no "not started". Skipping a seeded or recovered call for a
steer: a committed decision owes them.

### Turn input is a value the kernel does not read

**Decision.** What a turn, a steer or a resume opens with is one JSON value, `input`. The kernel
takes it to the JSON its record holds once, where the request is accepted, holds it to the record
cap, carries it in the stored request, the model's `TurnOpening` and the opening entry, and reads
none of it. A model may declare an `input` schema, checked where a request is accepted (a turn
before its session is opened, a host's `send` before admission, a steer included), so a malformed
value is refused before anything is recorded. It is a check: the value is recorded as sent. Words
and images are the chat model's reading of an input: a string is one text block, a value tagged by
`chatContent` is its blocks, anything else is its JSON. The turn's own opening is found by where it
sits in the log, past the last entry the spine held when the turn opened, never by its value.

**Why.** The loop runs any decision maker. A caller with a sensor reading had to serialize it into a
text block and the model parse it back, and every opening was held to chat's block schema whichever
model read it. An opaque value is the contract the kernel already keeps for a decision's `detail`
and a tool's output. The input is accepted strictly where nothing has run yet: a value recorded as
less than it was (a `NaN` as `null`, a `Map` as `{}`) is a lost request, so it is refused, where a
tool's return, after its side effect, is normalized leniently.

**Rejected.**

- Text and image blocks as the kernel's input type (`OpeningContent`, a string normalized to one
  text block where the request is admitted): a chat type on every model's record, and a round trip
  through text for any other model.
- A separate `content` field beside `input`: two ways to send input, and a rule for when both are
  set.
- The kernel sniffing a value for chat blocks: a structural test in place of a discriminant.
- The schema's output recorded in place of what was sent: a stored request is checked again when its
  turn runs, and a transform is not safe to apply twice.
- Finding the turn's own opening by comparing its value: two turns, or a turn and its steer, may
  send equal values.
- Checking a resume's opening against `input`: it holds what an approver or a budget resume sent,
  not a request, and refusing it would leave a pause unresolvable by the input the model expects.
- Audio and video as input blocks: no consumer yet; a tool result carries audio already.
- Media stored as a blob reference instead of in the record: storing an image twice, in the admitted
  request and the opening, is not yet proven too costly, and a reference adds a second store a
  recovery must reach.

### A stop is a record, and the canceller's claim is the cut

**Decision.** `stop` writes a `halt` request record on the session's intake chain; its seq is the
cut, covering every request admitted before it. The fold flags each covered pending request and
settles none: settlement stays exactly once, by whoever holds the claim (the running turn in its
commit, or the host for a flagged request it dequeues or recovers). A halt from another node reads
fresh and claims, so the owner's next commit is fenced; a fenced open never claims twice; a fenced
host leaves its request owed, and a host whose own stop reclaimed the session settles the turn it
reclaimed from. A halt for a request never admitted stages a settlement for it. A stop whose halt
cannot be written still aborts, holds the queue in this process, and says so. A scope's interruption
carries its whole classification, so the stop's reason reaches the interrupted turn's own
settlement. A halt covers requests, not the pause: a halted new request on a paused session ends
`CANCELLED` at its open and the pause stays for the resume that resolves it, and a cancelled resume
is refused before it claims, so an approved unsafe body never runs. A turn whose own request is
settled under it commits its entries and state with no settlement of its own, keeps no pause it
took, and ends with the settlement's error. Log order is the only order a restart can see: a send
issued before a stop but admitted after it runs.

**Why.** "These requests are cancelled" is control state and must be a projection of recorded
facts; an in-memory counter re-ran the stopped request after a crash. The canceller becomes the
owner by claiming, so the log reads "cancelled, then one settlement", never "then the cancelled
turn wrote more".

**Rejected.**

- A settlement per covered request from the canceller: cost grows with the mailbox against the
  record cap, and it races the running turn's commit.
- The halt as the settlement: the fold would invent a result and a turn that finished first would
  read as cancelled.
- A `through` field: every cut is its own seq.
- `close()` writing a halt: a close is about this process, not the session; held jobs end
  `HOST_CLOSED` and stay owed.
- Refusing a stop whose halt cannot be written: an agent unstoppable during a store outage.
- A tombstone set for unadmitted cancels: a new fold field, its own retention and a second refusal
  path, in effect a second ledger.
- Re-claiming on a fenced turn's save: it committed a failure settlement over the cancel.
- Refusing a no-epoch settlement when the halt's cursor is gone: the log cannot tell a lost halt
  cursor from a turn whose commit failed and dropped it.
- Changing the store contract so a cancel pre-empts a leasing store's claim: lateness up to the
  lease's TTL is accepted; a pre-empting claim waits for a conditional claim option.
- The fenced node publishing its own "request cancelled": learning why it was fenced costs a read,
  and its stream already says `SESSION_FENCED`.
- A code-only interruption: it dropped the reason at the moment it existed; keeping the arriving
  message everywhere instead would turn timeout text the model reads into `Execution cancelled
  (<CODE>)`.
- A flag on the classification saying an interruption's reason came from outside: it widens a core
  type to recover what the reason's own type already says.

### A settled request's calls are never run, and a resume owns the exchange it continues

**Decision.** A never-started call runs during recovery only while the request that owns it is live.
The owner is the resume whose claim is above the exchange's opening, else the request that opened
the exchange; the pause claim records who claimed and the fold keeps the latest claim. When the
owner is settled or flagged, the calls are answered "was not run again" and nothing runs. A resume
claims its pause before it compacts, after every fallible hydration step, and nothing is staged
before a claim: a fenced or lost claim consults no model and leaves nothing behind.

**Why.** An intent names only unsafe calls, so a cancelled turn's idempotent siblings read as never
started even when their bodies ran, and the next turn ran them again. The settlement, not the
intent, says whether anything is still owed. Inferring the owner from the inbox misread in both
directions.

**Rejected.** Clearing the claim on the next `state`, or carrying it in every one: several `state`
writes answer nothing and would erase it, and carrying it restates one fact for the life of the
session. `suspended` as the discriminant: treating a suspended owner as unknown reopens the double
run. Compacting before the claim and dropping the cursor on a failed claim: the model call a
strategy makes still happens, and a `discard()` seam for one caller owns no decision.

## Bounds

### What an agent may do is `Bounds`, and a delegate runs under its parent's merged with its own

**Decision.** `Bounds` is the loop config (approval included), the guards and the hooks. A merge
only narrows: numeric bounds take the minimum, an unset `retry` side means no retries while the
delays and jitter stay the child's, `countCacheTokens` is on if either side sets it, approvals
stack, guards concatenate, and each outer hook registration reaches the inner projected to its two
gating points, `beforeExecutableSelection` and `beforeActionExecution`. A delegate is bound at bind time to
its caller's bounds merged with its own and binds its children to the result. The merge is pure,
idempotent and absorbing. An extension's contributed registration joins the harness's `on` when it
opens, so it binds every delegate by the same projection.

**Why.** A child inherited one bound, time, through its scope, and read every other from its own
config; the parent's tree-wide guard caught a looser child only from outside by ending the whole
turn.

**Rejected.** "Minimum of the defined" for the hook timeout: a parent's bound would loosen a child
that left it unset, so an unset side counts as the default. Inheriting the observing hooks: they
shape or observe a call and are the harness's own; only the two gating points narrow. Splitting the
hook config into gating and observing halves: a second way to register a hook, for a projection the
merge makes itself. `middleware` in `Bounds`: it wraps a turn's stream, an extension seam, not a
bound. Matching an inherited gate by object identity: a re-merge would add it again. Merging per
call: nothing the merge reads varies per request. A `createAgent`/`bound` helper or an
`AgentDefinition` type: `openHarness` already says it, and a definition reused under several
residences has no reader until the first consumer; a deliberate extension point. Threading a `Scope`
through the execution context: the child's scope is already rooted under the parent's signal.
A union or pinned `beforeExecutableSelection`: registrations intersect so a hook
can only narrow what is visible; a union or a must-include pin lets one registration widen what
another, or a parent's bound, took away, which breaks "a delegate is never looser than its parent".
A consumer that needs a tool to stay visible after a skill call keeps it out of every other
registration's narrowing. A hook-contributing seam apart from `ExtensionContribution`, or an
`{ extension, on }` pair the consumer threads by hand: a tool source and its narrowing are one
value, and the pair's forgotten half failed silently. Inheriting a contribution's observing points:
the rule is per registration, not per author.

### Bounds degrade in layers: warn, then cap, then stop; and a cap a guard can express is a guard

**Decision.** Where a bound can be met softly the kernel warns and proceeds: a window estimate over
capacity emits one warning and sends the call as built; an oversized tool result is cut and warned;
a model retry warns. The hard stops exist beneath (overflow, one compaction-and-retry, failure; the
record cap; the iteration limit). A listener that stops pulling is fed the root lifecycle past its
cap for a bounded number of turns, then dropped with a notice. A cap a guard can express (tool
calls per turn, export volume, a tool's output-schema failure ending the turn) is a guard or a gate
hook outside the kernel, never a loop option. The pairing rests on one ordering: every call in a
batch is gated and its audit observed before any of them starts, so a guard that ends the turn on
an audit stops the batch. A guard's state is per level, so a delegate's call is bounded before it
starts only by what that level has seen.

**Why.** Which entries a call sends is the policy's decision and a bound does not choose; a trim is
a silent discard, and the estimate over-counts by design, so failing on it refuses calls the
provider takes. A guard is the existing way to stop a run on what its events show. A listener
nobody pulls grew without bound while the guarantee read "never lost".

**Rejected.** A second progress kind for the capacity warning: the warn family exists and a guard
can stop on its name. Keeping only a stalled listener's latest start-and-end pair: one turn's start
with another's end. A per-tool invocation cap on the loop: rebuilt as a gate that denies before the
call starts and a guard that ends the turn on that denial. One guard state shared across a run's
levels, or a delegate's lane held until its parent's level observes each event: either costs the
batch its concurrency to make a run-wide count exact before a child's call, which the root's own
calls already have.

### A model attempt commits on its first content event, one rule in the retry and the overflow net

**Decision.** The retry holds everything before an attempt's first content event, not only its
start; the overflow net uses the same predicate. A progress note is content when its details carry
the kernel's `content` mark, which a model's adapter sets. A retryable failure before content never commits;
other events before content are held and flushed ahead of the first content. A discarded attempt
yields nothing, progress included. A retry keys on the owning execution id, never on producer kind.
Each holds at most 1,000 events before content, counted; one more drops the held prefix unflushed,
closes the call and fails it with `MODEL_REQUEST_FAILED`, reason `held-prefix-limit`, never
retried. Either path then shows the call's start and that failure under the call's id, never the
held events: the retry builds a fresh start, since a call's result is read from its own terminal;
the net yields the held start, or builds one for a call that sent none.

**Why.** Committing on any event but the start made progress before a retryable failure
unretryable, and the chat composition carried a special case for its window events. With one
predicate the layers cannot disagree about when output reached the consumer. The call's timeout
does not bound the hold: it is optional, and a time limit does not cap how many events arrive
within it, so a model that sent notes before its content grew both buffers without bound (axiom
4). A held event is a start, a note or a warning, never a partial, so a count bounds its memory.
The net counts what the retry passes up, the retry's own warnings included, so with both on the
net's bound is 1,000 including those: a retried attempt that holds exactly the limit and then
commits fails the call. A known edge: an attempt that holds exactly the limit and then fails as a
context overflow overflows the net instead of being compacted.

**Rejected.** Flushing the held prefix on overflow: it shows an attempt that may be discarded. A
`Bounds` field or an option: a guard sees events only once they are yielded, held events never
are, and nothing would set it. A limit in bytes: a serialization of every held event. Keying on a
chat stream's `contentType`: a chat word in the retry.

## Compaction and the window

### Compaction is the model's; the kernel keeps the bound, the pin and the record

**Decision.** Whether and how to compact is the model's call over its own state: `Model.compact`
returns an operation over entry ids (entries dropped, summaries inserted before a live entry) or
declines. The kernel consults it at turn entry, on resume, before every model call and once on a
provider overflow, under the hook bound and a child identity; a throw, timeout or forged event
fails open with an event. It refuses before staging an op that drops a pinned entry, names a dead
id or splits an exchange, skipping with an event rather than failing the turn, composes the record
and re-seeds the model's state. Compaction decides what the log keeps; the window decides what one
call is sent of it; the projection, a pure function over what one call sends, decides how it is
shaped, and argument truncation is a projection. The chat model keeps the strategy contract over
messages, the derive to an op, the estimate and the occupancy; a strategy returns its messages and
nothing else.

**Why.** A strategy over chat messages and a token estimator were the chat model's vocabulary
inside the kernel, and a non-chat model had no way to compact. What no model can hold for itself
is the bound, the identity, the pin and the record. With the model's context and the session's
memory one array, "what to see now" and "what to remember" were one decision.

**Rejected.**

- A `shouldCompact` predicate plus a kernel occupancy gate: two owners for "when".
- An explicit `unchanged` result or a `droppedCount` beside the messages: derivable, and a second
  encoding can disagree.
- `compact` returning a bare message array: it leaves no room for a result field a strategy may
  later need on the record; the one-field object costs nothing.
- Strategies returning the op directly: two encodings, and entry ids on paths with no log.
- Entry ids carried on messages as a `metadata` overlay: `Message.metadata` is persisted.
- Inferring a replace by position and role: structural sniffing.
- A window policy that also rewrites: it fuses two decisions.
- Truncation as a compaction option: nothing is recorded.
- The writer truncating one oversized message during a compaction: it would rewrite content a
  strategy chose.
- A compaction failing the turn on record size: split under the cap, then skip with an event.
- An insert at the end of a live spine: after the calls a turn still owes.
- A fold that skips records a later compaction superseded: a strategy that keeps an old entry pins
  the floor there, an accepted cost pinned by a test.
- An untagged `{ side, blocks }` summary body: chat would tell its own summaries by shape; it tags
  them, and reads any other body as an input.

### The window is a query: the policy returns entries from the ask; the composition owns validity

**Decision.** A `WindowPolicy` is given the call's ask with the spine present, the execution context
and, under a capacity, a budget, and returns spine entries. The composition pins the final exchange
and the turn's opening with its steers, closes every selected call with its answer and every answer
with its call, adds the one standalone user-side entry a selected decision needs before it, and
projects through the chat fold. It never gives up and sends the whole spine. Search over the log is
an optional store capability, absent otherwise, with the text index written in the same transaction
as the records. The window runs inside the chat model's call, under the call's bound; a policy that
throws fails the call. The composition also lays the call out: the transcript, then the hook context
and the schema instruction, at the tail or right after the last user message holding text, by the
consumer's `contextPlacement`, then tool guidance and a retry's message at the tail. The default is
the tail; after the last user text, each call of a turn starts with the previous call's messages up
to its guidance and any retry, so a provider's prefix cache keeps hitting. A call with no such message is laid out at the tail and
says so in its prefix events. The loop hands over one list of data and places nothing; chat
tells its guidance from its context by tag.

**Why.** A policy reasoning about pairing, the live edge and provider ordering would be a second
copy of the kernel's protection logic in every consumer. A contract of ids accepted any string and
dropped a stale one silently; a hand-copied context subset drifted from the ask. On a spine the
fold accepted the missing user-side entry always exists, so an exhaustive test proves the
invariant where a per-call check could not trip.

**Rejected.** A fallback sending everything when a selection is invalid: it lost the policy's choice
and had no producer once the composition closed the gaps. Adding the nearest user-side entry of any
kind: an answer pulls its decision back to the turn's request. Always adding the request: after a
steer the steer is the user's latest words. An `entries` argument beside the ask: an aggregate
beside its own member. A search returning `[]` over a store without one: a promise nothing enforces.
Passing search input to the text index as query syntax: user input is never query syntax; it is
tokenized at the boundary into any-of terms. Embeddings in the kernel: a policy over a table a
consumer owns. Placing the context through `project`: it sees no ask, and widening it would make
every projection a layout. A layout function taking the parts and returning the messages: a seam no
one has asked for; two placements are a conditional. The loop placing messages: it would learn the
chat model's layout, and a model that is not a chat model has none. A memoized sanitized copy of the
context: nothing is sanitized, so a hook that returns the same content sends the same bytes. A
once-per-run lost-anchor signal: state across calls the chat model does not keep. Moving tool
guidance: it is one call's, so it would break the next call's prefix. The turn's start as the
default placement: it puts the context before the assistant's own earlier messages of the turn,
measured on one provider so far. Pinning a resume's words through the turn, as a steer is: words
sent with an answer would pin that answer's whole exchange in every call of the turn, and pinning
only the ones that follow no answer would read adjacency again; a policy selects them by their
mark.

### Token capacity is the chat model's option, counted by one estimator, warned on and never trimmed

**Decision.** `chatModel` takes a `capacity`, absolute input tokens for one call, legal only with a
window. One estimator per model counts the window's budget and compaction's occupancy; a call's
fixed parts are counted once per model and the window is handed plain numbers. The budget costs
pinned entries at zero. Occupancy is the anchor the last reported usage left plus what came after,
the anchor holding the transcript's share alone.

**Why.** Tokens are the chat model's vocabulary; a counter or triage model has none, so a kernel
field would carry a number one model reads. Two estimators could disagree and a consumer with a
tokenizer would set it twice. An estimate counting only the messages read the transcript smaller
than the provider did at every turn's first consult.

**Rejected.** `capacity` without a window: a field nothing reads, and O(transcript) per call on a
path that hands a reference. Counting `listedTools` into a call's cost: it would shrink every
consumer's window for one provider feature; a source that sends the full list sizes `capacity` for
it. The budget as a field on the window's ask: the ask is the kernel's by
name, and a chat-computed field would build an ask per call. `remaining: Infinity` with no capacity:
a value for no reader. Handing the policy the pin set: its only use is not paying for it. Per-call
costing held in the chat model's closure: one chat model serves every session of a harness or host,
so it is keyed by the transcript state. Giving the compaction ask the call's tools for an exact
first estimate: it reorders the loop and widens a kernel type for one model.

## Durability and stores

### Facts are the storage seam: a store moves strings and interprets no fact

**Decision.** `RecordStore` is the contract under a session: create, metadata, branches, list,
title, delete; read from the floor; an all-or-nothing `append` with the expected head and the floor
as metadata; fork; pending sessions; optional search, release and close. A row is
`{ seq, kind, stored }`, the validated serialized record. `SessionLog` keeps everything the kernel
owns over any store, and a memory store and the SQLite store both run one conformance suite. A
store without multi-row transactions commits by a conditional put per row keyed by epoch and seq,
then one compare-and-set of the head that also records the committing epoch, so a read serves each
seq under the epoch whose commit covered it. A row's searchable text is the model's: `Model.index`
names the words an entry is found by, called once as the entry is recorded over a store that
offers search and stored under the entry's id and kind; a model without it indexes nothing. The
index is written with the record and never rebuilt.

**Why.** The cycle is facts recorded, state folded, a bounded projection shown to the model. A
store whose API is "give me the messages" or "save this state" is a snapshot store, and recovery
cannot tell from one which tool calls started. A store indexes strings and cannot know which
strings in a value are words, and neither can the kernel; only the model that reads the value can.

**Rejected.** The kernel owning the one store with no contract: right about keeping a turn's state
local, which now binds the shipped store rather than the contract. A store parsing records for the
floor: the floor is metadata. A compare-and-set on `(epoch, head)` alone for the row-put recipe: a
read must pick among rows at one seq under several epochs, and newest is wrong. Streaming an image
into the byte sink: a contract change left until an object store needs multipart uploads. The
kernel indexing an entry's chat text, or every string leaf of a value: chat's words in the kernel,
and base64 media and field noise in the index. A default that indexes string inputs and outputs: a
guess for one value shape. The index on the log's options: one log holds sessions of several
models, a parent's and its delegates'. Re-indexing on a fold: the index is the store's, written
with the record, and a rule a model changes without changing its identity applies to later entries
only. A chat role on indexed text: the entry's kind is the kernel's label.

### Ownership is an epoch: a claim at open, a fence on every append, and no lease in the kernel

**Decision.** A writer claims a session under a strictly increasing epoch, every append carries it,
and an append under a superseded epoch fails `SESSION_FENCED`, writes nothing, and so does every
later one; the head check stays a separate conflict. The open claims once per turn before any work,
and a claim whose head differs from the cursor's drops the cursor and reads again. A write outside
an open rides the cursor's epoch and claims only when fenced or cold; one claim-and-reread runs at a
time per session, and a claim made outside an open is released once its write is done. A leasing
store may refuse a claim with `SESSION_BUSY`, which the turn ends as a failed, retryable result. No
TTL, renewal or heartbeat: safety is the kernel's, liveness the store's. One open per session per
log: a second open of a session this log already holds is refused `SESSION_BUSY` before anything is
claimed, since its writer would interleave with the first's.

**Why.** A head check alone misses a stale owner whose head still matches: it appends after a
takeover and its side effects go unnoticed. A lazy claim at a cursor's first flush let a stale
cursor run a turn's model calls before its first append failed.

**Rejected.**

- The conditional append as the whole fence.
- A lease keyed to its holder so one log re-enters its own: a contract change that still holds the
  lease to TTL for a second log on the same store.
- Holding an attempt's claim through the turn's open, so a losing claimant writes no attempt record:
  a log change; the extra attempt is counted by `maxAttempts`.
- Rethrowing a failed release after the write committed: a retry would read `SESSION_NOT_PAUSED`;
  the lease lapses at the store's TTL.
- Claiming back on a held cursor after a fence: it fences the node that legitimately took the
  session.
- Holding the per-session claim section through the append: it owns no decision; a later claim
  queues behind or ahead of the earlier flush and both orders land.
- A bounded retry in the log for a transient failure on a held cursor: the store's refusals there
  are exhaustive and none is transient; an error the kernel cannot classify is the store's to retry.
- A turn whose append failed rebuilding its cursor and appending again: it cannot know the store's
  head, so the retry fails again as a write conflict naming a writer that may not exist.
- Mutual exclusion from the fence: two nodes receiving turns for one session take it from each other
  turn by turn; routing is the deployment's.
- A kernel-timed `recover()`: the cadence is the deployment's.
- A `lapse()` hook on the conformance suite's factory, or a lease-aware option, so a leasing store
  can run it: the suite frees each claim it takes with `release`, which the fence already allows (an
  append under the latest epoch commits without its lease); a hook is a second way to free a lease.
- A retry in the log for a write conflict after a claim: it can only come from a store violating its
  contract.

### The shipped log is one local file per slot, imaged whole to a byte sink

**Decision.** The SQLite store keeps every conversation of an owner in the owner's slot file, and a
turn reads and writes the local file. Beneath it the one pluggable surface is `Blobs`: put with a
compare-and-swap tag, get, list, delete. A slot is imaged whole to an immutable key and one pointer
per slot is swapped onto it; the host images on an interval, the store skips a slot whose head has
not moved, and the copy runs on a worker thread over its own read-only connection. A blob tag is an
opaque version, never a content hash; the main thread never hashes or writes an image. Every write
that changes what an image would hold bumps the head. Images are pruned, never rewritten.

**Why.** A sink that takes whole files cannot be on the turn path, and a turn costs microseconds
before the model is called because no network call sits between it and its state. An image named
by what it holds is never overwritten, and which is current is one compare-and-swap. A synchronous
copy or hash froze every streaming session.

**Rejected.**

- A pluggable store as the only abstraction with no local default: a consumer could put a network
  call between a turn and its state.
- A content hash as the tag: an object store's etag is not one, so the collision check refused every
  honest retry; bytes are compared on the rare retry.
- A store scheduling its own imaging: a second way to image beside the host's close.
- Imaging on the idle sweeper's tick: the sweeper does not run at all when idle eviction is off, so
  sharing it needs due-since bookkeeping a dedicated interval does not.
- A pointer read per unchanged slot per tick: many sink reads a minute to learn nothing.
- Joining concurrent image calls instead of chaining them: an erase's image must follow its delete,
  and two images of one slot at once lose the pointer swap to each other.
- A manifest, a lease or a list beside the images and the pointer, or the slot count in a manifest:
  the images plus one compare-and-swap are the whole protocol, and a slot file describes itself so
  an image restores anywhere.
- A lock file making the directory sink's compare-and-swap safe across processes: stale-lock
  handling for a single-node sink; cross-process safety is a `Blobs` over a conditional-write store.
- Refusing turns on a slot claimed elsewhere by reading the pointer at cold open: a blob read on the
  turn path.

### A slot copy has a lineage, a restore starts a new one, and the epoch fences records in the file

**Decision.** A slot file draws a random lineage when first opened; the pointer records the
lineage of the copy that wrote it; an image fences the handle when the pointer names another
lineage. A restore draws a new lineage and records its source and the head restored at, so it may
image over the pointer it came from and no other. Every write through a slot handle opens a
`BEGIN IMMEDIATE` transaction—taking the WAL write lock before reading—so a contended write waits
on `busy_timeout` and reads the fresh epoch inside its transaction; a newer epoch fences the
handle, while read-only snapshots (`changes`) stay deferred (`BEGIN`) and take no write lock. A
released slot's epoch takes the lease's floor. Slot facts are events the host republishes. Every
slot connection, read-only ones and the image worker's included, waits up to 250 ms on another
process's lock before failing.

**Why.** Epochs are counted per file, so two copies created on two disks both claimed epoch 1 and
each image replaced the other's history silently. A restore keeping its source's lineage could not
be told from the source, and two restores imaged over each other. Between images a second process
on the same directory wrote freely and acknowledged turns vanished from the fold. With no wait, the
process that should win failed instead: a recovering host's open met the old process's lock and
failed `database is locked` before its claim could fence the other. With deferred write
transactions, a write that read the epoch before another process committed could not upgrade its
stale WAL snapshot and failed `SQLITE_BUSY_SNAPSHOT` at once without waiting on `busy_timeout`,
surfacing `database is locked` instead of finishing or fencing. Both drivers are synchronous, so
the wait blocks every session the process serves; 250 ms covers an open and a claim on a loaded
machine and keeps the stall short.

**Rejected.** A chain of ancestors: one parent link accepts the only safe cursors, and a cursor from
two restores back gets a conservative reset. A fence checked only against the pointer: it fenced
images, not records. Letting a delete through on a fenced handle: a delete that reports success
while the claimant keeps the data is an erasure failure. No busy timeout: the claimant, not the
loser, failed the turn. A multi-second timeout: it stalls every session the process serves. The
timeout as a `SqliteStoreOptions` field: no consumer needs another value. Deferred write
transactions that catch `SQLITE_BUSY` and re-read the epoch: they fail a writer that started before
a rival opened, cannot tell snapshot contention from an exhausted timeout when the rival did not
bump the epoch, and duplicate catch-and-recheck logic across every write path.

### Projections resume from the change feed, and the feed tells a consumer what it cannot show

**Decision.** A slot keeps one change row per committed write operation that bumps its head
(concurrent async writes on one slot may share a single WAL transaction via microtask group-commit,
each bumping the head once for its own strictly increasing position). A consumer reads
whole positions after a cursor of `(lineage, position, seq?)`, applies by `(sessionId, seq)`, and
keeps its own cursor; delivery is at least once. A prune leaves one `gap` per session at the
highest position it cut; a cursor past the head, from another lineage, or below the tombstone
watermark is a `reset`: discard everything projected from the slot and read from 0. Deleted-session
tombstones expire after a time window. A page has a record budget, and a change too large for it
is split at a seq boundary with the cursor resuming inside it. A stored row the read cannot parse
degrades to a gap and a slot event rather than refusing every read past it.

**Why.** `afterTurn` as the only post-commit path lost a turn for every projection on a crash
between terminal and hook. The kernel keeps no consumer cursors, so a time window is the only
bound it can enforce on tombstones. A stored row is the kernel's own data: inside the kernel the
rule is degrade and report, and only a boundary fails fast.

**Rejected.**

- A stamp on the records table: a delete removes every row a stamp could sit on.
- Folded views instead of records: a second versioned contract.
- The change feed in the store contract: another store may serve a `changes()` of the same shape
  over the same types; no feed enters the contract.
- Commit order across sessions in the store contract: every store would pay outbox work for a reader
  the contract does not have.
- A second counter for feed positions: the head already counts exactly the write operations that
  change what a slot holds, and names images.
- A slot watermark for a prune: it rebuilds every session for one chatty one, while a tombstone's
  expiry must be slot-wide because nothing names the session any more.
- Opaque or keyed tombstones instead of expiry: consumers key by the full id, a key holder still
  learns it, and the table still grows without limit.
- Purging tombstones only through an explicit erase: every ordinary delete would keep the id
  forever.
- A position window for tombstones instead of a time window: erasure duties and consumer downtime
  are stated in time, and a position window keeps an id for months on a quiet slot and minutes on a
  busy one.
- The page budget as an option: nothing in the kernel reads it differently; it can be added later
  without a cursor change.
- A bare `position` beside an optional `seq`, or returning the position before a split: a consumer
  persists half a cursor and silently skips, or forever rereads, a split change.
- Writing a fork as many rows to avoid splitting a change: it breaks "a position holds one records
  change" and does nothing for positions already written.
- A new `Change` kind for a degraded row: `gap` plus the slot event already say it.
- A `deleted` change for an unreadable row: it tells a consumer to erase on corrupt data.

### An unknown session id is refused everywhere, and erasure is one call that resets the slot

**Decision.** A turn naming a session id the log does not hold fails `SESSION_NOT_FOUND` through
the same open a resume uses; only a turn with no id creates. Erasing an owner is one store
transaction in the owner's slot that deletes every row naming the owner, writes no tombstone, purges
every tombstone in the slot, advances the head once and raises the watermark to it, then images and
prunes every older image.

**Why.** Ids are the server's: a caller-chosen id that does not exist is never right. An erasure
cannot name its subject, so the signal is slot-wide, and `reset` already means "read from 0".

**Rejected.** Falling through to a create on an unknown id. A documented multi-step erasure run by
hand. A tombstone column on the conversation row beside the feed's tombstone: two encodings of one
fact.

## The host

### The host serves one harness's sessions; an actor is a promise chain, and a turn never rejects

**Decision.** An actor per session is a promise-chain tail, a last-active time and the controller of
the in-flight turn; serial order per session is the chain, and eviction is dropping the entry
because the state is in the log. `send` returns the events and the result folded from them; every
turn ends as one start and one terminal and a failed result whatever went wrong, and a throw after
the terminal is a progress event. Listeners are bounded and never stall the turn; the replay ring is
for a reconnecting client. `maxReplayEvents` bounds the latest turn's retained events per session
and can disable replay without affecting live delivery. A channel recreated after an eviction continues the host's
sequence on this process, so a cursor from before it sits below the new channel's first event and
resets. Host signals are events on the session's channel. What a subscriber missed, and why its
stream ended or never began, are typed host notices (`StreamNotice`, `isStreamNotice`):
`events dropped`, `ring reset`, `subscription dropped`, `subscription refused`. Every event of a
turn names the turn's root execution (`rootExecutionId`) and a host-scope notice names none, so a
subscriber that resumes mid-turn, past the root's start, tells the root's answer from a delegate's
with no state. The channel names every request it admits, starts and settles (`RequestNotice`,
`isRequestNotice`): `request admitted` with its `deliver`, `request started` from the host
immediately before each turn's root start, naming the turn's `executionId` and, for a replay, what
it runs without, and `request settled` from whoever wrote the settlement, the turn's commit for each
request it settled or the host for one it wrote. So one `subscribe` stream folds, as a delta over
the log a subscriber seeds from `log.requests` and reseeds after `ring reset`, `events dropped`, a
fence or a release. That fold is the package's (`seedRequestView`, `foldRequestView` in
`roke/host`): one status per request under a `kind`, every notice a rule keyed by the notice table
so a notice added without one does not compile, the reseed triggers one rule, and the notices exist
for that projection. A stop then a send is serial on the chain. A stop on a session that owes
nothing resolves `idle`. `recover()` reports a session it cannot read as failed and keeps scanning.
Each scan reads up to four slots concurrently so a cold start bounds simultaneous image restores
independently of the number of turns the host can run.

**Why.** The host is kernel: what owns the harness and the log on one process. A caller has one
path to handle and a subscriber sees one lifecycle shape for every turn. A committed turn's
settlement is written in its commit, so without the commit's own notice the normal path said
nothing a one-stream subscriber could tie to a request; each notice comes from the layer that alone
knows the fact.

**Rejected.** An actor as a loop with a restart: a restart is the next `send`. Refusing a send after
a stop: the rule is one turn at a time per session, and the client has the stop's result. A silent
empty replay when the ring cannot serve `after`: `ring reset` is emitted, because silence looked
like nothing was missed. Serializing every event to enforce a byte cap would invoke consumer
getters or `toJSON` during delivery, and serialized size cannot measure shared heap objects.
An event type of its own for a gap: `execution.progress` with a typed
message already carries it (axiom 9), as it does a request notice. Stream notices in
`RequestNoticeDetails`: delivery facts the host alone produces, with no request rule. A per-channel
token on the cursor, so a cursor from before a restart or from another worker resets too: deferred
until a consumer reconnects across workers or restarts and needs it. A client-side check of the
first replayed event: not a documented contract, and every client would have to know it. Awaiting an
abandoned source's `return()`: it queues behind the parked pull and holds the close bound hostage. A
separate package: the pipeline's result fold exported for one consumer. Fan-out or replay across
workers: the ring is in-process by design, and a broker is the consumer's transport. A root id or
depth on `ProducerRef` for the turn's root: a core change every producer pays for a host problem.
Replaying from the turn's first event and hiding what the cursor covers: more replay, and it fails
once the ring has reset. The channel putting the turn's `request started` ahead of a mid-turn
replay: an event at or below `after`, against the cursor rule. A host getter for the running root:
it races the stream. A request id on the turn's root start and terminal: core, the runtime lifecycle
and every synthetic start for a subset of the facts, with absorbed steers still unnamed. A list of
settled ids on `session committed`: a second way to learn a settlement beside `request settled`. A
replay-only notice beside `request started`: two notices saying one attempt is about to run. Ids on
`inbox recovered`: at boot no channel exists to receive it, and the owed set is the log's to answer.
Request notices reserved in the channel: up to two per admitted request a turn, past the two a turn
the reservation is for, when `events dropped` already tells the subscriber to reseed. A host map
from execution to request for `subscribe` to answer: state the facts do not rebuild. Publishing
`request settled earlier` on the channel: a duplicate send changes nothing in the session. A status
string per request: a consumer parses it and a kind added later breaks nothing at compile time.
Cancelled and abandoned as kinds of their own: the log holds a settlement with an outcome, and the
host's cancel and abandon notices follow it, or a write failure that leaves the request owed, so a
kind would say what the facts do not; the why is the stored result's error.

### The host runs over any store; slot ownership is one optional capability, released per slot

**Decision.** `createHost` takes an agent over any store satisfying the contract. Slot ownership is
one optional grouped member (routing, slot events, the boot scan by slot, closing a slot, imaging),
present whole or absent; `release(slot)` and `recover({ slots })` exist over a slot-owning store and
nowhere else. Without it: one virtual slot, the contract's pending scan at boot, no imager.
`release(slot)` drains and interrupts the slot's turns as a close does, under the agent's close
bound, then images and closes the handle; a released slot stays released for the host's life. A
restored slot is imaged as soon as the host claims it, which fences a restarted old owner. A
`SESSION_BUSY` at a replay's attempt write or at a turn's open evicts the actor as a fence does and
settles nothing: the request is the other host's. The host parses no session id. A conformance suite
pins the store-agnostic guarantees. With no fork point given, the host forks through the latest
turn-end `state`, skipping every claim's `state`, and never waits for or fences the source's turn; a
fork owes nothing of the source's.

**Why.** The host's job needs the contract and three slot features; a SQLite narrowing meant only
the shipped store could be hosted. Moving a slot otherwise meant restarting its worker. A claim's
`state` carries the source's claim and would settle its paused calls as not run.

**Rejected.**

- Six optional members: partial combinations mean nothing.
- A `kind` discriminant on the store: a capability is the absent member, checked once at a boundary.
- A forwarding object for the SQLite store's ownership: a layer that owns no decision.
- A dedicated released-slot code: two more "owed, not settled" branches where a fence code already
  says it.
- A `SLOT_FENCED` code for a session call: the host never imports the store module, and the store
  itself already speaks `SESSION_FENCED` for a session on a slot another owner holds.
- The release's drain bound as a host-policy field: it is the agent's close timeout, so a release
  and a close drain alike.
- An explicit `store.open(slot, epoch)`: a second open path racing the lazy one.
- Imaging after a restore inside the store: a blob put on a turn's path.
- Reopening a released slot (`host.acquire`): the seam if a deployment needs a move back without a
  restart; the store side already reopens on the next touch.
- `stats()` reporting the last `recover()`: nothing reads it.
- `Host.observe`: a second way to watch slot facts; recovery failures are returned to their callers.
- `HostStore.observe?`: a store's lease is its own; the host would only forward it.
- `ownerOf` answered from a resident cursor to shorten the cold scan: a log change, when a consumer
  measures it.
- Waiting on the actor to fork: a fork copies committed rows in one transaction.
- A default on the bare log's fork: no mailbox to define "now" against.
- Refusing a fork whose copy holds a request queued behind the source's running turn: the host would
  parse every record it copies; the fold ignores an admission addressed elsewhere.

## Identity and authorization

### The kernel vouches for its facts, not for its callers

**Decision.** No host or log call on a session names or checks a caller. The kernel keeps the
invariants between its own facts: `create` records the owner; the slot follows the owner; erasure
is by owner; a branch is minted under its parent's stored owner, and `asExecutable` refuses a resume
naming a branch whose owner is not the parent turn's; a replay runs as the stored owner. A turn's
`ownerId` is read only when it creates a session. `ownerOf(sessionId)` is the read a transport
authorizes with. Request `metadata` reaches every tool and delegate unchanged and is never
persisted; an actor a consumer wants on record goes in `delegation`, caller-asserted. This is
axiom 10.

**Why.** The kernel holds no evidence for who is calling, so its comparison can only restate the
transport's decision or fail open where the transport took none; a check that cannot fail closed
is not a guarantee, and documenting it as one is a bug from the other side.

**Rejected.** A required per-call `Caller` with a `trusted` arm: it names the actor at every call
and proves nothing; `trusted` was the admission that the check was optional. An optional `userId`
compared when present: fails open silently at every site that leaves it out. A principal-scoped
handle (`host.for(userId)`): one check the kernel still cannot verify, with the unscoped handle
needed beside it for every operator and replay path. A generated guest id: the kernel minting an
identity it cannot vouch for. A `subscribe` for an unknown id as a channel nobody publishes to: it
is refused with a notice, so `subscribe` and `send` agree. `subscribe` returning a promise of the
iterable: a refusal becomes a rejection and the attach moves after the check, so a subscriber no
longer counts from when it subscribed; the stream already reports a subscription's fate.

### A session id names its slot and nothing of its user

**Decision.** A session id is `<slot>.<random>`: the slot, derived from the owner so a router reads
placement off the id with no lookup, then a wide random part (a digest of the parent's call for a
branch). A session the caller names with a handle is `<slot>.<digest of the owner and the
handle>`, still placed by the owner and still minted by the log, so the same owner and handle reach
one session and a deleted one is reborn under the same id. A session id is routing, not a
credential.

**Why.** An unsalted hash of the user id in the id linked a user's sessions to each other and, given
a candidate, to that user, and survived in every image after a delete. Nothing read it: placement
reads the slot, listing reads the owner column, ownership is the stored owner. A handle's digest
confirms a candidate (owner, handle) pair, which the caller chose to make nameable, and links
nothing across sessions, unlike the owner hash it replaced.

**Rejected.** A keyed hash in its place: a part nothing reads plus a secret every router and store
must share. Ownership read off the id: a hash proves nothing and the host parses no id. A raw
caller-chosen id: its slot would not follow the owner, erasure would miss it, and refusing another
owner's id is a check on the caller. A stored handle column with a lookup: a second index and a
first-turn race the primary key already settles. A tombstone so a deleted handle gets a new id: two
encodings of one fact, and the id is the thread's. `harnessId` in the digest: one thread is one
session, and which agent serves it is the server's choice, so a contradiction is refused rather
than split.

## Public surface and packaging

### One package, every module its own entry point, barrels are the surface, ESM only

**Decision.** One package with seven modules (`core`, `runtime`, `loop`, `chat`, `session`,
`harness`, `host`), each a subpath export; the root exports all but `host`. A module's barrel is its
public surface: a name stays when a module outside its own imports it or a consumer use is
documented, and there is no internal import path beside it. ESM and declarations only. The shipped
conformance suites take the test runner as an argument and assert with the platform's assertion
module; the build refuses a shipped file that imports a runner or a fixture. Every store-contract
code is defined in `CoreErrors`, and a core code reaches a client as its own phrase unless the error
carries one. A schema or helper one module imports from another is therefore public by that fact,
not as an extension point, and is promised no further.

**Why.** Three workspace packages existed so a consumer could swap the session provider; with the
store decided, one package cannot drift from itself. A second path for "internal but shared" is a
seam the public surface lacks. The suites are consumer code the kernel ships, so a store author on
another runtime must run them. A code defined in the store module forced a copy in the host.

**Rejected.**

- A `primitives` grouping of `core` and `runtime`: a name with no module.
- A CommonJS build: doubled surface for a shape no intended consumer uses.
- Shipping fixtures: every helper a maintenance commitment.
- A `skip` in the suite: a case that does not apply is not registered.
- Exporting a type guard the kernel never calls so a type could stay wrong: a runtime function with
  no caller.
- A one-member union, or an alias that only forwards another type's member: a name that forwards; it
  comes with the second member.
- A `RecordStoreErrors` beside `CoreErrors`: it breaks the one exactness test.
- A dedicated code for a reused tool-use id: a code for one of three sibling refusals splits the
  class; it is a `details.reason`.
- Stamping the client phrase in each guard: every future one must remember.

### Primitives never import compositions, and nothing happens at import

**Decision.** `core`, `runtime` and `loop` never value-import `chat`, `session`, `host` or
`harness`; `chat` is built on the primitives alone and nothing imports it but the root; `host`
reaches its store only through its store interface and never value-imports `session`. The
primitives also name no chat type, imported or declared. Lint and an isolation test enforce each
edge, the chat-type rule by reading the primitives' sources, and a fresh-process test on both runtimes asserts the loop runs
without evaluating storage. The log runs on both runtimes' SQLite, loaded on first open.

**Why.** A framework composing the loop with state it owns must import the loop without storage
loading. Importing the loop once evaluated the SQLite module through a barrel re-export. A chat
type in a primitive made the kernel's vocabulary one model's.

**Rejected.** One runtime's SQLite everywhere: under the other runtime its prepared statements cost
measurably more heap per open slot; the native driver on each keeps each runtime's numbers. Removing
type imports of `session`, `host` or `harness` across the boundary: erased, they evaluate nothing.

### The repository ships how-to examples on public dependencies

**Decision.** An example belongs in `examples/` if it shows a consumer how to do something in Roke
on public dependencies only.

**Why.** Every example in the repository should be runnable by anyone with public dependencies and
no private services.

**Rejected.** Shipping more than one model adapter: one shows the `ChatSource` seam, and each
further provider is maintenance the kernel repository does not need.

## Performance philosophy

### Nothing the loop builds per call grows with the session

**Decision.** The one O(N) step in a turn is the model state's rebuild, at turn start and after a
compaction. The loop appends to its spine and never edits it; under a session log that spine is
the writer, so nothing compares a transcript with the log. The spine holds the set of tool-use ids
a response is checked against; the unanswered-call verdict reads the final exchange only; a hook
reads the live entries through one view; the writer stages a record by folding it with no scan of
its own. A change that adds a per-call pass over the session is wrong whatever it saves.

**Why.** The log learned what happened by comparing two copies of it, so every change to how the
loop wrote meant a change to how the log guessed, and each fix made the guess cheaper without
removing it. A verdict that scanned the spine ran twice a turn and took a fifth of a turn's CPU on
a long session.

**Rejected.** A sync watermark making the compare incremental: cheaper, still a compare; removed
with the sync. A held-ids set on the cursor with mirror sites in every write path: a missed mirror
is a false accept the next hydrate refuses as corrupt. Passing the turn-entry fold into the loop
to save a second fold: the second fold does not show; kept for a measurement that asks.

### A perf guard pairs its samples, bounded between the loaded worst and the regression's best

**Decision.** A guard bounding a ratio of two timings takes the ratio within each round, both sides
back to back with the order alternating, and asserts the median of the paired ratios. Its bound
leaves headroom over the branch's worst run under load and sits under the broken property's best,
both measured, and its comment says how; each guard states what it cannot see. Perf tests run
alone, serially, last; a test whose bound is a ratio of timings belongs there whatever it is named.
A ratchet times turns on an old session against young ones and tightens only when a change removes
a whole-session pass, re-deriving its bound in that change with a counting guard that fails without
it.

**Why.** A load change between two separately sampled medians lands whole in their ratio; within a
round both sides see the same machine. A guard that flakes gets rerun until it passes, which is no
guard. Nothing else measured a whole turn as a session ages.

**Rejected.** A fixed wall-clock threshold: the ratio is the property. A committed point value times
a margin: the margin was spent by the time the test was read. A young side large enough to carry
per-entry cost: it hid the regressions the guard was written for. Setting the ratchet's bound at the
target ratio now: the kernel still makes whole-session passes a turn, so it tightens as each one
goes.

### The throughput number is per-process streaming capacity at a fixed count in flight

**Decision.** The throughput number is events per second with a fixed, large number of turns in
flight at real model pacing, the median of at least three interleaved pairs against a fixed
baseline. Turn throughput is a separate number, and an in-process runtime-comparison bench is never
set beside either.

**Why.** Two benches measured different things and differed several-fold. A throughput goal at one
concurrency was a statement about the workload: at fixed pacing the offered rate is set by
concurrency. A short-session probe alone misses a per-entry slope, so it is paired with a
session-age probe.

**Rejected.** A throughput goal stated at one concurrency: it describes the offered load, not the
kernel.

### A record stays on its leaf, and the commit count, not the page size, is the write lever

**Decision.** A slot file uses large pages, part of the slot schema and refused on mismatch, so a
typical tool result's record sits on its leaf instead of overflow pages scattered across a file
shared by every session in the slot. Concurrent async writes (`create`, `claim`, `append`) landing
on the same slot within a microtask share one WAL transaction (microtask group-commit), amortizing
dirty-page writes across concurrent turns while keeping every read, checkpoint, image, or close
linearizable by flushing pending ops synchronously first; a batch write failure rolls back and
replays each operation individually so one failure cannot roll back another session. A turn's own
flush points stay unchanged.

**Why.** A session's first read after its pages left the cache cost several times a warm one, and
smaller pages would be paid by every long session on every restart and failover. Under concurrent
turns on one slot, each individual `claim` or `append` otherwise wrote a full set of dirty 16 KB
WAL pages; microtask group-commit cuts concurrent WAL commit cost by several times without
weakening durability (no caller resolves until the shared transaction commits) or changing any flush
point.

**Rejected.** A rowid table with an index: interleaved sessions scatter. An intermediate page size:
the same overflow count as the small one. A separate table for large payloads: a second lookup for
what a page size does. A bigger cache or mmap alone: neither survives the OS evicting the file.
Staging text-index rows to the turn-end commit: text searchable only at the turn's end, deferred
until a consumer asks. A contract change to stop rewriting an activity index per commit: two pages
are not worth it. Timer-based write batching: adds latency to every single-turn write; microtask
batching adds zero timer delay.

### One waiter per execution, not per layer

**Decision.** A `run` races a pull against its scope only when nothing below it does. The kernel
brands the generator `lifecycle` returns with its own scope's signal, and a `run` whose scope
encloses that scope pulls with plain awaits; otherwise it keeps its waiter. The innermost `run`,
over the raw body, always keeps its waiter.

**Why.** Five layers each awaited the same scope chain per streamed token. The interrupt reaches
the inner waiter by the scope tree's cascade and the inner `run` drains within its budgets; the
outer waiter added only cost.

**Rejected.** A flag on `run` asserting trust: the caller would assert a fact the kernel can check.
Skipping the envelope for processes already enveloped: a brand on processes and moved identity
stamping for a marginal gain. An unbounded await between a brand and its inner `run`: it would
reopen an infinite park; there is one brand site. Clock-taking copies of primitives, or a clock
option on lifecycles, kept for tests: the one injection point is the root scope's clock, which every
scope opened under a caller's signal inherits.

### Hand-written iterators on the per-delta streaming path

**Decision.** Stream combinators and drivers on the per-delta hot path (`run`, `execute`,
`lifecycle`, `tap`, `takeUntil`, `retry`, `asProcess`, `createExecutable`, `model-call`,
`driveLoopStream`, `adaptModelStream`, `pipeline`, `invocation`, `channel`) are implemented as
hand-written `AsyncGenerator` iterators returning direct `.then()` chains rather than `async
function*` generators with `for await` / `yield*`. Each iterator implements `next()`, `return()`,
`throw()`, `[Symbol.asyncIterator]()`, and `[Symbol.asyncDispose]()`, memoizing cleanup so
re-entrant `return()` waits for inner finalizers.

**Why.** Every `async function*` layer adds a generator suspension, resume, and extra promise
allocations per streamed token. Across the 8+ layers between a model provider and a host subscriber,
those suspensions dominated CPU and heap under high concurrency; replacing them with direct
iterators cut `callModel` per-event overhead roughly 3x and doubled end-to-end streaming throughput
without changing any public contract or stream semantics.

**Rejected.** Collapsing kernel layers into one monolith: breaks composition and Axiom 8. Moving to
a push-only callback stream: abandons `AsyncIterable` backpressure and early-termination cleanup.
Leaving `async function*` on the hot path: leaves ~2x throughput and ~200 MB of heap on the table at
5,000 concurrent turns.