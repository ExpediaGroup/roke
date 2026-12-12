# Roke

**The durable execution kernel for decision loops that outlive their workers: an LLM agent, a rule engine, a controller.**

## What it guarantees, what you choose

A session's continuity lives in its log, not in process memory. Roke splits a decision loop in two: the
execution, which the kernel owns and guarantees, and every policy around it, which is a seam the
consumer fills. A framework or SDK built on Roke inherits the first whatever it puts in the second.

What holds the same way whatever makes the decisions — an LLM, a rule or a controller:

- **Recorded intent.** An action is on the log before a body that is not safe to re-run starts,
  so a worker that dies mid-way through such a call leaves a record of what it started
  ("Durability").
- **Explicit unknown outcomes.** A call that is not idempotent and lost its result is answered as
  interrupted, outcome unknown, and never run again; an executable that can look its effect up says so
  with `idempotent: true` ("Durability").
- **Recovery by fold.** State is a fold over recorded facts. A replacement worker folds the
  session's log, recovers the work it is owed and never re-runs work whose outcome is recorded
  ("The idea", "Durability"; axiom 5 in `docs/axioms.md`).
- **Fenced writes.** A later claim on a session fences the earlier writer: its next append fails
  `SESSION_FENCED` and writes nothing ("Writing a store"; axiom 10).
- **One terminal per execution.** Every execution streams events ending in one result, a failure
  included, and a turn's terminal goes out only after its session is saved, or is the save's failure
  ("Extending the loop"; axiom 2).
- **Scopes and bounds.** Every execution runs in a scope with a finite envelope of time,
  iterations, tokens and buffered data, and a delegate's bounds are never looser than its
  parent's ("Extending the loop"; axioms 3 and 4).

What the consumer chooses, each a seam with one contract rather than a setting:

- **The decision maker.** A `Model` is `init`, `evolve` and `decide`: an LLM call, a rule, or
  anything else that returns a `Decision`, proved by `modelConformance` ("The idea", "What a model
  is").
- **The state it decides over.** The model folds the session's entries into a state of its own
  shape: a transcript, a counter, a plan, the latest sensor readings. Nothing makes it a message
  list ("The idea").
- **What one call sees.** `chatModel`'s window and compaction bound what is sent;
  `beforeModelCall` adds context for one call (memory, a retrieved document, the date) that is
  never persisted ("The window", "Extending the loop").
- **Which executables exist and which may run.** `beforeExecutableSelection` chooses the executables a call may
  name, and one it leaves out is denied if called. It does not hide one: `listedExecutables` (a
  chat call's `listedTools`) still lists every registered executable, and a source that sends it
  shows them all, so an executable the model must never see is one not registered.
  `beforeActionExecution`, the harness `approval` and `guards` allow, pause for a person, deny or
  stop ("Gating actions").
- **What wraps each call.** `aroundModelCall` and `aroundActionCall` nest spans, retries, caches,
  circuit breakers and redaction around the model and every action ("Extending the loop").
- **How harnesses compose.** `harness.asExecutable` runs one harness as another's executable, in the parent's log,
  under bounds never looser than the parent's ("Extending the loop", "Branches").
- **Where the log lives.** `memoryStore` and `sqliteStore` ship; a `RecordStore` of your own
  proves itself with `recordStoreConformance` ("Writing a store").
- **What is built from the log.** Memory, a search index or analytics is a projection over the
  change feed, not state the harness holds ("Projections").

The hook table under "Extending the loop" names every hook, what it can change, how registrations
combine and what a failure does. Five architectures on one kernel, in the repository:

- a chat agent served by a host, with a window and long-term memory projected from the log:
  `examples/one-log-host`;
- a rule, not an LLM, as the model: `examples/process-model/src/triage.ts`;
- a lead agent that delegates to a researcher agent as an executable, both in one log:
  `examples/recipes/src/05-sub-agent`;
- many workers over one shared Postgres log: `examples/scale-out`;
- an external effect reconciled by key after a crash: `examples/tool-reconciliation`.

Roke is a kernel for frameworks and SDKs: public primitives a consumer can recompose, and a
conformance suite for each contract a consumer implements ("check your work" under "I want to…").
It prescribes no working environment, memory or context policy, so one kernel runs a coding agent
that works in files and a business-process agent that works in records and services. Model
adapters, MCP, skills, observability, evaluation, scheduling and transports are built on these
seams outside the package, and it ships no model-facing tool; `chat` ships the chat model as a
convenience, built on the primitives alone.
The shipped log keeps state local, so a turn costs microseconds before the model is called
(`examples/one-log-host/README.md`).

## The idea

Three words the rest of this file leans on:

- **spine**: the live list of entries (what was said, decided and answered) the session's log
  folds to.
- **fold**: a state built by applying each recorded fact, in order, to where it started: the log
  folds to the spine, and the loop folds the spine, then each entry it records, through the
  model's `evolve` into the model's state.
- **kept**: a decision is kept, recorded and folded, unless it is a partial finish or fails the
  output schema.

```
          you write                               the kernel does
┌──────────────────────────────┐   ┌─────────────────────────────────────────────┐
│ Model<D, S>                  │   │ state = init(request)                       │
│   init(request)  → S         │◄──│ for m of spine: state = evolve(state, m)    │
│   evolve(S, ev)  → S         │   │ loop:                                       │
│   decide(ask)    → Decision  │──►│   d = decide(ask(state))  ← the model call  │
└──────────────────────────────┘   │   state = evolve(state, decided)            │
                                   │   finish? → done                            │
  ask = { state, executables, … }  │   run d.actions, record                     │
                                   │   state = evolve(state, answered)           │
                                   │ bounds, log, recovery, hooks                │
                                   └─────────────────────────────────────────────┘
```

A **model** makes one decision from a state. It defines that state as a fold over what happened,
but it never holds the state and never acts. The **loop** holds the state, carries out each
decision, and asks again until the model decides to end. A **harness** gives the loop a store,
executables and extensions, and the result is a **harness**, the thing that runs turns.

- `init(request)` seeds the state from the turn's request, `{ kind: 'request', input }` (the JSON
  value the turn was sent) or `{ kind: 'resume', payload }`, and sees no history.
- `evolve(state, entry)` folds one spine entry into the state: an `opening` (a value entering the
  exchange), a `decision` (a kept decision, with its calls), an `answer` (one action's outcome) or a
  `summary` (what a compaction inserted, in `body`). It runs over the whole spine at every turn start, so it
  must be cheap: mutate and return, or return a small new state.
- `decide(ask, ctx)` is a process over one `ModelAsk` (`state`, `executables`, `listedExecutables`, `data`,
  `iteration`, …) whose own terminal carries the `Decision`. `executables` is what an action may
  name this call; `listedExecutables` is every registered executable in registration order, the same array
  on every call however `beforeExecutableSelection` narrows `executables`.

Every `ts` block in this README and the example READMEs is typechecked against the built package
on each validate in the repository, so a block copied as it stands compiles: it imports what it
uses and declares, with its type, anything you supply. `provider`, `system`, `store`, `executables` and `model` are the only
names a block uses without declaring (`scripts/doc-snippets-prelude.d.ts` in the repository). A
block marked `unchecked` carries no guarantee.

The smallest model that is not a chat, a counter that asks a `now` executable the time twice and then
finishes:

```ts
import { z } from 'zod';
import { asModel, createExecutable, memoryStore, openHarness } from '@expediagroup/roke';

const now = createExecutable({
  name: 'now',
  kind: 'action',
  description: 'The current time, in milliseconds.',
  schema: z.object({}),
  execute: () => Date.now(),
});

const model = asModel({
  init() {
    return 0;
  },
  evolve(calls, entry) {
    if (entry.kind === 'opening') {
      return 0;
    }

    return entry.kind === 'answer' ? calls + 1 : calls;
  },
  async *decide({ state }) {
    if (state < 2) {
      return { kind: 'act', actions: [{ name: 'now', input: {} }] };
    }

    return { kind: 'finish', text: 'asked the time twice' };
  },
}, { id: 'rules:counter', name: 'counter' });

await using harness = await openHarness({ store: memoryStore(), model, executables: [now] });
```

What an executable returns is recorded as JSON, the same value live and on a refold: a string is itself,
any other value its JSON read back (a `Date` becomes its ISO string), and a value with no JSON form
(a cycle, a `bigint`, a function) is answered as a `ACTION_OUTPUT_NOT_JSON` error. A chat model is
sent a string as text and any other value as its JSON; an executable returns `chatContent([...])` for one
to see an image or hear audio.

The chat model is the same three parts, with an LLM request as its decide:

```ts
import { chatModel, memoryStore, openHarness } from '@expediagroup/roke';
import { createResponsesProvider } from 'models'; // examples/integrations/models

const provider = createResponsesProvider({ modelId: 'gpt-5.4', fetch }); // a fetch that adds your key
const model = chatModel({ provider, system: 'You plan trips. Ask before booking.' });
await using harness = await openHarness({ store: memoryStore(), model, executables });
```

## Install

```sh
bun add @expediagroup/roke   # or: npm install @expediagroup/roke
```

To import it as plain `roke` (`from 'roke'`, `from 'roke/host'`), install it under that name with an
alias: `bun add roke@npm:@expediagroup/roke` or `npm install roke@npm:@expediagroup/roke`.

The package runs on Bun and on Node 24 or later. The session log uses the runtime's own SQLite
driver (`bun:sqlite` or `node:sqlite`); development, tests and examples run on Bun.

A path in this file that starts with `examples/` or `docs/`, or names `ARCHITECTURE.md`,
`DESIGN_LOG.md` or `CHANGELOG.md`, is in the repository, not in the installed package.
Repository: <https://github.com/ExpediaGroup/roke>.

## Shape

One package, seven modules:

| module | owns |
|---|---|
| `core` | the types: `Executable`, `RuntimeEvent`, executables, `Model` and what the loop gives it (`SpineEntry`, `ModelAsk`), the session record schema, and `RecordStore`, the contract under a session |
| `runtime` | stream operators, bounded execution, suspension, the session fold |
| `loop` | the primitives: the loop that runs a model (it holds the model's state, folds the spine into it, asks it for decisions and carries them out), hooks, middleware, and the pipeline pieces; no storage |
| `chat` | the chat model: `chatModel` (a chat provider, a `system` prompt and an optional window, projection and compaction strategy, as a `Model` whose state is the transcript), the message, block and chat stream types, `chatContext` and `chatGuidance`, `systemPrompt`, the window, the `CompactionStrategy` contract, structured output in words; no storage |
| `session` | `SessionLog`: the record log a session's state is derived from, over any `RecordStore`; `sqliteStore` (one SQLite file per slot), `memoryStore`, and the store conformance suite |
| `harness` | `openHarness`, `Extension` and `harness.asExecutable`: the loop's primitives bound to a `SessionLog`, opened as one scope every turn runs in and closed in order |
| `host` | `createHost`: serves an opened harness over any `RecordStore` (slot routing, slot events, imaging and `release(slot)` over a store with `slotOwnership`; `sqliteStore` is one), a serial mailbox per session, fan-out to listeners, residency policy |

Every module is its own entry point (`roke/core`, `roke/runtime`, `roke/loop`, `roke/chat`,
`roke/session`, `roke/harness`, `roke/host`), plus the three conformance suites
(`roke/loop/conformance`, `roke/session/conformance`, `roke/host/conformance`) and the package root, which re-exports
every module but `host`. A consumer who wires their own loop and state imports the storage-free
primitives, `roke/core`, `roke/runtime` and `roke/loop`, and stops there; one who wants the loop
and the log solved imports the root or `roke/harness`. Consumers never reach into a module.
Importing a primitive evaluates no `chat`, `session`, `harness` or `host` code, and importing
`roke/chat` evaluates no `session`, `harness` or `host` code.

The kernel sends every message as written and frames nothing; the only words of its own a call
can carry are `systemPrompt`'s short preamble, and only when the consumer asks for it. Input
framing (advisory delimiters around outside content, not injection prevention) is
`examples/input-framing`, built on public seams. Its `wire` hands back your system text with its
input-handling paragraph after it and your hooks with the text a `beforeModelCall` adds framed,
from one call; a compaction synopsis is framed through the strategy's own `frame` option. An executable wraps text it knows is secondary with the
example's `wrapUntrustedText`, and `displayMessages` removes the tags before a person reads
`messagesOf(session.spine)` (`session` from `harness.log.get(sessionId)`).

Quickstart: any model above, served durably by a host over a SQLite store that resumes, at
startup, what its sessions still owe. The host and the harness under it come after the model.

```ts
import { openHarness, sqliteStore } from '@expediagroup/roke';
import { createHost } from '@expediagroup/roke/host';
import type { HostEvent } from '@expediagroup/roke/host';

declare function render(event: HostEvent): void; // your UI

const host = createHost({ harness: await openHarness({ store: sqliteStore({ dir: '.data/sessions' }), model, executables }) });
await host.recover();

const sessionId = await host.create({ ownerId: 'ada' }); // add `handle: threadId` to reach one session per client thread
const turn = host.send(sessionId, { input: 'Plan a trip to Lisbon.' });

for await (const event of turn.events) {
  render(event);                        // streamed as the model produces it
}

const result = await turn.result;       // the same events, folded; never rejects
```

## I want to…

| I want to… | Use | Shown in |
|---|---|---|
| run a model durably with executables | `openHarness({ store, model, executables })` over `sqliteStore` or `memoryStore` | "One way in"; `examples/process-model` |
| serve many sessions: stream, reconnect, recover after a restart | `createHost` from `roke/host`: `send`, `subscribe`, `recover`, `stop`, `fork` | "The host"; `examples/one-log-host` |
| follow a session's requests from one stream: owed, running, settled | `seedRequestView`, `foldRequestView`, `RequestStatus` from `roke/host`; `isRequestNotice` to handle one notice yourself | "Following a session from one stream" |
| tell a subscriber it missed events, or why its stream ended | `isStreamNotice`, `StreamNotice` from `roke/host` | "Following a session from one stream" |
| define an executable (a chat model's tool) | `createExecutable` | "The idea" (the counter); `examples/recipes/src/01-chat-tool` |
| return an image or audio from an executable | `chatContent([...])` as the executable's return | "The idea" |
| send a value, not words: a reading, a job | `input` as any JSON on `turn` and `send`; `Model.input` refuses a malformed one before it is recorded | "One way in"; "What a model is"; `examples/process-model` |
| send text and an image in one turn | `input: chatContent([text, image])` on `turn` and `send` | "One way in" |
| write a model that is not a chat | `asModel` with `stateless` or a state of your own (`transcript` if it reads chat messages); `reading` to keep a projection of each entry; `index` for what search finds it by; `foldModelState` for a loop of your own | "What a model is"; `examples/process-model/src/triage.ts` |
| use an LLM as the model | `chatModel`, `chatProvider`, `systemPrompt` | "What a model is"; `examples/integrations/models` (the Responses API) |
| ask for structured output | `outputSchema` on the request | "What a model is" |
| pause for a person before an action runs | `on.beforeActionExecution`, the harness `approval`, `ApprovalDecision` | "Gating actions"; `examples/action-policy`; `examples/recipes/src/02-approval` (an executable's own `suspend`) |
| narrow what a call may name, inject context, trace, wrap a call | the `on` bag: `beforeExecutableSelection`, `beforeModelCall` (`chatContext` for a chat model's words), `eachEvent`, `aroundModelCall`, `aroundActionCall`; `mapModelText` | "Extending the loop", the hook table |
| send a chat model words beside one action's answer | `transientData: [chatGuidance([message])]` on `createExecutable` | "What a model is" |
| stop a turn on a budget or a condition | harness `guards` (`GuardPolicy`); `tokenBudget`, `iterationLimit` | "Gating actions"; "Extending the loop"; `examples/action-policy` (`exportBudget`, `toolCallBudget`, `strictOutputSchema`) |
| bound what one model call sends | `chatModel({ window, capacity, project })` | "The window"; `examples/compaction-strategies` (`recentExchanges`, `relevantTo`, `recentWithinBudget`, `argumentTruncation`) |
| keep a long session small | `chatModel({ compaction })`, `CompactionStrategy` | "The window"; `examples/compaction-strategies` (`SlidingWindowCompaction`, `SummarizingCompaction`) |
| mark outside text as outside | `input-framing`'s `wire({ system, on })`, into `systemPrompt` and `on` | "Shape"; `examples/input-framing` |
| carry the caller's identity and credentials to executables | `metadata` on `turn` and `send`, `ctx.ownerId`; `delegation` and `replayMetadata` for a replayed request | "Act as the user" |
| authorize a call on a session | `SessionLog.ownerOf`, compared at the transport before the call | "Act as the user"; `examples/simple-server` |
| show a client why a turn failed, without leaking internals | `toClientError(error)` (`roke/core`) on an event's or a result's `error`; `message` stays in your logs | "Act as the user"; `examples/simple-server` |
| run a harness as another harness's executable (delegate) | `harness.asExecutable`, `mergeBounds` | "Extending the loop"; "Branches"; `examples/recipes/src/05-sub-agent` |
| keep state hooks need across a compaction | `openHarness({ initialSessionState, sessionReducer })`, `ctx.sessionState` | "What a model is"; `examples/action-policy` (`exportVolumeReducer`) |
| project the log: memory, a search index, analytics | `store.changes(slot, { after })`; `on.afterTurn` as the prompt | "Projections"; "Observing a finished turn"; `examples/one-log-host/src/memory.ts` |
| store the log somewhere else | implement `RecordStore` (`roke/core`); `Blobs` for images | "Writing a store"; "Durability"; `docs/storage.md`; `examples/scale-out/src/postgres-store.ts`; `examples/recipes/src/04-store` (over `Map`s) |
| trade recovery point against round trips | `openHarness({ commit })` | "Durability" |
| reconcile an action's effect after a crash | `idempotent: true` on `createExecutable`, with a body that looks its effect up by `(ctx.sessionId, ctx.actionId)` before acting | "Durability"; `docs/storage.md`; `examples/tool-reconciliation` |
| check your work | `modelConformance` (`roke/loop/conformance`), `recordStoreConformance` (`roke/session/conformance`), `hostConformance` (`roke/host/conformance`); each takes your runner's `describe` and `it` | "What a model is"; "Writing a store"; `examples/integrations/models/src/conformance.test.ts`; `examples/scale-out/src/postgres-store.test.ts` |

### What a model is

A model is anything that answers "what next?" with a `Decision`, over a state it defines: an LLM
request and its transcript, a set of rules and a counter, a judge that returns calibrated
probabilities over options and the progress it has recorded. The loop calling `decide` is the
model call, and the loop is the same for every model.

The loop rebuilds the state from the spine once the turn's opening work is in it (the request's
opening, the answers to calls an interrupted turn left outstanding, a resumed action's answer) and
again after a compaction rewrites the spine, and between those folds it folds each entry as it
records it, so the state folded live and the state rebuilt from the spine are one state. `evolve`
must not copy the state per entry: it may mutate and return its argument, and the loop keeps only
the latest. The loop never reads the state; the model owns its shape and its cost.

Each entry is a fact the log recorded under its kind, never inferred from its shape. An `opening`
is a value entering the exchange, in `input`, the JSON that was sent: a turn's request (with its
`requestId`), a steer (`steer: true`), or what a person sent with a resume (`resume: true`). An
opening carries at most one of the two marks; with neither it is a request. A `decision` is a kept decision, with its `op` (`act` or
`finish`), an act's `actions` in order (`{ id, name, input }`, none on a finish), a finish's words
in `text`, `structured` when a finish had no words, and the `body` the model recorded with it. An `answer` is one action's outcome: the action in `actionId`, its `status`,
the value the executable returned in `output` (JSON; absent when it returned nothing or a bound
dropped it), and `cut` when a bound changed it. An answer the kernel authored is an error whose
`output` is `{ code, message, details? }`: `ACTION_OUTCOME_UNKNOWN` says the body may have run and
was not run again, `CANCELLED` that there is no result and the call is safe to make again,
`SUSPENDED` that it wanted input it could not get here. A
`summary` is what a compaction inserted in place of what it dropped: its `body`, a JSON value the
model chose and the kernel never reads. `chatModel` records a `ChatSummary` there,
`{ kind: 'chat.summary', side, blocks, metadata? }`: the side, the words and images, and the
strategy's `metadata`, which rides the message back; it reads any other body as it reads an input,
on the user side. An answer's
value is `output` and an opening's `input`. `messageOf(entry)`, from the
chat model, is the entry as one chat message, kept as the entry's `reading`: `reading(entry, read)`
keeps what a pure function of your own makes of a folded entry, made once and returned unchanged
while the entry is resident; an entry keeps only its first reader's. A reader is matched by
identity, so pass the same module-level function every time, never an inline arrow. A state that
lasts one turn resets on an opening that is neither a steer nor a resume; one that spans the session
ignores it. `foldModelState(model, request, entries)` in
`roke/loop` is the rebuild, for a consumer wiring their own loop.

A model may declare `input`, a schema checked on a request's input where the request is accepted:
by `turn` before the session is opened, and by the host's `send` before the request is admitted, a
steer included. One that fails is refused with `INPUT_SCHEMA_INVALID` and nothing is recorded. It
is a check, not a transform: the input is recorded as sent. Two openings are not checked: one
marked `resume`, which holds what an approver or a budget resume sent, and a steer your own
`SteeringSource` hands over, which no host or `turn` admitted. A model that casts its openings
reads `resume` first, and trusts a steer only when the host or `turn` admitted it. `chatModel`
reads a string as one text block, `chatContent([...])` as its blocks, each with only what a
provider is sent, and any other value as its compact JSON (`inputBlocks(input)` is that reading);
a model built on `transcript` declares `input: chatInput` to refuse tagged content that holds
anything but text and images.

A model may declare `index(entry)`, the words a store's search finds the entry by: the session log
calls it once as each entry is recorded, a summary a compaction inserted included, over a store
that offers search, and `undefined` or `''` indexes nothing. A model without it indexes nothing:
the kernel does not guess which strings in a value are words. The index is written with the record
and never rebuilt, so a changed rule applies to entries recorded after it. `chatModel` indexes the
text it sends for the entry (`chatIndex`: text blocks and a result's text, not thinking, actions or
media); a model built on `transcript` declares `index: chatIndex`. A hit names the entry's `id`
and `kind`.

The model's state is the model's alone. What hooks, guards and extensions keep about a session
(spend, quotas, ids the executables created, export totals) is `sessionState`: `openHarness({
initialSessionState, sessionReducer })` folds it from executed actions. Each reduced answer saves
its checkpoint within the record cap. Keep the state small to leave room for the answer. If
the reducer throws or its checkpoint cannot be recorded, the turn fails with the known answer
and the previous state. The turn also saves the state through compaction. The model never sees
it. Hooks read `ctx.sessionState`.

For parallel calls, a side effect can commit before an earlier call finishes. Events and
`afterActionExecution` hooks arrive in proposal order, each hook seeing its own settlement
snapshot, including the results recorded before it. If the second call finishes first, the
first hook sees both results and the second sees only its own. Counters and `sessionState`
can therefore move backwards between hooks.

The ask is frozen, `executables` and `data` are copies, and `state` is the model's
own object, which may be mutable, as `transcript` is. It carries `state`, `executables` (after
`beforeExecutableSelection`), `data` (values for this call alone, never recorded and never read by the
kernel: first the `transientData` of the executables that succeeded since the last call, then
`beforeModelCall` data in registration order; a model narrows them by its own discriminant, and
`chatModel` sends only the values it tagged, `chatContext` and `chatGuidance`),
`iteration` (the loop iteration, what hooks see as `iterations`), `outputSchema` and `validation`
(the last structured-output failure), and two readers of the session's record, `spine()` (the live
spine with its ids) and `search(query)`, present when the loop runs over a session log and read only
when called. Nothing in an ask grows with the session, so a model that keeps a three-field state
pays for three fields. The slot is `Model<D, S>`, and `openHarness({ store, model, executables })` returns
a `Harness` typed by it: `D` types the `detail` of its decisions, which reaches `TurnResult`, and
`S` its state. The loop running a model is the turn: a turn's own execution is `kind: 'turn'`, and
each model call under it is `kind: 'model'`, whatever the model; which model it is shows in the
model call's producer `id` and `name`, never its kind, and who serves it in the producer's optional
`provider`, an opaque string you name (`ChatSource.provider`, or `asModel`'s `ref`) and the kernel
never reads. It is on everything the model's own stream emits for the call (its start, every note,
its terminal, and a failed one the retry elevates); the window's progress and what the loop or the
retry emits under the call's own producer name none.

A decision is `{ kind: 'act', actions }`, the actions the model chose (`{ name, input, id? }`; the
kernel assigns a missing id), or `{ kind: 'finish', text?, structured?, partial? }`, the work is
done (`partial` when an output limit or deadline cut it short). An action is what the model
decided; the kernel turns it into an execution, or rejects, gates or suspends it. A model never
suspends: it chooses an executable that does. A decision may bring a `body`, any JSON value,
recorded with it for the model's own `evolve` and never read by the kernel; a model that declares a
`body` schema has each decision's held to it, in the JSON form it is recorded in. The chat model keeps its layout there: thinking, an
act's words, provider bags, and refs into the actions and into a finish's `text`, in the order the
reply produced them, recorded only when the actions and words do not already say it all. `detail`
is the model's own data, typed by `D` and carried to `TurnResult.detail` and the stored result; the
kernel never reads it, and it is never recorded in the spine.

A model may declare an `identity`, `{ id, version }`. Every `state` record names the model the
session is written under (`'none'` for a model with no identity), and a turn whose model is another
is refused at open with `MODEL_MISMATCH`, so no model folds a session another wrote. `chatModel`
is `{ id: 'roke.chat', version: 1 }`, whatever its provider.

The chat model ships ready, and it is a composition in `roke/chat`, not the kernel: `chatModel({
provider, system, window?, capacity?, project?, compaction?, estimateTokens?, contextPlacement? })`
is a `Model` whose state is the transcript (`transcript`: each entry's message, `messageOf(entry)`,
built once per entry and the same object on every turn, appended in place, except that an answer
or an opening that follows an answer is joined onto the user message before it, so a provider sees
one user turn after its calls; `messagesOf(entries)` is that transcript) and
whose decide is an LLM request: it projects each ask into one `ChatCall` (`{ system, messages,
tools, listedTools }`: `system` as given, the window's selection of the spine or the whole
transcript, then the call's guidance, its context and the structured-output instruction, the
ask's executables and its listed executables, as `tools` and `listedTools`) and runs the provider on it. The guidance and the context are the
messages of the `chatGuidance` and `chatContext` values on `ask.data` (`carriedMessages(ask.data)`
reads them); every other value there is another model's and is neither sent nor counted. With
`contextPlacement: 'turnStart'` the instruction and the context sit right after the last user
message holding text (the turn's opening, a steer joined to a step's results, or a user-side
summary) instead, and the guidance and a validation retry's message stay at the tail, so each call of a turn starts with the previous call's
messages up to its guidance and any retry, and a provider's prefix cache keeps hitting; a call with
no such message is built as `'tail'`, the default, and carries a `'transient anchor lost'` progress
event. A hook whose context changes per call loses the cache from that message on. A source that
sends `listedTools` as its request's tools and names `tools` as the allowed subset keeps its cached
prompt prefix when the tools narrow; the window counts `tools` only, so such a source sizes
`capacity` for the full list. A chat provider integration implements `streamChat` (its request, auth
and error classification) and becomes a `ChatProvider` with `chatProvider({ modelId, provider?,
streamChat })`; the `examples/integrations/models` constructors return one, each taking an optional
`provider`. `system` is a string or system blocks, and required: Roke's own words enter a call only
through `systemPrompt(text)`, which puts a short execution-environment preamble before your text, as
given (Roke tags and trims none of it), as one cached system block. The preamble tells the model
that tools called in one response run at once and that it runs in a loop; use it for any agent whose
tools depend on each other's output, since a string `system` goes without it. A consumer who wants
to see or rewrite the exact provider request wraps `streamChat`; `aroundModelCall` sees the ask, the
same shape for every model. `capacity` is the input tokens one call may hold (the provider's context
window less your `max_tokens`), and needs a `window`, which spends it; `estimateTokens` is the
model's one measure of tokens, read by the window's budget and by compaction's occupancy, and never
called with neither.

Any other model is built with `asModel` from its state's `init` and `evolve` and a decide that is
an async generator over the ask, yielding notes and returning the decision. `stateless` is the
state of a model that keeps none; `transcript` is the chat model's, for a model that reads chat
messages (`transcript.evolve` appends each entry's message to its own array); `asProcess` is the
same constructor for any process, and chat's `adaptModelStream` turns a chat stream you already hold into a model call.
A progress note commits a model attempt, so a retry no longer replays it, only when its details
carry `[CONTENT_DETAIL_KEY]: true`; a partial or a terminal always commits:

```ts
import { z } from 'zod';
import { asModel, CoreErrors, openHarness } from '@expediagroup/roke';
import type { Executable } from '@expediagroup/roke';

declare const pageOncall: Executable; // your `page_oncall` executable

const LIMIT_CELSIUS = 80;
const readingSchema = z.object({ sensor: z.string(), celsius: z.number() });

type Reading = z.infer<typeof readingSchema>;

const unknownOutcome = z.object({ code: z.literal(CoreErrors.ACTION_OUTCOME_UNKNOWN.code) });

interface Triage { reading?: Reading; paged: boolean; pageUnknown?: boolean }

const triage = asModel<{ ruleId: string }, Triage>({
  input: readingSchema,
  init: () => ({ paged: false }),
  evolve(state, entry) {
    // Unchecked: a resume's opening is what an approver sent, and a steer from your own
    // SteeringSource was admitted by no host or `turn`.
    if (entry.kind === 'opening' && !entry.resume) {
      return { reading: entry.input as Reading, paged: false };
    }

    if (entry.kind !== 'answer') {
      return state;
    }

    if (entry.status === 'success') {
      return { ...state, paged: true };
    }

    return unknownOutcome.safeParse(entry.output).success ? { ...state, pageUnknown: true } : state;
  },
  async *decide({ state, executables }) {
    if (state.pageUnknown) {
      return { kind: 'finish', text: 'Check whether on-call received the page.', detail: { ruleId: 'page-unknown' } };
    }

    if (!state.reading || state.paged) {
      return { kind: 'finish', text: state.paged ? 'on-call paged' : 'no reading', detail: { ruleId: 'done' } };
    }

    const { sensor, celsius } = state.reading;

    yield { type: 'execution.progress', message: `checking ${sensor}` };

    if (celsius > LIMIT_CELSIUS && executables.some((executable) => executable.name === 'page_oncall')) {
      return { kind: 'act', actions: [{ name: 'page_oncall', input: { sensor } }], detail: { ruleId: 'over-limit' } };
    }

    return { kind: 'finish', text: `${sensor} is within limits`, detail: { ruleId: 'within-limit' } };
  },
}, { id: 'rules:triage', name: 'triage' });

const harness = await openHarness({ store, model: triage, executables: [pageOncall] }); // Harness<RecordStore, { ruleId: string }>
await harness.turn({ input: { sensor: 'boiler', celsius: 95 } }).result; // `'boiler'` alone is refused: INPUT_SCHEMA_INVALID
```

`asModel` emits the call's one start and one terminal, so a model cannot forge its own
outcome; a throw is a failed outcome, and an abort ends the call between steps. A decide that
calls a provider reports what it spent by yielding a usage note after the call. `asModel` sums
the call's notes onto its `execution.completed.metadata.usage`, never as an event, so
`tokenBudget` and the turn's token stats count it as they count a chat model's; usage is not part
of the decision:

```ts
import { asModel } from '@expediagroup/roke';
import type { Usage } from '@expediagroup/roke';

declare const judge: { complete(prompt: string): Promise<{ text: string; usage: Usage }> }; // your provider client

const grader = asModel({
  init: () => 'Is the answer grounded in the sources?',
  evolve: (prompt) => prompt,
  async *decide({ state }) {
    const reply = await judge.complete(state);
    yield { type: 'usage', usage: reply.usage }; // after the call, before the decision

    return { kind: 'finish', text: reply.text };
  },
}, { id: 'rules:grader', name: 'grader' });
```

Under a request's `outputSchema` the kernel validates a finish's `structured` against it and
nothing else: a finish with no `structured`, or one that fails, is not recorded, a `structured
output validation failed` event says why, and the loop asks again, under its iteration bound, with
`ask.validation` set. How a model is asked for JSON is the model's: `chatModel` adds the schema
instruction (and, after a failure, a retry message) to the call it sends, never to the transcript,
and puts the JSON it finds in the reply's text (a ```json fence, or the whole text) on
`finish.structured`.

`TurnResult.stopReason` is `'actions'`, `'finished'` or `'partial'` for every model: why the turn's
final model call stopped. It is absent when that call gave no decision (it failed, timed out, or
never started), and `detail` is that call's. A chat model's provider value is
`detail.providerStopReason`. To render a turn's answer as it streams, feed each event of the turn to
`createTurnAnswer().observe` (`createTurnAnswer(event.rootExecutionId)` on a host subscription,
which may start mid-turn: "Following a session from one stream"): it returns `{ owned, delta? }`,
`owned` when the event belongs to one of the turn's own model calls (never a delegate's, an
action's or a compaction strategy's), with `delta` (`{ kind: 'text' | 'thinking', value }`) when it
carries answer text or thinking. It is the rule the result fold uses, so the text deltas join to
`TurnResult.text`.

Run the model conformance suite against any model under your test runner: it takes the runner's
`describe` and `it` and asserts with `node:assert`, so `bun:test` and `node:test` both run it.
Besides the call's lifecycle and failures, it runs a turn through the loop and checks that the
state folded live equals the state rebuilt from the final spine:

```ts
import { describe, it } from 'bun:test'; // or 'node:test'
import { modelConformance } from '@expediagroup/roke/loop/conformance';
import type { Model } from '@expediagroup/roke';

declare function myModel(): Model; // the model under test
declare function flaky(): Model; // one whose call fails retryably

modelConformance({ describe, it }, 'my model', { answers: () => myModel(), failsRetryably: () => flaky() });
```

### Writing a store

A `RecordStore` (in `roke/core`, types only) holds a session's facts and metadata and nothing
above them. A session's facts are its validated records, which a store moves as strings and never
reads; Roke keeps the cursors, staging, request admission and settlement, resume claims, and the
fold. The contract is shaped so a snapshot store, one that answers "give me the messages", cannot
satisfy it: recovery needs to know which actions started, and only the records say.

- Metadata: `create`, `meta`, `branches`, `list`, `title`, `delete`.
- Ownership: `claim(sessionId)` returns `{ epoch, head }`, a strictly increasing epoch and the
  session's committed head. A turn's open claims once and checks the head against what it holds.
  A later claim fences the earlier owner: its next `append` fails `SESSION_FENCED`, writes
  nothing, and so does every later one, even when its `expectedHead` still matches. `claim` is
  unconditional in the kernel, so this is safety, not mutual exclusion: two nodes serving one
  session take it from each other turn by turn. A store with a lease may refuse a claim with
  `SESSION_BUSY` and offer an optional `release(sessionId, epoch)`, called once per turn after its
  final commit, and for a claim the log makes outside a turn's open (an admission, a halt, a
  settlement) once its write commits or is refused; routing and leases are the deployment's job.
- Facts: `read` (from the session's floor, in `seq` order) and `append({ epoch, expectedHead,
  rows, floor?, pending, at })`, which commits all its rows or none, checks the epoch first and
  then fails with `SESSION_WRITE_CONFLICT` when another writer got to `expectedHead + 1` first.
  `fork` copies the facts through a seq, and rejects `SESSION_NOT_FOUND` when the facts it would
  copy were pruned and `RangeError` for a seq that is not an integer from 0 through the head. A
  store may prune the records below the floor or keep them; `sqliteStore` and `memoryStore` take
  `retention: 'floor' | 'all'` (default `'floor'`).
- `slots` (1 for a store that does not partition), `pendingSessions()` for the boot scan, an
  optional `search`, and an optional `close`, which the harness calls last.

A store without multi-row transactions puts each row under `(sessionId, epoch, seq)` and then
moves the head with one compare-and-set; `docs/storage.md` has the recipe, and the idempotency
key an executable that is not idempotent derives for the system it calls, `(sessionId, intentSeq,
actionId)`.

Implement it, then run the conformance suite against it under your test runner:

```ts
import { describe, it } from 'bun:test'; // or 'node:test'
import { recordStoreConformance } from '@expediagroup/roke/session/conformance';
import type { RecordStore } from '@expediagroup/roke';

declare function myStore(): RecordStore; // a fresh, empty store per call

recordStoreConformance({ describe, it }, 'my store', () => myStore(), { search: false });
```

It registers a test for every promise above, then runs the guarantees a store exists to give
through `SessionLog`: action intent written mid-turn survives a crash, recovery answers an
outstanding call without running it again, a resume claim is taken once, and a turn's terminal
event follows its commit. `memoryStore` is the small reference implementation; `sqliteStore` adds
slot routing, images, the change feed and full-text search. The images and the change feed are
`sqliteStore`'s own. The host runs over any store, and a store it serves runs `hostConformance`
too (`import { hostConformance } from '@expediagroup/roke/host/conformance'`, called the same way);
`examples/scale-out`'s shared-Postgres pods predate this and run a bare harness behind their own
queue.

### The window

What a chat model call sends is a query over the spine, not the spine. `window` on `chatModel` is a
function that is given the call's ask and context: the live entries through `ask.spine()` (so a chat
model with no window never reads them), the turn's request as `ask.state.request`, and a full-text
`ask.search` over the log (present when the store offers one). It returns the entries to send, in
any order. The composition puts them in spine order and adds what a valid call needs: the final
decision to the end, the turn's opening and every steer after it, each call's answer and each
answer's call, and the user message before a selected decision that has none (the nearest request,
steer or user-side summary). It adds nothing else. `'window applied'` reports `{ selected, of }`,
plus `unknown` when an entry the policy returned is not on the spine and `added` when the
composition added a user message. It runs inside the model call, under the call's bound: a policy
that throws fails the call. With a `capacity`, the policy is handed a `WindowBudget` third:
`remaining` is the capacity less the system prompt, the tools, the guidance and context (wherever
they sit), the structured-output instruction and the pinned entries, and `estimate(entries)` costs
entries the policy might add (pinned ones cost nothing). `'window applied'` then carries `tokens: {
capacity, remaining, estimated }`, `estimated` being the call as sent, after `project`. A call
estimated over its capacity is sent as the policy chose and warned once, a `control.warning` with
`guardName: 'windowCapacity'`; the provider's overflow stays the hard stop. A negative `remaining`
means the pinned exchange alone is too big for the model, and `project`, which clips payloads in
what is sent while the log keeps them whole, is the lever. A policy is a plain function, such as the
dialogue alone:

```ts
import { chatModel } from '@expediagroup/roke';

const model = chatModel({ provider, system, window: (ask) => ask.spine().filter((entry) => entry.actions === undefined && entry.actionId === undefined) });
```

`recentExchanges(n)`, `relevantTo({ recent, matches })` and `recentWithinBudget()`, which fills
the budget newest first, are three more, in `examples/compaction-strategies`. Compaction decides
what the session keeps; the window decides what one call sees, and never edits the log.

```ts
import { chatModel, openHarness } from '@expediagroup/roke';
import { relevantTo } from 'compaction-strategies';

const model = chatModel({ provider, system, window: relevantTo({ recent: 2, matches: 3 }) });
await openHarness({ store, model, executables });
```

Compaction is the model's: `compact`, which the kernel consults at turn entry, on resume, before
every model call, and once on a provider overflow, returns an operation over entry ids (whole
entries dropped, summaries inserted) or declines. A model without it never compacts. The kernel
bounds the call by the hook timeout, skips an operation that drops what the spine still owes (the
open calls, the final decision and its answers, a pending request's opening) or names an entry it
does not hold, records the rest and refolds the model's state. It never fails a turn: an operation
too large for one record is split, and a summary too large for any, or whose `body` has no JSON
form, is skipped. A summary's `body` is recorded in its JSON form, so `evolve` reads the same value
live and after a refold. `chatModel` compacts
when given a `CompactionStrategy`: the strategy sees the transcript without what the spine pins, and
the occupancy (the prompt the last call reported, or an estimate, plus what came since; the estimate
counts the system prompt, and once a call is built over the transcript, that call's tools, guidance,
context and instruction), and what it keeps keeps its id. A model never rewrites a fact, so an
output that changes a call or an answer is skipped (`status: 'skipped'`, `reason: 'rewrites a
fact'`). Each consultation ends in one `execution.progress` event from `turn:compaction` whose
`details` is a `CompactionProgress`, narrowed on `details.status`: `applied` (with `dropped`,
`inserted` and `records`), `skipped` (with its `reason`), `declined` (the model's "no": no
operation, or one naming nothing) or `failed` (the model threw or timed out, with its `code`);
`details.entries` is the spine's entry count before and after. A model's own reason, such as the
chat model's skip, comes as a `skipped` event of its own just before the step's `declined`.
`project` shapes what one call sends and records nothing, so argument truncation is a
projection: the provider sees an older exchange's payloads clipped while the log keeps them whole.
Sliding window, summarizing and argument truncation are in `examples/compaction-strategies`.

```ts
import { chatModel } from '@expediagroup/roke';
import { SlidingWindowCompaction, argumentTruncation } from 'compaction-strategies';

const model = chatModel({
  provider,
  system,
  compaction: { strategy: new SlidingWindowCompaction({ maxMessages: 40, keepExchanges: 5 }) },
  project: argumentTruncation({ keepExchanges: 2, maxLength: 2_000 }),
});
```

### The host

A `Turn` is both the event stream and the result, from one pass over one stream. `subscribe`
spans turns and takes `after: seq` to replay what a dropped connection missed; when the ring
cannot replay from there (a cursor older than the ring's start, after a new turn or an eviction, or
ahead of the channel's head, after a restart or from another worker), the first event is a
`ring reset` host event. A channel recreated after an eviction counts on from the highest sequence
this process issued, so a cursor from before it resets; after a restart or on another worker the
count starts at 1 again, and an old cursor that worker's channel has already caught up to replays
its later events with no notice.

Each session keeps up to 2,048 events from the latest turn for reconnects. Set
`policy.maxReplayEvents` at creation or call `host.configure({ maxReplayEvents: 128 })` to
keep a shorter window. Use a non-negative integer. Zero disables replay and leaves live
delivery running. Lowering the limit immediately discards the oldest events on existing channels.
Raising it makes room for future events. The limit counts events, so one large tool result can
still occupy substantial memory.

`configure` also sets residency, the in-flight cap, mailbox depth, the image interval and
`maxAttempts`. A bad value throws naming the field. Changes leave the log untouched.

On a slotted store, `host.recover()` scans up to four slots at a time. Pass
`host.recover({ slots })` to scan a subset. The scan limit is independent of `maxInFlight`,
which controls running turns.

No call on a session names its caller: the host serves whoever holds the session id. Authorize at
the transport, before the call, with `SessionLog.ownerOf`; see "Act as the user". `create({ ownerId
})` names the owner: the key a session is grouped by. One owner's sessions share a slot, list
together (`listByOwner`) and are erased together (`erase(ownerId)`). It is usually a user, but
choose the boundary you want sessions grouped and erased by: an organization or workspace id works
the same way. Derive it from the authenticated principal, never from a field the client sends.

A client that names its own thread (an AG-UI `threadId`) passes it as `handle`:
`create({ ownerId, handle })` derives the id from the owner and the handle, so every create with the
same pair returns the same id and no side table maps the client's id to the session's. A create
that finds the session writes and signals nothing and leaves a turn in flight alone; a `harnessId`
other than the held one is refused `VALIDATION_FAILED`, and naming none accepts the held harness. The id lands on the
owner's slot and is erased with the owner's other sessions. After a `delete` or an `erase` the same
handle creates a fresh, empty session under the same id: a projection keyed by session id treats
what follows a `deleted` change as a new session. A session id is routing, not a credential, and a
guessable handle makes a guessable id: authorize with `ownerOf` as above.

Every request is admitted to the session's log before the host acknowledges it: `send` writes a
`request` record in its own transaction, then `turn.admitted` resolves with its position (or says
why nothing was written: an unknown session, a full mailbox, a bad input). From then on the request is
the session's: it runs exactly once across process deaths and its turn's commit settles it. The id
is `requestId`, the caller's or one the host mints (`turn.requestId`), and it makes a retry safe: a
repeat of a request still queued or running shares its result, and one that already settled
returns its stored result, under the session it was sent to and with an empty `actionLog` (a
settlement does not store the log), and runs nothing (`DUPLICATE_REQUEST` once compaction has
pruned that result; the last 64 pruned ids are remembered, resident or not).

`stop` writes a halt (a `request` record with `op: 'halt'`) that covers every request admitted
before it, aborts the running turn, and resolves `Stopped` without waiting for the unwind:
`cancelled` with the record's position, `idle` when nothing was owed (and nothing written, as for a
session the log does not hold), or `not-durable` when the record could not be written. The
stop reaches a turn from any node sharing the session's store: the halt claims the session first,
so a turn running elsewhere is fenced at its next commit and starts no further unsafe action,
without routing to it; the stopping host
settles what the halt covers. **`stop` always halts this process now, and the stop survives a
crash once it reports `cancelled`**: no request it
covers starts a model call or an action again, here or after a restart, and each one that had not
finished settles `CANCELLED`, so a retry returns the cancellation. A `not-durable` stop still
aborts the running turn and holds the session's queue in this process (it publishes `request
write failed` with `op: 'halt'`) until a later stop writes or the host closes; a send admitted
meanwhile joins the hold (its `admitted` resolves, its `result` waits for that stop or `close`),
and a restart runs what it held. It works on a session that is not resident too. A send that
follows a stop queues behind the stopped turn and runs; log order decides.

`close()` refuses new sends and closes the harness: it drains the turns for `closeTimeoutMs`
(default 30 s, on the harness's config), then interrupts what is in flight and waits one more
bound, closes the extensions, then the store, and resolves with the harness's close report
(`{ drained, extensions, store, errors }`: `store` is the store's imaging report, absent when its
close threw, and that throw is in `errors`); queued turns end with `HOST_CLOSED` for their callers
and stay pending in the log. A new host finds that work with `await host.recover()` at startup
(or at the session's next `send`) and runs it, writing an
`op: 'attempt'` request record before each re-run and giving up with `REQUEST_ABANDONED` after
`maxAttempts` (default 3). `host.release(slot)` hands one slot to another owner while the host
keeps serving the rest: the slot's sessions are refused `SESSION_FENCED` from the call on, its
turns drain under the same bounds, what did not run stays pending for the next owner, and the
slot is imaged and closed.

`host.fork(sessionId, { throughSeq? })` copies a session through a seq into a new session
of the same owner, resident and idle, and returns its id; the fork's channel opens with `session
created`, naming its `origin`, and the source's with `session branched`. Unset, `throughSeq` is the
session's latest turn-end `state` record: a resume's claim is skipped, since it holds no pause, so a
fork while a turn runs, a resumed one included, is the session as it stood before that turn
(under `retention: 'floor'`, refused `SESSION_NOT_FOUND` once a later commit moved the floor past
it; see Branches). It never waits for, stops or fences a turn: stop first, then fork, when the turn should not finish.
An unknown session is `SESSION_NOT_FOUND`, and a seq the store cannot copy is the store's refusal. A request queued behind the
running turn is the source's: the copy holds its admission addressed to the source, so the fork has
nothing pending, and its first `send` runs only its own.

`send` takes `deliver`. `queue`, the default, runs after what was admitted before it. `steer` is
taken by the running turn before its next model call, as its own user message (its blocks, an
image among them, open a steer entry), and settles with
that turn's result, which its own `Turn` then reports (`request settled earlier`). An action batch
that has not started when a steer is pending is skipped: each call is answered as not run, and
nothing in it runs. A steer that arrives after the turn's last model call, or with no turn running,
runs as its own turn. A bare harness steers from the same inbox, and `harness.turn({ steering })`
takes a consumer's own `SteeringSource` instead, whose `take()` returns `Steer`s of
`{ requestId, content }`.

### Following a session from one stream

The session's channel names every request it admits, starts and settles, so one `subscribe`
stream is enough to know what a session owes, which request each turn runs, and how each ended,
with no per-send stream. These are `execution.progress` events; `isRequestNotice` narrows one to
`RequestNotice` by `message`, and checks the producer, so a model's or an action's progress with the
same message is not one.

| message | from | details | when |
|---|---|---|---|
| `request admitted` | host | `requestId, seq, deliver` | a live admission, before the request queues |
| `request started` | host | `requestId, attempt, deliver, executionId, replay?` | every job the host runs, live or replayed, immediately before its turn's root `execution.started` (`executionId`); `replay: { metadata: 'provider' \| 'none', ephemeral }` on a replay |
| `steer taken` | turn | `requestId` | the running turn took a steer at a boundary |
| `request settled` | turn or host | `requestId, attempt, outcome, trimmed?` | once per request a commit settled (the absorbed steers, then the turn's own, after `session committed` and before the turn's terminal), or one the host settled for a turn that did not commit, a cancel or an abandonment |
| `request settled while it ran`, `request cancelled before it ran`, `request answered earlier` | turn | `requestId, …` | a turn whose request a halt settled while it ran, one a halt covered before it ran, one an earlier attempt answered |
| `request halted` | host | `action, seq, reason` | a stop's cut: every request admitted below `seq` is covered |
| `request cancelled`, `request abandoned` | host | `requestId, reason` / `requestId, attempts` | `request cancelled`: once the host has settled it or found it already settled, never after `request write failed`, which leaves the request owed; `request abandoned`: once the host has settled it, found it settled, or reported the write failure |
| `request write failed` | host | `requestId?, op, code, error` | an attempt, settlement or halt that could not be written: the request stays owed |

On one channel, a request's `request admitted` comes before its `request started`, which comes
immediately before the turn's root start, and the turn's `request settled` notices come after its
`session committed` and before its terminal. A steer a running turn takes has no `request started`
of its own: its outcome is the carrying turn's, and its `request settled` comes from that turn's
commit, also when it was taken with no `steer taken` (a replay whose exchange already holds it).
A duplicate send changes nothing in the session and puts nothing on the channel; its own `Turn`
gets `request settled earlier`.

Every event of a turn's stream carries `rootExecutionId`, the turn's root execution (`request
started`'s `executionId`); a host-scope notice (`request admitted`, `ring reset`, `actor evicted`)
carries none. A subscriber that resumes mid-turn with `after` has missed the root's start, so it
reads the root from the event: the root's own events are `event.executionId ===
event.rootExecutionId || event.producer.parentExecutionId === event.rootExecutionId`, and its
answer is `createTurnAnswer(event.rootExecutionId)`, made anew when the id changes. A bare
`createTurnAnswer()` there would take a delegate's first event for the root.

The channel also says what a subscriber missed, and why its stream ended or never began.
`isStreamNotice` from `roke/host` narrows one to `StreamNotice` by `message`, from the host only, so
a client forwards a gap rather than dropping it unseen.

| message | details | when |
|---|---|---|
| `events dropped` | `dropped` | the listener's queue was full: that many events up to this notice's `seq` never reached it |
| `ring reset` | `from, after` | the ring cannot replay from the cursor `after` (see "The host"): nothing before `from` is replayed |
| `subscription dropped` | `queued` | the listener stayed full past the room it keeps for turn starts and ends: it is detached, the `queued` events ahead of the notice still arrive, and the stream ends |
| `subscription refused` | `reason: 'listener cap', listeners` / `reason: 'session unreadable', code` | the stream's only event: the channel is full, or the log does not hold the session or its read failed |

The stream is a delta; the log is the source. `roke/host` ships the fold: seed a view with
`seedRequestView(await harness.log.requests(sessionId))` once the subscription is open, and fold
each event with `foldRequestView(view, event)`, which writes the view in place and answers `kept`,
`changed` with the request ids whose status changed, or `reseed`. It asks for a reseed on the stream
notices `ring reset` (a cursor the ring cannot replay from: `request admitted` is in the ring only
until the next turn begins), on `events dropped` (host and turn progress are not reserved, so a slow
subscriber may miss a notice), and on `actor evicted` with `reason: 'fenced'` or `'busy'`,
`slot released` and `slot fenced` (another process settles what is left). On `reseed` the view is
left as it was: replace it with a fresh seed.

| `RequestStatus` kind | fields | means |
|---|---|---|
| `owed` | `seq?, attempts, deliver, halt?` | the log owes it: admitted, or returned after a failed attempt or settlement write; `halt` when a stop covers it (one admitted below the cut, or whose seq the view never saw) |
| `running` | `seq?, attempt, executionId, deliver, halt?` | a turn runs it; `executionId` is the turn's root |
| `taken` | `seq?, executionId, halt?` | a steer the running turn `executionId` took; it settles with that turn |
| `settled` | `attempt?, outcome?` | final; both absent when only the ledger remembers it, or when the channel carried `request settled while it ran` without them |

The seed knows no `running`: the log holds no start, so a reconnect with `after` inside a turn
replays that turn's `request started`. A cancel or an abandonment is a `settled` failure, whose why
is `log.settlementOf(sessionId, requestId).result.error`. The view never deletes an entry: it keeps
every settlement it saw until a reseed.

```ts
import type { Harness } from '@expediagroup/roke';
import { foldRequestView, seedRequestView } from '@expediagroup/roke/host';
import type { Host, RequestStatus, RequestView } from '@expediagroup/roke/host';

declare const harness: Harness;
declare const host: Host;
declare const sessionId: string;
declare function render(requestId: string, status: RequestStatus | undefined): void; // your UI

// The listener attaches when the iterator is made, so the seed misses nothing.
const events = host.subscribe(sessionId)[Symbol.asyncIterator]();
let view: RequestView = seedRequestView(await harness.log.requests(sessionId));

for (let next = await events.next(); !next.done; next = await events.next()) {
  const change = foldRequestView(view, next.value);

  if (change.kind === 'reseed') {
    view = seedRequestView(await harness.log.requests(sessionId));
    continue;
  }

  if (change.kind === 'changed') {
    for (const requestId of change.requestIds) {
      render(requestId, view.get(requestId));
    }
  }
}
```

### One way in

A harness is opened, never constructed: `openHarness` validates the config, opens every
extension, and resolves only once the harness is open, so no turn and no boot scan runs before the
executables it needs exist. The host serves many sessions of an opened harness; a single harness is
smaller.

```ts
import { openHarness, sqliteStore } from '@expediagroup/roke';
import type { RuntimeEvent } from '@expediagroup/roke';

declare function render(event: RuntimeEvent): void; // your UI

await using harness = await openHarness({ store: sqliteStore({ dir: '.data/sessions' }), model, executables });
const turn = harness.turn({ input: 'Plan a trip to Lisbon.', ownerId: 'ada' });

for await (const event of turn.events) {
  render(event);
}

const result = await turn.result;
```

`openHarness({ store })` is the managed harness over any `RecordStore`: the store is required, so
it chooses nothing. It builds its own `SessionLog` over the store (`harness.log`) and keeps at most
`maxResidentSessions` (default 1024) idle session cursors in memory, least recently used out; a
session a turn is running on is held and not counted, and a dropped cursor costs its session one
read, never correctness. The harness closes the store last, if the store has `close`:
`sqliteStore` images and closes its slots, `memoryStore` has nothing to close, and a store you want
to outlive the harness is one you give it without `close`.

Something that must be up before the first turn and down after the last one is an `Extension`: it
opens in parallel with the others under `extensionTimeoutMs`, contributes executables and, optionally,
one `on` registration, and closes in reverse order after every turn ended.

```ts
import { openHarness } from '@expediagroup/roke';
import type { Executable, Extension } from '@expediagroup/roke';

interface RemoteClient {
  connect(options: { signal: AbortSignal }): Promise<void>;
  tools(): Promise<Executable[]>;
  disconnect(options: { signal: AbortSignal }): Promise<void>;
}

declare const client: RemoteClient; // your connection to a remote server of executables

const remote: Extension = {
  name: 'remote-tools',
  async open({ signal }) { await client.connect({ signal }); return { executables: await client.tools(), errors: [] }; },
  async close(signal) { await client.disconnect({ signal }); },
};
const harness = await openHarness({ store, model, extensions: [remote] });
```

An open that throws or outlives its bound is a report entry, not a throw: `harness.opened` lists
each extension's outcome and every error, and a caller wanting strict mode checks `errors` and
closes. `opened.extensions[].hooks` names the hook points an opened extension's `on` added, so a
gate you did not write is visible; it is registered under the extension's name unless it sets one,
and its gating points bind the harness's delegates as the harness's own do. Its other points
(`eachEvent`, the model and action observers and wrappers, `afterTurn`) are this harness's alone and
never reach a delegate; a delegate's events still reach this harness's `eachEvent` through the
outer stream, once each, so a tracing extension belongs on the outermost harness only: a second on
a child records the child's events again. A contributed executable
whose name is taken, or that has no description or no input schema, is refused (one of the
harness's own `executables` without them rejects the open). A key the kernel does not know is
refused, never dropped, so a stale name or a typo cannot open a harness without its executables or its
gate: in the harness config, `loopConfig` or the harness's `on`, `openHarness` rejects naming the
key and the keys its place takes; in a contribution or its `on`, the extension is `failed` with
`VALIDATION_FAILED` (and still closed); in a request's `on`, the turn fails with
`VALIDATION_FAILED` before any model call. The lifecycle is one execution of
producer kind `harness`; `harness.observe(listener)` replays its events and then delivers new
ones. `close()` drains, interrupts with `HARNESS_CLOSED` past `closeTimeoutMs`, closes the
extensions and the store, and resolves `{ drained, extensions, store, errors }`; a turn asked for
after that is refused with `HARNESS_CLOSED`.

A turn is a stream. `turn(request)` and `resume(sessionId, payload?, options?)` each return a
`StreamingTurn`: its `events`, and the `result` folded from them, which settles once `events` is
drained. A `turn` with no `sessionId` starts a session under an id the log mints; `turn({ input,
sessionId })` continues that session, and an id the log does not hold, `''` included, is refused
with `SESSION_NOT_FOUND`, as the host refuses it. There is no promise form; a caller that wants only
the result drains `events` and awaits `result`. A failure, a session that cannot open or a save that
fails included, is a failed event and a failed result whose `error` carries the code: neither
consuming the stream nor awaiting the result throws for it. `result` rejects only when the stream
itself throws (a consumer middleware that throws) or the consumer closes it early.

An `input` is any JSON value, in `turn` and in the host's `send` alike: a string, a sensor
reading, a job. The kernel records it as its JSON (a `Date` is its ISO string) and hands the model
that value, in its `TurnOpening` and in the opening entry; it reads none of it. It is recorded with
the request, so a recovered turn has it, and each record is held to `MAX_RECORD_BYTES` (a request
the host admits is stored twice, in its admitted record and in its opening): one past it is refused
with `RECORD_TOO_LARGE`, a request with no input or one with no JSON form with `VALIDATION_FAILED`,
and one the model's `input` schema refuses with `INPUT_SCHEMA_INVALID`. Words and images are the
chat model's reading: a string is one text block, and `chatContent([...])` carries text beside
images, which `chatModel` holds to text and image blocks before anything is recorded.

```ts
import { chatContent, openHarness, memoryStore } from '@expediagroup/roke';

declare const photo: string; // base64 PNG bytes

const harness = await openHarness({ store: memoryStore(), model });
const input = chatContent([
  { type: 'text', text: 'What is in this photo?' },
  { type: 'image', source: { type: 'base64', media_type: 'image/png', data: photo } },
]);
const turn = harness.turn({ input, ownerId: 'ada' }); // drained as above
```

### Extending the loop

Every job around the loop has one hook in the `on` bag. `on` is accepted on the harness, from an
opened extension, per request, on resume, and on the host's `TurnInput`; harness hooks run first,
then each extension's in declaration order, then the request's.

| Job | Hook | Can change | Across registrations | On failure |
|---|---|---|---|---|
| Trace, log, UI, cost, score | `eachEvent(e, scope)`, the stream, `subscribe` | nothing | all run | event, ignored |
| Observe a model call | `afterModelCall(ctx, outcome)`, every outcome | nothing | all run | event, ignored |
| Inject transient context (memory, retrieved doc, date) | `beforeModelCall(ctx)` -> `{ data }`, on `ask.data`; for a chat model, `{ data: [chatContext([message])] }` | this call only, never persisted | concatenate in order | event, skipped |
| Choose which executables a call may name | `beforeExecutableSelection(ctx)` -> `{ executables }` | this call's `executables`; one left out is denied if called, and is still in `listedExecutables` | intersect | event, ignored; the rest still intersect |
| Gate an action | `beforeActionExecution(ctx, info)` -> `{ decision, message?, audit? }` | allow, approve (pause; the reviewer then allows, denies, edits or answers), deny | all run; deny > approve > allow; audits accumulate | deny |
| Observe an action | `afterActionExecution(ctx, outcome)`, with the call's result already in `ctx.sessionState` and `ctx.actionLog` | nothing | all run | event, ignored |
| Wrap a model call or an action (span, retry, cache, breaker, redaction) | `aroundModelCall(ctx, ask, next)` / `aroundActionCall(ctx, call, next)` | the ask or input passed to `next` (a changed input is parsed by the executable's schema before the body runs; one it refuses fails the call with `VALIDATION_FAILED`) and the call's events | nest, first registered outermost | the call fails |
| Strip PII from model output | `aroundModelCall` + `mapModelText({ message, delta? })` (rewrites `finish.text` and a chat decision's words) | text live (`delta`) or buffered | as above | the turn fails |
| Stop on a condition or budget | harness `guards` | terminate | first termination wins | n/a |
| Act after the turn is saved; `committed` says where | `afterTurn(ctx)` | nothing in the log | all run independently | its own failed execution |

`eachEvent` is told, beside each event, a `TurnScope` with the same session, owner, harness,
`executionId` and `metadata` the turn's other hooks are told, so one listener registered for many
sessions keys on `scope.sessionId`. In the afterTurn phase `executionId` is the afterTurn execution's own. A turn
settled before its loop starts (a paused session, a turn cancelled before start, a request answered
earlier) reaches no `eachEvent`; the stream still carries it.

Rules every hook obeys:

1. Each registration has its own bound (`loopConfig.hookTimeoutMs`, default 10 s; `afterTurn` 30 s
   when it is unset). A failure is a `hook error` event naming the hook point, the registration
   (index or `name`), and the code, and never blocks the others, except that a failing gate denies.
2. Hooks read `spine`, the session's entries, frozen as they landed and handed over as the live
   spine, never copied (`afterTurn`'s is the turn's own); `messagesOf(spine)` gives chat messages,
   `messageOf(entry)` one entry's.
   Executable specs, the `call`, its outcome's `call`, `ran` and `answer` (the `Answer` recorded), and the decision are frozen copies.
3. Effects go through return values and events: `data injected`, `executables selected`, `gate audit`.
4. The loop takes a call's result only from the wrapped call's terminal event, so what a wrapper
   emits, within `maxOutputBytes` (bytes of the output) and the record cap, is what is
   persisted and what the next request sends. Over either, a string keeps its head and any other
   value, media included, is dropped whole; the status stands, the answer's `cut` says which, and a
   `outputCap` warning carries it. A wrapper that emits two terminals, none, or throws fails the call.

A turn's terminal event goes out only after the session is saved, preceded by `session committed`; a
save failure is the terminal. A delegate run with `asExecutable` opens its turn with the action's input,
as a value, or with what its `input(input)` option returns, and keeps its own observing hooks and
middleware, and the parent's `eachEvent` also sees each of its events once, told the parent's
scope; the delegate's own is told the branch's. Every turn-kind event
the delegate's turn emits names a parent, so the root of a stream is its first turn-kind event
and a turn event with no parent is only ever the top-level turn's. The parent's bounds
narrow it: it runs under `mergeBounds` of the parent's `Bounds` and its own, so the parent's
budgets, stuck detection, token budget, per-call timeouts, result length, retries, `approval`,
`guards` and gating hooks (`beforeExecutableSelection`, `beforeActionExecution`) hold inside it, and a limit
it hits there fails only its action. Each field takes the stricter side and each list stacks, so
a child is never looser than its parent, at any depth. A stacked `approval` asks innermost first and
every part must allow the input that runs: when a part edits, the parts asked before it are asked
once more about the edited input, and a second edit there is a denial. A request's own `on` does not
reach it. An inherited gate runs for the delegate's calls with the delegate's `HookContext`,
`ctx.executables` (selection) and `info.action` (execution), so a gate written as an allow-list of the
parent's executable names leaves out or denies every child executable; write a tree-wide gate as a deny or a
predicate over `ExecutableSpec`. It runs inline in the parent's turn as a branch of the parent's session,
in the parent's slot (see Branches).

Redact action arguments and output:

    aroundActionCall: async function* (ctx, call, next) {
      for await (const event of next({ ...call, input: redactInput(call.input) })) {
        yield event.type === 'execution.completed' ? { ...event, result: redact(event.result) } : event;
      }
    }

Redact model output, buffered (or live with `delta`):

    aroundModelCall: (ctx, ask, next) => mapModelText({ message: redact })(next(ask), ctx)

### Gating actions

Prompt framing is advisory; the decision happens where actions run. The kernel keeps the boundary
and ships no policy for it:

- `on.beforeActionExecution` returns a decision for each call before its body runs: allow, approve
  (the turn pauses and the harness `approval` decides on resume), or deny (the model gets an error
  result). An `audit` it returns becomes a `gate audit` progress event. Every call in a batch is
  gated, and every audit yielded, before any call in the batch starts, so a guard that ends the turn
  on an audit stops the whole batch, the calls the gate allowed included: a gate refuses a call and
  a guard reading its audit ends the turn (`examples/action-policy`'s `toolCallBudget`).
- The harness `approval`'s `approved(payload, action, ctx)` returns the reviewer's answer for a paused
  call (`action` is the recorded action, `{ id, name, input }`), an `ApprovalDecision`: `{ kind: 'allow' }`, `{ kind: 'deny', message? }` (the call's result
  is an error that says it did not run, and why), `{ kind: 'edit', input }` (the call runs with
  `input`, parsed by the executable's schema as a fresh call is, and the gate judges it again), or
  `{ kind: 'respond', text }` (the call is answered with `text` as a success and nothing runs). A
  executable's own `suspend.approved` stays a yes or no on the input that will run, asked after the
  harness's decision and only when it is `allow` or `edit`. The resume writes what it decided
  (`resume.decisions` on the pause's claim, the model's call untouched on the spine) before any
  body runs, so a crash after the claim runs or answers each call as decided, and never runs an
  input nobody approved. The model reads a `respond` text as the action's real result: for an executable
  with side effects it should say what actually happened; which decisions an executable offers is the
  app's policy. A pause an executable raises itself, with no harness `approval`, can only allow or deny: its
  `suspend.approved` is a yes or no.
- **A resume is the approval.** `approved` decides from the resume's payload, and the kernel does
  not check who sent it: whoever calls `harness.resume(sessionId, payload)`, or `send` with
  `resume` on the host, is the reviewer. Authorize a resume as tightly as the actions it releases,
  at the layer that knows who may approve ("Act as the user"). An owner check alone lets a
  session's own user approve the calls a gate paused for someone else to review.
- The gate rules on the proposal: the model's input, or a reviewer's edit. An `aroundActionCall`
  layer is trusted code at the gate's level (it sits in the same `on` bag and can already skip
  `next` or answer for the action); it may transform the input it hands `next`, and the gate is not
  asked again. The executable's schema is the floor every input that reaches a body clears: a changed
  input is parsed as a fresh call's is, and one the schema refuses fails the call with
  `VALIDATION_FAILED` without running the body. What ran reaches the stream
  (`execution.started`, whose `actionId`, carried by the call's terminal too, joins the frame to
  its answer), `afterActionExecution` (`outcome.ran`) and the `executed` action (`ran`);
  the decision on the spine keeps the model's call.
- One pause holds every call of a batch that asked for approval, in the model's order: the
  `control.suspended` event's `details.calls` and the session's pause list each with its input and
  the hook's `message`. The batch's ungated calls run in the turn that pauses, so their results do
  not wait for a reviewer. On resume `approved` is asked once per gated call, in that order, with
  the one payload (index it by `actionId` or by position), and one turn answers them all. An action
  that hands off with `defer`, or re-enters, still pauses alone; beside gated calls it is answered
  as not run and the model calls it again.
- Executables declare opaque `labels`, which reach the hook as `info.spec.labels` and the model on `ModelAsk.executables`, and are never read by
  the kernel. A delegate takes them as `asExecutable({ labels })`.
- With a `sessionReducer`, every settled action dispatches an `executed` action into
  `sessionState`, which hooks read as `ctx.sessionState`, so totals persist with the session. The
  reducer receives each one as `ExecutedAction`, with no cast: labels, status, byte counts (of
  the proposal, and of the output as the executable returned it, before any bound), the input as the gate saw it, and `ran.input` when an `aroundActionCall` layer
  changed it.
- A `GuardPolicy` in the harness `guards` can end the turn. With `scope: 'local'`, the default, it
  sees its own level's events; with `scope: 'all'`, every delegate's too. Set `observes` to a list
  of `RuntimeEvent['type']` values to skip other event types (such as streaming `execution.partial`
  deltas).
- The gate, `approval` and `guards` hold inside every `asExecutable` delegate too (Extending the loop).
  A guard keeps its state per level: inside a delegate it starts fresh and counts that
  delegate's events alone; with `scope: 'all'` the parent's level sees them too and counts the
  run. The parent's level has seen a child's events before its next batch is gated, so the
  parent's own crossing call never runs; a child's call can start before the parent's level sees
  that child's audit, since a delegate's events are buffered toward its parent, not held until the
  parent's level observes them. A run-wide count is exact before a call only for the root's own
  calls.

An executable that suspends is resumed from the log, and the kernel restores nothing the call depended
on: on resume it works from its suspension `state`, or re-establishes the world from it, never
from memory of the earlier run. `examples/recipes/src/02-approval` is one: a `transfer` executable that
pauses before its body runs, resumed with the reviewer's answer by a new harness over the same
directory.

`examples/action-policy` builds one policy from these: a source × sink × volume gate that reads
`labels.classification` and `labels.sinkKind`, a session-state reducer of its totals, an export
budget and an action budget as guards, and a guard that ends the turn when an action's output fails
its `outputSchema`.

### Act as the user

Roke does not mint, hold, or exchange credentials, and it authorizes no caller. Five things follow:

- **The kernel does not authorize.** No call on the host, the log or the harness names who is
  calling, and none is refused for it. Whoever holds a session id is served.
- **A session id is routing, never a credential.** It says which session; it does not say who may
  use it.
- **The layer that holds the authenticated identity authorizes.** Your transport (the verified
  token, the session cookie) reads `SessionLog.ownerOf(sessionId)`, compares it with its principal,
  and refuses before it calls `send`, `subscribe`, `stop`, `fork` or `delete`.
  `examples/simple-server/src/app.ts` is the recipe.
- **A resume approves.** A `send` that carries `resume` answers the calls a gate paused, so it
  needs the approver's authorization, not only the owner's ("Gating actions").
- **What you export is yours.** Events shipped into logs, OTEL or a UI carry what the session
  holds; what leaves the process, and to whom, is the consumer's choice.

An error's `message` is for your logs, never a client. It can hold an upstream provider's response
body, an executable's own exception text, or a store's file path. Send a client
`toClientError(error)` instead: `{ code, message, retryable }`, whose `message` is the error's
`clientMessage` if it has one, or the phrase `CoreErrors` defines for its code, and never the
original text. An executable that throws a `RokeError` with `clientMessage` chooses what a client
reads for it.

```ts
import { toClientError } from '@expediagroup/roke/core';
import type { RuntimeError } from '@expediagroup/roke/core';

function forClient(error: RuntimeError): { code: string; message: string; retryable: boolean } {
  return toClientError(error);
}
```

How identity travels once a call is admitted:

- `metadata` comes only from the request (`turn`, `send`) or the resume that started the turn. It is
  never written to the log or replayed; a resume without it runs executables with `ctx.metadata`
  undefined, and recovery re-runs calls under the current turn's metadata.
- A request the host runs again after a restart has no caller, so it has no `metadata` of its
  own. What it may run as is the caller's choice, made at `send`: `delegation` (JSON: scopes, a
  tenant, a claim set, never a secret) is written into the admission verbatim, and the host's
  `replayMetadata` provider turns it back into metadata for the replayed attempt, bounded by
  `hookTimeoutMs`, with the session's stored owner. Without a provider a replay runs with
  `ctx.metadata` undefined; a provider that fails settles the request failed rather than running
  it with none. The actor, when you want it on record, goes in `delegation` too: caller-asserted,
  written verbatim, never verified. There is no field for it.
- It reaches every executable, nested executable and delegate (`asExecutable`) unchanged.
- Identity is not metadata. `ctx.ownerId`, `ctx.sessionId` and `ctx.harnessId` are the session's:
  `ctx.ownerId` is the session's owner, recorded at `create` and read from the log, never the
  caller of this turn. A turn's `ownerId` is read only when it creates a session; on an existing
  one it is not consulted. Every executable, nested executable, approval and suspend callback, and hook sees
  the same values. A delegate inherits the owner, with its own `sessionId` and `harnessId`; its
  branch is minted under the parent's owner, and a resume naming a branch the parent does not own
  is refused. They are absent only where no session exists: an `Executable` run outside a harness,
  a compaction summarizer's model calls.

Executable authors read whose session it is from `ctx.ownerId` and the caller's scopes or credentials from
`ctx.metadata`, and fail closed without them. The kernel verifies neither who is calling nor the
scopes: those are what the caller asserted. Never hold a client with broader access than the
caller, and return only what this user may see; the kernel cannot verify that last part.

### Observing a finished turn

`on.afterTurn(context)` runs once a turn's records are committed and its terminal event is out, as
its own observable execution. It gets the turn's exchange, result, owner, and request metadata,
`request` (the `TurnOpening` the turn was seeded with, `{ kind: 'request', content, metadata? }` or
`{ kind: 'resume', payload, metadata? }`; a fresh turn's `requestId` is `spine[0].requestId`),
`committed` (the slot and position of the turn's final commit: after the session's earlier
commits, and under `sqliteStore` a change-feed position), a `signal` bounded by
`hookTimeoutMs`, and `emit` for its own calls. It cannot change session state, and it is skipped
for a paused turn and for a turn whose save failed. Under the host the result settles before it
and the session's next turn waits for it; a caller draining the turn's `events` waits for it. It
runs once and is not replayed: afterTurn is the prompt, the change feed is the record.

### Projections

Anything projected from the log (long-term memory, a search index, analytics) reads it from the
slot's change feed, so it resumes after a crash instead of losing the turns whose afterTurn never
ran. `store.changes(slot, { after, lineage })` (on the `sqliteStore`) returns the slot's commits
after a position the consumer holds, in commit order, each carrying the session id and the
records it committed, plus `title`, `branched` and `deleted` changes. A consumer advances its
cursor to the page's `cursor` and passes it back whole (`lineage` is not needed at `after: 0`): a
page carries at most 1000 records, and one that ends inside a large change (a fork of a long
session) returns a cursor whose `seq` is the last seq it carried, so the next read gets the rest.
The feed is the `sqliteStore`'s, not part of the `RecordStore` contract: `memoryStore` has none and
the conformance suites do not cover one. The log keeps no cursor and delivers at least once, so a
consumer applies changes idempotently by `(sessionId, seq)`. A cursor behind a prune gets a `gap` naming the session and its retained
floor (`inspect(sessionId)` is the rebuild). `reset` means discard everything projected from the
slot and read from 0; it is given for a cursor from another lineage (a restore starts a new one),
past the slot's head, or below the position of a `deleted` change the slot has purged (`after: 0`
is never a reset). Under `retention: 'all'` a slot writes no `gap`. A `deleted` change holds the
session id, `<slot>.<random>` (or `<slot>.<digest>` of the owner and a handle, which a later
create with the same pair can bring back under the same id: treat its later changes as a new
session), whose slot is derived from the owner id, so it expires: `sqliteStore({ dir,
tombstoneRetentionMs })`, default seven days. Erasing a user does not wait for that:
`log.erase(ownerId, bound?)` (or `sqliteStore().erase`) writes no `deleted` change, purges every
one the slot holds, and moves the purge watermark to its own position, so every consumer of that
slot behind it gets one `reset`. `erase('anonymous')` erases every session created without an owner id.
Long-term memory as a feed consumer whose afterTurn is one `catchUp`:
`examples/one-log-host/src/memory.ts`. The kernel ships no model-facing executables.

### Branches

A branch is a session whose row links it to its origin: a kind, the origin session, and the seq
it branched at. There are two kinds. A `fork` is the user's: `fork(sessionId, throughSeq)` copies
the records through a seq under a random id, and the fork stays in `listByOwner` with its origin
on the summary. Under the default `retention: 'floor'` a fork before the commit that last moved the
floor is refused `SESSION_NOT_FOUND`: those records were pruned. `sqliteStore({ dir, retention:
'all' })` (or `memoryStore({ retention: 'all' })`) keeps every record, so a fork reaches any seq and
a feed cursor from 0 never meets a `gap`. `read` still starts at the floor, so a turn is unchanged;
the slot, its images and its restores grow with the history, and only `delete` and `erase` bound
it. A `delegate` branch is a delegate's working: `asExecutable` opens it in the parent's slot under
`branchSessionId`, a digest of the parent session, the call's `action-intent` seq and
its `actionId`, so the same call always names the same branch. `listByOwner` hides delegate branches
unless `delegates: true`; `branches(sessionId)` lists a session's direct branches of both kinds;
`delete` cascades through delegate branches and stops at forks. Each branch writes one `branched`
change to the feed at its creation. A parent that died mid-child gets an interrupted
answer for the call naming the branch, the actions it settled, the ones whose outcome is
unknown, and its last text, read from the branch's log with no model call and nothing re-run.

## Durability

Three layers, each a copy of the same bytes, none on the turn path:

1. **A persistent volume at `dir`.** Zero code. The slot files are SQLite in WAL mode; a process
   that dies loses nothing that flushed. Pinned to the node. The change feed is a read over this
   layer, and its positions are the same head images are named by. A request's admission and its
   settlement are records here too, so the inbox is as durable as the transcript.
2. **Slot images in `Blobs`**, a byte sink with a compare-and-swap put (`DirectoryBlobs` holds it
   within one process; use a store with a conditional write across processes).
   `sqliteStore().imageSlot` copies a slot whole to `slots/<n>/<epoch>-<head>.db` and swaps
   `slots/<n>/current` onto it. Survives the node, and a host on another node restores a missing
   slot from its image on the first send. What is at risk is what landed since the last image, so
   intents and results flush as they happen and the host images every open slot that changed
   every `imageEveryMs` (default one minute), at `close`, and on request (`imageSlot`,
   `imageAll`). Watch imaging with the store's `observe`: every image ends `imaged`, `fenced` or
   `image failed` there, subscribed session or not. An image is the whole slot, so
   `erase(ownerId, bound?)` is one call: it deletes every session the user owns, forks and
   delegate branches included, images the user's slot and prunes every older image, and resolves
   `{ sessions, images }`; without `blobs` the local delete is the whole erasure.
3. **Replicated blob storage**, when a deployment supplies a `Blobs` that writes another copy.

A call that is not idempotent and lost its result is answered as interrupted, outcome unknown,
and never run again. An executable that can find out what it already did declares `idempotent: true` and
looks its effect up by `(ctx.sessionId, ctx.actionId)` before acting: recovery reruns a lost
idempotent call under the same two ids while its request is live, so the body answers from the
external system's record, and returns an error, not an action, when that record cannot say. This
needs the call's decision committed: the default `step` does that; under `turn` a batch of only
idempotent calls is staged, the model call is repeated after a crash, and the new call carries a
new `actionId`, so key the effect by something the action's input fixes (a merchant reference the
model cannot re-roll) or use `step`. `examples/tool-reconciliation` kills a charge at each point
and recovers it.

The correctness guarantees hold over any store and either commit policy: exactly-once settlement
of admitted requests, at-most-once execution of non-idempotent executables, no re-run of recorded work,
fenced writers. What a consumer trades is the recovery point (how much of an interrupted turn
survives) against the failure domain (what failure the state survives at all): SQLite on one node
recovers from the last settled action and loses, with the node, what trails the last image; a
store over a network keeps state off the node at a coarser recovery point. The choice is the
`commit` policy on the harness config:

```ts
import { openHarness } from '@expediagroup/roke';

await openHarness({ store, model, executables, commit: { at: 'turn', checkpointEveryRounds: 4 } });
```

- `{ at: 'step' }`, the default, commits at every flush the loop makes (`FlushReason`: `intent`,
  `batch-start`, `result`, `batch-settled`, `commit`).
- `{ at: 'turn' }` commits the `action-intent` before a body that is not safe to re-run and the
  turn's end, and stages the rest; `checkpointEveryRounds: n` adds every n-th settled batch, a
  finer recovery point for one more round trip every n rounds.

The policy never depends on the store: a remote store under `step` is correct and pays a round
trip per flush. `docs/storage.md` has the two axes side by side, the round trips per turn, and the
deployment shapes.

Reference: `ARCHITECTURE.md`, `docs/storage.md`, `docs/deployment.md`, `docs/axioms.md`,
`DESIGN_LOG.md`, `CHANGELOG.md`.
