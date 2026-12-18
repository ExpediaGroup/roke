# Roke

**A durable execution kernel for building the next generation of agentic and autonomous systems in TypeScript.**

You define how your system makes decisions and what it needs to remember.
Roke runs the decision loop, executes actions within limits and records the
results so the system can recover after a crash.

You can build an agent or an entire agent framework from the same primitives.

[Install](#install) · [Run your first turn](https://opensource.expediagroup.com/roke/usage.html#models) · [Task index](#task-index) · [Architecture](https://github.com/ExpediaGroup/roke/blob/main/ARCHITECTURE.md)

## The idea

A `Model` defines its own state and decides what to do next. For a chat agent
the state is a transcript and `decide` calls an LLM. For a boiler controller the
state might be the latest reading and whether the engineer has been paged.
Its `decide` can be a TypeScript function that checks a threshold.

A harness connects the model to its actions and a store. A turn starts with
input or a resume and can include several decisions. A session keeps the history
across turns. The process running the loop is the worker.

Your application could send readings on a schedule and let the controller
handle them without a conversation. To distinguish a normal heating cycle
from an unusual temperature rise, you could also use a fast classifier
(System One) or a reasoning model (System Two). Each can implement `Model`
and run in its own harness with the same limits, streaming and recovery rules.

You can [compose those harnesses](#delegation) or use the [public primitives](#shape)
to build a different runtime. The built-in chat model uses those same primitives.

| Model | What `evolve` builds | What `decide` does |
|---|---|---|
| Sensor rule | Latest reading and whether paging succeeded | Ask to page an engineer or finish |
| Chat assistant | A transcript | Ask a provider for tool calls or a reply |
| Program (concept) | A saved continuation and action answers | Run the program until it requests an action or finishes |

An LLM could write a ticket router that reads the team label directly and asks a chat agent for
help only when the label is missing.

A program adapter could save a continuation in `Decision.body`. Roke records the decision and the
action's answer, so `evolve` can pair them and `decide` can resume the program.

A *fold* rebuilds state by applying recorded facts in order. Roke folds the session
log into the *spine*, the entries still in use after compaction. The loop then
applies `evolve` to those entries to rebuild model state. It records and applies
each decision unless it's a partial finish or fails output validation.

```
          you write                               the kernel does
┌──────────────────────────────┐   ┌─────────────────────────────────────────────┐
│ Model<D, S, B>               │   │ state = init(request)                       │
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

Rebuilding state runs `init` and `evolve` without calling a provider or executing actions. Only
`decide` chooses actions.

- `init(request)` starts with `{ kind: 'request', input }` or `{ kind: 'resume', payload }`. It
  has no history yet.
- `evolve(state, entry)` applies one `opening`, `decision`, `answer` or `summary`. It runs over
  the entire spine at the start of each turn. For large states, update and return the same object
  to avoid copying it per entry.
- `decide(ask, ctx)` receives a `ModelAsk` with `state`, `executables`, `listedExecutables`,
  `data` and `iteration`. The process returns a `Decision` in its terminal event. It can request
  only the actions in `executables`. Even when `beforeExecutableSelection` narrows that list,
  `listedExecutables` remains the same array of registered executables in registration order.

Repository validation typechecks the `ts` blocks in this guide and the example READMEs against the
built package. The snippets assume you supply `provider`, `system`, `store`, `executables` and
`model` where needed (see `scripts/doc-snippets-prelude.d.ts`). They import or declare everything
else. Validation skips blocks marked `unchecked`.

This counter calls `now` twice. Reading `turn.events` drives execution, so consume the stream
before awaiting `turn.result`.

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
const turn = harness.turn({ input: 'start' });
for await (const event of turn.events) {
  console.log(event.type);
}
console.log((await turn.result).text); // asked the time twice
```

Roke records executable results as JSON. The model sees the same value during execution and
recovery. A `Date` becomes an ISO string. A cycle, `bigint` or function produces
`ACTION_OUTPUT_NOT_JSON`.

A chat model receives strings as text and other values as JSON. Return `chatContent([...])` to
include images or audio.

In `chatModel`, `decide` calls an LLM. The provider in this example comes from
`examples/integrations/models`.

```ts
import { chatModel, memoryStore, openHarness } from '@expediagroup/roke';
import { createResponsesProvider } from 'models'; // examples/integrations/models

const provider = createResponsesProvider({ modelId: 'gpt-5.4', fetch }); // a fetch that adds your key
const model = chatModel({ provider, system: 'You plan trips. Ask before booking.' });
await using harness = await openHarness({ store: memoryStore(), model, executables });
```

## What it guarantees, what you choose

| Roke enforces | You choose |
|---|---|
| Rebuild state from recorded facts without repeating settled work. | Define the model and its state. Use a [persistent store](#writing-a-store) such as `sqliteStore` across restarts. |
| Commit intent before a non-idempotent action. Report a missing outcome as unknown. | [Reconcile external effects](#durability). Set `idempotent: true` only when repeating a call is safe. |
| Fence a stale writer with `SESSION_FENCED` when another worker claims the session. | Route work to the worker that owns the session. |
| Bound time, iterations, tokens and buffers. Delegates inherit equal or tighter limits. | [Gate actions](#gating-actions) and compose harnesses with `asExecutable`. |
| End each execution with one result. A turn reports completion after saving or reports the save failure. | [Observe the stream](#extending-the-loop) and build [projections](#projections) from the change feed. |

A session can span months even though each turn has a time limit. A suspended action can wait for
a callback after the worker exits. Your application authenticates the callback and
[authorizes the resume](#act-as-the-user).

Restricting which executables a model can call leaves the full catalog visible in
`listedExecutables` (`listedTools` in chat). Leave sensitive tools out of the registry.

### Examples

| To see | Open |
|---|---|
| A rule that pages an engineer | `examples/process-model` |
| Chat with memory projected from the log | `examples/one-log-host` |
| A harness running as another’s action | `examples/recipes/src/05-sub-agent` |
| Multiple workers sharing Postgres | `examples/scale-out` |
| A payment reconciled after a crash | `examples/tool-reconciliation` |

You supply the tools, provider adapters, planning and memory policies. Your application schedules
requests and coordinates workers. See
[non-goals](https://github.com/ExpediaGroup/roke/blob/main/docs/non-goals.md).

## Install

```sh
bun add @expediagroup/roke zod   # or: npm install @expediagroup/roke zod
```

If you prefer `from 'roke'` or `from 'roke/host'`, install an alias with
`bun add roke@npm:@expediagroup/roke` or `npm install roke@npm:@expediagroup/roke`.

Run the [sensor example](https://opensource.expediagroup.com/roke/usage.html#models)
as `bun triage.mts` (Bun 1.2+) or `node triage.mts` (Node 24+). The `.mts` extension
selects ES modules even in a CommonJS project. The example imports `zod` directly.

The session log uses `bun:sqlite` or `node:sqlite`. Development, tests and repository examples use
Bun.

You'll find `examples/`, `docs/`, `ARCHITECTURE.md`, `DESIGN_LOG.md` and `CHANGELOG.md` in the
[repository](https://github.com/ExpediaGroup/roke).

## Shape

Import from the package root or a public entry point. The root re-exports every module except
`host`.

| module | owns |
|---|---|
| `core` | Public contracts including `Executable`, `RuntimeEvent`, `Model`, `SpineEntry`, `ModelAsk`, the session record schema and `RecordStore` |
| `runtime` | Stream operators, execution limits, suspension and the session fold |
| `loop` | Model state, decisions, action execution, hooks, middleware and pipeline stages |
| `chat` | `chatModel`, transcript and stream types, `chatContext`, `chatGuidance`, `systemPrompt`, context windows, projections, `CompactionStrategy` and structured output |
| `session` | `SessionLog` over a `RecordStore`, `sqliteStore` (one file per slot), `memoryStore` and the store conformance suite |
| `harness` | `openHarness`, `Extension` and `harness.asExecutable`. The harness binds the loop to a session log and manages the scope of its turns. |
| `host` | `createHost`, a serial mailbox per session, subscriptions and residency. Stores with `slotOwnership`, including `sqliteStore`, also support slot routing, events, imaging and `release(slot)`. |

If you manage state and storage yourself, import `roke/core`, `roke/runtime` and `roke/loop`.
These imports evaluate no code from `roke/chat`, `roke/session`, `roke/harness` or `roke/host`.
The chat module also loads independently of the session, harness and host.

Use `roke/harness` to connect the loop to a session log. Import the conformance suites separately
from `roke/loop/conformance`, `roke/session/conformance` and `roke/host/conformance`.

### Input framing

Roke passes your messages through as written. You can opt into a short preamble with
`systemPrompt`. The delimiters in `examples/input-framing` tell the model which text came from
outside your application. They can't prevent prompt injection.

The example's `wire` appends input handling instructions to your system text and wraps the text
added by `beforeModelCall`. Use the strategy's `frame` option for compaction summaries and
`wrapUntrustedText` for external text an executable returns. To remove the tags for display, load
the session with `harness.log.get(sessionId)` and call
`displayMessages(messagesOf(session.spine))`.

### Serving a model

This host stores sessions in SQLite and calls `recover()` on startup to pick up pending requests.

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

const result = await turn.result;       // derived from the same events
```

<a id="i-want-to"></a>

## Task index

| Task | Use | Shown in |
|---|---|---|
| run a model durably with executables | `openHarness({ store, model, executables })` over `sqliteStore` or a persistent `RecordStore` | "The idea"; `examples/process-model` |
| serve many sessions: stream, reconnect, recover after a restart | `createHost` from `roke/host`: `send`, `subscribe`, `recover`, `stop`, `fork` | "The host"; `examples/one-log-host` |
| follow a session's requests from one stream: owed, running, settled | `seedRequestView`, `foldRequestView`, `RequestStatus` from `roke/host`; `isRequestNotice` to handle one notice yourself | "Following a session from one stream" |
| tell a subscriber it missed events, or why its stream ended | `isStreamNotice`, `StreamNotice` from `roke/host` | "Following a session from one stream" |
| define an executable (a chat model's tool) | `createExecutable` | "The idea" (the counter); `examples/recipes/src/01-chat-tool` |
| return an image or audio from an executable | `chatContent([...])` as the executable's return | "The idea" |
| send a sensor reading or job as JSON | `input` as any JSON on `turn` and `send`; `Model.input` refuses a malformed one before it is recorded | "One way in"; "What a model is"; `examples/process-model` |
| send text and an image in one turn | `input: chatContent([text, image])` on `turn` and `send` | "One way in" |
| implement a custom model | `asModel` with `stateless` or a state of your own (`transcript` if it reads chat messages); `reading` to keep a projection of each entry; `index` for what search finds it by; `foldModelState` for a loop of your own | "What a model is"; `examples/process-model/src/triage.ts` |
| model a program that can request help | `asModel`, a continuation in `Decision.body` and a chat harness exposed via `asExecutable` | "The idea" (concept), "What a model is" |
| use an LLM as the model | `chatModel`, `chatProvider`, `systemPrompt` | "What a model is"; `examples/integrations/models` (the Responses API) |
| ask for structured output | `outputSchema` on the request | "What a model is" |
| pause for a person before an action runs | `on.beforeActionExecution`, the harness `approval`, `ApprovalDecision` | "Gating actions"; `examples/action-policy`; `examples/recipes/src/02-approval` (an executable's own `suspend`) |
| filter actions, add context or trace a call | `on`: `beforeExecutableSelection`, `beforeModelCall` (`chatContext` for a chat model's words), `eachEvent`, `aroundModelCall`, `aroundActionCall`; `mapModelText` | "Extending the loop", the hook table |
| include guidance with an action result | `transientData: [chatGuidance([message])]` on `createExecutable` | "What a model is" |
| stop a turn on a budget or a condition | harness `guards` (`GuardPolicy`); `tokenBudget`, `iterationLimit` | "Gating actions"; "Extending the loop"; `examples/action-policy` (`exportBudget`, `toolCallBudget`, `strictOutputSchema`) |
| bound what one model call sends | `chatModel({ window, capacity, project })` | "The window"; `examples/compaction-strategies` (`recentExchanges`, `relevantTo`, `recentWithinBudget`, `argumentTruncation`) |
| keep a long session small | `chatModel({ compaction })`, `CompactionStrategy` | "The window"; `examples/compaction-strategies` (`SlidingWindowCompaction`, `SummarizingCompaction`) |
| identify untrusted input | `input-framing`'s `wire({ system, on })`, into `systemPrompt` and `on` | "Shape"; `examples/input-framing` |
| pass caller identity and credentials to executables | `metadata` on `turn` and `send`, `ctx.ownerId`; `delegation` and `replayMetadata` for a replayed request | "Act as the user" |
| authorize a call on a session | `SessionLog.ownerOf`, compared at the transport before the call | "Act as the user"; `examples/simple-server` |
| show a client why a turn failed, without leaking internals | `toClientError(error)` (`roke/core`) on an event's or a result's `error`; `message` stays in your logs | "Act as the user"; `examples/simple-server` |
| run a harness as another harness's executable (delegate) | `harness.asExecutable`, `mergeBounds` | [Delegation](#delegation), [Branches](#branches), `examples/recipes/src/05-sub-agent` |
| keep state hooks need across a compaction | `openHarness({ initialSessionState, sessionReducer })`, `ctx.sessionState` | "What a model is"; `examples/action-policy` (`exportVolumeReducer`) |
| project the log: memory, a search index, analytics | `store.changes(slot, { after })`; `on.afterTurn` to trigger a read | "Projections"; "Observing a finished turn"; `examples/one-log-host/src/memory.ts` |
| store the log somewhere else | implement `RecordStore` (`roke/core`); `Blobs` for images | "Writing a store"; "Durability"; `docs/storage.md`; `examples/scale-out/src/postgres-store.ts`; `examples/recipes/src/04-store` (over `Map`s) |
| trade recovery point against round trips | `openHarness({ commit })` | "Durability" |
| reconcile an action's effect after a crash | `idempotent: true` on `createExecutable`, with a body that looks its effect up by `(ctx.sessionId, ctx.actionId)` before acting | "Durability"; `docs/storage.md`; `examples/tool-reconciliation` |
| check your work | `modelConformance` (`roke/loop/conformance`), `recordStoreConformance` (`roke/session/conformance`), `hostConformance` (`roke/host/conformance`); each takes your runner's `describe` and `it` | "What a model is"; "Writing a store"; `examples/integrations/models/src/conformance.test.ts`; `examples/scale-out/src/postgres-store.test.ts` |

### What a model is

A model defines the state it needs to produce a `Decision`. A rule might count actions, a chat
model builds a transcript and a judge might track probabilities for a set of options. In each case
a model call means one invocation of `decide`.

At turn start Roke records the opening and any answers from recovery or a resume, then rebuilds
state from the spine. Compaction also triggers a rebuild. Between rebuilds the loop calls `evolve`
once per new entry and keeps only the latest state. The loop never inspects that state, so you
control its size and the cost of updating it.

#### Reading the spine

Use `entry.kind` to distinguish entries.

| Kind | Fields |
|---|---|
| `opening` | `input` contains the original JSON. A request has a `requestId`. A steer sets `steer: true` and a resume sets `resume: true`. An opening without either flag is a request. |
| `decision` | `op` is `act` or `finish`. An act lists `actions` in order as `{ id, name, input }`. A finish has no actions and uses `text` or, when there's no text, `structured`. The model can record a `body` with either decision. |
| `answer` | `actionId` identifies the call. `status` describes the outcome. `output` contains the JSON result unless the executable returned nothing or a bound dropped it. `cut` indicates that a bound changed the output. |
| `summary` | Compaction replaced earlier entries with a JSON `body` that the model interprets. |

When Roke generates an error answer, `output` is `{ code, message, details? }`. With
`ACTION_OUTCOME_UNKNOWN` the action may have run and Roke didn't repeat it. With `CANCELLED`
there's no result and the call is safe to repeat. With `SUSPENDED` the call needed input it
couldn't get here.

For chat, `ChatSummary` is `{ kind: 'chat.summary', side, blocks, metadata? }`. It preserves the
side, content blocks and strategy metadata. Chat reads other summary bodies as user input.

`messageOf(entry)` converts one entry to a chat message. Use `reading(entry, read)` to cache your
own pure projection. An entry caches only its first reader's result while resident. Roke compares
readers by identity, so reuse a module-level function.

For state scoped to a turn, reset on an opening with neither `steer` nor `resume`. For session
state, keep the accumulated value. Use `foldModelState(model, request, entries)` from `roke/loop`
to rebuild model state in your own loop.

#### Input and search

If the model declares an `input` schema, `turn` validates requests before opening a session and
the host validates `send` before admission, including steers. Invalid input fails with
`INPUT_SCHEMA_INVALID` before Roke records anything. Validation preserves the original input even
if the schema defines a transform.

Check `resume` before casting an opening. Resume payloads and steers from a custom
`SteeringSource` bypass request validation. Validate those steers yourself.

`inputBlocks(input)` converts strings to text blocks, `chatContent([...])` to its blocks and other
values to compact JSON. If you build on `transcript`, use `input: chatInput` to restrict tagged
input to text and images, as `chatModel` does.

On a store that supports search, the log calls `index(entry)` once as it records each entry,
including summaries. Return `undefined` or `''` to skip an entry. Without `index` the model
indexes nothing. Changing the function affects only future entries. A search hit identifies the
entry by `id` and `kind`.

`chatModel` uses `chatIndex` to index text blocks and result text. It excludes thinking, actions
and media. A model built on `transcript` can set `index: chatIndex`.

#### State for hooks and guards

Hooks, guards and extensions can track spend, quotas or IDs across turns with
`openHarness({ initialSessionState, sessionReducer })`. Roke reduces executed actions into
`ctx.sessionState`. The model can't read that state.

Each answer shares its record budget with the reducer checkpoint. Keep the checkpoint small. If
the reducer throws or the checkpoint won't fit, the turn fails with the known answer and the
previous state. The checkpoint survives compaction.

Parallel actions can finish out of order. Roke delivers events and `afterActionExecution` hooks in
proposal order, but each hook sees the snapshot from when its action finished. If the second
action finishes first, the first hook sees both results and the second sees only its own. Counters
can go backwards between hooks.

#### Data available to a model call

Roke freezes `ModelAsk` and copies `executables` and `data`. The model still owns `state` and may
mutate it. `transcript` does this.

| Field | Value |
|---|---|
| `executables` | Actions available after `beforeExecutableSelection` |
| `data` | Successful executables' `transientData` since the last call, then `beforeModelCall` data in registration order |
| `iteration` | Current loop iteration, exposed to hooks as `iterations` |
| `outputSchema`, `validation` | Requested schema and the last structured output failure |
| `spine()`, `search(query)` | Read live entries with IDs or search on demand. Both require a session log. Search also requires store support. |

The kernel neither records nor interprets `data`. Narrow values by your own discriminant. Chat
reads only `chatContext` and `chatGuidance`. On-demand history access avoids copying the entire
session into every call.

`openHarness({ store, model, executables })` infers the `Harness` types from `Model<D, S, B>`. `D`
types the decision detail on `TurnResult`, `S` the state and `B` the recorded JSON body available
to `evolve`.

The outer execution has `kind: 'turn'`. Each call has `kind: 'model'`, with the producer's `id`
and `name` identifying the model. Optionally set `provider` on `ChatSource` or the `asModel`
reference. Roke copies that opaque string to the model's own events, including a failure promoted
by retry. Window progress and events generated by the loop or retry omit it.

#### Decisions

Return `{ kind: 'act', actions }` to request actions. Each action is `{ name, input, id? }`. Roke
assigns missing IDs and can reject, gate, suspend or run each call. To suspend, request an
executable that suspends.

Return `{ kind: 'finish', text?, structured?, partial? }` to end the turn. Set `partial` if an
output limit or deadline cut the response short.

Use `body` for JSON that `evolve` will need later. When the model declares a body schema, Roke
validates the recorded JSON against it. Chat uses this field when the actions and final text alone
can't reconstruct the reply. It preserves the order of thinking, intermediate text, provider data
and references to actions and final text.

Use `detail` for data that belongs in `TurnResult.detail` and the stored result. It doesn't appear
in the spine. The kernel doesn't interpret either field.

A model can declare an `identity` of `{ id, version }`. Each `state` record includes that identity
or `'none'`. A mismatch fails the turn with `MODEL_MISMATCH` before Roke rebuilds state. Every
`chatModel` uses `{ id: 'roke.chat', version: 1 }` regardless of provider.

#### Chat

`chatModel({ provider, system, window?, capacity?, project?, compaction?, estimateTokens?, contextPlacement? })`
in `roke/chat` uses `transcript` as its state and calls an LLM in `decide`.

`transcript` appends each cached `messageOf(entry)` in place. It groups answers and an opening
following an answer into one user message so the provider sees one response to its tool calls. Use
`messagesOf(entries)` to build that transcript.

Each `ChatCall` includes `{ system, messages, tools, listedTools }`. The messages include the
selected window or full transcript, followed by guidance, context and any structured output
instruction. `carriedMessages(ask.data)` extracts only `chatGuidance` and `chatContext`. Chat
ignores other values when building the request and counting tokens.

With `contextPlacement: 'turnStart'`, chat inserts the instruction and context after the last user
message with text. That can be the opening, a steer grouped with results or a user-side summary.
Guidance and validation retries stay at the end. A provider can reuse the common prefix until the
first message that changes. When no user message contains text, chat falls back to the default
`'tail'` placement and emits `'transient anchor lost'`.

`tools` reflects the current selection and `listedTools` the full registry. A provider can send
the full list with a separate allowed subset to preserve its prompt cache. The window counts only
`tools`, so budget for the difference in `capacity`.

Implement `streamChat` to build the provider request, authenticate and classify errors. Wrap it
with `chatProvider({ modelId, provider?, streamChat })` to create a `ChatProvider`. The
constructors in `examples/integrations/models` accept an optional `provider`. Wrap `streamChat` to
inspect or change the provider request. `aroundModelCall` sees the generic ask.

Supply `system` as a string or system blocks. Use `systemPrompt(text)` to prepend a short
description of the execution environment to your text in one cached system block. It explains that
the model runs in a loop and tools requested together run concurrently. That's useful when one
tool depends on another's output. A plain string goes through unchanged.

Set `capacity` to the provider's context limit less your output allowance (`max_tokens`). It
requires a `window`. The window and compaction share `estimateTokens`. Without either, Roke never
calls the estimator.

#### Custom models

Pass `init`, `evolve` and an async generator for `decide` to `asModel`. Use `stateless` when the
model needs no state or `transcript` to accumulate chat messages. `asProcess` builds a general
process. Chat's `adaptModelStream` converts an existing chat stream into a model call.

A partial result or terminal event commits the attempt, preventing a retry from replaying it. A
progress note commits only if its details include `[CONTENT_DETAIL_KEY]: true`.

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

    if (celsius > LIMIT_CELSIUS) {
      if (!executables.some((executable) => executable.name === 'page_oncall')) {
        return { kind: 'finish', text: 'Over limit, paging unavailable.', detail: { ruleId: 'over-limit-unpaged' } };
      }

      return { kind: 'act', actions: [{ name: 'page_oncall', input: { sensor } }], detail: { ruleId: 'over-limit' } };
    }

    return { kind: 'finish', text: `${sensor} is within limits`, detail: { ruleId: 'within-limit' } };
  },
}, { id: 'rules:triage', name: 'triage' });

await using harness = await openHarness({ store, model: triage, executables: [pageOncall] }); // Harness<RecordStore, { ruleId: string }>
const turn = harness.turn({ input: { sensor: 'boiler', celsius: 95 } });
for await (const event of turn.events) {
  void event;
}
const result = await turn.result;
```

`asModel` emits one start and one terminal event. It converts a thrown error to a failed outcome
and checks for cancellation between steps.

After a provider call, yield a usage note. `asModel` sums those notes into
`execution.completed.metadata.usage` for `tokenBudget` and the turn's token stats. Usage stays out
of the decision and doesn't produce a separate event.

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

#### Structured output

With `outputSchema`, Roke validates only `finish.structured`. If it's missing or invalid, the loop
skips recording that finish, emits `structured output validation failed` and asks again with
`ask.validation` set. The iteration limit still applies.

Your model decides how to request JSON. Chat adds the instruction and any retry message to the
provider request without modifying the transcript. It parses the whole reply or a fenced JSON
block into `finish.structured`.

`TurnResult.stopReason` describes the final model call. It's `'actions'`, `'finished'` or
`'partial'`, and absent if the call failed, timed out or never started. `detail` comes from that
call. Chat exposes the provider's value in `detail.providerStopReason`.

To stream an answer, pass events to `createTurnAnswer().observe`. On a subscription that may start
mid-turn, initialize it with `createTurnAnswer(event.rootExecutionId)`. The returned
`{ owned, delta? }` marks only the turn's own model calls as `owned`. It excludes delegates,
actions and compaction. A delta is `{ kind: 'text' | 'thinking', value }`. Joining the text deltas
gives `TurnResult.text`.

Run the model conformance suite with your test runner's `describe` and `it`. It uses
`node:assert`, so both `bun:test` and `node:test` work. It checks lifecycle events and failures,
then runs a turn and compares the live state with a rebuild from the final spine.

```ts
import { describe, it } from 'bun:test'; // or 'node:test'
import { modelConformance } from '@expediagroup/roke/loop/conformance';
import type { Model } from '@expediagroup/roke';

declare function myModel(): Model; // the model under test
declare function flaky(): Model; // one whose call fails retryably

modelConformance({ describe, it }, 'custom model', { answers: () => myModel(), failsRetryably: () => flaky() });
```

### Writing a store

A `RecordStore` (`roke/core`, types only) persists metadata and validated records. The store
treats each record as an opaque string. Roke manages cursors, staging, request admission and
settlement, resume claims and the fold. A transcript alone can't tell recovery which actions
started.

Use `create`, `meta`, `branches`, `list`, `title` and `delete` for metadata. Set `slots` to 1 for
an unpartitioned store. Implement `pendingSessions()` for startup recovery. Both `search` and
`close` are optional. The harness closes the store last.

#### Ownership

At turn start, `claim(sessionId)` returns `{ epoch, head }`. The epoch increases on each claim.
The log compares the committed head with its local cursor. A later claim fences the previous
owner. Every subsequent `append` from that owner fails with `SESSION_FENCED` and writes nothing,
even if `expectedHead` matches.

Fencing alone allows two nodes to take the session from each other on successive turns. Route
requests to one owner or implement leases. A store can reject a claim with `SESSION_BUSY` and
implement `release(sessionId, epoch)`. Roke releases a turn's claim after its final commit. For an
admission, halt or settlement outside a turn, it releases the claim when the write commits or
fails.

#### Reads and writes

`read` starts at the session's floor and returns records in `seq` order.
`append({ epoch, expectedHead, rows, floor?, pending, at })` commits all rows atomically. Check
the epoch first. If another writer already wrote `expectedHead + 1`, return
`SESSION_WRITE_CONFLICT`.

`fork` copies records through the requested sequence. Return `SESSION_NOT_FOUND` for pruned
records and throw `RangeError` unless the sequence is an integer between 0 and the head,
inclusive. Stores may keep records below the floor. Both `sqliteStore` and `memoryStore` accept
`retention: 'floor' | 'all'` and default to `'floor'`.

Without multi-row transactions, write each row under `(sessionId, epoch, seq)` and advance the
head with one compare-and-set. See `docs/storage.md` for the algorithm and for using
`(sessionId, intentSeq, actionId)` as an external idempotency key for a non-idempotent executable.

#### Store conformance

```ts
import { describe, it } from 'bun:test'; // or 'node:test'
import { recordStoreConformance } from '@expediagroup/roke/session/conformance';
import type { RecordStore } from '@expediagroup/roke';

declare function myStore(): RecordStore; // a fresh, empty store per call

recordStoreConformance({ describe, it }, 'custom store', () => myStore(), { search: false });
```

The suite checks the store contract and exercises recovery through `SessionLog`. It verifies that
intent survives a crash, recovery answers an interrupted non-idempotent call without repeating it,
only one caller can claim a resume and the turn commits before its terminal event.

Start with `memoryStore` for a small reference implementation. `sqliteStore` adds slot routing,
images, a change feed and full-text search. Images and the change feed are specific to SQLite.

The host accepts any conforming store. For a store behind a host, also run `hostConformance` from
`@expediagroup/roke/host/conformance` with the same arguments. The shared Postgres example in
`examples/scale-out` uses its own queue and a harness.

### The window

The window selects entries for one chat call. Compaction changes which entries remain in the
session.

Pass a `window` function to `chatModel`. It receives the ask and context. Read the active history
with `ask.spine()`, the request with `ask.state.request` and, on stores with search, matching
entries with `ask.search`. Chat skips the spine read when there's no window. The policy runs under
the model call's time limit. If it throws, the call fails.

Return entries in any order. Roke restores spine order and includes the following entries to keep
the exchange valid.

- The final decision and everything after it, plus the turn's opening and subsequent steers.
- Both sides of each action call and answer.
- The nearest preceding request, steer or user-side summary when a selected decision lacks a user
  message.

The `'window applied'` event reports `{ selected, of }`. It includes `unknown` for entries outside
the spine and `added` when Roke adds a user message.

#### Token capacity

With `capacity` set, the third argument is a `WindowBudget`. Its `remaining` amount accounts for
the system prompt, tools, guidance, context, structured output instruction and pinned entries. Use
`estimate(entries)` to estimate the cost of additional entries. Pinned entries cost nothing extra.

The event then includes `tokens: { capacity, remaining, estimated }`. The estimate reflects the
request after `project`. If it exceeds capacity, Roke emits one `control.warning` with
`guardName: 'windowCapacity'` and sends the request. The provider enforces the hard limit.

Negative `remaining` means even the required content exceeds the budget. Use `project` to clip
payloads for that call while preserving the originals in the log.

#### Selecting dialogue

```ts
import { chatModel } from '@expediagroup/roke';

const model = chatModel({ provider, system, window: (ask) => ask.spine().filter((entry) => entry.actions === undefined && entry.actionId === undefined) });
```

`examples/compaction-strategies` includes `recentExchanges(n)`, `relevantTo({ recent, matches })`
and `recentWithinBudget()`. The last fills the budget with the newest exchanges first.

```ts
import { chatModel, openHarness } from '@expediagroup/roke';
import { relevantTo } from 'compaction-strategies';

const model = chatModel({ provider, system, window: relevantTo({ recent: 2, matches: 3 }) });
await openHarness({ store, model, executables });
```

#### Compaction

Implement `compact` on the model to drop whole entries by ID and insert summaries. Without it the
history stays intact. Roke consults the model at turn start, on resume, before each model call and
once on provider overflow. The hook timeout applies.

Roke skips operations that reference missing entries or drop open calls, the final decision and
its answers, or a pending request's opening. Compaction can't rewrite a call or answer. An attempt
to do so produces `status: 'skipped'` with `reason: 'rewrites a fact'`.

Roke splits operations that exceed the record limit and skips summaries that won't fit or lack a
JSON representation. It records each summary's `body` as JSON so `evolve` sees the same value
during execution and recovery. After recording the changes, Roke rebuilds model state. A
compaction failure doesn't fail the turn.

For `chatModel`, supply a `CompactionStrategy`. It receives the unpinned transcript and the
estimated occupancy. Roke starts with the last reported prompt size or an estimate and adds
entries since that call. The estimate includes the system prompt and, once available, the call's
tools, guidance, context and instruction. Retained entries keep their IDs.

Each consultation ends with an `execution.progress` event from `turn:compaction`. Its
`CompactionProgress` includes the entry counts before and after in `details.entries`. Read
`details.status` to distinguish outcomes.

| Status | Meaning |
|---|---|
| `applied` | `dropped`, `inserted` and `records` describe the changes. |
| `skipped` | `reason` explains why Roke skipped the operation. |
| `declined` | The model returned no operation or selected no entries. A model-specific skip can emit its own `skipped` event just before this one. |
| `failed` | The model threw or timed out. Check `code`. |

See `examples/compaction-strategies` for sliding windows, summaries and argument truncation.
Truncation uses `project` because only the outbound request needs to change.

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

A `Turn` exposes an event stream and the result derived from that stream. Use `subscribe` to
follow a session across turns. On reconnect, pass `after: seq` to replay later events.

The host sends `ring reset` first if your cursor predates the replay buffer or exceeds the
channel's head. After eviction the same process continues numbering events from its previous high
point. A new process or another worker starts at 1. If that worker has already reached your old
cursor, it replays later events without a reset.

Each session buffers up to 2,048 events from the latest turn by default. Set
`policy.maxReplayEvents` at creation or call `host.configure({ maxReplayEvents: 128 })`. Use a
nonnegative integer. Zero disables replay while live delivery continues.

Lowering the limit discards older events immediately on existing channels. Raising it makes room
for future events. The limit counts events, so even a single tool result can consume considerable
memory.

`configure` also sets residency, concurrent turns, mailbox depth, the image interval and
`maxAttempts`. Invalid values throw an error naming the field. Changes leave the log intact.

On a slotted store, `host.recover()` scans up to four slots at a time. Pass
`host.recover({ slots })` to scan a subset. The scan limit is independent of `maxInFlight`,
which controls running turns.

#### Session ownership

Anyone with a session ID can call the host. Authenticate the caller in your transport and check
`SessionLog.ownerOf` before making the call. See [Act as the user](#act-as-the-user).

`create({ ownerId })` groups sessions by user, organization or workspace. One owner's sessions
share a slot. `listByOwner` lists them together and `erase(ownerId)` deletes them together. Derive
`ownerId` from the authenticated principal. Never trust a client-supplied value.

For a client thread ID such as an AG-UI `threadId`, use `create({ ownerId, handle })`. The same
pair always gives the same session ID without a lookup table. A predictable handle can produce a
predictable ID, which is another reason to check ownership.

Creating an existing session emits no events, writes nothing and leaves running turns alone.
Omitting `harnessId` accepts the existing harness. A different ID fails with `VALIDATION_FAILED`.

After `delete` or `erase` the same pair creates an empty session with the same ID in the owner's
slot. Treat changes after a `deleted` event as a new session.

#### Admission and retries

`send` writes a `request` record in its own transaction. `turn.admitted` resolves with the
position or the reason admission failed, such as invalid input, an unknown session or a full
mailbox. Once admitted, the request survives restarts. A request can take multiple attempts but
settles once.

Supply a `requestId` or read the generated ID from `turn.requestId`. Within that session, a retry
of a queued or running request shares its result. A settled request returns the stored result
without another execution. Its `actionLog` is empty because settlement doesn't store the log.
After compaction prunes the result, Roke remembers the last 64 pruned IDs and returns
`DUPLICATE_REQUEST` for them, even after eviction.

#### Stopping a session

`stop` aborts the local turn immediately and writes a `request` record with `op: 'halt'` covering
all earlier admissions. It returns a `Stopped` result without waiting for cleanup.

| Result | Effect |
|---|---|
| `cancelled` | The halt committed at the returned position. Covered requests can't start another model call or action, even after a restart. Unfinished requests settle with `CANCELLED`, which retries also receive. |
| `idle` | No pending requests. The host writes nothing, including for an unknown session. |
| `not-durable` | The write failed. The host emits `request write failed` with `op: 'halt'` and pauses the local queue until another stop succeeds or the host closes. |

A halt claims the session first. A turn on another node sharing the store fails its next commit
and starts no further unsafe action. The stopping host settles the covered requests even if the
session wasn't resident. A request admitted after a committed halt runs after the stopped turn.

After `not-durable`, new requests can still reach admission, but their results wait for another
stop or `close`. After a restart, requests without a durable halt can run.

#### Shutdown and recovery

`close()` rejects new sends and drains active turns for `closeTimeoutMs` (30 seconds by default).
It interrupts remaining turns, waits up to the same limit again, then closes extensions and the
store. The report includes `{ drained, extensions, store, errors }`. If the store throws during
close, the imaging report is absent and `errors` includes the exception.

Callers waiting on queued turns receive `HOST_CLOSED`. The requests remain pending in the log. A
new host runs them at `await host.recover()` or on the session's next `send`. Before each retry
the host records `op: 'attempt'`. After `maxAttempts` (default 3) the request fails with
`REQUEST_ABANDONED`.

Use `host.release(slot)` to transfer a slot while continuing to serve others. The host immediately
rejects requests for that slot with `SESSION_FENCED`, drains active turns under the same limits,
then images and closes the slot. The new owner picks up pending requests.

#### Forking a running session

`host.fork(sessionId, { throughSeq? })` returns the ID of a new, resident, idle session with the
same owner. The new channel opens with `session created` and its `origin`. The source emits
`session branched`.

By default, the fork copies through the latest turn-end `state` record. It skips a resume claim
because that claim has no pause. During a running turn, including a resumed turn, the default fork
therefore starts before that turn. Forking doesn't wait for, stop or fence the turn. Call `stop`
first if it shouldn't finish.

An unknown session or a default position pruned under `retention: 'floor'` fails with
`SESSION_NOT_FOUND`. An explicit sequence the store can't copy returns the store's error. Copied
admissions still address the source, so the fork starts with no queued requests.

#### Steering

`send` defaults to `deliver: 'queue'`, which runs requests in admission order. With
`deliver: 'steer'`, a running turn can take the input before its next model call as a new user
message, including images. A pending steer skips any action batch that hasn't started and marks
its calls as unexecuted.

An absorbed steer settles with the running turn's result. Its own `Turn` reports
`request settled earlier`. If no turn is running or the last model call has already started, the
steer runs as a separate turn.

A harness uses the same inbox. To supply your own `SteeringSource`, pass
`harness.turn({ steering })` and implement `take()` to return `Steer` values with
`{ requestId, content }`.

### Following a session from one stream

One `subscribe` stream reports the session's pending requests, which request each turn runs and
how each ends. Use `isRequestNotice` to narrow an `execution.progress` event to a `RequestNotice`.
It checks both the message and producer so a model or action can't accidentally generate the same
notice.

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

For a new request, `request admitted` precedes `request started`, which immediately precedes the
root start. A turn emits settlement notices after `session committed` and before its terminal
event.

An absorbed steer has no separate start. It settles with the turn even when replay finds it
already in the exchange and emits no `steer taken`. Duplicate sends add nothing to the channel.
Their own `Turn` reports `request settled earlier`.

Turn events include `rootExecutionId`, the `executionId` from `request started`. Host notices such
as `ring reset` and `actor evicted` omit it. On a mid-turn reconnect, use
`createTurnAnswer(event.rootExecutionId)` and create a new instance when the ID changes. Without
the ID the first event you see could make a delegate look like the root.

To identify the root and its immediate children, test
`event.executionId === event.rootExecutionId || event.producer.parentExecutionId === event.rootExecutionId`.

Use `isStreamNotice` from `roke/host` to identify gaps, disconnections and refused subscriptions.
It narrows host events to `StreamNotice` by message.

| message | details | when |
|---|---|---|
| `events dropped` | `dropped` | the listener's queue was full: that many events up to this notice's `seq` never reached it |
| `ring reset` | `from, after` | the ring cannot replay from the cursor `after` (see "The host"): nothing before `from` is replayed |
| `subscription dropped` | `queued` | the listener stayed full past the room it keeps for turn starts and ends: it is detached, the `queued` events ahead of the notice still arrive, and the stream ends |
| `subscription refused` | `reason: 'listener cap', listeners` / `reason: 'session unreadable', code` | the stream's only event: the channel is full, or the session is missing or unreadable |

#### Rebuilding the request view

Open the subscription before calling `seedRequestView(await harness.log.requests(sessionId))`.
Apply events with `foldRequestView(view, event)`. It updates the view in place and returns `kept`,
`changed` with the affected request IDs or `reseed`. For `reseed` it leaves the view unchanged.
Replace it with a fresh seed.

A `ring reset` or `events dropped` means the stream may be incomplete. The replay buffer keeps
`request admitted` only until the next turn starts, and slow listeners can miss progress notices.
Also reseed on `actor evicted` for `'fenced'` or `'busy'`, `slot released` and `slot fenced`
because another process can settle pending requests.

| `RequestStatus` kind | fields | means |
|---|---|---|
| `owed` | `seq?, attempts, deliver, halt?` | admitted, or pending after a failed attempt or settlement write. `halt` when a stop covers it (one admitted below the cut, or whose seq the view never saw) |
| `running` | `seq?, attempt, executionId, deliver, halt?` | a turn runs it; `executionId` is the turn's root |
| `taken` | `seq?, executionId, halt?` | a steer the running turn `executionId` took; it settles with that turn |
| `settled` | `attempt?, outcome?` | final; both absent when only the ledger remembers it, or when the channel carried `request settled while it ran` without them |

The log doesn't record starts, so a fresh seed has no `running` entries. Reconnecting with an
`after` cursor inside a turn replays its `request started`. Cancellations and abandonments appear
as `settled` failures. Inspect `log.settlementOf(sessionId, requestId).result.error` for the
cause. The view retains settlements until the next reseed.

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

`openHarness` validates the configuration and opens extensions before any turn or recovery scan
can run. Use a harness directly for individual turns or add a host to serve multiple sessions.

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

Supply a `RecordStore` to `openHarness({ store })`. The harness creates `harness.log`, a
`SessionLog` over that store. It retains up to `maxResidentSessions` idle cursors (default 1024)
and evicts the least recently used first. Active turns don't count toward this limit. Eviction
adds a read the next time that session opens.

The harness calls the store's optional `close` last. `sqliteStore` images and closes its slots.
`memoryStore` needs no cleanup. Omit `close` if your application manages the store independently.

Use an `Extension` for resources that have to be available before the first turn. Extensions open
concurrently under `extensionTimeoutMs`, contribute executables and optionally one `on`
registration, and close in reverse order after the final turn.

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

#### Extension failures

If an extension throws or times out during startup, `harness.opened` reports the outcome and
errors. If the application requires all extensions, check `errors` and close the harness on
failure.

`opened.extensions[].hooks` lists the hook points each extension registered. The registration
defaults to the extension's name. Its gates apply to delegates too. Its observers, wrappers and
`afterTurn` apply only to this harness. The parent's `eachEvent` already receives delegated events
through the outer stream, so registering tracing on the child too would record them twice.

An executable needs a unique name, description and input schema. Roke refuses invalid
contributions and rejects the open if the harness's own executables are invalid.

Unknown configuration keys fail at the point of registration.

- For the harness, `loopConfig` or the harness's `on`, `openHarness` rejects the configuration and
  lists the invalid key and allowed keys.
- For a contribution or its `on`, the extension reports `failed` with `VALIDATION_FAILED`. Roke
  still closes it.
- For a request's `on`, the turn fails with `VALIDATION_FAILED` before the first model call.

`harness.observe(listener)` replays lifecycle events from the `harness` execution and delivers new
ones. `close()` drains turns and interrupts remaining ones with `HARNESS_CLOSED` after
`closeTimeoutMs`. It closes extensions and the store and returns
`{ drained, extensions, store, errors }`. Later turns fail with `HARNESS_CLOSED`.

#### Running a turn

`turn(request)` and `resume(sessionId, payload?, options?)` return a `StreamingTurn`. Consume
`events` even if you only need `result`. The result resolves once the stream drains.

Omit `sessionId` to create a session. Continue it with `turn({ input, sessionId })`. An unknown
ID, including `''`, fails with `SESSION_NOT_FOUND` in both the harness and host.

Execution failures, including errors opening or saving a session, produce a failed event and
result. Read `result.error.code`. The result promise rejects only if the stream itself throws, for
example in consumer middleware, or you close it early.

Both `turn` and `send` accept any JSON value as `input`. The model sees the recorded JSON in
`TurnOpening` and the opening entry, including after recovery. A `Date` becomes an ISO string.

The host records input at admission and again in the opening. Each record must fit within
`MAX_RECORD_BYTES` or the request fails with `RECORD_TOO_LARGE`. Missing or unserializable input
fails with `VALIDATION_FAILED`. Input outside the model's schema fails with
`INPUT_SCHEMA_INVALID`.

Chat reads a string as one text block. Use `chatContent([...])` to combine text and images. Chat
validates tagged content before recording it.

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

Register hooks with `on` on the harness, an extension, a request, a resume or the host's
`TurnInput`. Harness hooks run first, followed by extensions in declaration order and then request
hooks.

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

`eachEvent` receives the event and a `TurnScope` with session, owner, harness, `executionId` and
`metadata`. A shared listener can use `scope.sessionId` to distinguish sessions. During
`afterTurn` the execution ID belongs to that hook.

If a request settles before its loop starts, the stream still reports the outcome but `eachEvent`
doesn't run. Examples include a paused session, cancellation before execution and a request
answered earlier.

#### Timeouts and results

Timed hooks have a separate deadline per registration. `loopConfig.hookTimeoutMs` defaults to 10
seconds, or 30 seconds for `afterTurn`. `eachEvent` runs synchronously without a timeout. A
`hook error` identifies the hook, registration index or `name` and code. Other registrations still
run. A failing gate denies the call.

Hooks see frozen entries in the live `spine`. `afterTurn` sees only the turn's exchange. Use
`messagesOf(spine)` for chat messages or `messageOf(entry)` for one message. Roke freezes copies
of executable specs, decisions, the proposed `call` and the outcome's `call`, `ran` and `answer`.
Events such as `data injected`, `executables selected` and `gate audit` report hook effects.

The wrapped call's terminal event determines what Roke records and what the next call sees. A
wrapper that throws or emits anything other than one terminal fails the call. If the output
exceeds `maxOutputBytes` or the record limit, Roke retains a prefix of a string and drops other
values, including media. The status stays the same. Check `answer.cut` and the `outputCap`
warning.

Roke emits `session committed` before the terminal event. If saving fails, the terminal reports
the failure.

#### Delegation

A reviewer can run on its own with `reviewer.turn({ input })`. The same reviewer
can run as an action inside a controller. In this example you supply the open
reviewer and classifier harnesses, a controller model and a store.

```ts
import { openHarness, type Harness, type Model, type RecordStore } from '@expediagroup/roke';
import { z } from 'zod';

declare const classifier: Harness;
declare const reviewer: Harness;
declare const controllerModel: Model;
declare const controllerStore: RecordStore;

const readings = z.object({ boiler: z.string(), temperatures: z.array(z.number()) });

await using controller = await openHarness({
  model: controllerModel,
  store: controllerStore,
  executables: [
    classifier.asExecutable({
      name: 'classify',
      description: 'Identify the heating cycle from recent readings.',
      schema: readings,
    }),
    reviewer.asExecutable({
      name: 'review',
      description: 'Check an unusual temperature trend against maintenance records.',
      schema: readings,
    }),
  ],
});
```

The controller decides when to request `classify` or `review`. Each child sees
its own tools and receives the action input unless you supply an `input` mapping.
The controller can itself become an action through `controller.asExecutable(...)`.

Roke runs the child inline in a [branch](#branches) in the parent's log and slot.
The child keeps its own state, observers and middleware. Each child event reaches
the parent's `eachEvent` once with the parent's scope. The child's listener
receives the branch's scope. Only the top-level turn emits turn events without
a parent.

If a child action suspends, Roke records the pause up the chain. Resuming the
outermost harness routes the payload back to the suspended action. A crash in
the middle of an active call is a different case. Recovery reads the branch to
report which actions finished and which outcomes are unknown.

`mergeBounds` takes the stricter value for each limit and combines lists at every level. The child
inherits budgets, stuck detection, token limits, call timeouts, result limits, retries,
`approval`, `guards` and the harness's `beforeExecutableSelection` and `beforeActionExecution`
gates. Hitting a limit in the child fails its action. A request's `on` applies only to that
request.

Approval starts at the innermost level. Every reviewer must allow the input that runs. If a
reviewer edits the input, earlier reviewers see the new input once more. A second edit during that
review denies the call.

Inherited gates receive the child's `HookContext`, `ctx.executables` and `info.action`. An
allowlist of the parent's action names can exclude every child action. For a policy that applies
throughout the tree, use a deny rule or a predicate over `ExecutableSpec`.

#### Redacting action arguments and results

    aroundActionCall: async function* (ctx, call, next) {
      for await (const event of next({ ...call, input: redactInput(call.input) })) {
        yield event.type === 'execution.completed' ? { ...event, result: redact(event.result) } : event;
      }
    }

#### Redacting model output

Use `message` for buffered text or `delta` for live output.

    aroundModelCall: (ctx, ask, next) => mapModelText({ message: redact })(next(ask), ctx)

### Gating actions

Prompt framing can guide a model. To enforce a policy, check the proposed action before it runs.

`on.beforeActionExecution` can allow a call, deny it with an error or request approval. An
optional `audit` produces a `gate audit` event. Roke evaluates every call and emits every audit
before starting the batch. A gate denies one call. A guard that ends the turn on an audit stops
the entire batch, including allowed calls. See `toolCallBudget` in `examples/action-policy`.

#### Reviewing a batch

One pause groups all calls awaiting approval in proposal order. Both `control.suspended` in
`details.calls` and the session's pause include the inputs and hook messages. Calls that don't
require approval run in the original turn. A handoff using `defer` or re-entry needs its own
pause. Alongside gated calls it receives an answer indicating it didn't run, so the model can
request it again.

On resume, the harness calls `approval.approved(payload, action, ctx)` for each paused action in
order. Each action is `{ id, name, input }`. All receive the same payload, so index it by
`actionId` or position. One turn answers the batch.

| `ApprovalDecision` | Result |
|---|---|
| `{ kind: 'allow' }` | Run the proposed action, subject to the executable's own approval. |
| `{ kind: 'deny', message? }` | Return an error explaining that the action didn't run and why. |
| `{ kind: 'edit', input }` | Parse the new input against the schema and run the gate again. |
| `{ kind: 'respond', text }` | Return the text as a successful result without running the action. |

The model treats `respond` as an actual result. For side effects, describe what happened and
restrict the available review options accordingly. An executable's own `suspend.approved` can only
allow or deny the final input. It runs after an `allow` or `edit`. Without a harness approval
policy, a pause raised by the executable supports only that yes or no decision.

Roke writes `resume.decisions` in the pause claim before running any action. The spine retains the
original proposal. After a crash, recovery can apply the recorded decisions.

Authorize `harness.resume(sessionId, payload)` and a host `send` with `resume` as approval
requests. Roke uses the submitted payload and doesn't verify the reviewer. Checking only session
ownership would let a user approve a call reserved for someone else.

#### Proposed and executed inputs

The gate sees the model's proposal or the reviewer's edit. An `aroundActionCall` wrapper is
trusted code. It can answer directly, skip `next` or change the input passed to `next`. The gate
doesn't run again for a wrapper change. The executable still validates the input and fails with
`VALIDATION_FAILED` before execution if the schema rejects it.

Read the actual input from `execution.started`, `afterActionExecution`'s `outcome.ran` or the
`executed` action's `ran`. The start and terminal events share an `actionId`. The recorded
decision retains the proposal.

Executables can declare `labels`. Read them in `info.spec.labels` or `ModelAsk.executables`.
Delegates accept `asExecutable({ labels })`. The kernel doesn't interpret labels.

With a `sessionReducer`, each settled action updates `ctx.sessionState` through an
`ExecutedAction`. It includes labels, status, proposal size, output bytes before limits, the input
the gate saw and `ran.input` when a wrapper changed it.

#### Guard scope

A `GuardPolicy` in `guards` can end the turn. The default `scope: 'local'` observes events at one
level. Use `scope: 'all'` to include delegate events and `observes` to filter by
`RuntimeEvent['type']`, for example to skip `execution.partial` deltas.

Each delegate inherits gates, approval and guards, but starts with fresh guard state. A parent
with `scope: 'all'` counts child events too. It receives those events before gating its own next
batch, so it can stop its own call at the limit. Child events travel through a buffer. A child can
start a call before the parent sees the audit, so only the root's own calls have an exact run-wide
count before execution.

A suspended action may resume in a new process. Save what it needs in its suspension `state` or
use that state to reopen resources. In `examples/recipes/src/02-approval`, a transfer pauses
before execution and a new harness opens the same directory to apply the reviewer's answer.

`examples/action-policy` checks `labels.classification` and `labels.sinkKind` against export
volume. A reducer tracks totals across turns. Guards enforce export and action budgets and stop
the turn if an action's output fails its `outputSchema`.

### Act as the user

Roke accepts the caller information your application supplies. It doesn't authenticate callers,
authorize requests or manage credentials.

A session ID routes a request. Anyone with that ID can call the host, log or harness. Authenticate
the caller in the transport, compare the principal with `SessionLog.ownerOf(sessionId)` and reject
unauthorized access before calling `send`, `subscribe`, `stop`, `fork` or `delete`. See
`examples/simple-server/src/app.ts`.

For a resume, also verify that the caller can approve the pending actions. Review what session
data your application sends to logs, telemetry and client interfaces.

An error's `message` can include provider responses, executable exception text or store paths.
Keep it in your logs. Send clients `toClientError(error)`, which returns
`{ code, message, retryable }`. It selects `clientMessage` or the default for that code in
`CoreErrors`. An executable can set `clientMessage` when throwing a `RokeError`.

```ts
import { toClientError } from '@expediagroup/roke/core';
import type { RuntimeError } from '@expediagroup/roke/core';

function forClient(error: RuntimeError): { code: string; message: string; retryable: boolean } {
  return toClientError(error);
}
```

#### Caller metadata and session identity

`turn`, `send` and resume supply `metadata` for that turn alone. Every executable and delegate
receives it unchanged. The log never records it. A resume without metadata sees `ctx.metadata` as
undefined. Calls recovered within a turn use that turn's metadata.

After a restart the host has no original caller. To restore authorization context, pass
`delegation` at admission. Roke records that JSON verbatim. Include scopes, tenant or actor claims
as needed and keep secrets out. The caller asserts these claims. Roke doesn't verify them or
provide a separate actor field.

The host calls `replayMetadata` with the stored owner and delegation under `hookTimeoutMs`.
Without a provider, replay runs with undefined metadata. If a configured provider fails, the
request fails.

`ctx.ownerId` identifies the session owner recorded at creation. Supplying `ownerId` on a turn for
an existing session has no effect. Nested executables, approval and suspend callbacks, and hooks
see the session's `ownerId`, `sessionId` and `harnessId`. A delegate inherits the owner but gets
its own session and harness IDs. Roke refuses a resume for a branch outside the parent. Session
identifiers are absent outside a session, such as an executable running without a harness or a
compaction summarizer's model call.

Check `ctx.ownerId` for ownership and `ctx.metadata` for caller scopes or credentials. Deny access
if the required information is missing. Restrict downstream clients and returned data to the
caller's permissions.

### Observing a finished turn

`on.afterTurn(context)` runs once as a separate execution after the commit and terminal event. It
can't change session state. Roke skips it for paused turns and failed saves and doesn't replay it.

The hook receives the exchange, result, owner and request metadata. Its `request` is the original
`TurnOpening`, either `{ kind: 'request', input, metadata? }` or
`{ kind: 'resume', payload, metadata? }`. For a new request, read `spine[0].requestId`. The
`committed` field identifies the slot and position of the final commit, after earlier flushes.
With `sqliteStore` you can use that position in the change feed. Use `signal` for cancellation
under `hookTimeoutMs` and `emit` for the hook's own calls.

The host resolves the result before the hook runs, but the session's next turn waits for it. A
caller draining `events` waits too.

### Projections

For memory, search or analytics that must survive a crash, read the SQLite change feed. A process
can die after the commit and before `afterTurn` runs. In `examples/one-log-host/src/memory.ts` the
hook calls `catchUp` to read outstanding changes.

`store.changes(slot, { after, lineage })` returns commits in order, including session IDs and
records, plus `title`, `branched` and `deleted` changes. Only `sqliteStore` provides this feed.
It's outside `RecordStore` and its conformance suites. `memoryStore` has no feed.

Start at `after: 0` without a lineage. Save each page's `cursor` and pass it back intact. A page
contains at most 1,000 records. If it ends partway through a change, such as a large fork,
`cursor.seq` identifies the last record returned. Your application owns the cursor. Delivery is at
least once, so apply records idempotently by `(sessionId, seq)`.

| Notice | Recovery |
|---|---|
| `gap` | Pruning passed your cursor. Use `inspect(sessionId)` to rebuild the affected session from its retained floor. With `retention: 'all'` there are no gaps. |
| `reset` | Discard the projection for this slot and restart at 0. The cursor belongs to another lineage, exceeds the head or predates a purged deletion. Restoring a slot starts a new lineage. A read from 0 never resets. |

A `deleted` change includes the session ID, either `<slot>.<random>` or `<slot>.<digest>` for an
owner and handle. The owner determines the slot. Reusing an owner and handle after deletion
recreates the ID, so treat later changes as a new session. Deletion records expire after seven
days by default. Configure the interval with `sqliteStore({ dir, tombstoneRetentionMs })`.

`log.erase(ownerId, bound?)` and `sqliteStore().erase` write no `deleted` change. They purge
existing deletion records in the slot and advance the purge watermark to the erase position.
Consumers behind that position receive a `reset`. Calling `erase('anonymous')` removes every
session created without an owner ID.

### Branches

A branch records its kind, source session and source sequence. Each new branch emits a `branched`
change. Use `branches(sessionId)` for direct branches of either kind.

`fork(sessionId, throughSeq)` copies history through the requested sequence into a new session.
`listByOwner` includes the fork and its origin. With the default `retention: 'floor'`, forking
before the commit that last advanced the floor fails with `SESSION_NOT_FOUND`.

Use `retention: 'all'` with `sqliteStore` or `memoryStore` to fork at any sequence. Reads for
turns still start at the floor. History, slot images and restore costs grow until you use `delete`
or `erase`. A SQLite feed cursor starting at 0 won't encounter a `gap`.

`asExecutable` creates a `delegate` branch in the parent's slot. Its `branchSessionId` derives
from the parent session, the call's `action-intent` sequence and `actionId`, so the same call
identifies the same branch. Pass `delegates: true` to include these branches in `listByOwner`.
Deleting a session cascades through delegates and stops at forks.

If the parent dies during delegation, recovery reads the child log and returns an interrupted
answer identifying the branch, settled actions, unknown outcomes and last text. It runs no model
or action to reconstruct that answer.

## Durability

Before upgrading, test the new version against an isolated copy of your sessions. Roke rejects
incompatible slot and record versions. There's no automatic migration or rolling upgrade across
schema versions. See the
[deployment guide](https://github.com/ExpediaGroup/roke/blob/main/docs/deployment.md#shutdown-and-rolling-deployment).

### SQLite and slot images

On a persistent volume at `dir`, SQLite runs in WAL mode. Flushed writes survive a process crash
on the same node. Request admission and settlement use the same log as the transcript. The change
feed and image names use the same commit positions.

To recover on another node, configure `Blobs` with a conditional write across processes.
`DirectoryBlobs` provides compare-and-swap only within one process. Replication depends on your
storage provider.

`sqliteStore().imageSlot` copies a whole slot to `slots/<n>/<epoch>-<head>.db` and updates
`slots/<n>/current` with compare-and-swap. On the first send to a missing slot, the host restores
it from its image. Losing a node can cost you everything written since the last image.

The host images changed open slots every `imageEveryMs` (one minute by default), at `close` and on
demand through `imageSlot` or `imageAll`. The store's `observe` reports `imaged`, `fenced` or
`image failed` even when nobody subscribes to the session.

`erase(ownerId, bound?)` removes the owner's sessions, forks and delegates, images the slot and
prunes older images. It returns `{ sessions, images }`. Without `blobs`, erasure ends with the
local delete.

### Reconciling external actions

If Roke saved intent for a non-idempotent action but lost the result, recovery reports
`ACTION_OUTCOME_UNKNOWN` without retrying that call. Roke can't guarantee exactly-once effects in
an external service.

For a safe retry, an executable can look up the effect by `(ctx.sessionId, ctx.actionId)` before
acting. Return the existing result if found. If the service can't confirm whether the effect
occurred, return an error. Set `idempotent: true` only when repeating the call is safe.

Recovery needs a committed decision and a pending request to retry with the same IDs. The default
`step` policy commits the decision. With `turn`, a batch containing only idempotent calls can lose
its staged decision in a crash. Repeating the model call can generate a different `actionId`. Use
a stable business key such as a merchant reference supplied by the application, or keep `step`.
The `examples/tool-reconciliation` example kills the process at each stage.

### Commit policy

With either policy, a conforming store fences stale writers, settles each admitted request once
and runs a given non-idempotent call at most once. Recovery reuses recorded outcomes.

The store determines which failures the records survive. The commit policy determines how much of
an interrupted turn reaches that store.

```ts
import { openHarness } from '@expediagroup/roke';

await openHarness({ store, model, executables, commit: { at: 'turn', checkpointEveryRounds: 4 } });
```

- `{ at: 'step' }` commits on every flush. The `FlushReason` values are `intent`, `batch-start`,
  `result`, `batch-settled` and `commit`.
- `{ at: 'turn' }` commits intent before a non-idempotent action and commits again at turn end. It
  stages other writes. Set `checkpointEveryRounds: n` to commit every nth settled batch for one
  additional round trip per checkpoint.

Choose either policy with any store. A remote store under `step` adds a network round trip per
flush. See `docs/storage.md` for round-trip counts and deployment options.

See `ARCHITECTURE.md`, `docs/storage.md`, `docs/deployment.md`, `docs/axioms.md`, `DESIGN_LOG.md`
and `CHANGELOG.md`.
