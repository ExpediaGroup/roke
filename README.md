# Roke

**A durable execution kernel for building the next generation of agentic and autonomous systems in TypeScript.**

You define how your system makes decisions and what it needs to remember.
Roke runs the decision loop, executes actions within limits and records the
results so the system can recover after a crash.

You can build an agent or an entire agent framework from the same primitives.

[Try the interactive overview](https://opensource.expediagroup.com/roke/) · [Quickstart](#quickstart) · [API guide](packages/roke/README.md#task-index) · [Architecture](ARCHITECTURE.md)

## A rule can drive the entire loop

In a chat agent, an LLM reads a transcript and decides whether to call a tool.
In a [boiler controller](#quickstart), a rule reads a temperature and decides
whether to page an engineer. Both are implementations of Roke's `Model`.

When your application sends a reading above 80 °C, the rule requests a page.
Roke records the decision and runs the pager. The rule sees the receipt before
it decides to finish. If the process
dies after Roke saves the receipt, the next process can reconstruct the
controller's state without sending another page.

A rise from 60 °C to 75 °C might be normal during startup and unusual an hour
later. The controller could use a fast model (System One) to
recognize the heating cycle and a reasoning model (System Two) to interpret
an unfamiliar pattern. The application still supplies the readings and decides
when to run the controller. There may never be a conversation with a user.

Each of those decision makers can run in its own harness. A `Model` defines
its starting state (`init`), how recorded events change that state (`evolve`) and
which actions to request or when to finish (`decide`). Roke applies the same
execution limits, event stream and recovery rules regardless of how the
decision was made.

## Recovering a payment after a crash

A billing agent asks to charge $42. The payment service accepts the charge, but
the process running the agent (the worker) dies before the agent can respond.
The next worker opens the same session and reads the log.

| Last committed record | Recovery |
|---|---|
| Payment receipt | Roke reads the result without calling the payment tool again. |
| Decision to call a tool marked `idempotent: true` | While the request is pending, Roke can retry the call with the same action ID. The tool looks up the charge and returns the existing receipt. |
| Intent to run a non-idempotent tool | Roke reports `ACTION_OUTCOME_UNKNOWN`. Your application needs to verify the charge before trying again. |

Roke commits intent before it runs a non-idempotent action. A crash can still
separate the charge from the write that records the receipt, so Roke can't
guarantee exactly-once effects in an external system.

Run the [payment example](examples/tool-reconciliation/) from a checkout to kill
the process at different points and count charges in a simulated ledger.

```sh
bun install
bun run example tool-reconciliation
```

## Building on the kernel

A harness connects a model to actions and a store. You can run a harness on
its own, [expose it as an action](packages/roke/README.md#delegation) or
[build your own runtime](packages/roke/README.md#shape) from the public
primitives that Roke uses for its [chat agent](examples/recipes/src/01-chat-tool/agent.ts).

Roke bounds time, iterations, tokens and buffers. A delegated harness inherits
the caller's limits or tighter ones. When a new worker claims a session, the
previous worker's next write fails with `SESSION_FENCED`.

You supply the integrations and decide how to coordinate workers, authorize
requests, plan tasks and manage memory. See [non-goals](docs/non-goals.md) and
[deployment and upgrade limits](docs/deployment.md#shutdown-and-rolling-deployment).

## Quickstart

Roke runs on Bun 1.2+ and Node 24+ with `zod` as its only runtime dependency.
Save the example as `triage.mts`. It uses SQLite and a simulated pager.

| Runtime | Install | Run |
|---|---|---|
| Bun | `bun add @expediagroup/roke zod` | `bun triage.mts` |
| Node | `npm install @expediagroup/roke zod` | `node triage.mts` |

Reading `turn.events` drives the turn. At 95 °C you'll see `Running page_oncall`,
then `On-call paged.` Change the reading to 80 °C and the rule skips the page.

<details>
<summary>Show triage.mts</summary>

```ts
import { asModel, createExecutable, openHarness, sqliteStore } from '@expediagroup/roke';
import { z } from 'zod';

const page = createExecutable({
  name: 'page_oncall',
  kind: 'action',
  description: 'Page the on-call engineer.',
  schema: z.object({ sensor: z.string() }),
  execute: ({ sensor }) => `Paged for ${sensor}`,
});

const reading = z.object({ sensor: z.string(), celsius: z.number() });
type State = { reading?: z.infer<typeof reading>; paged: boolean; failed?: boolean };

const model = asModel({
  input: reading,
  init(): State {
    return { paged: false };
  },
  evolve(state, entry) {
    if (entry.kind === 'opening' && !entry.resume) {
      return { reading: reading.parse(entry.input), paged: false };
    }
    if (entry.kind === 'answer') {
      return { ...state, paged: entry.status === 'success', failed: entry.status === 'error' };
    }
    return state;
  },
  async *decide({ state }) {
    if (state.failed) {
      return { kind: 'finish', text: 'Check delivery before paging again.' };
    }
    if (state.reading && state.reading.celsius > 80 && !state.paged) {
      return { kind: 'act', actions: [{ name: page.name, input: { sensor: state.reading.sensor } }] };
    }
    return { kind: 'finish', text: state.paged ? 'On-call paged.' : 'No page needed.' };
  },
}, { id: 'rules:triage', name: 'triage' });

await using harness = await openHarness({
  store: sqliteStore({ dir: './sessions' }),
  model,
  executables: [page],
});
const turn = harness.turn({ input: { sensor: 'boiler', celsius: 95 } });
// Reading the stream drives the turn.
for await (const event of turn.events) {
  if (event.type === 'execution.started' && event.producer.kind === 'action') {
    console.log('Running', event.producer.name);
  }
}
const result = await turn.result;
console.log(result.text); // On-call paged.
```

</details>

### The controller’s state

The [sensor rule](examples/process-model/src/triage.ts) pages the on-call engineer above 80 °C.
Here is one turn with a 95 °C reading.

| Session entry | What the rule remembers after `evolve` | What happens next |
|---|---|---|
| Opening with a reading of 95 °C | `reading: 95, paged: false` | `decide` requests `page_oncall` |
| Decision to page | `reading: 95, paged: false` | Roke runs the registered action |
| Successful answer | `reading: 95, paged: true` | `decide` finishes the turn |

A session keeps the history across turns. At the start of each turn and after
compaction, Roke rebuilds state from the active history with `init` and `evolve`.
Between rebuilds it applies `evolve` only to new entries. Rebuilding state never
calls `decide` or runs an action.

If a repair takes a month, the worker can exit while the action is suspended.
Your application can [resume the session](examples/recipes/src/02-approval)
when it receives and verifies the technician's callback.

## An LLM can write the decision maker

If a support ticket already has a team label, the router can use it directly.
If the label is missing, you might ask an LLM to infer the team from the title.

An LLM could write the router itself. The program would read the label and call
a chat agent only when it needs help. A [program adapter](https://opensource.expediagroup.com/roke/concept.html#program)
could save the continuation with the decision and resume the program with the
agent's answer.

## Run from the repository

```sh
bun install
bun run example recipes         # Run the agent recipes offline
bun run example                 # List runnable examples
bun run validate                # Build, typecheck, package tests, static checks and perf
bun run test:examples           # Test examples separately
```

[Examples](examples/README.md) · [Consumer guide](packages/roke/README.md) · [Coding agent guide](packages/roke/AGENTS.md)

## Beyond agents

In [Clockwork City](examples/clockwork-city/), scrub back to the first second and raise
the bridge. The fuel train can't cross, so the east bank loses power. Roke [forks the history](packages/roke/README.md#branches)
when you change the simulation. Scrubbing reads recorded positions without running another turn.

Run `bun run example clockwork-city` to compare both timelines side by side.

## Working here

[Contributing and test coverage](CONTRIBUTING.md) · [Repository instructions](AGENTS.md) · [Architecture](ARCHITECTURE.md) · [Axioms](docs/axioms.md) · [Design decisions](DESIGN_LOG.md) · [Changelog](CHANGELOG.md)

## Maintainers

Maintained by Expedia Group (<oss@expediagroup.com>). See [`SECURITY.md`](SECURITY.md) for
reporting vulnerabilities and [`LICENSE`](LICENSE) for licensing (Apache-2.0).
