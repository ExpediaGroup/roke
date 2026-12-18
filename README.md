# Roke

**Roke is a TypeScript kernel for building agents and autonomous systems that outlive their workers.**

A `Model` defines its state, how that state evolves, and how it makes decisions. Roke
maintains that state, executes the requested actions within limits, and records what
happens. With a persistent store, another worker can pick up the work.

Use the harness directly or build an SDK on top. Roke runs on Bun 1.2+ and Node 24+ with `zod`
as its only runtime dependency.

[Interactive overview](docs/index.html) · [Concept](docs/concept.html) · [Usage](docs/usage.html)

## Who makes the decisions?

In a [chat agent](examples/recipes/src/01-chat-tool/agent.ts), an LLM chooses when to call a tool.
The LLM can also **write a program that becomes the decision maker**.

Imagine a program that routes support tickets. If a ticket has a team label, it returns
that team immediately. Otherwise it calls a chat agent registered with `harness.asExecutable()`.
A [model adapter](docs/concept.html#program) runs the program and saves where to resume.

## Two model calls, zero LLM calls

The [sensor rule](examples/process-model/src/triage.ts) pages the on-call engineer above 80 °C.
Here is one turn with a 95 °C reading.

| Session entry | What the rule remembers after `evolve` | What happens next |
|---|---|---|
| Opening with a reading of 95 °C | `reading: 95, paged: false` | `decide` requests `page_oncall` |
| Decision to page | `reading: 95, paged: false` | Roke runs the registered action |
| Successful answer | `reading: 95, paged: true` | `decide` finishes the turn |

A **harness** connects a model to a store and its actions. A **session** keeps the history
across turns. At turn start and after compaction, Roke calls `init` and folds the active
history through `evolve`. It then applies only new entries. Rebuilding state never calls
`decide` or reruns actions.

A repair can take a month. An action can suspend, the worker can exit, and your app can
[resume the session](examples/recipes/src/02-approval) when a verified callback arrives.

## Quickstart

```sh
bun add @expediagroup/roke zod   # or: npm install @expediagroup/roke zod
```

Save this as `triage.ts` and run `bun triage.ts`. The pager returns a local receipt.
A turn runs as you consume its events. Drain `turn.events` before awaiting `turn.result`.

<details>
<summary>Show triage.ts</summary>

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
for await (const event of turn.events) {
  void event;
}
const result = await turn.result;
console.log(result.text); // On-call paged.
```

</details>

## Core guarantees

| When | What Roke does |
|---|---|
| A non-idempotent action starts | Commits intent before running the body. |
| Recovery finds intent without an answer | Reports `ACTION_OUTCOME_UNKNOWN`. Only mark actions `idempotent: true` if repeating them is safe. |
| A new worker claims a session | Fences the old writer with `SESSION_FENCED`. |
| A harness delegates | Bounds time, iterations, tokens and buffers at least as tightly as the parent. |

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
the bridge. The fuel train stops. The east bank goes dark. Roke [forks the history](packages/roke/README.md#branches)
when you change the simulation. Scrubbing alone runs no turns.

Run `bun run example clockwork-city` to compare both timelines side by side.

## Working here

[Contributing and test coverage](CONTRIBUTING.md) · [Repository instructions](AGENTS.md) · [Architecture](ARCHITECTURE.md) · [Axioms](docs/axioms.md) · [Design decisions](DESIGN_LOG.md) · [Changelog](CHANGELOG.md)

## Maintainers

Maintained by Expedia Group (<oss@expediagroup.com>). See [`SECURITY.md`](SECURITY.md) for
reporting vulnerabilities and [`LICENSE`](LICENSE) for licensing (Apache-2.0).
