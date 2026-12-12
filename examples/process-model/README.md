# process-model

A `Model` that is not a chat adapter: a deterministic sensor-triage rule built with `asModel` that
validates its structured `input` (`{ sensor, celsius }`), folds only the spine entries it cares
about, and returns a `Decision` (`finish` or `act`) to drive `openHarness` over `sqliteStore`.

```sh
bun run example process-model
```

## What it shows

- **Non-chat `Model<D, S>`.** No LLM, no prompt, no message transcript: `triageModel(limitCelsius)`
  declares `input: readingSchema`, seeds state in `init`, updates it in `evolve` over `opening` and
  `answer` spine entries, and yields a `Decision` from `decide`.
- **Typed request input.** `Model.input` rejects malformed inputs before anything is recorded on
  the session log.
- **Same kernel guarantees.** The rule runs inside `openHarness` over `sqliteStore`, inherits
  bounds, hooks (`beforeExecutableSelection`), crash recovery, and durable session history.
  If the page might already have gone out, the rule finishes with `page-unknown` and asks the
  operator to check delivery before paging again.

```ts
import { openHarness, sqliteStore } from '@expediagroup/roke';
import { pageOncall, triageModel } from 'process-model';

const harness = await openHarness({
  store: sqliteStore({ dir: './sessions' }),
  model: triageModel(80),
  executables: [pageOncall],
});

const turn = harness.turn({ input: { sensor: 'boiler-3', celsius: 92 } });
for await (const _event of turn.events) { /* consume stream */ }
const result = await turn.result;
```
