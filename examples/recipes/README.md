# recipes

Five things a consumer builds on Roke, one file each, on the public surface only (`roke`, `zod`).
The comments in each file are the guide.

```sh
bun run example recipes
```

`start` (`src/index.ts`) runs each recipe once, offline, against a scripted `ChatProvider`
(`src/scripted.ts`, a `ChatSource` through `chatProvider`), and prints what happened. The runs
are in `src/tour.ts`.

| recipe | file | shows | what it verifies |
|---|---|---|---|
| `01-chat-tool` | [`agent.ts`](src/01-chat-tool/agent.ts) | `chatModel` + one `createExecutable` tool, `add`, over `sqliteStore` | the turn succeeds with `5` in its text, `add` runs once, and a second `openAgent` over the same directory finds the session |
| `02-approval` | [`agent.ts`](src/02-approval/agent.ts) | a `transfer` tool that suspends before its body runs, resumed from the log by a new harness | the turn ends suspended with nothing transferred; a new harness resuming with `true` runs the transfer once, and resuming with `false` never runs it and answers the model with an error |
| `03-crash` | [`agent.ts`](src/03-crash/agent.ts) | a crash mid-tool, recovered without re-running a settled effect: `charge` left at `idempotent: false`, so the loop writes an intent before the body | a child process killed with SIGKILL mid-charge; the next turn over the same directory charges nothing and tells the model the call failed |
| `04-store` | [`store.ts`](src/04-store/store.ts) | a `RecordStore` of your own, over `Map`s | `recordStoreConformance` (`roke/session/conformance`) passes with `{ search: false }`, and the file names neither shipped store |
| `05-sub-agent` | [`team.ts`](src/05-sub-agent/team.ts) | a delegate through `harness.asExecutable` | the parent's answer holds the researcher's `42`, the parent's model was given it, and the parent's session holds one delegate branch |

Each recipe directory holds one self-contained file so you can read or copy it on its own.

`bun run test:examples` runs `test/recipes.test.ts`: one happy-path run per recipe through the
same tour `start` prints.
