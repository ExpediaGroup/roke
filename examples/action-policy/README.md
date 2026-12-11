# action-policy

An action policy built on roke's public seams, the way a consumer would build their own. The
kernel keeps the action boundary (`beforeActionExecution` returns allow, approve or deny, the harness
`approval` consents, an `audit` becomes a `gate audit` event), opaque executable `labels`, the
`executed` reducer action and `GuardPolicy`, and ships no policy over them.

| Export | What it does |
|---|---|
| `createActionPolicy(rules)` | A `beforeActionExecution` hook. For each call to an executable with `labels.sinkKind`, decides from the sources read this turn (`labels.classification`), the sink and the volume: allow, approve or deny, whoever asked |
| `exportVolumeReducer`, `exportVolumeOf` | A reducer over `ExecutedAction` keeping bytes read per classification and bytes sent per sink, measured on what ran, in `sessionState.exportVolume`, so session totals persist and survive compaction |
| `exportBudget(hardBytes, tools, warnBytes?)` | A guard: warns once at `warnBytes` if set, then ends the turn (`POLICY_DENIED`) once the input bytes sent to sink tools reach `hardBytes`, delegates included |
| `toolCallBudget(max)` | `{ on, guard }`: the `beforeActionExecution` hook denies a call past `max` this turn before it starts, and the guard ends the turn (`POLICY_DENIED`) on that denial. A decision whose calls cross the budget runs none of them |
| `strictOutputSchema()` | A guard: ends the turn (`OUTPUT_SCHEMA_INVALID`) when an action's output fails its `outputSchema`, instead of showing the model an error result |
| `principalOf(ctx)` | `{ ownerId, scopes }` from `ctx.ownerId` and `ctx.metadata.scopes`; throws without an `ownerId` |

```ts
import { chatModel, openHarness } from '@expediagroup/roke';
import { createActionPolicy, exportBudget, exportVolumeReducer, toolCallBudget } from 'action-policy';

const budget = toolCallBudget(20);

await openHarness({
  store,
  model: chatModel({ provider, system }),
  executables,
  on: [{ beforeActionExecution: createActionPolicy({ name: 'drive', approve: { turnReadBytes: 5_000 }, deny: { turnReadBytes: 20_000 } }) }, budget.on],
  approval: { approved: (payload) => (payload === 'yes' ? { kind: 'allow' } : { kind: 'deny' }) },
  sessionReducer: exportVolumeReducer,
  initialSessionState: {},
  guards: [exportBudget(50_000, executables), budget.guard],
});
```

It imports only from `roke`, so nothing here relies on a seam a consumer lacks.

```sh
bun run example action-policy
```

`start` (`src/demo.ts`) runs three scenarios offline against a scripted model: an allowed export,
a call paused for approval and resumed, and a call denied once the turn's read volume crosses the
policy threshold. `bun test` runs the full unit suite.
