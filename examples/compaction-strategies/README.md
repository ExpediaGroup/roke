# compaction-strategies

Compaction strategies and window policies built on roke's public contracts, `CompactionStrategy`
and `WindowPolicy`, the way a consumer would build their own. The kernel keeps the contracts and
where and when they run, and ships no strategy: nothing compacts unless one is configured.

| Export | What it does |
|---|---|
| `SlidingWindowCompaction` | Past a message or token count, keeps the last `keepExchanges` exchanges, led by the nearest user message before them (`keptTail`) |
| `SummarizingCompaction` | Past `keepExchanges` exchanges, replaces the older ones with a model-written synopsis pair, carrying the previous synopsis forward; degrades to a sliding drop when the call fails. It has no size threshold of its own: wrap it to act only past one |
| `argumentTruncation(options)`, `truncateToolPayloads` | A projection for `chatModel({ project })`: the provider is sent clipped tool inputs and results in older exchanges, and the log keeps the originals |
| `recentExchanges(n)` | A window policy: the dialogue plus the last `n` tool exchanges |
| `relevantTo({ recent, matches })` | `recentExchanges(recent)` plus the top full-text hits for the turn's request |
| `recentWithinBudget()` | Newest first, as much as fits the call's `WindowBudget`: each message and each whole tool exchange is one unit, skipped when over what is left; needs `chatModel({ capacity })` |

```ts
import { chatModel, openHarness, sqliteStore } from '@expediagroup/roke';
import { SummarizingCompaction, recentWithinBudget, relevantTo } from 'compaction-strategies';

await openHarness({
  store: sqliteStore({ dir: './sessions', slots: 1 }),
  model: chatModel({
    provider,
    system,
    window: relevantTo({ recent: 2, matches: 3 }),
    compaction: { strategy: new SummarizingCompaction({ model: provider, keepExchanges: 4 }) },
  }),
});
```

`recentWithinBudget()` spends the capacity instead of counting exchanges. `capacity` is the
provider's context window less your `max_tokens`; the policy is handed what the system prompt, the
tools, the call's guidance and context (`chatGuidance` and `chatContext` on `ask.data`), the structured-output instruction and the pinned entries
leave of it:

```ts
import { chatModel } from '@expediagroup/roke';
import { recentWithinBudget } from 'compaction-strategies';

chatModel({ provider, system, window: recentWithinBudget(), capacity: 192_000 });
```

Both keep the last `keepExchanges` exchanges and the nearest user message before them, but not the
exchanges in between, since a transcript must open on a user message. Inside one long tool-calling
turn that message is the turn's request, so a compaction mid-turn keeps the request and the latest
calls and drops the calls between.

How a strategy's output persists: the chat model compares it with the input and writes the session
log an operation over entry ids. A message returned as is (or as a copy carrying the same content
blocks) keeps its id, a new message of words is inserted as a summary under a new id, and whatever
the output leaves out is dropped. The summary's `body` is the new message as chat records it,
`{ kind: 'chat.summary', side, blocks, metadata? }`, so its `metadata` (`isCompactionSummary`'s
mark) is back on the message the next transcript holds. A model never rewrites a fact, so an output that changes a call
or an answer is skipped: a `compaction` progress event with `status: 'skipped'` and
`reason: 'rewrites a fact'`, and the step then reports the consultation `declined`. Truncating a
payload is therefore not a compaction: `argumentTruncation` is a projection passed as
`chatModel({ project: argumentTruncation({ keepExchanges: 2, maxLength: 2_000 }) })`, applied to the
transcript each call sends and never logged. `SummarizingCompaction` rolls its synopsis by drop and
insert, so the retention floor follows it.

It imports only from `roke`, so nothing here relies on a seam a consumer lacks. `one-log-host`
imports it. No `start` script; `bun test` runs its tests.
