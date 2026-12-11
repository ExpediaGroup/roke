# input-framing

Advisory input framing built on roke's public seams, the way a consumer would build their own. It
is model framing, not injection prevention: it tells the model which text came from outside the
conversation, and marks that text with a tag a forged copy cannot close. The kernel frames
nothing; the principal's own messages are never wrapped. Its tests pin the wording, not how real
models respond to it. `simple-server` uses it.

| `inputFraming(options?)` returns | What it does | Seam |
|---|---|---|
| `wire({ system, on? })` | `system`: your text, a blank line, then an `<input-handling>` paragraph saying tool results and `<EXTERNAL_[HEX]>` text are outside content; `on`: your hooks, framed as `frame` frames them. One call, so the framing and the paragraph that explains it cannot be separated | `systemPrompt(system)`, `on` |
| `frame(on)` | The registration with the user text its `beforeModelCall` adds wrapped in a fresh `<EXTERNAL_HEX>` tag | `on` |
| `frameMessages(messages)` | Each user message's text wrapped under one fresh tag; for a compaction synopsis | a strategy's own option, such as `SummarizingCompaction`'s `frame` |
| `wrapUntrustedText(text)` | One text wrapped; for a tool that knows its result came from outside (a retrieved email, a fetched page) | the tool's result |
| `displayMessages(messages)` | The transcript with every wrapper of this prefix removed, for a person to read | what a UI shows, e.g. over `messagesOf(session.spine)` |

A forged tag inside wrapped text is entity-escaped whole, even split by an invisible character;
`<div>`, `Vec<T>` and `a < b` pass through, and no Unicode is stripped. `delimiterPrefix` replaces
`EXTERNAL`; a blank one falls back to it.

```ts
import { chatModel, messagesOf, openHarness, systemPrompt } from '@expediagroup/roke';
import { SummarizingCompaction } from 'compaction-strategies';
import { inputFraming } from 'input-framing';
import type { BeforeModelCallResult, ModelCallContext, SessionData } from '@expediagroup/roke';

declare const instructions: string; // who the agent is and what it does, tagged as you like
declare function retrieved(context: ModelCallContext): BeforeModelCallResult; // your retrieval hook
declare const session: SessionData; // a session read back from the log

const framing = inputFraming();
const { system, on } = framing.wire({ system: instructions, on: { beforeModelCall: retrieved } });

await openHarness({
  store,
  model: chatModel({
    provider,
    system: systemPrompt(system),
    compaction: { strategy: new SummarizingCompaction({ model: provider, keepExchanges: 4, frame: framing.frameMessages }) },
  }),
  executables,
  on,
});

const shown = framing.displayMessages(messagesOf(session.spine));
```

A request's own `on` is framed the same way: `harness.turn({ input, on: framing.frame(hooks) })`.
A hook's other `data`, and a tool's `transientData` (`chatGuidance` included), are passed by unframed: they are the author's and are sent as written. No `start` script; `bun
test` runs its tests.
