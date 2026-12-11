# CLI

A terminal REPL over a harness, for trying a turn without a browser or a server. Sessions live in
a local SQLite store, so a session can be continued after quitting, and a pane can show every
event the turn streams.

```sh
bun run example cli                       # a new session on the scripted model
bun run example cli --events              # with a pane of every stream event
bun run example cli --model local:qwen3:8b                                   # a model on Ollama
bun run example cli --model local:gpt-oss-20b --base-url http://my-box:8080/v1  # any Responses server
bun run example cli --model openai:gpt-5.4                                   # OpenAI, with OPENAI_API_KEY
bun run example cli --resume <id>         # continue a session: its history, then new turns
bun run example cli -- --resume <id>      # the same, through the runner's separator
bun run example cli --help
```

A new session opens on a welcome screen with prompts to try. Type a message and press Enter: the
reply streams in as Markdown, each tool call shows as a card that fills in with its result and
time, and a dim line under the turn says how it ended, how many model calls it made, how long it
took and, when the model reports them, its tokens. The status bar spins while a turn runs and
names the tool that is running. A resumed session redraws its history from the log first.

| key or command | does |
|---|---|
| Enter | send the message |
| ↑ / ↓ | step through what you sent this run |
| `/help` | list the commands |
| `/events` | open or close the event pane: each stream event, colored by type, timed from the turn's first |
| `/clear` | clear the screen; the session keeps its history |
| `/exit`, Ctrl-C | close the harness and print the session id with the command that resumes it |

| flag | meaning |
|---|---|
| `--dir <path>` | where the store keeps its files, relative to `examples/cli` (`.data/cli`) |
| `--resume <id>` | continue that session; an id the store does not hold is an error |
| `--events` | start with the event pane open (`/events` toggles it) |
| `--model <spec>` | which model answers: `scripted`, `openai[:<id>]` or `local:<id>`; without it, `openai` when `OPENAI_API_KEY` is set, `scripted` otherwise |
| `--base-url <url>` | the endpoint for `openai` or `local`, over `OPENAI_BASE_URL` or `LOCAL_BASE_URL` |
| `--help` | the usage text |

The models:

- **`scripted`**, offline: it echoes a message, and on one that starts with `count ` it calls the
  `count_words` tool and reports its result, so the event pane has a tool call to show.
- **`openai[:<id>]`**: OpenAI's Responses API through `createResponsesProvider` from
  `examples/integrations/models`. It needs `OPENAI_API_KEY` in `.env.local` (copy `.env.example`);
  the id defaults to `OPENAI_MODEL`, then `gpt-5.4`, and the endpoint to `OPENAI_BASE_URL`, then
  `https://api.openai.com/v1`.
- **`local:<id>`**: the same adapter against a server of your own that speaks the Responses API
  (`POST /v1/responses`), with no key: Ollama, LM Studio, vLLM, or llama.cpp behind llama-swap.
  The endpoint is `--base-url`, then `LOCAL_BASE_URL`, then Ollama's `http://localhost:11434/v1`.
  An id keeps its colons (`local:qwen3:8b`). Whether a model calls `count_words` is the model's
  call; ask it to count words to see a tool card.

When a model call fails, the line under the turn gives the reason the model's own failed event
carries (a refused connection, the server's 404 for an unknown model), not only that the call
failed: the turn's result holds back provider detail by design, and the cli reads it from the
stream instead.

## Design

Three layers, so the logic is testable without a terminal:

1. **Config** (`src/config.ts`): `parseArgs(argv, env)` returns a `CliConfig`, help, or an error
   with the usage text. Only `src/main.ts` reads `process.argv` and `process.env`; it hands them
   here. The model choice is a value (`scripted` or `responses` with its key, id and endpoint).
2. **Session** (`src/session.ts`, `src/model.ts`): `openSession` opens `openHarness` over
   `sqliteStore({ dir })` with a `chatModel` and the `count_words` tool. A new session is created
   in the log up front, so its id is known before the first turn; a resumed one is read from the
   log, and its history comes from the stored spine (`messagesOf`), not from memory. `send(text)`
   runs a turn and yields display items derived from its events: text deltas of the turn's own
   answer (`createTurnAnswer`), the tool call (with its id), the tool result (its output and time), and the turn's end with its stats (model calls, elapsed time and, when reported, tokens), plus one
   `event` item per stream event, put into a line by the pure `describeEvent`. No OpenTUI here.
3. **View** (`src/view.ts`, `src/main.ts`): the OpenTUI core renderer (`@opentui/core`, the
   imperative API, no React or Solid binding): a header naming the model and session, the
   transcript (message blocks, Markdown replies through `MarkdownRenderable`, tool cards, a summary
   per turn), the event pane beside it, the input and a status bar. Markdown is styled by
   tree-sitter, which `@opentui/core` takes as the peer `web-tree-sitter`, so the example lists it.
   `src/main.ts` parses, opens, handles the slash commands and renders.

The scripted model is a chat generator run through `chatProcess` from `shared/process`.

Tests (`bun test --conditions=localdev` here, or `bun run test:examples`): `parseArgs` for each
flag, the defaults and each error; the session layer over a temp-dir `sqliteStore` with the
scripted model (a turn yields text, a count message yields the tool call and result, a second
harness resuming the session sees the first turn's history, the Responses path with a mocked
fetch); `describeEvent` for a text delta, a tool call and a turn end; the view through OpenTUI's test
renderer (the welcome screen, a turn's blocks, tool card, Markdown and summary, the event pane
toggle) and `summaryOf` for a failed and a suspended turn.
