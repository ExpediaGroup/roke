# Flight Watch

An LLM writes the program once. [Psychoscript](https://github.com/anomalyco/psychoscript)
runs the loop as a Roke model and calls a travel advisor for ambiguous offers. The browser
walkthrough explores a suspended approval. The CLI compresses a month of fare checks into
one run. Both use simulated airlines. No reservation or payment leaves the machine.

## Browser walkthrough

Run these commands from the repository root.

```sh
bun install
bun run example flight-watch --ui
```

Open [Flight Watch](http://127.0.0.1:4178/). Choose **Load example** for a repeatable offline
walkthrough with a prepared program and a fixed local review tool. No OpenAI requests are made. The user prompt fills in first.
The server rehearses the prepared script before revealing it in **watch.js**.
Select **Roke model** beside **watch.js** to see how the script makes decisions and
resumes after tool calls. Click a **?** badge beside a change to see what happened. The watcher keeps running
while you read. Press Escape or choose **Close** to return.

1. **Run watcher** starts a child process. The first fare appears immediately. The server
   resumes the next quote every three seconds while the script is watching. The clock stops
   for a human decision and starts again if the script continues after a denial.
   The advisor skips a $595 fare with a 14-hour
   layover. The script holds the $620 nonstop and waits inside `await tools.charge({holdId})`.
2. **Approve** the simulated charge or **Deny** it to keep watching for a cheaper fare.
   You can also **Fork session** right at the hold to compare decisions.

To try recovery and branching on a pending hold, follow these optional steps.

1. **Kill worker** sends SIGKILL to that process while approval is pending. The browser
   server stays up. The log and airline ledger are on disk.
2. **Recover worker** starts another PID over the same SQLite directory. Compare the
   snapshot size, advisor count and hold before and after recovery.
3. **Fork session** copies the log through the pending decision. The simulated airline
   copies its ledger at this point so each path has its own independent reservation.
4. Approve **A** and deny **B**. The denial reaches the program as an exception. The
   script releases B’s hold, lowers the target and keeps watching. Approve the new $580 fare
   to see both receipts. Check that the advisor ran once and A’s hold stayed charged.

For a live run, set `OPENAI_API_KEY` (or `OPENAI_APIKEY`) in the root `.env.local` before starting the server.
Choose **Online**, edit the Seattle–Tokyo workflow and select
**Compile with LLM**. The [authoring harness](src/writer.ts) sends the request to the
Responses API. Each attempt requires one strict `write_psychoscript` tool call.
The writer defaults to `gpt-6.3-astra` and the advisor to `gpt-5.4`. Set `OPENAI_MODEL`
to override both or `OPENAI_WRITER_MODEL` to override just the writer. The writer-specific
setting takes precedence. The system prompt includes the
runtime rules and the same API descriptions registered on the worker’s actions.
Only the user request supplies the selection criteria. The model must submit source.
The writer compiles it and rehearses the program with a scripted advisor in a disposable
worker. A bad draft gets a diagnostic and another attempt, up to three model calls total.
If all attempts fail, the UI reports the failure. No offline substitution occurs.

The same rehearsal checks quote order and hold handling for every request. It denies
the first charge and approves a second if requested in a disposable ledger. It has no
expected fare prices or advisor count. Inspect the generated source before choosing
**Run watcher** to check how the model interpreted your preferences.

The generated program can delegate further decisions to the provider. Charges may apply. A different prompt or model
can produce a different path, including no qualifying fare. Use `--ui --offline` to disable
the Online option.

### Reading the call timeline

Each Psychoscript model invocation counts as one deterministic call, even if it requests
several tools or finishes without a tool. In Online mode the LLM counter includes authoring
and advisor model calls. Offline mode shows the fixture and local review separately and
keeps real LLM calls at zero. The timeline groups consecutive calls in execution order
and shows how many script decisions have run since the last handoff.

The counters include authoring attempts and new model calls across both branches.
The offline rehearsal runs separately and is excluded. Restoring
a checkpoint or copying the history adds no calls. The three-second timer belongs to the
local demo server. It resumes only scheduled quote requests and cannot approve a charge.

### Where state lives

- [psychoscript.ts](src/psychoscript.ts) exposes the harness’s executables as `tools`.
  A host call requests a Roke action. Calls issued together by `Promise.all` share a
  decision. Its body stores interpreter bytes and call keys. Restoring the interpreter
  supplies recorded answers to those keys without running the action bodies again.
- [scenario.ts](src/scenario.ts) mounts a chat harness with `asExecutable`. The airline
  looks up prices from its own offers, gates each charge on approval and reconciles
  repeated calls by session, intent and action. A fork copies simulated state only.
  Forking a Roke session cannot duplicate a real airline’s hold.
- [demo.ts](src/demo.ts) controls the [worker](src/worker.ts). This is a single shared
  localhost demo. Reloading the page retains the run while the server is alive. Resetting
  or restarting the server starts over. The crash demonstration happens before a charge
  starts. See [tool-reconciliation](../tool-reconciliation/README.md) for mid-charge failures.

## CLI demo

> Watch Austin to Tokyo round trips under $800 with at most one stop and a checked bag included.
> Ask me before booking.

The CLI uses a simulated quote every half hour. Only an otherwise eligible fare with
ambiguous baggage terms needs a second model call.

Run `bun install` at the repository root. Set `OPENAI_API_KEY` in the root `.env.local` for
live generation and review. `OPENAI_MODEL` and `OPENAI_BASE_URL` select a different model or
Responses-compatible endpoint.

```sh
bun run example flight-watch --days 30 --pause
```

For a completely offline run with a fixed author and baggage reviewer, use
`bun run example flight-watch --offline --days 30 --pause`. Both modes execute real
[Psychoscript](https://github.com/anomalyco/psychoscript) and use SQLite. All flights and bookings
are simulated. The live run sends the fixed request and ambiguous fare terms to the provider.

1. Inspect the printed program and its saved copy in `watch.js`. After 1,440 routine quotes
   the process exits with the program waiting inside `await nextFare()`.
2. Run the printed `--resume` command. A new process restores the interpreter and supplies
   three more quotes. The first has two stops, the second excludes baggage, and the third
   requires interpreting “1PC checked at no charge”. The program can request a booking by
   returning the current fare ID.
3. Run the printed `--approve` or `--deny` command. Roke resumes the pending action without
   a provider call. Approval creates `booking.json` in the run directory. Denial ends the watch.

Omit `--pause` to go straight to the booking decision. The default is one simulated day.
Each run uses its own temporary directory. Keep it until the demo finishes. The live model
can produce invalid code or decline a fare. The example never substitutes offline code on error.

### How the CLI resumes

- [program.ts](src/program.ts) exposes two read-only waits. The next wait suspends the
  interpreter. On restore Psychoscript reissues that wait, which consumes the next fare or
  baggage verdict. No purchase or provider request happens inside a replayable host function.
- [watch.ts](src/watch.ts) saves the interpreter bytes in the Roke decision body. A wait for
  a fare finishes the turn. A wait for a verdict requests a Roke action and resumes with its
  recorded answer. The host checks the current ID, price, stops and baggage before proposing
  the booking. Only Roke's approval gate can release the simulated write.
- [index.ts](src/index.ts) drives the feed. The printed commands use `feed.json` to locate
  the session at the two explicit stops. This is a local demonstration with one driver.
  An external scheduler and crash recovery of the feed cursor are outside the example.

Use the same Psychoscript build and host globals when resuming. Snapshots are build-specific.
The example bounds active interpreter time and snapshot size and retains each checkpoint
in the session log. It does not provide OS-level resource isolation for untrusted programs.
