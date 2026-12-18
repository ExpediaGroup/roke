# Examples

```sh
bun install
bun run example                   # List runnable examples
bun run example recipes           # Run five offline agent recipes
```

Run an example with `bun run example <name>`. The runner builds Roke and loads
`.env.local` from the repository root. Examples with `needsCreds: true` (the default)
require that file. Start with `cp .env.example .env.local` if needed.

| Start here | What to try |
|---|---|
| [process-model](process-model/) | Page an engineer with a deterministic rule. |
| [recipes](recipes/) | Run a tool, pause for approval, recover a crash, supply a store or delegate. |
| [one-log-host](one-log-host/) | Stream a turn, reconnect and fork its history. |
| [tool-reconciliation](tool-reconciliation/) | Kill a worker during a simulated charge and check the ledger. |
| [code-mode](code-mode/) | Resume a script using recorded tool answers. |

For chat, try [simple-server](simple-server/) or the [terminal client](cli/).
[scale-out](scale-out/) runs multiple workers with Docker Compose.
Run `bun run bench` for the stress bench.

## Extensions

[Action policy](action-policy/) gates calls and limits exports.
[Observability](observability/) wraps calls for tracing and retries.
[MCP tools](mcp-tools/) exposes server tools as executables.

[Compaction strategies](compaction-strategies/) and [input framing](input-framing/)
are libraries you can import directly.

## Integrations

Use public Roke exports. Keep dependencies in the example that needs them.
Put reusable helpers in [shared](shared/) and external clients in separate workspace
packages under `integrations/`. Consumers declare those packages in `package.json`.

[models](integrations/models/) adapts the OpenAI Responses API through `chatProvider`.
`openaiFetch(apiKey, baseUrl)` also accepts a compatible endpoint.

## Beyond agents

Run `bun run example clockwork-city` to [fork a railway simulation](clockwork-city/).
Raise the bridge and compare both futures side by side.
