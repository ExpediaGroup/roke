# mcp-tools

Bridging [Model Context Protocol](https://modelcontextprotocol.io/) tools into Roke `Executable`s
using the official `@modelcontextprotocol/sdk`, with zero MCP code in the kernel (non-goal 2).

```sh
bun run example mcp-tools
```

## What it shows

- **Schema passthrough.** Each MCP tool's `inputSchema` is handed straight to
  `createExecutable({ rawJsonSchema })`, so Roke validates every call's arguments before the MCP
  request is sent.
- **Safe durability defaults.** Bridged tools default to `idempotent: false` unless the MCP server
  declares `annotations.idempotentHint: true` or the caller opts the tool name into
  `idempotentTools`. Non-idempotent MCP calls get an intent record before execution and answer
  `outcomeUnknown` after a crash rather than re-running blindly.
- **Cancellation propagation.** `ctx.signal` is forwarded to `client.callTool(..., { signal })` so
  a turn abort or timeout cancels the in-flight MCP request.

## Usage

```ts
import type { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { openHarness } from '@expediagroup/roke';
import { loadMcpExecutables } from 'mcp-tools';

declare const mcpClient: Client; // connected via StdioClientTransport, StreamableHTTPClientTransport, etc.

const mcpTools = await loadMcpExecutables(mcpClient, {
  prefix: 'mcp_',
  labels: { sinkKind: 'external' },
});

const agent = await openHarness({
  store,
  model,
  executables: mcpTools,
});
```

`start` (`src/demo.ts`) spins up a real `McpServer` and `Client` from `@modelcontextprotocol/sdk`
over `InMemoryTransport`, bridges its tools, and runs a turn offline. `bun test` runs the unit
suite.
