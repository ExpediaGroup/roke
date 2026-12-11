import type { Client } from '@modelcontextprotocol/sdk/client/index.js';
import type { Tool } from '@modelcontextprotocol/sdk/types.js';
import { RokeError, createExecutable } from '@expediagroup/roke';
import type { Executable } from '@expediagroup/roke';

export interface McpBridgeOptions {
  /** Optional prefix for bridged executable names (e.g. `'github_'`). */
  readonly prefix?: string;
  /**
   * Tool names explicitly known to be safe to re-run after a crash. By default, MCP tools stay
   * `idempotent: false` (unless the server sets `annotations.idempotentHint: true`) so Roke writes
   * an intent record before calling them.
   */
  readonly idempotentTools?: ReadonlySet<string>;
  /** Extra labels attached to every bridged executable (e.g. for `action-policy`). */
  readonly labels?: Readonly<Record<string, string>>;
  /** Optional per-call timeout forwarded to `createExecutable`. */
  readonly timeoutMs?: number;
}

interface McpContentBlock {
  readonly type: string;
  readonly text?: string;
  readonly data?: string;
  readonly mimeType?: string;
  readonly resource?: { readonly uri?: string; readonly text?: string };
}

function formatMcpContent(content: unknown): string {
  if (!Array.isArray(content)) {
    return typeof content === 'string' ? content : JSON.stringify(content ?? '');
  }

  const parts: string[] = [];

  for (const raw of content) {
    const block = raw as McpContentBlock;

    if (block.type === 'text' && typeof block.text === 'string') {
      parts.push(block.text);
    }
    else if (block.type === 'resource' && typeof block.resource?.text === 'string') {
      parts.push(block.resource.text);
    }
    else {
      parts.push(JSON.stringify(block));
    }
  }

  return parts.join('\n');
}

/**
 * Wraps one MCP `Tool` descriptor and a connected `@modelcontextprotocol/sdk` `Client` as a Roke
 * `Executable`.
 */
export function mcpToolToExecutable(client: Client, tool: Tool, options?: McpBridgeOptions): Executable {
  const name = options?.prefix ? `${options.prefix}${tool.name}` : tool.name;
  const idempotent = Boolean(options?.idempotentTools?.has(tool.name) || tool.annotations?.idempotentHint === true);

  return createExecutable<Record<string, unknown>>({
    name,
    kind: 'action',
    description: tool.description ?? `MCP tool ${tool.name}`,
    rawJsonSchema: tool.inputSchema as Record<string, unknown>,
    idempotent,
    labels: { source: 'mcp', mcpTool: tool.name, ...options?.labels },
    timeoutMs: options?.timeoutMs,
    async execute(input, ctx) {
      const result = await client.callTool(
        { name: tool.name, arguments: input },
        undefined,
        { signal: ctx.signal },
      );

      const text = formatMcpContent(result.content);

      if (result.isError) {
        throw new RokeError(text || `MCP tool ${tool.name} returned an error`, {
          code: 'MCP_TOOL_ERROR',
          kind: 'failure',
          retryable: false,
        });
      }

      return text;
    },
  });
}

/**
 * Discovers every tool advertised by a connected MCP `Client` and returns them as Roke
 * `Executable`s ready for `openHarness({ executables })`.
 */
export async function loadMcpExecutables(client: Client, options?: McpBridgeOptions): Promise<Executable[]> {
  const { tools } = await client.listTools();
  return tools.map((tool) => mcpToolToExecutable(client, tool, options));
}
