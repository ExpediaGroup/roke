import { describe, expect, test } from 'bun:test';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { asModel, memoryStore, openHarness } from '@expediagroup/roke';
import type { TurnResult } from '@expediagroup/roke';
import { z } from 'zod';
import { loadMcpExecutables } from './index.js';

async function drain(turn: { readonly events: AsyncIterable<unknown>; readonly result: Promise<TurnResult> }): Promise<TurnResult> {
  for await (const event of turn.events) {
    void event;
  }

  return turn.result;
}

async function createConnectedPair(): Promise<{ server: McpServer; client: Client; close(): Promise<void> }> {
  const server = new McpServer({ name: 'test-mcp', version: '0.1.0' });

  server.registerTool(
    'add',
    {
      description: 'Adds two numbers.',
      inputSchema: { a: z.number(), b: z.number() },
      annotations: { idempotentHint: true },
    },
    async ({ a, b }) => ({ content: [{ type: 'text', text: String(a + b) }] }),
  );

  server.registerTool(
    'charge',
    {
      description: 'Charges an account.',
      inputSchema: { amount: z.number() },
    },
    async ({ amount }) => {
      if (amount < 0) {
        return { isError: true, content: [{ type: 'text', text: 'amount must be positive' }] };
      }

      return { content: [{ type: 'text', text: `charged:${amount}` }] };
    },
  );

  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  const client = new Client({ name: 'test-client', version: '0.1.0' });

  await server.connect(serverTransport);
  await client.connect(clientTransport);

  return {
    server,
    client,
    async close() {
      await client.close();
      await server.close();
    },
  };
}

describe('mcp-tools bridge', () => {
  test('bridges MCP tools into Roke executables with safe idempotency defaults', async () => {
    const pair = await createConnectedPair();

    try {
      const executables = await loadMcpExecutables(pair.client, { prefix: 'mcp_' });
      const byName = new Map(executables.map((e) => [e.name, e]));

      expect(byName.get('mcp_add')?.idempotent).toBe(true);
      expect(byName.get('mcp_charge')?.idempotent).toBe(false);

      const model = asModel<{ step: number }, { sum?: string }>({
        init: () => ({}),
        evolve(state, entry) {
          if (entry.kind === 'answer' && entry.status === 'success') {
            return { sum: String(entry.output) };
          }

          return state;
        },
        async *decide({ state }) {
          if (state.sum === undefined) {
            return { kind: 'act', actions: [{ name: 'mcp_add', input: { a: 2, b: 3 } }], detail: { step: 1 } };
          }

          return { kind: 'finish', text: `sum=${state.sum}`, detail: { step: 2 } };
        },
      }, { id: 'test:mcp', name: 'mcp-test' });

      const agent = await openHarness({ store: memoryStore(), model, executables });
      const result = await drain(agent.turn({ input: 'add' }));
      await agent.close();

      expect(result.outcome).toBe('success');
      expect(result.text).toBe('sum=5');
    }
    finally {
      await pair.close();
    }
  });

  test('surfaces MCP isError responses as action errors to the model', async () => {
    const pair = await createConnectedPair();

    try {
      const executables = await loadMcpExecutables(pair.client);
      const model = asModel<{ step: number }, { error?: string }>({
        init: () => ({}),
        evolve(state, entry) {
          if (entry.kind === 'answer' && entry.status === 'error') {
            const out = entry.output as { message?: string } | undefined;
            return { error: out?.message ?? String(entry.output) };
          }

          return state;
        },
        async *decide({ state }) {
          if (state.error === undefined) {
            return { kind: 'act', actions: [{ name: 'charge', input: { amount: -10 } }], detail: { step: 1 } };
          }

          return { kind: 'finish', text: `saw:${state.error}`, detail: { step: 2 } };
        },
      }, { id: 'test:mcp-err', name: 'mcp-err-test' });

      const agent = await openHarness({ store: memoryStore(), model, executables });
      const result = await drain(agent.turn({ input: 'charge' }));
      await agent.close();

      expect(result.outcome).toBe('success');
      expect(result.text).toBe('saw:amount must be positive');
    }
    finally {
      await pair.close();
    }
  });
});
