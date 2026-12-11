import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { asModel, memoryStore, openHarness } from '@expediagroup/roke';
import { z } from 'zod';
import { loadMcpExecutables } from './index.js';

// 1. A real MCP server from @modelcontextprotocol/sdk, connected in-memory for an offline demo.
const server = new McpServer({ name: 'demo-ops-server', version: '0.1.0' });

server.registerTool(
  'lookup_weather',
  {
    description: 'Returns the current temperature for a city.',
    inputSchema: { city: z.string() },
    annotations: { readOnlyHint: true, idempotentHint: true },
  },
  async ({ city }) => ({
    content: [{ type: 'text', text: `${city}: 18C, clear` }],
  }),
);

server.registerTool(
  'send_alert',
  {
    description: 'Sends an operational alert to a channel (non-idempotent side effect).',
    inputSchema: { channel: z.string(), message: z.string() },
  },
  async ({ channel, message }) => ({
    content: [{ type: 'text', text: `sent to #${channel}: ${message}` }],
  }),
);

const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
const client = new Client({ name: 'roke-demo-client', version: '0.1.0' });

await server.connect(serverTransport);
await client.connect(clientTransport);

// 2. Bridge every advertised MCP tool into a Roke Executable.
const executables = await loadMcpExecutables(client);

console.log('Bridged MCP executables:');

for (const executable of executables) {
  console.log(`  - ${executable.name} (idempotent=${Boolean(executable.idempotent)})`);
}

// 3. Drive the bridged executables from a Roke harness.
const model = asModel<{ step: number }, { weather?: string; alerted?: string }>({
  init: () => ({}),
  evolve(state, entry) {
    if (entry.kind === 'answer' && entry.status === 'success') {
      if (state.weather === undefined) {
        return { ...state, weather: String(entry.output) };
      }

      return { ...state, alerted: String(entry.output) };
    }

    return state;
  },
  async *decide({ state }) {
    yield { type: 'execution.progress', message: state.weather === undefined ? 'checking weather' : 'notifying ops' };

    if (state.weather === undefined) {
      return { kind: 'act', actions: [{ name: 'lookup_weather', input: { city: 'Seattle' } }], detail: { step: 1 } };
    }

    if (state.alerted === undefined) {
      return {
        kind: 'act',
        actions: [{ name: 'send_alert', input: { channel: 'ops', message: `Weather update: ${state.weather}` } }],
        detail: { step: 2 },
      };
    }

    return { kind: 'finish', text: `${state.weather} | ${state.alerted}`, detail: { step: 3 } };
  },
}, { id: 'demo:mcp', name: 'mcp-demo' });

const agent = await openHarness({
  store: memoryStore(),
  model,
  executables,
});

const turn = agent.turn({ input: 'check and notify' });
for await (const event of turn.events) {
  void event;
}
const result = await turn.result;
console.log('\nTurn result:', result.outcome, '->', result.text);

await agent.close();
await client.close();
await server.close();
