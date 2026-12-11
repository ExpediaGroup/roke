import { chatModel, openHarness, sqliteStore, systemPrompt } from '@expediagroup/roke';
import { expect, test } from 'bun:test';
import { timeFlushes, timeSaves } from './measure.js';
import { createLatencyModel } from './model.js';
import { lookupTool } from './tools.js';

test('a turn fills both series the bench reads: its flushes and its turn-end save', async () => {
  const harness = await openHarness({
    store: sqliteStore({ dir: ':memory:' }),
    model: chatModel({ provider: createLatencyModel({ ttftMs: [0, 0], tokens: 2, tokenMs: 0, toolCallsPerTurn: 1 }), system: systemPrompt('Test. Answer.') }),
    executables: [lookupTool],
  });
  const flushUs = timeFlushes(harness.log);
  const saveUs = timeSaves(harness.log);
  const turn = harness.turn({ input: 'hello', ownerId: 'ana' });

  for await (const event of turn.events) {
    void event;
  }

  expect((await turn.result).outcome).toBe('success');
  expect(saveUs).toHaveLength(1);
  expect(flushUs.length).toBeGreaterThan(0);
  await harness.close();
});
