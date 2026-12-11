import { chatModel, systemPrompt } from '@expediagroup/roke';
import { afterAll, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { followUpAcrossHosts } from './inbox.js';
import { createLatencyModel } from './model.js';

const root = mkdtempSync(join(tmpdir(), 'one-log-host-inbox-'));

afterAll(() => rmSync(root, { recursive: true, force: true }));

test('a queued follow-up is answered by a second host over the same directory after the first closed forced', async () => {
  const outcome = await followUpAcrossHosts({
    dir: root,
    config: {
      model: chatModel({ provider: createLatencyModel({ ttftMs: [0, 0], tokens: 2, tokenMs: 0, toolCallsPerTurn: 0 }), system: systemPrompt('Test. Answer.') }),
    },
    ownerId: 'ana',
    first: 'Plan a long trip.',
    followUp: 'And book the hotel.',
  });

  expect(outcome.admission.kind).toBe('admitted');
  expect(outcome.firstHostSaid).toBe('HOST_CLOSED');
  expect(outcome.recovered).toEqual({ sessions: 1, pending: 1, failed: [] });
  expect(outcome.answer).toMatchObject({ outcome: 'success', text: 'Done. word' });
  expect(outcome.attempt).toBe(2);
  expect(outcome.asked.filter((text) => text === 'And book the hotel.')).toHaveLength(1);
});
