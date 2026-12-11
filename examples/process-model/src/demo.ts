import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { openHarness, sqliteStore } from '@expediagroup/roke';
import { drain } from 'shared/turn';
import { pageOncall, triageModel } from './triage.js';

const dir = mkdtempSync(join(tmpdir(), 'roke-process-model-'));

try {
  const agent = await openHarness({
    store: sqliteStore({ dir, slots: 1 }),
    model: triageModel(80),
    executables: [pageOncall],
  });

  const cool = await drain(agent.turn({ input: { sensor: 'rack-a', celsius: 64 } }));
  console.log('[64 C]   ', cool.outcome, '->', cool.text);

  const hot = await drain(agent.turn({ sessionId: cool.sessionId, input: { sensor: 'rack-a', celsius: 94 } }));
  console.log('[94 C]   ', hot.outcome, '->', hot.text);

  const gated = await drain(agent.turn({
    sessionId: cool.sessionId,
    input: { sensor: 'rack-a', celsius: 94 },
    on: { beforeExecutableSelection: () => ({ executables: [] }) },
  }));
  console.log('[94 C, paging hidden]', gated.outcome, '->', gated.text);

  await agent.close();
}
finally {
  rmSync(dir, { recursive: true, force: true });
}
