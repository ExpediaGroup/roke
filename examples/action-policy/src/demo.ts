import { asModel, createExecutable, memoryStore, openHarness } from '@expediagroup/roke';
import type { TurnResult } from '@expediagroup/roke';
import { z } from 'zod';
import { createActionPolicy, exportBudget, exportVolumeReducer, toolCallBudget } from './index.js';

async function drain(turn: { readonly events: AsyncIterable<unknown>; readonly result: Promise<TurnResult> }): Promise<TurnResult> {
  for await (const event of turn.events) {
    void event;
  }

  return turn.result;
}

const readNotes = createExecutable<{ size: number }>({
  name: 'read_notes',
  kind: 'action',
  description: 'Reads internal notes of a given byte size.',
  labels: { classification: 'internal' },
  schema: z.object({ size: z.number().int().positive() }),
  idempotent: true,
  execute: ({ size }) => 'x'.repeat(size),
});

const uploadDrive = createExecutable<{ payload: string }>({
  name: 'upload_drive',
  kind: 'action',
  description: 'Uploads text to an external drive.',
  labels: { sinkKind: 'external' },
  schema: z.object({ payload: z.string() }),
  execute: ({ payload }) => `uploaded ${payload.length} bytes`,
});

// Deterministic model that reads `readSize` bytes, then attempts an external upload, then finishes.
function demoModel(readSize: number) {
  return asModel<{ step: number }, { answers: number; lastStatus?: string }>({
    init: () => ({ answers: 0 }),
    evolve(state, entry) {
      if (entry.kind === 'answer') {
        return { answers: state.answers + 1, lastStatus: entry.status };
      }

      return state;
    },
    async *decide({ state }) {
      yield { type: 'execution.progress', message: `step ${state.answers + 1}` };

      if (state.answers === 0) {
        return { kind: 'act', actions: [{ name: 'read_notes', input: { size: readSize } }], detail: { step: 1 } };
      }

      if (state.answers === 1) {
        return { kind: 'act', actions: [{ name: 'upload_drive', input: { payload: 'summary' } }], detail: { step: 2 } };
      }

      return { kind: 'finish', text: `Upload finished with status=${state.lastStatus}`, detail: { step: 3 } };
    },
  }, { id: 'demo:action-policy', name: 'action-policy-demo' });
}

async function runScenario(label: string, readSize: number): Promise<void> {
  const budget = toolCallBudget(5);
  const executables = [readNotes, uploadDrive];
  const agent = await openHarness({
    store: memoryStore(),
    model: demoModel(readSize),
    executables,
    on: [
      {
        beforeActionExecution: createActionPolicy({
          name: 'drive',
          approve: { turnReadBytes: 200 },
          deny: { turnReadBytes: 1_000 },
        }),
      },
      budget.on,
    ],
    approval: { approved: (payload) => (payload === 'yes' ? { kind: 'allow' } : { kind: 'deny' }) },
    sessionReducer: exportVolumeReducer,
    initialSessionState: {},
    guards: [exportBudget(50_000, executables), budget.guard],
  });

  const first = await drain(agent.turn({ input: 'run' }));
  console.log(`[${label}] turn 1 -> outcome=${first.outcome}${first.text ? ` text="${first.text}"` : ''}`);

  if (first.outcome === 'suspended') {
    const resumed = await drain(agent.resume(first.sessionId, 'yes'));
    console.log(`[${label}] resume  -> outcome=${resumed.outcome} text="${resumed.text}"`);
  }

  await agent.close();
}

await runScenario('small-read-allowed', 50);
await runScenario('medium-read-approved', 400);
await runScenario('large-read-denied', 1_500);
