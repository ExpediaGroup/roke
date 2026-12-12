import { afterAll, describe, expect, it, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import { createExecutable, openHarness, sqliteStore } from '@expediagroup/roke';
import { modelConformance } from '@expediagroup/roke/loop/conformance';
import type { Executable, OnConfig, RuntimeEvent } from '@expediagroup/roke';
import { pageOncall, triageModel } from './triage.js';
import { drain } from 'shared/turn';

const BOILER = { sensor: 'boiler', celsius: 95 };
const PUMP = { sensor: 'pump', celsius: 40 };

const root = mkdtempSync(join(tmpdir(), 'process-model-'));

afterAll(() => rmSync(root, { recursive: true, force: true }));

const gatedPage: Executable = createExecutable({
  name: 'page_oncall',
  kind: 'action',
  description: 'Page the on-call engineer about a sensor, once approved.',
  schema: z.object({ sensor: z.string() }),
  suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'Page on-call?' }), approved: (payload) => payload === true },
  execute: ({ sensor }) => `paged for ${sensor}`,
});

function harness(on?: OnConfig, tools: Executable[] = [pageOncall]) {
  return openHarness({
    store: sqliteStore({ dir: mkdtempSync(join(root, 'agent-')), slots: 1 }),
    model: triageModel(),
    executables: tools,
    on,
  });
}

describe('process-model', () => {
  test('a reading over the limit is judged by the process, which pages on-call through the loop', async () => {
    const events: RuntimeEvent[] = [];
    const agent = await harness();

    for await (const event of agent.turn({ input: BOILER }).events) {
      events.push(event);
    }

    await agent.close();

    const modelStarts = events.filter((event) => event.type === 'execution.started' && event.producer.kind === 'model');
    const notes = events.filter((event) => event.type === 'execution.progress' && event.producer.kind === 'model');
    const toolRan = events.some((event) => event.type === 'execution.completed' && event.producer.name === 'page_oncall');

    expect(modelStarts).toHaveLength(2);
    expect(notes.map((event) => event.type === 'execution.progress' && event.message)).toEqual(['judging boiler']);
    expect(toolRan).toBe(true);
  });

  test('an interrupted page ends in an explicit unknown outcome without a second page', async () => {
    let pages = 0;
    const pager = createExecutable({
      name: 'page_oncall',
      kind: 'action',
      description: 'Page on-call.',
      schema: z.object({ sensor: z.string() }),
      timeoutMs: 10,
      async execute() {
        pages += 1;
        await new Promise<void>(() => { });
      },
    });
    const agent = await harness(undefined, [pager]);
    const result = await drain(agent.turn({ input: BOILER }));
    await agent.close();

    expect(pages).toBe(1);
    expect(result.detail).toEqual({ ruleId: 'page-unknown' });
  });

  test('a reading over the limit is not paged when the view does not offer the tool', async () => {
    const agent = await harness({ beforeExecutableSelection: (ctx) => ({ executables: ctx.executables.filter((tool) => tool.name !== 'page_oncall') }) });
    const events: RuntimeEvent[] = [];
    const turn = agent.turn({ input: BOILER });

    for await (const event of turn.events) {
      events.push(event);
    }

    const result = await turn.result;
    await agent.close();

    expect(result).toMatchObject({ outcome: 'success', detail: { ruleId: 'over-limit-unpaged' } });
    expect(events.some((event) => event.producer.name === 'page_oncall')).toBe(false);
  });

  test('a reading within the limit ends the turn on the process\'s own answer', async () => {
    const agent = await harness();
    const result = await drain(agent.turn({ input: PUMP }));
    await agent.close();

    expect(result).toMatchObject({ outcome: 'success', text: 'pump is within limits.', stopReason: 'finished', detail: { ruleId: 'within-limit' } });
  });

  test('a resume recovers the reading from the turn\'s opening', async () => {
    const agent = await harness(undefined, [gatedPage]);
    const paused = await drain(agent.turn({ input: BOILER }));
    const resumed = await drain(agent.resume(paused.sessionId, true));
    await agent.close();

    expect(paused.outcome).toBe('suspended');
    expect(resumed).toMatchObject({ outcome: 'success', text: 'On-call paged about boiler.', detail: { ruleId: 'paged' } });
  });

  test('a second turn on the same session judges its own sensor', async () => {
    const agent = await harness();
    const first = await drain(agent.turn({ input: BOILER }));
    const second = await drain(agent.turn({ input: PUMP, sessionId: first.sessionId }));
    await agent.close();

    expect(first.detail).toEqual({ ruleId: 'paged' });
    expect(second).toMatchObject({ outcome: 'success', text: 'pump is within limits.', detail: { ruleId: 'within-limit' } });
  });

  test('an input that is not a reading is refused before the turn records anything', async () => {
    const agent = await harness();
    const result = await drain(agent.turn({ input: 'boiler' }));
    await agent.close();

    expect(result.error?.code).toBe('INPUT_SCHEMA_INVALID');
  });
});

modelConformance({ describe, it }, 'triage', {
  answers: () => triageModel(100),
  acts: () => triageModel(),
  executables: [{ name: 'page_oncall', description: 'Page the on-call engineer about a sensor.', inputSchema: {} }],
}, { input: BOILER });
