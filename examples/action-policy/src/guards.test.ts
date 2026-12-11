import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import { CoreErrors, createExecutable, memoryStore, openHarness, chatModel, systemPrompt } from '@expediagroup/roke';
import type { Executable, ExecutionStartedEvent, ChatProvider, GuardPolicy, OnConfig, ProducerRef, RuntimeEvent } from '@expediagroup/roke';
import { exportBudget } from './export-budget.js';
import { scriptedModel } from './scripted.fixtures.js';
import { strictOutputSchema } from './strict-output-schema.js';
import { toolCallBudget } from './tool-call-budget.js';

function echo(ran: string[]): Executable {
  return createExecutable({
    name: 'echo',
    kind: 'action',
    description: 'Echoes.',
    schema: z.object({}),
    execute: (_input, ctx) => {
      ran.push(ctx.actionId ?? '?');

      return 'ok';
    },
  });
}

const BROKEN_CONTRACT = createExecutable({
  name: 'count',
  kind: 'action',
  description: 'Counts.',
  schema: z.object({}),
  outputSchema: z.object({ value: z.number() }),
  execute: () => ({ value: 'not-a-number' as unknown as number }),
});

interface TurnOptions {
  readonly guards?: GuardPolicy[];
  readonly on?: OnConfig;
}

async function runTurn(model: ChatProvider, tools: Executable[], options: TurnOptions = {}): Promise<RuntimeEvent[]> {
  const agent = await openHarness({ store: memoryStore(), model: chatModel({ provider: model, system: systemPrompt('Test. Answer.') }), executables: tools, ...options });
  const events: RuntimeEvent[] = [];

  for await (const event of agent.turn({ input: 'go' }).events) {
    events.push(event);
  }

  return events;
}

function call(toolUseId: string, name = 'echo') {
  return [{ name, toolUseId, input: {} }];
}

describe('toolCallBudget', () => {
  function withBudget(max: number): TurnOptions {
    const budget = toolCallBudget(max);

    return { on: budget.on, guards: [budget.guard] };
  }

  test('a turn within the budget runs every call and completes', async () => {
    const ran: string[] = [];
    const events = await runTurn(scriptedModel([call('tu-1'), call('tu-2'), 'done']), [echo(ran)], withBudget(2));

    expect(ran).toEqual(['tu-1', 'tu-2']);
    expect(events.at(-1)).toMatchObject({ type: 'execution.completed', producer: { kind: 'turn' } });
  });

  test('without the budget, the third call runs', async () => {
    const ran: string[] = [];
    await runTurn(scriptedModel([call('tu-1'), call('tu-2'), call('tu-3'), 'done']), [echo(ran)]);

    expect(ran).toEqual(['tu-1', 'tu-2', 'tu-3']);
  });

  test('the call past the budget never runs, and the turn ends before the model is called again', async () => {
    const ran: string[] = [];
    const events = await runTurn(scriptedModel([call('tu-1'), call('tu-2'), call('tu-3'), 'done']), [echo(ran)], withBudget(2));
    const modelCalls = events.filter((event) => event.type === 'execution.started' && event.producer.kind === 'model');

    expect(ran).toEqual(['tu-1', 'tu-2']);
    expect(modelCalls).toHaveLength(3);
    expect(events.at(-1)).toMatchObject({ type: 'control.terminated', guardName: 'toolCallBudget', error: { code: 'POLICY_DENIED' } });
  });

  test('a message whose calls cross the budget ends the turn before any of them runs', async () => {
    const ran: string[] = [];
    const siblings = [...call('tu-1'), ...call('tu-2'), ...call('tu-3')];
    const events = await runTurn(scriptedModel([siblings, 'done']), [echo(ran)], withBudget(2));

    expect(ran).toEqual([]);
    expect(events.at(-1)).toMatchObject({ type: 'control.terminated', guardName: 'toolCallBudget' });
  });
});

describe('strictOutputSchema', () => {
  test('without it, a broken output contract is an error result the model sees and the turn completes', async () => {
    const events = await runTurn(scriptedModel([call('tu-1', 'count'), 'recovered']), [BROKEN_CONTRACT]);

    expect(events.some((event) => event.type === 'execution.failed' && event.error.code === 'OUTPUT_SCHEMA_INVALID')).toBe(true);
    expect(events.at(-1)).toMatchObject({ type: 'execution.completed', result: { text: 'recovered' } });
  });

  test('with it, a broken output contract terminates the turn with OUTPUT_SCHEMA_INVALID', async () => {
    const events = await runTurn(scriptedModel([call('tu-1', 'count'), 'recovered']), [BROKEN_CONTRACT], { guards: [strictOutputSchema()] });

    expect(events.at(-1)).toMatchObject({ type: 'control.terminated', guardName: 'strictOutputSchema', error: { code: 'OUTPUT_SCHEMA_INVALID' } });
  });
});

describe('exportBudget', () => {
  const upload: ProducerRef = { id: 'action:upload', kind: 'action', name: 'upload' };
  const search: ProducerRef = { id: 'action:search', kind: 'action', name: 'search' };
  const tools = [{ name: 'upload', labels: { sinkKind: 'upload' } }, { name: 'search' }];

  function started(producer: ProducerRef, bytes: number): ExecutionStartedEvent {
    // `{"body":""}` is 11 bytes of JSON around the body.
    return { type: 'execution.started', executionId: 'exec-1', timestamp: Date.now(), producer, input: { body: 'x'.repeat(bytes - 11) } };
  }

  test('sums attempted sink input bytes and terminates at the hard ceiling with POLICY_DENIED', () => {
    const guard = exportBudget(100, tools);
    const first = guard.observe(started(upload, 60), null);
    const second = guard.observe(started(upload, 60), first.state);

    expect(first.terminate).toBeUndefined();
    expect(second.terminate?.code).toBe(CoreErrors.POLICY_DENIED.code);
  });

  test('ignores tools that are not sinks', () => {
    expect(exportBudget(10, tools).observe(started(search, 500), null).terminate).toBeUndefined();
  });

  test('warns once when the warn threshold is crossed', () => {
    const guard = exportBudget(1_000, tools, 50);
    const first = guard.observe(started(upload, 60), null);
    const second = guard.observe(started(upload, 60), first.state);

    expect(first.emitted).toHaveLength(1);
    expect(second.emitted).toBeUndefined();
  });
});
