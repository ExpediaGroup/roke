import { memoryStore } from '../session/index.js';
import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type {
  RuntimeEvent,
  ExecutionContext,
  Process,
  OnConfig,
} from '../core/index.js';
import { LoopState, createExecutable } from '../runtime/index.js';
import { createLoop } from './turn-loop.js';
import type { Spine } from '../runtime/index.js';
import type { LoopInput } from './loop-types.js';
import { openHarness } from '../harness/index.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { createMockRegistry, drain, scriptedModel, spineOf, testRequest, testSession } from './test-helpers.fixtures.js';

// -- Helpers --

const defaultCtx: ExecutionContext = { executionId: 'test-mw-1' };

/** A bare loop's input: none of these tests runs under a session log. */
function makeInput(overrides?: Partial<Omit<LoopInput, 'spine' | 'records'>> & { spine?: Spine }): LoopInput & { spine: Spine } {
  return {
    model: scriptedModel(['Hello world']),
    spine: spineOf([{ role: 'user' as const, content: [{ type: 'text' as const, text: 'Hello' }] }]),
    registry: createMockRegistry(),
    config: {
      budget: { maxIterations: 10, maxDurationMs: 60_000 },
      stuckDetection: { repeatThreshold: 5, errorThreshold: 3 },
    },
    state: new LoopState({}),
    session: testSession,
    request: testRequest,
    ...overrides,
  };
}

async function runLoop(input: LoopInput): Promise<RuntimeEvent[]> {
  return collect(createLoop('test-mw').execute(input, defaultCtx));
}

// -- Tests --

describe('on config functional wiring', () => {
  test('on.beforeModelCall fires before model call', async () => {
    const calls: string[] = [];
    const onConfig: OnConfig = {
      beforeModelCall: async () => { calls.push('beforeModelCall'); },
    };

    const events = await runLoop(makeInput({ on: onConfig }));

    expect(calls).toContain('beforeModelCall');
    expect(events.length).toBeGreaterThan(0);
  });

  test('on.beforeActionExecution fires per tool call', async () => {
    const toolNames: string[] = [];
    const onConfig: OnConfig = {
      beforeActionExecution: async (_ctx, { action }) => {
        toolNames.push(action.name);

        return { decision: 'allow' };
      },
    };

    const events = await runLoop(makeInput({
      model: scriptedModel([[{ name: 'myTool', toolUseId: 'tu-1', input: {} }], 'Done']),
      registry: createMockRegistry([{ name: 'myTool', handler: () => 'result' }]),
      on: onConfig,
    }));

    expect(toolNames).toContain('myTool');
    expect(events.length).toBeGreaterThan(0);
  });

  test('on.afterActionExecution fires after tool completes', async () => {
    const afterCalls: string[] = [];
    const onConfig: OnConfig = {
      afterActionExecution: async (_ctx, { action }) => {
        afterCalls.push(action.name);
      },
    };

    await runLoop(makeInput({
      model: scriptedModel([[{ name: 'myTool', toolUseId: 'tu-1', input: {} }], 'Done']),
      registry: createMockRegistry([{ name: 'myTool', handler: () => 'result' }]),
      on: onConfig,
    }));

    expect(afterCalls).toContain('myTool');
  });
});

describe('on config scoped hook wiring', () => {
  test('on.beforeModelCall and afterModelCall fire around model call', async () => {
    const calls: string[] = [];

    const onConfig: OnConfig = {
      beforeModelCall: async () => { calls.push('before-model'); },
      afterModelCall: async () => { calls.push('after-model'); },
    };

    await runLoop(makeInput({ on: onConfig }));

    expect(calls).toContain('before-model');
    expect(calls).toContain('after-model');
  });

  test('on.beforeActionExecution and afterActionExecution fire around tool execution', async () => {
    const toolCalls: string[] = [];

    const onConfig: OnConfig = {
      beforeActionExecution: async (_ctx, { action }) => { toolCalls.push(`before-${action.name}`); return { decision: 'allow' }; },
      afterActionExecution: async (_ctx, { action }) => { toolCalls.push(`after-${action.name}`); },
    };

    await runLoop(makeInput({
      model: scriptedModel([[{ name: 'myTool', toolUseId: 'tu-1', input: {} }], 'Done']),
      registry: createMockRegistry([{ name: 'myTool', handler: () => 'result' }]),
      on: onConfig,
    }));

    expect(toolCalls).toContain('before-myTool');
    expect(toolCalls).toContain('after-myTool');
  });
});

describe('per-request on config layering', () => {
  test('per-request on layers on top of construction-time on', async () => {
    const calls: string[] = [];

    const harness = await openHarness({
    store: memoryStore(),
      model: scriptedModel(['Hello world']),
      on: { beforeModelCall: async () => { calls.push('base'); } },
    });

    await drain(harness.turn({
      input: 'test',
      on: { beforeModelCall: async () => { calls.push('request'); } },
    }));

    expect(calls).toContain('base');
    expect(calls).toContain('request');
  });
});

describe('on config through orchestrator', () => {
  test('on config works through orchestrator', async () => {
    const calls: string[] = [];

    const harness = await openHarness({
    store: memoryStore(),
      model: scriptedModel(['Hello world']),
      on: { beforeModelCall: async () => { calls.push('on-fired'); } },
    });

    await drain(harness.turn({ input: 'test' }));

    expect(calls).toContain('on-fired');
  });
});


// -- Outer scope tests --

describe('outer scope via on.eachEvent', () => {
  test('on.eachEvent fires for every event', async () => {
    const events: RuntimeEvent[] = [];

    const harness = await openHarness({
    store: memoryStore(),
      model: scriptedModel(['Hello world']),
      on: {
        eachEvent: (event) => { events.push(event); },
      },
    });

    await drain(harness.turn({ input: 'test' }));

    expect(events.length).toBeGreaterThan(0);
    expect(events.some((e) => e.producer.kind === 'model')).toBe(true);
  });
});

describe('outer scope via middleware config', () => {
  test('middleware wraps the entire agent loop', async () => {
    const calls: string[] = [];

    function outerMiddleware(next: Process): Process {
      return async function* (input: unknown, ctx: ExecutionContext): AsyncIterable<RuntimeEvent> {
        calls.push('before-outer');
        yield* next(input, ctx);
        calls.push('after-outer');
      };
    }

    const harness = await openHarness({
    store: memoryStore(),
      model: scriptedModel(['Hello world']),
      middleware: [outerMiddleware],
    });

    await drain(harness.turn({ input: 'test' }));

    expect(calls).toContain('before-outer');
    expect(calls).toContain('after-outer');
  });

  test('a leading event from an outer middleware with its own id does not hide the loop\'s pause from the result', async () => {
    function leadingEvent(next: Process): Process {
      return async function* (input: unknown, ctx: ExecutionContext): AsyncIterable<RuntimeEvent> {
        yield { type: 'execution.progress', executionId: 'wrapper', timestamp: Date.now(), producer: { id: 'mw', kind: 'middleware', name: 'outer' }, message: 'warming up' };
        yield* next(input, ctx);
      };
    }

    const handoff = createExecutable({
      name: 'needs_human',
      kind: 'action',
      description: 'Hands off to a human.',
      schema: z.object({}),
      suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'Need a human' }) },
      execute: () => 'handed off',
    });
    const harness = await openHarness({
    store: memoryStore(),
      model: scriptedModel([[{ name: 'needs_human', toolUseId: 'tu-1', input: {} }], 'unused'], []),
      executables: [handoff],
      middleware: [leadingEvent],
    });

    const result = await drain(harness.turn({ input: 'test' }));

    expect(result.outcome).toBe('suspended');
  });
});
