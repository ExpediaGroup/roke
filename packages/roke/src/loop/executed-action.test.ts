import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { OnConfig, ExecutableSpec } from '../core/index.js';
import { createExecutable } from '../runtime/index.js';
import type { SessionAction } from '../runtime/index.js';
import { memoryStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import { EXECUTED_ACTION, inputBytes, executedAction } from './executed-action.js';
import type { ExecutedAction } from './executed-action.js';
import { scriptedModel } from './test-helpers.fixtures.js';

const LABELS = { source: 'files', effect: 'upload', region: 'eu' };

function tallyTool(labels?: Readonly<Record<string, string>>) {
  return createExecutable({
    name: 'tally',
    kind: 'action',
    description: 'Counts a call.',
    schema: z.object({}),
    labels,
    execute: () => 'counted',
  });
}

async function runTally(options: { labels?: Readonly<Record<string, string>>; on?: OnConfig; seen?: SessionAction[] }) {
  function countReducer(state: Record<string, unknown>, action: SessionAction): Record<string, unknown> {
    options.seen?.push(action);

    // initialSessionState is { calls: 0 } and this is the only reducer, so calls is always a number.
    const calls = state.calls as number;

    return action.type === EXECUTED_ACTION && action.status === 'success' ? { calls: calls + 1 } : state;
  }

  const harness = await openHarness({
    store: memoryStore(),
    model: scriptedModel([[{ name: 'tally', toolUseId: 'tu-1', input: {} }], 'done'], []),
    executables: [tallyTool(options.labels)],
    on: options.on,
    sessionReducer: countReducer,
    initialSessionState: { calls: 0 },
  });
  let sessionId = '';

  for await (const event of harness.turn({ input: 'count it', ownerId: 'u1' }).events) {
    sessionId = (event as { sessionId: string }).sessionId;
  }

  return (await harness.log.inspect(sessionId))!.state!.sessionState;
}

describe('executedAction', () => {
  test('carries the call input as the model sent it, for a reducer that keeps what a tool was asked', () => {
    expect(executedAction(tallyTool(), { name: 'tally', id: 'tu-1', input: { topic: 'x' } }, 'success', 7)).toEqual({
      type: EXECUTED_ACTION,
      actionName: 'tally',
      actionId: 'tu-1',
      status: 'success',
      resultBytes: 7,
      inputBytes: 13,
      input: { topic: 'x' },
    });
  });

  test('inputBytes measures the proposal even when a layer changed what ran', () => {
    const action = { id: 'tu-1', name: 'tally', input: { topic: 'a much longer proposal' } };
    const smaller = { topic: 'x' };

    const changed = executedAction(tallyTool(), action, 'success', 0, { input: smaller });
    const unchanged = executedAction(tallyTool(), action, 'success', 0);

    expect([changed.inputBytes, changed.ran?.input]).toEqual([inputBytes(action.input), smaller]);
    expect(changed.inputBytes).not.toBe(inputBytes(smaller));
    expect(Object.hasOwn(unchanged, 'ran')).toBe(false);
  });
});

describe('a settled tool\'s action', () => {
  test('an unlabelled tool\'s settled result reaches the reducer', async () => {
    expect(await runTally({})).toEqual({ calls: 1 });
  });

  test('a call the gate denies never reaches the reducer', async () => {
    const blocked: OnConfig = {
      beforeActionExecution: () => ({ decision: 'deny', message: 'blocked' }),
    };

    expect(await runTally({ on: blocked })).toEqual({ calls: 0 });
  });

  test('a tool\'s labels reach the gate\'s call.spec and the reducer\'s action unchanged', async () => {
    let spec: ExecutableSpec | undefined;
    const seen: SessionAction[] = [];
    const on: OnConfig = {
      beforeActionExecution: (_ctx, call) => {
        spec = call.spec;

        return { decision: 'allow' };
      },
    };

    await runTally({ labels: LABELS, on, seen });

    expect(spec?.labels).toEqual(LABELS);
    expect(seen.filter((action) => action.type === EXECUTED_ACTION).map((action) => action.labels)).toEqual([LABELS]);
  });
});

async function resultBytesOf(returned: unknown, maxOutputBytes?: number): Promise<number[]> {
  const seen: SessionAction[] = [];
  const tool = createExecutable({ name: 'tally', kind: 'action', description: 'Returns a value.', schema: z.object({}), execute: () => returned });
  const harness = await openHarness({
    store: memoryStore(),
    model: scriptedModel([[{ name: 'tally', toolUseId: 'tu-1', input: {} }], 'done'], []),
    executables: [tool],
    loopConfig: { maxOutputBytes },
    sessionReducer: (state, action) => {
      seen.push(action);

      return state;
    },
    initialSessionState: {},
  });

  for await (const _event of harness.turn({ input: 'go', ownerId: 'u1' }).events) {
    // Drained for the reducer's actions.
  }

  return seen.filter((action) => action.type === EXECUTED_ACTION).map((action) => (action as ExecutedAction).resultBytes);
}

describe('resultBytes', () => {
  test('is the output\'s bytes as the tool returned it: a string\'s UTF-8, any other value\'s JSON', async () => {
    expect(await resultBytesOf('héllo')).toEqual([6]);
    expect(await resultBytesOf({ rows: [1, 2] })).toEqual([JSON.stringify({ rows: [1, 2] }).length]);
  });

  test('is measured before a bound cuts the output', async () => {
    expect(await resultBytesOf('x'.repeat(300), 10)).toEqual([300]);
    expect(await resultBytesOf({ text: 'x'.repeat(300) }, 10)).toEqual([JSON.stringify({ text: 'x'.repeat(300) }).length]);
  });
});
