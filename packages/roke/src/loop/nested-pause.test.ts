/**
 * A tool that runs a sub-agent by hand cannot resume the sub-agent's pause. The pause degrades
 * instead of corrupting the parent's session: a warning, and an error result where it is lost.
 */

import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type { SessionLog } from '../session/index.js';
import { memoryStore } from '../session/index.js';
import { createExecutable, LoopState } from '../runtime/index.js';
import type { ExecutableContext } from '../runtime/index.js';
import type { Executable, RuntimeEvent } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { openHarness } from '../harness/index.js';
import type { Harness } from '../harness/index.js';
import { createLoop } from './turn-loop.js';
import { ExecutableRegistry } from './executable-registry.js';
import { scriptedModel, spineOf, toolResultsIn, testRequest, testSession } from './test-helpers.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';

const TERMINAL_TYPES: string[] = ['execution.completed', 'execution.failed', 'control.suspended', 'control.terminated'];
const LOOP_CONFIG = { budget: { maxIterations: 10, maxDurationMs: 60_000 }, stuckDetection: { repeatThreshold: 5, errorThreshold: 3 } };

async function makeHarness(turns: Array<string | ToolCall[]>, tools: Executable[]): Promise<{ harness: Harness; seen: Message[][]; store: SessionLog }> {
  const seen: Message[][] = [];
  const harness = await openHarness({
    store: memoryStore(),
    model: scriptedModel(turns, seen),
    executables: tools,
    loopConfig: LOOP_CONFIG,
  });

  return { harness, seen, store: harness.log };
}

function callOf(name: string, toolUseId: string): ToolCall {
  return { name, toolUseId, input: { query: 'q' } };
}

function textOfResult(messages: Message[], toolUseId: string): string {
  const result = toolResultsIn(messages).find((block) => block.toolUseId === toolUseId);

  return (result?.content ?? []).map((block) => (block.type === 'text' ? block.text : '')).join('');
}

function deferTool() {
  return createExecutable({
    name: 'needs_human',
    kind: 'action',
    description: 'Hands off to a human.',
    schema: z.object({ reason: z.string() }),
    suspend: { willSuspend: () => ({ mode: 'defer' as const, value: 'Need a human' }) },
    execute: () => 'handed off',
  });
}

async function persistedPause(store: SessionLog, sessionId: string) {
  return structuredClone((await store.get(sessionId))?.pauseMetadata);
}

describe('a hand-built sub-agent degrades instead of corrupting the session', () => {
  test('4a: a raw agent loop paused inside a tool body gives the model an error result and warns, without pausing the parent', async () => {
    const innerModel = scriptedModel([[{ name: 'needs_human', toolUseId: 'tu-inner', input: { reason: 'stuck' } }], 'unused'], []);
    const loop = createLoop('raw-sub-agent');
    const innerTools = new ExecutableRegistry([deferTool()]);
    const raw = createExecutable({
      name: 'research',
      kind: 'action',
      description: 'raw sub-agent',
      schema: z.object({ query: z.string() }),
      stream: async function* (input: { query: string }, ctx: ExecutableContext) {
        yield* loop.execute({
          model: innerModel,
          spine: spineOf([{ role: 'user', content: [{ type: 'text', text: input.query }] }]),
          registry: innerTools,
          config: LOOP_CONFIG,
          state: new LoopState({}),
          session: testSession,
          request: testRequest,
        }, ctx);
      },
    });
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent carried on'], [raw]);

    const events: RuntimeEvent[] = [];

    for await (const event of parent.harness.turn({ input: 'go' }).events) {
      events.push(event);
    }

    const warning = events.find((event) => event.type === 'control.warning' && event.guardName === 'nestedSuspension');
    const toolResult = toolResultsIn(parent.seen[1]!).find((block) => block.toolUseId === 'tu-research');
    const text = textOfResult(parent.seen[1]!, 'tu-research');
    const started = events.filter((event) => event.type === 'execution.started');
    const terminalIds = new Set(events.filter((event) => TERMINAL_TYPES.includes(event.type)).map((event) => event.executionId));

    expect(warning?.type === 'control.warning' && warning.message).toContain("Action 'research'");
    expect(warning?.type === 'control.warning' && warning.message).toContain('asExecutable()');
    expect(toolResult?.status).toBe('error');
    expect(text).toContain('cannot be resumed');
    expect(text).toContain('asExecutable()');
    expect(parent.seen).toHaveLength(2);
    expect(events.at(-1)).toMatchObject({ type: 'execution.completed' });
    expect(started.every((event) => terminalIds.has(event.executionId))).toBe(true);

    const terminals = events.filter((event) => TERMINAL_TYPES.includes(event.type));
    const actionExecutionId = started.find((event) => event.producer.name === 'research')!.executionId;

    expect(new Set(terminals.map((event) => event.executionId)).size).toBe(terminals.length);
    expect(terminals.find((event) => event.executionId === actionExecutionId)).toMatchObject({ type: 'execution.failed', error: { code: 'SUSPENDED' } });
    expect(await persistedPause(parent.store, (events[0] as RuntimeEvent & { sessionId: string }).sessionId)).toBeUndefined();
  });

  test('4b: a tool that streams a harness and ignores its pause completes with a warning naming the tool', async () => {
    const child = await makeHarness([[{ name: 'needs_human', toolUseId: 'tu-inner', input: { reason: 'stuck' } }], 'unused'], [deferTool()]);
    const ignoring = createExecutable({
      name: 'research',
      kind: 'action',
      description: 'delegates and ignores a pause',
      schema: z.object({ query: z.string() }),
      stream: async function* (input: { query: string }, ctx: ExecutableContext) {
        let text = '';

        for await (const event of child.harness.turn({ input: input.query, parentExecutionId: ctx.executionId }).events) {
          yield event;

          if (event.type === 'execution.partial' && event.producer.kind === 'model') {
            text += String(event.value);
          }
        }

        return text || 'no response';
      },
    });
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent carried on'], [ignoring]);

    const events: RuntimeEvent[] = [];

    for await (const event of parent.harness.turn({ input: 'go' }).events) {
      events.push(event);
    }

    const warning = events.find((event) => event.type === 'control.warning' && event.guardName === 'nestedSuspension');

    expect(warning?.type === 'control.warning' && warning.message).toContain("Action 'research'");
    expect(warning?.type === 'control.warning' && warning.message).toContain('asExecutable()');
    expect(parent.seen[1] && toolResultsIn(parent.seen[1])[0]?.status).toBe('success');
    expect(events.at(-1)).toMatchObject({ type: 'execution.completed' });
  });

  test('a tool that completes normally is not warned about', async () => {
    const child = await makeHarness(['plain'], []);
    const plain = createExecutable({
      name: 'research',
      kind: 'action',
      description: 'delegates without pausing',
      schema: z.object({ query: z.string() }),
      stream: async function* (input: { query: string }, ctx: ExecutableContext) {
        yield* child.harness.turn({ input: input.query, parentExecutionId: ctx.executionId }).events;
      },
    });
    const parent = await makeHarness([[callOf('research', 'tu-research')], 'parent answer'], [plain]);
    const events: RuntimeEvent[] = [];

    for await (const event of parent.harness.turn({ input: 'go' }).events) {
      events.push(event);
    }

    expect(events.some((event) => event.type === 'control.warning' && event.guardName === 'nestedSuspension')).toBe(false);
  });
});
