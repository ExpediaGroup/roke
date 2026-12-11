import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { ApprovalConfig, ExecutionContext, OnConfig } from '../core/index.js';
import { createExecutable } from '../runtime/index.js';
import { memoryStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import { drain, scriptedModel } from './test-helpers.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';

const CALL: ToolCall = { name: 'send', toolUseId: 'tu-1', input: {} };
const REQUEST = { input: 'go', ownerId: 'owner', metadata: { ownerId: 'mallory' } };

function identityOf(ctx: ExecutionContext) {
  return { ownerId: ctx.ownerId, harnessId: ctx.harnessId, hasSession: Boolean(ctx.sessionId) };
}

const OWNER = { ownerId: 'owner', harnessId: 'default', hasSession: true };

async function harnessWith(options: { tools: ReturnType<typeof createExecutable>[]; turns?: Array<string | ToolCall[]>; approval?: ApprovalConfig; on?: OnConfig }) {
  return openHarness({
    store: memoryStore(),
    model: scriptedModel(options.turns ?? [[CALL], 'done'], []),
    executables: options.tools,
    approval: options.approval,
    on: options.on,
  });
}

describe('execution identity', () => {
  test('the suspend callbacks of a tool are told the session owner', async () => {
    const seen: Record<string, ReturnType<typeof identityOf>> = {};
    const tool = createExecutable({
      name: 'send',
      kind: 'action',
      description: 'Sends.',
      schema: z.object({}),
      suspend: {
        willSuspend(_input, ctx) {
          seen.willSuspend = identityOf(ctx);

          return { mode: 'immediate', value: 'send?' };
        },
        approved(_payload, _input, ctx) {
          seen.approved = identityOf(ctx);

          return true;
        },
        toInput(_payload, _input, ctx) {
          seen.toInput = identityOf(ctx);

          return undefined;
        },
      },
      execute: () => 'sent',
    });
    const harness = await harnessWith({ tools: [tool] });
    const paused = await drain(harness.turn(REQUEST));

    await drain(harness.resume(paused.sessionId, 'yes'));

    expect(seen).toEqual({ willSuspend: OWNER, approved: OWNER, toInput: OWNER });
  });

  test('the harness approval callbacks are told the session owner', async () => {
    const seen: Record<string, ReturnType<typeof identityOf>> = {};
    const tool = createExecutable({ name: 'send', kind: 'action', description: 'Sends.', schema: z.object({}), execute: () => 'sent' });
    const approval: ApprovalConfig = {
      approved(_payload, _toolUse, ctx) {
        seen.approved = identityOf(ctx);

        return { kind: 'allow' };
      },
      toInput(_payload, _toolUse, ctx) {
        seen.toInput = identityOf(ctx);

        return undefined;
      },
    };
    const harness = await harnessWith({ tools: [tool], approval, on: { beforeActionExecution: () => ({ decision: 'approve', message: 'send?' }) } });
    const paused = await drain(harness.turn(REQUEST));

    await drain(harness.resume(paused.sessionId, 'yes'));

    expect(seen).toEqual({ approved: OWNER, toInput: OWNER });
  });

  test('a tool and the tool of a sub-agent are told the session owner', async () => {
    const seen: Record<string, ReturnType<typeof identityOf>> = {};

    function recorder(name: string) {
      return createExecutable({
        name,
        kind: 'action',
        description: 'Records.',
        schema: z.object({}),
        execute(_input, ctx) {
          seen[name] = identityOf(ctx);

          return 'ok';
        },
      });
    }

    const child = await harnessWith({ tools: [recorder('inner')], turns: [[{ name: 'inner', toolUseId: 'tu-in', input: {} }], 'child done'] });
    const delegate = child.asExecutable({ name: 'delegate', description: 'Delegates.', schema: z.object({}) });
    const parent = await harnessWith({
      tools: [recorder('outer'), delegate],
      turns: [[{ name: 'outer', toolUseId: 'tu-out', input: {} }, { name: 'delegate', toolUseId: 'tu-del', input: {} }], 'done'],
    });

    await drain(parent.turn(REQUEST));

    expect(seen).toEqual({ outer: OWNER, inner: OWNER });
  });
});
