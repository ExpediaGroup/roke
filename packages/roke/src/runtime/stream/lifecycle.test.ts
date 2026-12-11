import { describe, test, expect } from 'bun:test';
import type { ExecutionContext, ProducerRef, RuntimeEvent } from '../../core/index.js';
import { CoreErrors } from '../../core/index.js';
import { testClock } from '../kernel/clock.fixtures.js';
import { FINALIZER_BUDGET_MS, rootScope } from '../kernel/scope.js';
import type { Scope } from '../kernel/scope.js';
import type { Outcome as PublicOutcome } from '../index.js';
import { lifecycle } from './lifecycle.js';
import { collectWithReturn } from './stream.fixtures.js';

const producer: ProducerRef = { id: 'action:test', kind: 'action', name: 'test' };
const ctx: ExecutionContext = { executionId: 'exec-1' };

describe('lifecycle', () => {
  test('yields started, runs body, yields completed, returns an ok Outcome', async () => {
    async function* body(): AsyncGenerator<RuntimeEvent, string> {
      yield { type: 'execution.partial', executionId: ctx.executionId, timestamp: Date.now(), producer, value: 'chunk' };
      return 'done';
    }

    const { events, returned } = await collectWithReturn(lifecycle(producer, ctx, body));

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.partial', 'execution.completed']);
    expect((events[2] as { result: unknown }).result).toBe('done');
    expect(returned).toMatchObject({ ok: true, value: 'done' });
  });

  test('yields failed and returns a failed Outcome on throw -- no fake success value', async () => {
    async function* body(): AsyncGenerator<RuntimeEvent, string> {
      throw new Error('boom');
    }

    const { events, returned } = await collectWithReturn(lifecycle(producer, ctx, body));

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.failed']);
    expect((events[1] as { error: { message: string } }).error.message).toBe('boom');
    expect(returned).toMatchObject({ ok: false, error: { message: 'boom' } });
  });

  test('completed carries metadata derived from the body\'s returned value', async () => {
    async function* body(): AsyncGenerator<RuntimeEvent, { usage: number }> {
      return { usage: 42 };
    }

    const { events } = await collectWithReturn(lifecycle(producer, ctx, body, {
      metadata: (value) => ({ durationMs: value.usage }),
    }));

    const completed = events.find((e) => e.type === 'execution.completed') as { metadata?: { durationMs?: number } };
    expect(completed.metadata?.durationMs).toBe(42);
  });

  test('started carries input/actionId only when given', async () => {
    async function* body(): AsyncGenerator<RuntimeEvent, undefined> {
      return undefined;
    }

    const { events } = await collectWithReturn(lifecycle(producer, ctx, body, { input: 'in', actionId: 'tu-1' }));
    const started = events[0] as { input?: unknown; actionId?: string };
    expect(started.input).toBe('in');
    expect(started.actionId).toBe('tu-1');
  });

  test('an action id reaches the completed and a throwing body\'s failed; without one neither has it', async () => {
    async function* ok(): AsyncGenerator<RuntimeEvent, string> {
      return 'done';
    }

    async function* throws(): AsyncGenerator<RuntimeEvent, string> {
      throw new Error('boom');
    }

    const completed = (await collectWithReturn(lifecycle(producer, ctx, ok, { actionId: 'tu-1' }))).events.at(-1);
    const failed = (await collectWithReturn(lifecycle(producer, ctx, throws, { actionId: 'tu-1' }))).events.at(-1);
    const bareCompleted = (await collectWithReturn(lifecycle(producer, ctx, ok))).events.at(-1);
    const bareFailed = (await collectWithReturn(lifecycle(producer, ctx, throws))).events.at(-1);

    expect(completed).toMatchObject({ type: 'execution.completed', actionId: 'tu-1' });
    expect(failed).toMatchObject({ type: 'execution.failed', actionId: 'tu-1' });
    expect(bareCompleted).toMatchObject({ type: 'execution.completed' });
    expect(bareFailed).toMatchObject({ type: 'execution.failed' });
    expect(bareCompleted).not.toHaveProperty('actionId');
    expect(bareFailed).not.toHaveProperty('actionId');
  });

  test('a body that yields its own terminal and then returns gets no second terminal (axiom 2)', async () => {
    let resumedPastYield = false;
    async function* body(): AsyncGenerator<RuntimeEvent, string> {
      yield { type: 'control.suspended', executionId: ctx.executionId, timestamp: Date.now(), producer, reason: 'awaiting approval', details: { mode: 'immediate', calls: [{ actionId: 'tu-1', actionName: 'refund', actionInput: {} }] } };
      resumedPastYield = true;
      return 'unreachable';
    }

    const { events } = await collectWithReturn(lifecycle(producer, ctx, body));

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'control.suspended']);
    expect(resumedPastYield).toBe(false);
  });

  test('a nested child terminal does not end the parent lifecycle', async () => {
    const child: ProducerRef = { id: 'action:child', kind: 'action', name: 'child', parentExecutionId: ctx.executionId };
    async function* body(): AsyncGenerator<RuntimeEvent, string> {
      yield { type: 'execution.completed', executionId: 'child-exec', timestamp: Date.now(), producer: child, result: 'child done' };
      return 'parent done';
    }

    const { events, returned } = await collectWithReturn(lifecycle(producer, ctx, body));

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.completed', 'execution.completed']);
    expect(returned).toMatchObject({ ok: true, value: 'parent done' });
  });

  test('the Outcome after a body\'s own terminal is folded from that event, not guessed', async () => {
    async function* body(): AsyncGenerator<RuntimeEvent, string> {
      yield { type: 'execution.completed', executionId: ctx.executionId, timestamp: Date.now(), producer, result: 'from the event' };
      return 'from the return';
    }

    const { events, returned } = await collectWithReturn(lifecycle(producer, ctx, body));

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.completed']);
    expect(returned).toMatchObject({ ok: true, value: 'from the event' });
  });

  test('a child execution abandoned under the body is repaired before the synthesized terminal', async () => {
    const clock = testClock();
    const child: ProducerRef = { id: 'action:child', kind: 'action', name: 'child', parentExecutionId: ctx.executionId };
    const caller = rootScope({ clock });

    async function* body(_ctx: ExecutionContext, scope: Scope): AsyncGenerator<RuntimeEvent, string> {
      scope.child({ owner: { executionId: 'child-exec', producer: child } });
      yield { type: 'execution.started', executionId: 'child-exec', timestamp: Date.now(), producer: child };
      await new Promise<void>(() => { });
      return 'unreachable';
    }

    const pending = collectWithReturn(lifecycle(producer, { ...ctx, signal: caller.signal }, body));
    await clock.advance(0);
    caller.interrupt(CoreErrors.CANCELLED.code);
    await clock.advance(FINALIZER_BUDGET_MS * 4);
    const { events } = await pending;

    expect(events.map((e) => `${e.type}:${e.executionId}`)).toEqual(['execution.started:exec-1', 'execution.started:child-exec', 'execution.failed:child-exec', 'execution.failed:exec-1']);
  });

  test('a body that yields control.suspended returns a SUSPENDED outcome in the producer\'s own words', async () => {
    async function* body(): AsyncGenerator<RuntimeEvent, string> {
      yield { type: 'control.suspended', executionId: ctx.executionId, timestamp: Date.now(), producer, reason: 'approval', details: { mode: 'immediate', calls: [{ actionId: 'tu-1', actionName: 'test', actionInput: {} }] } };
      return 'unreachable';
    }

    const { events, returned } = await collectWithReturn(lifecycle(producer, ctx, body, {
      interrupted: (error) => ({ ...error, message: `test interrupted: ${error.code}`, scope: 'all' }),
    }));

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'control.suspended']);
    expect(returned).toMatchObject({ ok: false, error: { kind: 'interrupted', code: CoreErrors.SUSPENDED.code, scope: 'all', message: `test interrupted: ${CoreErrors.SUSPENDED.code}` } });
  });

  test('a consumer names the returned Outcome from the runtime barrel', async () => {
    async function* body(): AsyncGenerator<RuntimeEvent, number> {
      return 7;
    }

    function valueOrNull(outcome: PublicOutcome<number>): number | null {
      if (!outcome.ok) {
        return null;
      }

      return outcome.value;
    }

    const { returned } = await collectWithReturn(lifecycle(producer, ctx, body));

    expect(valueOrNull(returned)).toBe(7);
  });
});
