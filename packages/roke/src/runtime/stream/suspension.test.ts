import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type { ControlSuspendedEvent, ExecutionContext, RuntimeEvent } from '../../core/index.js';
import { CoreErrors } from '../../core/index.js';
import { createExecutable, suspension } from './create-executable.js';
import { collect } from './stream.fixtures.js';

const toolCtx: ExecutionContext = { executionId: 'exec-1', actionId: 'tu-1' };

describe('suspension()', () => {
  test('a returned suspension ends the execution with control.suspended carrying mode, value, state and action id, and no completed', async () => {
    const exe = createExecutable<{ q: string }>({
      name: 'ask',
      kind: 'action',
      execute: () => suspension({ value: 'Which city?', state: { step: 1 } }),
    });

    const events = await collect(exe.execute({ q: 'hotel' }, toolCtx));
    const suspended = events.find((event): event is ControlSuspendedEvent => event.type === 'control.suspended');

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'control.suspended']);
    expect(suspended).toMatchObject({
      executionId: 'exec-1',
      reason: "Action 'ask' is waiting for input",
      details: { mode: 'reenter', actionId: 'tu-1', actionName: 'ask', actionInput: { q: 'hotel' }, value: 'Which city?', state: { step: 1 } },
    });
  });

  test('a suspension outside a tool call is a precondition violation', async () => {
    const exe = createExecutable({ name: 'ask', kind: 'action', execute: () => suspension({ value: 'x' }) });

    const events = await collect(exe.execute(undefined, { executionId: 'exec-1' }));
    const failed = events.find((event) => event.type === 'execution.failed');

    expect(events.some((event) => event.type === 'control.suspended')).toBe(false);
    expect(failed).toMatchObject({ error: { code: CoreErrors.SUSPEND_DIRECTIVE_INVALID.code } });
  });

  test('outputSchema is not applied to a suspension', async () => {
    const exe = createExecutable({
      name: 'ask',
      kind: 'action',
      outputSchema: z.object({ answer: z.string() }),
      execute: () => suspension({ value: 'x' }) as unknown as { answer: string },
    });

    const events = await collect(exe.execute(undefined, toolCtx));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'control.suspended']);
  });

  test('a lookalike object is returned as a plain result, not a suspension', async () => {
    const exe = createExecutable({ name: 'ask', kind: 'action', execute: () => ({ value: 'x', state: 1 }) });

    const events = await collect(exe.execute(undefined, toolCtx));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.completed']);
  });

  // Symbol.for is realm-global: another loaded copy of this package stamps the identical symbol,
  // so this simulates a suspension built by a duplicate bundle.
  test('a suspension branded by another copy of the runtime is recognised', async () => {
    const duplicateCopy = Object.freeze({ value: 'from another copy', state: 1, [Symbol.for('roke/Suspension')]: true });
    const exe = createExecutable({ name: 'ask', kind: 'action', execute: () => duplicateCopy });

    const events = await collect(exe.execute(undefined, toolCtx));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'control.suspended']);
  });

  test('the brand is not enumerable and the suspension is frozen', () => {
    const issued = suspension({ value: 'x', state: 1 });

    expect(Object.keys(issued)).toEqual(['value', 'state']);
    expect(Object.isFrozen(issued)).toBe(true);
  });

  test('a stream body yielding control.suspended itself ends identically', async () => {
    const exe = createExecutable({
      name: 'ask',
      kind: 'action',
      async *stream(_input, ctx) {
        yield {
          type: 'control.suspended',
          executionId: ctx.executionId,
          timestamp: Date.now(),
          producer: ctx.producer,
          reason: "Action 'ask' is waiting for input",
          details: { mode: 'reenter', actionId: 'tu-1', actionName: 'ask', actionInput: {}, value: 'v', state: 's' },
        };
      },
    });

    const events = await collect(exe.execute(undefined, toolCtx));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'control.suspended']);
  });

  test('a stream body returning a suspension ends with the same control.suspended as an execute body', async () => {
    const returned = () => suspension({ value: 'Which city?', state: { step: 1 } });
    const fromExecute = createExecutable<{ q: string }>({ name: 'ask', kind: 'action', execute: returned });
    const fromStream = createExecutable<{ q: string }>({
      name: 'ask',
      kind: 'action',
      async *stream() {
        return returned();
      },
    });

    const executed = await collect(fromExecute.execute({ q: 'hotel' }, toolCtx));
    const streamed = await collect(fromStream.execute({ q: 'hotel' }, toolCtx));
    const strip = (events: RuntimeEvent[]) => events.map((event) => ({ ...event, timestamp: 0 }));

    expect(streamed.map((event) => event.type)).toEqual(['execution.started', 'control.suspended']);
    expect(strip(streamed)).toEqual(strip(executed));
  });

  test('a stream body returning a promise of a suspension still suspends', async () => {
    async function ask() {
      return suspension({ value: 'Which city?' });
    }
    const exe = createExecutable<{ q: string }>({
      name: 'ask',
      kind: 'action',
      async *stream() {
        return ask();
      },
    });

    const events = await collect(exe.execute({ q: 'hotel' }, toolCtx));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'control.suspended']);
  });

  test('a stream body returning a suspension outside a tool call is a precondition violation', async () => {
    const exe = createExecutable({
      name: 'ask',
      kind: 'action',
      async *stream() {
        return suspension({ value: 'x' });
      },
    });

    const events = await collect(exe.execute(undefined, { executionId: 'exec-1' }));

    expect(events.some((event) => event.type === 'control.suspended')).toBe(false);
    expect(events.find((event) => event.type === 'execution.failed')).toMatchObject({ error: { code: CoreErrors.SUSPEND_DIRECTIVE_INVALID.code } });
  });

  test('ctx.resume reaches the executable body but not a context derived with ctx.child()', async () => {
    let own: unknown;
    let child: unknown = 'unset';
    const exe = createExecutable({
      name: 'ask',
      kind: 'action',
      execute: (_input, ctx) => {
        own = ctx.resume;
        child = ctx.child().resume;

        return 'done';
      },
    });

    await collect(exe.execute(undefined, { ...toolCtx, resume: { payload: 'p', state: 's' } }));

    expect(own).toEqual({ payload: 'p', state: 's' });
    expect(child).toBeUndefined();
  });
});
