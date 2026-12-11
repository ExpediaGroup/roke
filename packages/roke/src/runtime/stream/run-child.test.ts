import { describe, test, expect } from 'bun:test';
import type { Executable, ExecutionContext, ProducerRef, RuntimeEvent } from '../../core/index.js';
import { CoreErrors } from '../../core/index.js';
import { testClock } from '../kernel/clock.fixtures.js';
import { FINALIZER_BUDGET_MS, rootScope } from '../kernel/scope.js';
import { succeed } from '../kernel/exit.js';
import { createExecutable } from './create-executable.js';
import { execute } from '../kernel/execute.js';
import { runChild } from './run-child.js';
import { collect } from './stream.fixtures.js';

const parentCtx: ExecutionContext = { executionId: 'parent' };
const producer: ProducerRef = { id: 'action:parked', kind: 'action', name: 'parked', parentExecutionId: 'parent' };

describe('runChild', () => {
  test('a consumer returning early from a child whose close parks settles at the budget without rejecting', async () => {
    const clock = testClock();
    const parked = createExecutable({
      name: 'parked',
      kind: 'action',
      stream: async function* (_input, ctx): AsyncGenerator<RuntimeEvent> {
        try {
          yield ctx.progress('working');
        }
        finally {
          await new Promise<void>(() => { });
        }
      },
    });
    const scope = rootScope({ clock });
    const childCtx: ExecutionContext = { executionId: 'child', parentExecutionId: 'parent', signal: scope.signal };
    const stream = execute(scope, () => parked.execute(undefined, childCtx), { executionId: 'child', terminal: () => [] });

    expect((await stream.next()).value).toMatchObject({ type: 'execution.started' });
    expect((await stream.next()).value).toMatchObject({ type: 'execution.progress' });

    let settled = false;
    const closing = stream.return(undefined as never).then(() => { settled = true; });
    await clock.advance(FINALIZER_BUDGET_MS - 1);
    expect(settled).toBe(false);
    await clock.advance(FINALIZER_BUDGET_MS);
    await closing;

    expect(settled).toBe(true);
  });

  test('guarantees the envelope for a body that ends without a terminal', async () => {
    const bare = {
      name: 'bare',
      async *execute(): AsyncIterable<RuntimeEvent> {
        yield { type: 'execution.progress', executionId: 'child', timestamp: Date.now(), producer, message: 'working' };
      },
    };

    const events = await collect(runChild(bare, undefined, parentCtx, producer, { executionId: 'child' }));

    expect(events.map((e) => e.type)).toEqual(['execution.progress', 'execution.completed']);
    expect(events[1]).toMatchObject({ executionId: 'child', producer });
  });

  test('a terminal it synthesizes for a bare body carries the call\'s action id', async () => {
    const quiet = {
      name: 'quiet',
      async *execute(): AsyncIterable<RuntimeEvent> {
        yield { type: 'execution.progress', executionId: 'child', timestamp: Date.now(), producer, message: 'working' };
      },
    };
    const throwing = {
      name: 'throwing',
      async *execute(): AsyncIterable<RuntimeEvent> {
        yield { type: 'execution.progress', executionId: 'child', timestamp: Date.now(), producer, message: 'working' };
        throw new Error('boom');
      },
    };
    const completed = await collect(runChild(quiet, undefined, parentCtx, producer, { executionId: 'child', actionId: 'tu-1' }));
    const failed = await collect(runChild(throwing, undefined, parentCtx, producer, { executionId: 'child', actionId: 'tu-1' }));

    expect(completed.at(-1)).toMatchObject({ type: 'execution.completed', executionId: 'child', actionId: 'tu-1' });
    expect(failed.at(-1)).toMatchObject({ type: 'execution.failed', executionId: 'child', actionId: 'tu-1', error: { message: 'boom' } });
  });

  test('a body parked in a bare await is cut off at its own deadline with ACTION_TIMEOUT', async () => {
    const parked = createExecutable({
      name: 'parked',
      kind: 'action',
      stream: async function* (): AsyncGenerator<RuntimeEvent> {
        await new Promise<void>(() => { });
      },
    });

    const events = await collect(runChild(parked, undefined, parentCtx, producer, { executionId: 'child', timeoutMs: 20, actionId: 'tu-1' }));

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.failed']);
    expect(events[1]).toMatchObject({ actionId: 'tu-1', error: { code: CoreErrors.ACTION_TIMEOUT.code, kind: 'interrupted', scope: 'local' } });
    expect((events[1] as { error: { message: string } }).error.message).toContain('timed out');
  }, 5_000);

  test('a parent abort of a body parked in a bare await surfaces CANCELLED, not ACTION_TIMEOUT', async () => {
    const clock = testClock();
    const controller = new AbortController();
    const parked = createExecutable({
      name: 'parked',
      kind: 'action',
      stream: async function* (): AsyncGenerator<RuntimeEvent> {
        await new Promise<void>(() => { });
      },
    });
    const scope = rootScope({ clock, signal: controller.signal, timeoutMs: 5_000, reason: CoreErrors.ACTION_TIMEOUT.code });
    const stream = runChild(parked, undefined, { executionId: 'parent', signal: scope.signal }, producer, { executionId: 'child', timeoutMs: 5_000 });
    const draining = collect(stream);

    await clock.advance(0);
    controller.abort('user stop');
    await clock.advance(FINALIZER_BUDGET_MS);
    const events = await draining;

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.failed']);
    expect(events[1]).toMatchObject({ error: { code: CoreErrors.CANCELLED.code, kind: 'interrupted', suppressed: [{ details: { abandoned: 'source' } }] } });
  });

  test('a body that yields its own terminal just before the deadline fires gets no second one (C8)', async () => {
    const clock = testClock();
    let calls = 0;
    const own: RuntimeEvent = { type: 'execution.completed', executionId: 'child', timestamp: Date.now(), producer, result: 'self-completed' };
    const stream: AsyncIterable<RuntimeEvent> = {
      [Symbol.asyncIterator]() {
        return {
          async next() {
            calls += 1;

            if (calls === 1) {
              return { done: false, value: own };
            }

            return new Promise<IteratorResult<RuntimeEvent>>(() => { });
          },
        };
      },
    };
    const scope = rootScope({ clock, timeoutMs: 20, reason: CoreErrors.ACTION_TIMEOUT.code });
    const events = await collect(execute(scope, () => stream, { executionId: 'child', terminal: () => [] }));

    expect(events).toEqual([own]);
    expect(calls).toBe(1);
  });

  test('a nested child terminal as the last event does not count as the body\'s own terminal', async () => {
    const child: ProducerRef = { id: 'turn:nested', kind: 'turn', name: 'nested', parentExecutionId: 'child' };
    const nestedDone: RuntimeEvent = { type: 'execution.completed', executionId: 'nested-exec', timestamp: Date.now(), producer: child, result: 'nested done' };
    const body = createExecutable({
      name: 'parent-tool',
      kind: 'action',
      stream: async function* (): AsyncGenerator<RuntimeEvent> {
        yield nestedDone;
      },
    });
    const events = await collect(runChild(body, undefined, parentCtx, producer, { executionId: 'child' }));

    expect(events.map((e) => e.type)).toEqual(['execution.started', 'execution.completed', 'execution.completed']);
    expect(events.filter((e) => e.executionId === 'child')).toHaveLength(2);
  });

  test('a body that throws is reported as its own execution.failed instead of propagating', async () => {
    const throwing = {
      name: 'throwing',
      async *execute(): AsyncIterable<RuntimeEvent> {
        throw new Error('tool-error');
      },
    };
    const events = await collect(runChild(throwing, undefined, parentCtx, producer, { executionId: 'child' }));

    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({ type: 'execution.failed', executionId: 'child', error: { code: 'UNHANDLED', message: 'tool-error' } });
  });

  test('closes the body when the consumer returns early', async () => {
    let closed = false;
    const body: Executable<unknown> = {
      name: 'chunky',
      execute(): AsyncIterable<RuntimeEvent> {
        return {
          [Symbol.asyncIterator]() {
            return {
              async next() {
                return { done: false, value: { type: 'execution.progress', executionId: 'child', timestamp: Date.now(), producer, message: 'chunk' } as RuntimeEvent };
              },
              async return(value?: unknown) {
                closed = true;
                return { done: true, value };
              },
            };
          },
        };
      },
    };
    const iterator = runChild(body, undefined, parentCtx, producer, { executionId: 'child' });

    expect((await iterator.next()).value?.type).toBe('execution.progress');
    await iterator.return(undefined as never);

    expect(closed).toBe(true);
  });

  test('a runChild stream that is never pulled opens no scope, so its parent closes at once with nothing recorded', async () => {
    const clock = testClock();
    const parent = rootScope({ clock });
    const tool = createExecutable({ name: 'tool', kind: 'action', execute: () => 'ok' });
    const ctx: ExecutionContext = { executionId: 'parent', signal: parent.signal };

    const pulled = runChild(tool, undefined, ctx, producer, { executionId: 'a', timeoutMs: 5_000 });
    runChild(tool, undefined, ctx, producer, { executionId: 'b', timeoutMs: 5_000 });
    runChild(tool, undefined, ctx, producer, { executionId: 'c', timeoutMs: 5_000 });
    expect((await pulled.next()).value?.type).toBe('execution.started');
    await pulled.return(undefined as never);

    let closed = false;
    const closing = parent.close(succeed(undefined)).then((exit) => { closed = true; return exit; });
    await clock.advance(0);

    expect(closed).toBe(true);
    const exit = await closing;
    expect(exit.ok && exit.suppressed).toEqual([]);
    expect(clock.pending()).toBe(0);
  });

  test('an execution the body left open is repaired before the synthesized terminal', async () => {
    const clock = testClock();
    const grandchild: ProducerRef = { id: 'action:inner', kind: 'action', name: 'inner', parentExecutionId: 'child' };
    const orphaning = {
      name: 'orphaning',
      async *execute(_input: unknown, childCtx: ExecutionContext): AsyncIterable<RuntimeEvent> {
        const inner = runChild(createExecutable({ name: 'inner', kind: 'action', stream: async function* () { await new Promise<void>(() => { }); } }), undefined, childCtx, grandchild, { executionId: 'inner-exec' });
        yield (await inner.next()).value as RuntimeEvent;
        await new Promise<void>(() => { });
      },
    };
    const scope = rootScope({ clock, timeoutMs: 10, reason: CoreErrors.ACTION_TIMEOUT.code });
    const draining = collect(runChild(orphaning, undefined, { executionId: 'parent', signal: scope.signal }, producer, { executionId: 'child' }));

    for (let i = 0; i < 8; ++i) {
      await clock.advance(FINALIZER_BUDGET_MS);
    }

    const events = await draining;

    expect(events.map((e) => `${e.type}:${e.executionId}`)).toEqual(['execution.started:inner-exec', 'execution.failed:inner-exec', 'execution.failed:child']);
  });
});

describe('runChild: a body that throws before it is a generator', () => {
  test('is reported as the child\'s own terminal and leaves nothing open on the parent', async () => {
    const clock = testClock();
    const parent = rootScope({ clock });
    const parentCtx: ExecutionContext = { executionId: 'parent', signal: parent.signal };
    const boom: Executable = {
      name: 'boom',
      execute(): AsyncIterable<RuntimeEvent> {
        throw new Error('sync throw from execute()');
      },
    };
    const events = await collect(runChild(boom, {}, parentCtx, { id: 'action:boom', kind: 'action', name: 'boom' }, { executionId: 'child' }));

    // A raw body announces itself; one that threw before it could gets only its terminal.
    expect(events.map((e) => e.type)).toEqual(['execution.failed']);
    expect(parent.openChildren()).toBe(0);

    let closed = false;
    const closing = parent.close(succeed(undefined)).then(() => { closed = true; });
    await clock.advance(0);
    expect(closed).toBe(true);
    await closing;
  });
});
