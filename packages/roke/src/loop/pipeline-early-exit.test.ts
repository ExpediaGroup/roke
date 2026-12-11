import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type { RuntimeEvent, Model } from '../core/index.js';
import type { StreamResult, ModelStreamEvent } from '../chat/index.js';
import { CoreErrors, MAX_RECORD_BYTES } from '../core/index.js';
import { createExecutable } from '../runtime/index.js';
import { memoryStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import type { Harness } from '../harness/index.js';
import { chatProcess } from './test-helpers.fixtures.js';

const SETTLE_BOUND_MS = 1_500;

function createHangingToolModel(): Model {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    yield { type: 'message_stop', stopReason: 'tool_use' };
    return {
      message: { role: 'assistant', content: [{ type: 'tool_use', name: 'hang', toolUseId: 'tu-1', input: {} }] },
      stopReason: 'tool_use',
    };
  });
}

function createParkedTool(signals: AbortSignal[]) {
  return createExecutable({
    name: 'hang',
    kind: 'action',
    description: 'parks forever and ignores its signal',
    schema: z.object({}).passthrough(),
    stream: async function* (_input, ctx): AsyncGenerator<RuntimeEvent> {
      signals.push(ctx.signal!);
      await new Promise<void>(() => { /* never settles */ });
    },
  });
}

function bounded<T>(promise: Promise<T>): Promise<T | 'hung'> {
  return Promise.race([promise, new Promise<'hung'>((resolve) => setTimeout(() => resolve('hung'), SETTLE_BOUND_MS))]);
}

async function streamUntilToolStarts(stream: AsyncGenerator<RuntimeEvent & { sessionId: string }>): Promise<string> {
  for (;;) {
    const next = await stream.next();

    if (next.done) {
      throw new Error('stream ended before the tool started');
    }

    if (next.value.type === 'execution.started' && next.value.producer.kind === 'action') {
      return next.value.sessionId;
    }
  }
}

async function setup() {
  const signals: AbortSignal[] = [];
  const harness = await openHarness({
    store: memoryStore(),
    model: createHangingToolModel(),
    executables: [createParkedTool(signals)],
  });

  return { signals, provider: harness.log, harness };
}

describe('consumer exits the harness stream while an untimed tool is stalled', () => {
  test('break settles within a bound and cancels the tool', async () => {
    const { signals, harness } = await setup();
    const stream = harness.turn({ input: 'go' }).events;

    await streamUntilToolStarts(stream);
    const settled = await bounded(stream.return(undefined));

    expect(settled).not.toBe('hung');
    expect(signals).toHaveLength(1);
    expect(signals[0]!.aborted).toBe(true);
    expect(signals[0]!.reason).toBe(CoreErrors.CANCELLED.code);
  }, 5_000);

  test('the session is still persisted after the break', async () => {
    const { provider, harness } = await setup();
    const stream = harness.turn({ input: 'remember me', ownerId: 'u-1' }).events;

    const sessionId = await streamUntilToolStarts(stream);
    await bounded(stream.return(undefined));

    const session = await provider.get(sessionId);
    const texts = session!.spine.flatMap((entry) => (typeof entry.input === 'string' ? [entry.input] : []));

    expect(texts.some((t) => t.includes('remember me'))).toBe(true);
  }, 5_000);

  test('throw() from the consumer settles within a bound and cancels the tool', async () => {
    const { signals, harness } = await setup();
    const stream = harness.turn({ input: 'go' }).events;

    await streamUntilToolStarts(stream);
    const settled = await bounded(stream.throw(new Error('consumer failed')).then(() => 'resolved', (error: unknown) => error));

    expect(settled).not.toBe('hung');
    expect((settled as Error).message).toBe('consumer failed');
    expect(signals[0]!.aborted).toBe(true);
    expect(signals[0]!.reason).toBe(CoreErrors.CANCELLED.code);
  }, 5_000);

  test('an abort while the tool is parked surfaces the abandonment on the tool\'s own terminal', async () => {
    const { harness } = await setup();
    const controller = new AbortController();
    const events: RuntimeEvent[] = [];

    for await (const event of harness.turn({ input: 'go', signal: controller.signal }).events) {
      events.push(event);

      if (event.type === 'execution.started' && event.producer.kind === 'action') {
        controller.abort();
      }
    }

    const toolFailed = events.find((e) => e.type === 'execution.failed' && e.producer.kind === 'action') as (RuntimeEvent & { error: { suppressed?: readonly { details?: Record<string, unknown> }[] } }) | undefined;
    expect(toolFailed?.error.suppressed).toMatchObject([{ details: { abandoned: 'source' } }]);
    expect(events.filter((e) => e.type === 'control.terminated' || (e.type === 'execution.failed' && e.producer.kind === 'turn'))).toHaveLength(1);
  }, 5_000);
});

function createCooperativeTool(): ReturnType<typeof createExecutable> {
  return createExecutable({
    name: 'hang',
    kind: 'action',
    description: 'parks until its signal aborts',
    schema: z.object({}).passthrough(),
    stream: async function* (_input, ctx): AsyncGenerator<RuntimeEvent> {
      if (ctx.signal!.aborted) {
        return;
      }

      await new Promise<void>((resolve) => ctx.signal!.addEventListener('abort', () => resolve(), { once: true }));
    },
  });
}

async function abortOnceToolStarts(harness: Harness): Promise<RuntimeEvent[]> {
  const controller = new AbortController();
  const events: RuntimeEvent[] = [];

  for await (const event of harness.turn({ input: 'go', signal: controller.signal }).events) {
    events.push(event);

    if (event.type === 'execution.started' && event.producer.kind === 'action') {
      controller.abort();
    }
  }

  return events;
}

function rootTerminals(events: RuntimeEvent[]): RuntimeEvent[] {
  return events.filter((e) => e.type === 'control.terminated' || (e.type === 'execution.failed' && e.producer.kind === 'turn'));
}

function createParkedModel(): Model {
  return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
    yield { type: 'content_block_start', contentType: 'text' };
    await new Promise<void>(() => { /* never settles, ignores its signal */ });
    throw new Error('unreachable');
  });
}

describe('an abort always ends the run with the loop\'s own terminal', () => {
  test('a tool that honors its signal', async () => {
    const harness = await openHarness({
      store: memoryStore(),
      model: createHangingToolModel(),
      executables: [createCooperativeTool()],
    });

    const terminals = rootTerminals(await abortOnceToolStarts(harness));

    expect(terminals).toHaveLength(1);
    expect(terminals[0]!.type).toBe('execution.failed');
    expect((terminals[0] as { error: { kind: string; code: string } }).error).toMatchObject({ kind: 'interrupted', code: CoreErrors.CANCELLED.code });
  }, 5_000);

  test('a tool that ignores its signal is abandoned first, then the loop reports', async () => {
    const { harness } = await setup();

    const events = await abortOnceToolStarts(harness);
    const terminals = rootTerminals(events);
    const toolFailed = events.find((e) => e.type === 'execution.failed' && e.producer.kind === 'action');

    expect(events.indexOf(toolFailed!)).toBeLessThan(events.indexOf(terminals[0]!));
    expect(terminals).toHaveLength(1);
    expect(terminals[0]!.type).toBe('execution.failed');
    expect((terminals[0] as { error: { kind: string; code: string } }).error).toMatchObject({ kind: 'interrupted', code: CoreErrors.CANCELLED.code });
  }, 5_000);

  test('a model that ignores its signal', async () => {
    const harness = await openHarness({
      store: memoryStore(),
      model: createParkedModel(),
      executables: [],
    });
    const controller = new AbortController();
    const events: RuntimeEvent[] = [];

    for await (const event of harness.turn({ input: 'go', signal: controller.signal }).events) {
      events.push(event);

      if (event.type === 'execution.started' && event.producer.kind === 'model') {
        controller.abort();
      }
    }

    const terminals = rootTerminals(events);
    expect(terminals).toHaveLength(1);
    expect(terminals[0]!.type).toBe('execution.failed');
  }, 5_000);
});

describe('a guard stop ends the run with control.terminated alone', () => {
  test('the loop sends no terminal of its own beside it', async () => {
    const harness = await openHarness({
      store: memoryStore(),
      model: chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        yield { type: 'message_stop', stopReason: 'tool_use' };
        return { message: { role: 'assistant', content: [{ type: 'tool_use', name: 'noop', toolUseId: crypto.randomUUID(), input: {} }] }, stopReason: 'tool_use' };
      }),
      executables: [createExecutable({ name: 'noop', kind: 'action', description: 'Does nothing.', schema: z.object({}), execute: () => 'ok' })],
      loopConfig: { budget: { maxIterations: 1, maxDurationMs: 60_000 } },
    });
    const events: RuntimeEvent[] = [];

    for await (const event of harness.turn({ input: 'go' }).events) {
      events.push(event);
    }

    const terminals = rootTerminals(events);
    expect(terminals).toHaveLength(1);
    expect(terminals[0]).toMatchObject({ type: 'control.terminated', error: { code: CoreErrors.ITERATION_LIMIT.code } });
  });
});

describe('consumer exits the harness stream at a outputCap warning', () => {
  test('the log holds exactly one answer for the call, the cut one', async () => {
    const harness = await openHarness({
      store: memoryStore(),
      model: chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        yield { type: 'message_stop', stopReason: 'tool_use' };
        return { message: { role: 'assistant', content: [{ type: 'tool_use', name: 'big', toolUseId: 'tu-1', input: {} }] }, stopReason: 'tool_use' };
      }),
      executables: [createExecutable({ name: 'big', kind: 'action', description: 'Returns a big result.', schema: z.object({}), execute: () => 'x'.repeat(MAX_RECORD_BYTES) })],
    });
    let sessionId: string | undefined;

    for await (const event of harness.turn({ input: 'go' }).events) {
      if (event.type === 'control.warning' && event.guardName === 'outputCap') {
        sessionId = event.sessionId;
        break;
      }
    }

    const after = (await harness.log.inspect(sessionId!))!;
    const answers = after.entries.filter((entry) => entry.kind === 'answer');

    expect(answers.map((entry) => [entry.actionId, entry.status, entry.output, entry.cut?.kind])).toEqual([['tu-1', 'success', 'x'.repeat(MAX_RECORD_BYTES / 2), 'clipped']]);
  });
});
