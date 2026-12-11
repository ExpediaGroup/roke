import { describe, test, expect } from 'bun:test';
import { z } from 'zod';
import type {
  ExecutionContext,
  ExecutionStartedEvent,
  ExecutionCompletedEvent,
  ExecutionFailedEvent,
  ExecutionProgressEvent,
  ExecutionPartialEvent,
  JsonValue,
  RuntimeEvent,
} from '../../core/index.js';
import { isLocalEvent, RokeError, CoreErrors } from '../../core/index.js';
import type { CreateExecutableOptions } from './create-executable.js';
import { createExecutable, suspension } from './create-executable.js';
import { collect } from './stream.fixtures.js';


const ctx: ExecutionContext = {
  executionId: 'exec-1',
};

describe('createExecutable', () => {
  test('execution.started carries the input, or what announce makes of it', async () => {
    const plain = createExecutable<{ query: string }>({ name: 'plain', kind: 'action', execute: () => 'ok' });
    const announced = createExecutable<{ query: string }>({ name: 'announced', kind: 'action', announce: (input) => ({ length: input.query.length }), execute: () => 'ok' });

    const [plainStarted] = await collect(plain.execute({ query: 'secret' }, ctx));
    const [announcedStarted] = await collect(announced.execute({ query: 'secret' }, ctx));

    expect(plainStarted).toMatchObject({ type: 'execution.started', input: { query: 'secret' } });
    expect(announcedStarted).toMatchObject({ type: 'execution.started', input: { length: 6 } });
  });

  test('execution.started carries the action id its context was given, and none without one', async () => {
    const exe = createExecutable({ name: 'probe', kind: 'action', execute: () => 'ok' });

    const [called] = await collect(exe.execute(undefined, { ...ctx, actionId: 'tu-1' }));
    const [bare] = await collect(exe.execute(undefined, ctx));

    expect(called).toMatchObject({ type: 'execution.started', actionId: 'tu-1' });
    expect(bare!.type).toBe('execution.started');
    expect(Object.hasOwn(bare!, 'actionId')).toBe(false);
  });

  test('the call\'s completed carries its action id, and an execution nested under ctx.child() carries none', async () => {
    const inner = createExecutable({ name: 'inner', kind: 'action', execute: () => 'nested' });
    const outer = createExecutable({
      name: 'outer',
      kind: 'action',
      stream: async function* (_input, execCtx): AsyncGenerator<RuntimeEvent> {
        yield* inner.execute(undefined, execCtx.child());
      },
    });

    const events = await collect(outer.execute(undefined, { ...ctx, actionId: 'tu-1' }));
    const nested = events.filter((e) => e.producer.name === 'inner');
    const outerCompleted = events.find((e) => e.type === 'execution.completed' && e.executionId === ctx.executionId);

    expect(nested.map((e) => e.type)).toEqual(['execution.started', 'execution.completed']);
    expect(nested.filter((e) => Object.hasOwn(e, 'actionId'))).toEqual([]);
    expect(outerCompleted).toMatchObject({ actionId: 'tu-1' });
  });

  test('wraps sync function returning a value', async () => {
    const exe = createExecutable({ name: 'sync-tool', kind: 'turn', execute: () => 42 });
    const events = await collect(exe.execute(undefined, ctx));

    expect(events).toHaveLength(2);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('execution.completed');
    expect((events[1] as ExecutionCompletedEvent).result).toBe(42);
  });

  test('wraps async function returning a value', async () => {
    const exe = createExecutable<{ query: string }>({
      name: 'search',
      kind: 'turn',
      execute: async (input) => {
        return { results: [`Result for "${input.query}"`] };
      },
    });

    const events = await collect(exe.execute({ query: 'test' }, ctx));

    expect(events).toHaveLength(2);
    expect(events[0]!.type).toBe('execution.started');
    expect((events[0] as ExecutionStartedEvent).input).toEqual({ query: 'test' });
    expect(events[1]!.type).toBe('execution.completed');
    expect((events[1] as ExecutionCompletedEvent).result).toEqual({ results: ['Result for "test"'] });
  });

  test('input is inferred from schema', async () => {
    const exe = createExecutable({
      name: 'search',
      kind: 'turn',
      schema: z.object({ query: z.string() }),
      execute: async (input) => {
        // input.query is typed as string by inference from schema, not annotated here.
        return input.query.toUpperCase();
      },
    });

    const events = await collect(exe.execute({ query: 'test' }, ctx));
    expect((events[1] as ExecutionCompletedEvent).result).toBe('TEST');
  });

  test('wraps async generator with ctx helpers via stream', async () => {
    const exe = createExecutable<string>({
      name: 'agent',
      kind: 'turn',
      stream: async function* (input, ctx) {
        yield ctx.progress(`Processing: ${input}`);
        yield ctx.partial('chunk-1');
        yield ctx.partial('chunk-2');
        return 'final-result';
      },
    });

    const events = await collect(exe.execute('hello', ctx));

    expect(events).toHaveLength(5);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('execution.progress');
    expect((events[1] as ExecutionProgressEvent).message).toBe('Processing: hello');
    expect(events[2]!.type).toBe('execution.partial');
    expect((events[2] as ExecutionPartialEvent).value).toBe('chunk-1');
    expect(events[3]!.type).toBe('execution.partial');
    expect((events[3] as ExecutionPartialEvent).value).toBe('chunk-2');
    expect(events[4]!.type).toBe('execution.completed');
    expect((events[4] as ExecutionCompletedEvent).result).toBe('final-result');
  });

  test('catches sync throw and emits failed event', async () => {
    const exe = createExecutable({
      name: 'failing',
      kind: 'turn',
      execute: () => {
        throw new Error('boom');
      },
    });

    const events = await collect(exe.execute(undefined, ctx));

    expect(events).toHaveLength(2);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('execution.failed');
    expect((events[1] as ExecutionFailedEvent).error.code).toBe(CoreErrors.UNHANDLED.code);
    expect((events[1] as ExecutionFailedEvent).error.message).toBe('boom');
  });

  test('catches async throw and emits failed event', async () => {
    const exe = createExecutable({
      name: 'async-fail',
      kind: 'turn',
      execute: async () => {
        throw new Error('async boom');
      },
    });

    const events = await collect(exe.execute(undefined, ctx));

    expect(events).toHaveLength(2);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('execution.failed');
    expect((events[1] as ExecutionFailedEvent).error.message).toBe('async boom');
  });

  test('catches generator throw and emits failed event', async () => {
    const exe = createExecutable({
      name: 'gen-fail',
      kind: 'turn',
      stream: async function* (_input, ctx) {
        yield ctx.progress('starting...');
        throw new Error('generator boom');
      },
    });

    const events = await collect(exe.execute(undefined, ctx));

    expect(events).toHaveLength(3);
    expect(events[0]!.type).toBe('execution.started');
    expect(events[1]!.type).toBe('execution.progress');
    expect(events[2]!.type).toBe('execution.failed');
    expect((events[2] as ExecutionFailedEvent).error.message).toBe('generator boom');
  });

  test('an execute that throws OUTPUT_SCHEMA_INVALID fails with that code', async () => {
    const exe = createExecutable({
      name: 'validated-tool',
      kind: 'turn',
      execute: async () => {
        throw CoreErrors.OUTPUT_SCHEMA_INVALID.create('count: Expected number, received string');
      },
    });

    const events = await collect(exe.execute(undefined, ctx));
    const failed = events.find((e) => e.type === 'execution.failed') as ExecutionFailedEvent | undefined;

    expect(failed!.error.code).toBe(CoreErrors.OUTPUT_SCHEMA_INVALID.code);
  });

  test('outputSchema rejects a return value that fails validation', async () => {
    const exe = createExecutable({
      name: 'validated-tool',
      kind: 'turn',
      outputSchema: z.object({ count: z.number() }),
      execute: async () => ({ count: 'not-a-number' as unknown as number }),
    });

    const events = await collect(exe.execute(undefined, ctx));
    const failed = events.find((e) => e.type === 'execution.failed') as ExecutionFailedEvent | undefined;

    expect(failed).toBeDefined();
    expect(failed!.error.code).toBe(CoreErrors.OUTPUT_SCHEMA_INVALID.code);
  });

  test('outputSchema passes through the parsed value on success', async () => {
    const exe = createExecutable({
      name: 'validated-tool',
      kind: 'turn',
      outputSchema: z.object({ count: z.number() }),
      execute: async () => ({ count: 5 }),
    });

    const events = await collect(exe.execute(undefined, ctx));
    const completed = events.find((e) => e.type === 'execution.completed') as ExecutionCompletedEvent | undefined;

    expect(completed!.result).toEqual({ count: 5 });
  });

  test('RokeError preserves its own code instead of collapsing to UNHANDLED', async () => {
    const exe = createExecutable({
      name: 'strict-tool',
      kind: 'turn',
      execute: async () => {
        throw new RokeError('output failed strict validation', { code: CoreErrors.OUTPUT_SCHEMA_INVALID.code, kind: 'failure' });
      },
    });

    const events = await collect(exe.execute(undefined, ctx));
    const failed = events.find((e) => e.type === 'execution.failed') as ExecutionFailedEvent | undefined;

    expect(failed).toBeDefined();
    expect(failed!.error.code).toBe(CoreErrors.OUTPUT_SCHEMA_INVALID.code);
    expect(failed!.error.code).not.toBe(CoreErrors.UNHANDLED.code);
    expect(failed!.error.message).toBe('output failed strict validation');
  });

  test('non-Error throw is stringified', async () => {
    const exe = createExecutable({
      name: 'string-throw',
      kind: 'turn',
      execute: () => {
        throw 'raw string error';
      },
    });

    const events = await collect(exe.execute(undefined, ctx));

    expect(events[1]!.type).toBe('execution.failed');
    expect((events[1] as ExecutionFailedEvent).error.message).toBe('raw string error');
  });

  test('ctx.child() creates child execution context', async () => {
    let childCtx: ExecutionContext | undefined;

    const exe = createExecutable({
      name: 'parent',
      kind: 'turn',
      execute: (_input, ctx) => {
        childCtx = ctx.child();
        return 'done';
      },
    });

    await collect(exe.execute(undefined, ctx));

    expect(childCtx).toBeDefined();
    expect(childCtx!.parentExecutionId).toBe('exec-1');
    expect(childCtx!.executionId).not.toBe('exec-1');
    expect(childCtx!.executionId).toBeTruthy();
  });

  test('the body sees the intent seq its call was given, and ctx.child() does not inherit it', async () => {
    let seen: { own?: number; child?: number } = {};

    const exe = createExecutable({
      name: 'effect',
      kind: 'action',
      execute: (_input, ctx) => {
        seen = { own: ctx.intentSeq, child: ctx.child().intentSeq };
        return 'done';
      },
    });

    await collect(exe.execute(undefined, { ...ctx, actionId: 'tu-1', intentSeq: 7 }));

    expect(seen).toEqual({ own: 7, child: undefined });
  });

  test('ctx.child() inherits a signal that follows the parent, and metadata', async () => {
    const controller = new AbortController();
    const metadata = { ownerId: '123' };
    const parentCtx: ExecutionContext = {
      executionId: 'exec-parent',
      signal: controller.signal,
      metadata,
    };

    let childCtx: ExecutionContext | undefined;

    const exe = createExecutable({
      name: 'parent',
      kind: 'turn',
      execute: (_input, ctx) => {
        childCtx = ctx.child();
        followedParent = childCtx.signal?.aborted === false;
        controller.abort('parent-cancelled');
        followedParent &&= childCtx.signal?.aborted === true;
        return 'done';
      },
    });
    let followedParent = false;

    await collect(exe.execute(undefined, parentCtx));

    expect(followedParent).toBe(true);
    expect(childCtx!.metadata).toBe(metadata);
  });

  async function failedOnAbort(reason: unknown): Promise<ExecutionFailedEvent> {
    const controller = new AbortController();
    const exe = createExecutable({
      name: 'parked',
      kind: 'action',
      stream: async function* (): AsyncGenerator<never> {
        controller.abort(reason);
        await new Promise<void>(() => { });
      },
    });
    const events = await collect(exe.execute(undefined, { executionId: 'exec-parked', signal: controller.signal }));

    return events.at(-1) as ExecutionFailedEvent;
  }

  test('an executable cancelled through ctx.signal fails with the reason it was given', async () => {
    const failed = await failedOnAbort('operator');

    expect(failed.error).toMatchObject({ code: CoreErrors.CANCELLED.code, kind: 'interrupted', scope: 'all', message: 'action \'parked\' interrupted: Execution cancelled: operator' });
  });

  test('an executable aborted with a tool deadline keeps the known code\'s phrase and ends only itself', async () => {
    const failed = await failedOnAbort(CoreErrors.ACTION_TIMEOUT.code);

    expect(failed.error).toMatchObject({ code: CoreErrors.ACTION_TIMEOUT.code, kind: 'interrupted', scope: 'local', message: `action 'parked' interrupted: ${CoreErrors.ACTION_TIMEOUT.clientMessage}` });
  });

  test('custom kind option sets producer ref', async () => {
    const exe = createExecutable({ name: 'my-tool', kind: 'action', execute: () => 'ok' });
    const events = await collect(exe.execute(undefined, ctx));

    expect(events[0]!.producer.kind).toBe('action');
    expect(events[0]!.producer.name).toBe('my-tool');
    expect(events[0]!.producer.id).toBe('action:my-tool');
  });

  test('the declared kind is the producer kind and prefixes its id', async () => {
    const exe = createExecutable({ name: 'my-agent', kind: 'turn', execute: () => 'ok' });
    const events = await collect(exe.execute(undefined, ctx));

    expect(events[0]!.producer.kind).toBe('turn');
    expect(events[0]!.producer.id).toBe('turn:my-agent');
  });

  test('kind is required: omitting it is a compile error', () => {
    // @ts-expect-error kind has no default; the caller must say tool or agent
    const exe = createExecutable({ name: 'no-kind', execute: () => 'ok' });

    expect(exe.name).toBe('no-kind');
  });

  test('a suspension refuses a state JSON cannot hold: a non-JSON argument is a compile error', () => {
    // @ts-expect-error a Map has no JSON form, so it could not come back as ctx.resume.state
    const issued = suspension({ state: new Map() });

    // @ts-expect-error a bigint has no JSON form
    const issuedValue = suspension({ value: 1n });

    expect(issued.state).toBeInstanceOf(Map);
    expect(typeof issuedValue.value).toBe('bigint');
  });

  test('a re-entered body reads ctx.resume.state as JSON', async () => {
    const exe = createExecutable({
      name: 'ask',
      kind: 'action',
      execute: (_input, ctx) => {
        const state: JsonValue | undefined = ctx.resume?.state;
        return state;
      },
    });

    const events = await collect(exe.execute(undefined, { ...ctx, actionId: 'tu-1', resume: { payload: 'yes', state: { asked: 'city' } } }));

    expect((events.at(-1) as ExecutionCompletedEvent).result).toEqual({ asked: 'city' });
  });

  test('name property matches', () => {
    const exe = createExecutable({ name: 'test-name', kind: 'turn', execute: () => 'ok' });
    expect(exe.name).toBe('test-name');
  });

  test('executionId is propagated from context', async () => {
    const exe = createExecutable({ name: 'test', kind: 'turn', execute: () => 'ok' });
    const events = await collect(exe.execute(undefined, { executionId: 'custom-id' }));

    for (const event of events) {
      expect(event.executionId).toBe('custom-id');
    }
  });

  test('progress and partial events carry correct producer ref', async () => {
    const exe = createExecutable({
      name: 'streamer',
      kind: 'turn',
      stream: async function* (_input, ctx) {
        yield ctx.progress('step 1');
        yield ctx.partial({ chunk: 1 });
      },
    });

    const events = await collect(exe.execute(undefined, ctx));

    const progress = events[1] as ExecutionProgressEvent;
    const partial = events[2] as ExecutionPartialEvent;

    expect(progress.producer.name).toBe('streamer');
    expect(progress.producer.kind).toBe('turn');
    expect(partial.producer.name).toBe('streamer');
    expect(partial.producer.kind).toBe('turn');
  });

  test('generator returning undefined yields completed with undefined result', async () => {
    const exe = createExecutable({
      name: 'void-gen',
      kind: 'turn',
      stream: async function* (_input, ctx) {
        yield ctx.progress('working...');
      },
    });

    const events = await collect(exe.execute(undefined, ctx));

    expect(events).toHaveLength(3);
    expect(events[2]!.type).toBe('execution.completed');
    expect((events[2] as ExecutionCompletedEvent).result).toBeUndefined();
  });

  test('plain function returning undefined yields completed with undefined result', async () => {
    const exe = createExecutable({ name: 'void-fn', kind: 'turn', execute: () => undefined });
    const events = await collect(exe.execute(undefined, ctx));

    expect(events).toHaveLength(2);
    expect(events[1]!.type).toBe('execution.completed');
    expect((events[1] as ExecutionCompletedEvent).result).toBeUndefined();
  });

  test('description and schema are propagated from options', () => {
    const schema = z.object({ query: z.string() });
    const exe = createExecutable({
      name: 'my-tool',
      kind: 'action',
      description: 'Searches things',
      schema,
      execute: () => 'ok',
    });

    expect(exe.description).toBe('Searches things');
    expect(exe.schema).toBe(schema);
    expect(exe.inputSchema).toBeDefined();
    expect((exe.inputSchema as Record<string, unknown>).type).toBe('object');
  });

  test('description and schema are undefined when not provided', () => {
    const exe = createExecutable({ name: 'bare', kind: 'turn', execute: () => 'ok' });

    expect(exe.description).toBeUndefined();
    expect(exe.schema).toBeUndefined();
    expect(exe.inputSchema).toBeUndefined();
  });

  test('schema derives inputSchema via z.toJSONSchema', () => {
    const schema = z.object({ query: z.string() });
    const exe = createExecutable({
      name: 'my-tool',
      kind: 'action',
      description: 'Searches things',
      schema,
      execute: () => 'ok',
    });

    expect(exe.schema).toBe(schema);
    expect(exe.inputSchema).toBeDefined();
    expect((exe.inputSchema as Record<string, unknown>).type).toBe('object');
    const props = (exe.inputSchema as Record<string, unknown>).properties as Record<string, unknown>;
    expect(props.query).toBeDefined();
  });

  test('rawJsonSchema derives a working Zod schema', () => {
    const raw = { type: 'object', properties: { name: { type: 'string' } }, required: ['name'] };
    const exe = createExecutable({
      name: 'mcp-tool',
      kind: 'action',
      description: 'MCP tool',
      rawJsonSchema: raw,
      execute: () => 'ok',
    });

    expect(exe.schema).toBeDefined();
    expect(exe.schema!.safeParse({ name: 'test' }).success).toBe(true);
  });

  test('rawJsonSchema rejects invalid input', () => {
    const raw = { type: 'object', properties: { name: { type: 'string' } }, required: ['name'] };
    const exe = createExecutable({
      name: 'mcp-tool',
      kind: 'action',
      rawJsonSchema: raw,
      execute: () => 'ok',
    });

    expect(exe.schema!.safeParse({ name: 123 }).success).toBe(false);
    expect(exe.schema!.safeParse({}).success).toBe(false);
  });

  test('rawJsonSchema preserves original as inputSchema', () => {
    const raw = { type: 'object', properties: { q: { type: 'string' } } };
    const exe = createExecutable({
      name: 'mcp-tool',
      kind: 'action',
      rawJsonSchema: raw,
      execute: () => 'ok',
    });

    expect(exe.inputSchema).toBe(raw);
  });

  test('explicit schema takes precedence over rawJsonSchema', () => {
    const zodSchema = z.object({ query: z.string() });
    const raw = { type: 'object', properties: { other: { type: 'number' } } };
    const exe = createExecutable({
      name: 'tool',
      kind: 'action',
      schema: zodSchema,
      rawJsonSchema: raw,
      execute: () => 'ok',
    });

    expect(exe.schema).toBe(zodSchema);
    expect(exe.inputSchema).toBe(raw);
  });

  test('progress() helper accepts optional details', async () => {
    const exe = createExecutable({
      name: 'test',
      kind: 'turn',
      stream: async function* (_input, ctx) {
        yield ctx.progress('msg', { key: 'val' });
      },
    });

    const events = await collect(exe.execute(undefined, ctx));
    const progress = events[1] as ExecutionProgressEvent;

    expect(progress.type).toBe('execution.progress');
    expect(progress.message).toBe('msg');
    expect(progress.details).toEqual({ key: 'val' });
  });

  test('progress() helper omits details when not provided', async () => {
    const exe = createExecutable({
      name: 'test',
      kind: 'turn',
      stream: async function* (_input, ctx) {
        yield ctx.progress('msg');
      },
    });

    const events = await collect(exe.execute(undefined, ctx));
    const progress = events[1] as ExecutionProgressEvent;

    expect(progress.type).toBe('execution.progress');
    expect(progress.message).toBe('msg');
    expect('details' in progress).toBe(false);
  });

  test('producer ref includes parentExecutionId from context', async () => {
    const childCtx: ExecutionContext = {
      executionId: 'tool-1',
      parentExecutionId: 'loop-1',
    };

    const exe = createExecutable({ name: 'my-tool', kind: 'action', execute: () => 'ok' });
    const events = await collect(exe.execute(undefined, childCtx));

    for (const event of events) {
      expect(event.producer.parentExecutionId).toBe('loop-1');
    }
  });

  test('emitted events are local to the parent execution', async () => {
    const parentCtx: ExecutionContext = { executionId: 'loop-1' };
    const childCtx: ExecutionContext = {
      executionId: 'tool-1',
      parentExecutionId: 'loop-1',
    };

    const exe = createExecutable({ name: 'my-tool', kind: 'action', execute: () => 'ok' });
    const events = await collect(exe.execute(undefined, childCtx));

    for (const event of events) {
      expect(isLocalEvent(event, parentCtx)).toBe(true);
    }
  });

  test('timeoutMs is a first-class field on the returned Executable', () => {
    const exe = createExecutable({ name: 'slow-tool', kind: 'turn', execute: () => 'ok', timeoutMs: 5_000 });
    expect(exe.timeoutMs).toBe(5_000);
  });

  test('transientData is a typed field on the returned Executable', () => {
    const transientData = [{ kind: 'reminder' }];
    const exe = createExecutable({ name: 'tool-with-data', kind: 'turn', execute: () => 'ok', transientData });
    expect(exe.transientData).toBe(transientData);
  });

  test('type: execute and stream are mutually exclusive', () => {
    // @ts-expect-error execute and stream cannot both be set
    const options: CreateExecutableOptions = { name: 'both', kind: 'turn', execute: () => 'ok', stream: async function* () {} };
    expect(options).toBeDefined();
  });

  test('type: outputSchema is rejected alongside stream', () => {
    // @ts-expect-error outputSchema only applies to the execute variant
    const options: CreateExecutableOptions = { name: 'bad', kind: 'turn', stream: async function* () {}, outputSchema: z.string() };
    expect(options).toBeDefined();
  });

  test('type: input param type is inferred from schema', () => {
    createExecutable({
      name: 'typed',
      kind: 'turn',
      schema: z.object({ query: z.string() }),
      execute: (input) => {
        // @ts-expect-error input.query is a string, not a number
        const _n: number = input.query;
        return _n;
      },
    });
  });

  test('stream executable supports plain AsyncIterable without iterator methods on the iterable or optional return/throw', async () => {
    const exe = createExecutable({
      name: 'plain-iterable',
      kind: 'action',
      stream(_input, ctx) {
        return {
          [Symbol.asyncIterator]() {
            let step = 0;

            return {
              async next() {
                if (step === 0) {
                  step += 1;
                  return { done: false as const, value: ctx.partial('chunk') };
                }

                return { done: true as const, value: 'done' };
              },
            };
          },
        };
      },
    });

    const events = await collect(exe.execute(undefined, { executionId: 'e-plain' }));
    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.partial', 'execution.completed']);
    expect(events[1]).toMatchObject({ type: 'execution.partial', value: 'chunk' });
    expect(events[2]).toMatchObject({ type: 'execution.completed', result: 'done' });
  });
});
