import { afterAll, describe, expect, spyOn, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { z } from 'zod';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { TurnResult, EntryKind, Executable, ExecutionFailedEvent, GuardPolicy, Model, OnConfig, PauseMetadata, RecordStore, RuntimeEvent, StoreCloseBound, SpineEntry, ExecutableSpec } from '../core/index.js';
import type { ContentBlock, Message, ModelStreamEvent, StreamResult, ToolResultBlock } from '../chat/index.js';
import { RokeError, CoreErrors, eventsFor } from '../core/index.js';
import { createExecutable } from '../runtime/index.js';
import type { SessionAction, SessionReducer } from '../runtime/index.js';
import { MemoryBlobs, memoryStore, SessionLog, sqliteStore } from '../session/index.js';
import type { SqliteStore } from '../session/index.js';
import { keepRecent } from '../chat/compaction.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { chatProcess, drain, onTurnSave, saveWith, scriptedModel, transcriptModel } from '../loop/test-helpers.fixtures.js';
import { HARNESS_EXECUTABLE_KIND } from '../loop/index.js';
import type { LoopConfig, StreamingTurn } from '../loop/index.js';
import { openHarness } from './harness.js';
import { chatContent, chatContext, chatIndex, chatModel, chatProvider } from '../chat/index.js';
import type { ChatDetail, ChatProvider } from '../chat/index.js';
import { chatSummaryOf, compactingModel, SYSTEM, scriptedProvider } from '../chat/chat.fixtures.js';
import type { HarnessConfig, Harness } from './harness.js';
import type { Extension, ExtensionContribution } from './extension.js';

const DEADLINE_EXCEEDED = CoreErrors.DEADLINE_EXCEEDED.code;
const HARNESS_CLOSED = CoreErrors.HARNESS_CLOSED.code;
const FINALIZER_BUDGET_MS = 1_000;
const roots: string[] = [];

afterAll(function () {
  for (const root of roots) {
    rmSync(root, { recursive: true, force: true });
  }
});

function never<T>(): Promise<T> {
  return new Promise<T>(function () { });
}

function tool(name: string, execute: () => Promise<string> = async () => `${name} ran`): Executable {
  return createExecutable({ name, kind: 'action', description: `the ${name} tool`, schema: z.object({}).passthrough(), execute });
}

function contributes(...tools: Executable[]): ExtensionContribution {
  return { executables: tools, errors: [] };
}

function extension(name: string, open: Extension['open'], close: Extension['close'] = async () => { }): Extension {
  return { name, open, close };
}

function calling(name: string) {
  return scriptedModel([[{ name, toolUseId: `tu-${name}`, input: {} }], 'done'], []);
}

function progressMessages(events: readonly RuntimeEvent[]): string[] {
  return events.flatMap(function (event) { return event.type === 'execution.progress' ? [event.message] : []; });
}

function recorded(harness: Harness<RecordStore>): RuntimeEvent[] {
  const events: RuntimeEvent[] = [];
  harness.observe(function (event) { events.push(event); });
  return events;
}

function progress(events: readonly RuntimeEvent[], message: string): Readonly<Record<string, unknown>> | undefined {
  const found = events.find(function (event) { return event.type === 'execution.progress' && event.message === message; });
  return found?.type === 'execution.progress' ? found.details : undefined;
}

function toolResults(events: readonly RuntimeEvent[], name: string): RuntimeEvent[] {
  return events.filter(function (event) { return event.producer.kind === 'action' && event.producer.name === name && event.type === 'execution.completed'; });
}

const STORES: ReadonlyArray<readonly [string, () => RecordStore]> = [
  ['memoryStore', () => memoryStore()],
  ['sqliteStore', () => sqliteStore({ dir: ':memory:' })],
];

for (const [storeName, makeStore] of STORES) {
  function open(config: Omit<HarnessConfig, 'store'>): Promise<Harness<RecordStore>> {
    return openHarness({ store: makeStore(), ...config });
  }

  describe(`openHarness on ${storeName}`, () => {
    test('an extension\'s tools are callable by the model in a turn, and the open reports it', async () => {
      const harness = await open({ model: calling('x'), extensions: [extension('ext', async () => contributes(tool('x')))] });
      const turn = harness.turn({ input: 'go' });
      const events = await collect(turn.events);

      expect(harness.opened.extensions).toEqual([{ kind: 'opened', name: 'ext', executables: ['x'], hooks: [], durationMs: expect.any(Number) }]);
      expect(harness.opened.errors).toEqual([]);
      expect((await turn.result).outcome).toBe('success');
      expect(toolResults(events, 'x')).toHaveLength(1);
      await harness.close();
    });

    test('two extensions open in parallel: the first can wait on the second', async () => {
      let secondStarted!: () => void;
      const started = new Promise<void>(function (resolve) { secondStarted = resolve; });
      const harness = await open({
        model: calling('x'),
        extensionTimeoutMs: 1_000,
        extensions: [
          extension('first', async () => { await started; return contributes(tool('a')); }),
          extension('second', async () => { secondStarted(); return contributes(tool('b')); }),
        ],
      });

      expect(harness.opened.extensions.map(function (outcome) { return outcome.kind; })).toEqual(['opened', 'opened']);
      await harness.close();
    });

    test('a model call lists the harness\'s tools, then each extension\'s in extension order, though the later one opened first', async () => {
      let secondStarted!: () => void;
      const started = new Promise<void>(function (resolve) { secondStarted = resolve; });
      const listed: string[][] = [];
      const harness = await open({
        model: chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
          listed.push(params.ask.listedExecutables.map(function (spec) { return spec.name; }));
          yield { type: 'message_stop', stopReason: 'end_turn' };

          return { message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] }, stopReason: 'end_turn' };
        }),
        executables: [tool('h')],
        extensionTimeoutMs: 1_000,
        extensions: [
          extension('first', async () => { await started; return contributes(tool('a'), tool('c')); }),
          extension('second', async () => { secondStarted(); return contributes(tool('b')); }),
        ],
      });

      await drain(harness.turn({ input: 'go' }));

      expect(listed).toEqual([['h', 'a', 'c', 'b']]);
      await harness.close();
    });

    test('an open that throws is failed with the thrown code; the other extension\'s tools are registered', async () => {
      const harness = await open({
        model: calling('b'),
        extensions: [
          extension('broken', async () => { throw CoreErrors.VALIDATION_FAILED.create('cannot reach it'); }),
          extension('fine', async () => contributes(tool('b'))),
        ],
      });
      const events = await collect(harness.turn({ input: 'go' }).events);

      expect(harness.opened.extensions[0]).toMatchObject({ kind: 'failed', name: 'broken', phase: 'open', error: { code: 'VALIDATION_FAILED' } });
      expect(harness.opened.errors.map(function (error) { return error.code; })).toEqual(['VALIDATION_FAILED']);
      expect(toolResults(events, 'b')).toHaveLength(1);
      await harness.close();
    });

    test('an open that never settles is aborted at the bound, detached with DEADLINE_EXCEEDED, and never closed', async () => {
      let signal: AbortSignal | undefined;
      let closed = false;
      const started = Date.now();
      const harness = await open({
        model: calling('x'),
        extensionTimeoutMs: 10,
        extensions: [extension('hung', (context) => { signal = context.signal; return never(); }, async () => { closed = true; })],
      });

      expect(Date.now() - started).toBeLessThan(500);
      expect(signal?.aborted).toBe(true);
      expect(harness.opened.extensions[0]).toMatchObject({ kind: 'detached', name: 'hung', phase: 'open', error: { code: DEADLINE_EXCEEDED } });
      expect(progress(recorded(harness), 'extension detached')).toEqual({ name: 'hung', phase: 'open', timeoutMs: 10 });

      await harness.close();

      expect(closed).toBe(false);
    });

    test('a contributed tool named like a static tool is refused, and the static tool runs', async () => {
      let staticRan = 0;
      let contributedRan = 0;
      const harness = await open({
        model: calling('x'),
        executables: [tool('x', async () => { ++staticRan; return 'static'; })],
        extensions: [extension('ext', async () => contributes(tool('x', async () => { ++contributedRan; return 'contributed'; })))],
      });

      await drain(harness.turn({ input: 'go' }));

      expect(harness.opened.errors).toEqual([expect.objectContaining({ code: 'VALIDATION_FAILED', details: { extension: 'ext', executableName: 'x' } })]);
      expect(progress(recorded(harness), 'executable refused')).toEqual({ extension: 'ext', executableName: 'x', code: 'VALIDATION_FAILED' });
      expect([staticRan, contributedRan]).toEqual([1, 0]);
      await harness.close();
    });

    test('a static tool with no input schema rejects the open with a message naming the fields, before any open', async () => {
      let opens = 0;
      const touched: string[] = [];
      const counted = new Proxy(makeStore(), {
        get(target, key, receiver) {
          const value: unknown = Reflect.get(target, key, receiver);

          if (typeof value !== 'function') {
            return value;
          }

          return function (...args: unknown[]) {
            touched.push(String(key));

            return value.apply(target, args);
          };
        },
      });
      const schemaless = createExecutable({ name: 'schemaless', kind: 'action', description: 'No schema', execute: () => 'ok' });

      await expect(openHarness({ store: counted, model: calling('x'), executables: [schemaless], extensions: [extension('ext', async () => { ++opens; return contributes(); })] })).rejects.toMatchObject({
        code: 'VALIDATION_FAILED',
        message: expect.stringMatching(/`schema`.*`rawJsonSchema`/),
        details: { executableName: 'schemaless' },
      });
      expect([opens, touched]).toEqual([0, []]);
    });

    test('a contributed tool with no input schema is refused, and a turn runs with the others', async () => {
      const schemaless = createExecutable({ name: 'schemaless', kind: 'action', description: 'No schema', execute: () => 'ok' });
      const harness = await open({ model: calling('x'), extensions: [extension('ext', async () => contributes(schemaless, tool('x')))] });
      const events = await collect(harness.turn({ input: 'go' }).events);

      expect(harness.opened.errors).toEqual([expect.objectContaining({ code: 'VALIDATION_FAILED', details: { executableName: 'schemaless' } })]);
      expect(progress(recorded(harness), 'executable refused')).toEqual({ extension: 'ext', executableName: 'schemaless', code: 'VALIDATION_FAILED' });
      expect(toolResults(events, 'x')).toHaveLength(1);
      await harness.close();
    });

    test('a duplicate extension name, a duplicate static tool and a zero closeTimeoutMs reject before any open', async () => {
      let opens = 0;
      const counted = (name: string) => extension(name, async () => { ++opens; return contributes(); });

      await expect(open({ model: calling('x'), extensions: [counted('a'), counted('a')] })).rejects.toMatchObject({ code: 'VALIDATION_FAILED' });
      await expect(open({ model: calling('x'), executables: [tool('t'), tool('t')], extensions: [counted('a')] })).rejects.toMatchObject({ code: 'VALIDATION_FAILED' });
      await expect(open({ model: calling('x'), closeTimeoutMs: 0, extensions: [counted('a')] })).rejects.toBeInstanceOf(RangeError);
      expect(opens).toBe(0);
    });

    test.each([
      ['budget.maxIterations', { budget: { maxIterations: Number.NaN, maxDurationMs: 1_000 } }],
      ['budget.maxIterations', { budget: { maxIterations: undefined as unknown as number, maxDurationMs: 1_000 } }],
      ['budget.maxIterations', { budget: { maxIterations: 0, maxDurationMs: 1_000 } }],
      ['budget.maxIterations', { budget: { maxIterations: 2.5, maxDurationMs: 1_000 } }],
      ['budget.maxDurationMs', { budget: { maxIterations: 5, maxDurationMs: Number.NaN } }],
      ['budget.maxDurationMs', { budget: { maxIterations: 5, maxDurationMs: Infinity } }],
      ['stuckDetection.repeatThreshold', { stuckDetection: { repeatThreshold: Number.NaN, errorThreshold: 3 } }],
      ['stuckDetection.errorThreshold', { stuckDetection: { repeatThreshold: 5, errorThreshold: -1 } }],
      ['stuckDetection.errorThreshold', { stuckDetection: { repeatThreshold: 5, errorThreshold: undefined as unknown as number } }],
      ['tokenBudget.hardLimit', { tokenBudget: { hardLimit: Number.NaN } }],
      ['tokenBudget.warnThreshold', { tokenBudget: { hardLimit: 1_000, warnThreshold: 0 } }],
      ['retry.maxRetries', { retry: { maxRetries: Infinity } }],
      ['retry.baseDelayMs', { retry: { maxRetries: 2, baseDelayMs: Number.NaN } }],
      ['retry.maxDelayMs', { retry: { maxRetries: 2, maxDelayMs: -1 } }],
      ['maxOutputBytes', { maxOutputBytes: 0 }],
      ['actionTimeoutMs', { actionTimeoutMs: Number.NaN }],
      ['modelTimeoutMs', { modelTimeoutMs: -5 }],
      ['hookTimeoutMs', { hookTimeoutMs: Infinity }],
    ] satisfies [string, Partial<LoopConfig>][])('loopConfig.%s that is not a usable bound rejects the open with a RangeError naming it, before any open', async (field, loopConfig) => {
      let opens = 0;
      const counted = extension('a', async () => { ++opens; return contributes(); });

      const opened = open({ model: calling('x'), loopConfig, extensions: [counted] });

      await expect(opened).rejects.toBeInstanceOf(RangeError);
      await expect(opened).rejects.toThrow(`loopConfig.${field}`);
      expect(opens).toBe(0);
    });

    test('loopConfig bounds at their smallest usable values open', async () => {
      const harness = await open({
        model: calling('x'),
        loopConfig: {
          budget: { maxIterations: 1, maxDurationMs: 1 },
          stuckDetection: { repeatThreshold: 1, errorThreshold: 1 },
          tokenBudget: { hardLimit: 1, warnThreshold: 1 },
          retry: { maxRetries: 0, baseDelayMs: 0, maxDelayMs: 0 },
          maxOutputBytes: 1,
          actionTimeoutMs: 1,
          modelTimeoutMs: 1,
          hookTimeoutMs: 1,
        },
      });

      expect(harness.loopConfig.budget.maxIterations).toBe(1);
      await harness.close();
    });

    test('a contributed sub-agent that cannot be bound rejects the open with its error, after the opened extensions close', async () => {
      const closed: string[] = [];
      const unbindable = { ...tool('sub'), kind: HARNESS_EXECUTABLE_KIND, delegate: { bind(): never { throw CoreErrors.VALIDATION_FAILED.create('cannot bind'); } } };
      const opening = open({
        model: calling('x'),
        extensions: [
          extension('plain', async () => contributes(), async () => { closed.push('plain'); }),
          extension('agents', async () => contributes(unbindable), async () => { closed.push('agents'); }),
          extension('broken', async () => { throw CoreErrors.VALIDATION_FAILED.create('cannot reach it'); }, async () => { closed.push('broken'); }),
        ],
      });

      await expect(opening).rejects.toMatchObject({ code: 'VALIDATION_FAILED' });
      expect(closed).toEqual(['agents', 'plain']);
    });

    test('close() closes opened extensions in reverse order, after the in-flight turn, whose tool is still callable', async () => {
      const order: string[] = [];
      let release!: () => void;
      const gate = new Promise<void>(function (resolve) { release = resolve; });
      let entered!: () => void;
      const inTool = new Promise<void>(function (resolve) { entered = resolve; });
      let closedWhenToolRan: number | undefined;
      const harness = await open({
        model: calling('slow'),
        extensions: [
          extension('first', async () => contributes(tool('slow', async () => { entered(); await gate; closedWhenToolRan = order.length; return 'slow'; })), async () => { order.push('first'); }),
          extension('second', async () => contributes(), async () => { order.push('second'); }),
        ],
      });
      const turn = drain(harness.turn({ input: 'go' }));

      await inTool;
      const closing = harness.close();
      release();
      const closed = await closing;

      expect((await turn).outcome).toBe('success');
      expect(closedWhenToolRan).toBe(0);
      expect(order).toEqual(['second', 'first']);
      expect(closed.drained).toBe(true);
      expect(closed.extensions.map(function (outcome) { return [outcome.kind, outcome.name]; })).toEqual([['closed', 'second'], ['closed', 'first']]);
    });

    test('a close that throws is failed and one that hangs is detached, both in the close phase', async () => {
      const harness = await open({
        model: calling('x'),
        extensionTimeoutMs: 20,
        extensions: [
          extension('throws', async () => contributes(), async () => { throw CoreErrors.VALIDATION_FAILED.create('cannot disconnect'); }),
          extension('hangs', async () => contributes(), () => never()),
        ],
      });

      const closed = await harness.close();

      expect(closed.extensions).toEqual([
        expect.objectContaining({ kind: 'detached', name: 'hangs', phase: 'close', error: expect.objectContaining({ code: DEADLINE_EXCEEDED }) }),
        expect.objectContaining({ kind: 'failed', name: 'throws', phase: 'close', error: expect.objectContaining({ code: 'VALIDATION_FAILED' }) }),
      ]);
      expect(closed.errors.map(function (error) { return error.code; })).toEqual([DEADLINE_EXCEEDED, 'VALIDATION_FAILED']);
    });

    test('a turn that will not unwind: interrupted, overrun recorded, extensions and store still close, one terminal', async () => {
      const closeTimeoutMs = 20;
      let extensionClosed = false;
      let storeClosed = false;
      let entered!: () => void;
      const inCommit = new Promise<void>(function (resolve) { entered = resolve; });
      const store = makeStore();
      const append = store.append.bind(store);
      const closeStore = store.close?.bind(store);
      let hang = false;
      // The commit is the part of a turn the interrupt cannot cut short: a store write that ignores it.
      store.append = function (...args) {
        if (!hang) {
          return append(...args);
        }

        entered();
        return never();
      };
      store.close = async function () {
        storeClosed = true;
        return closeStore?.();
      };
      const harness = await openHarness({
        store,
        model: calling('x'),
        closeTimeoutMs,
        extensions: [extension('ext', async () => contributes(), async () => { extensionClosed = true; })],
      });
      const events = recorded(harness);
      const { session: { sessionId } } = await harness.log.create('default', 'u');
      hang = true;
      const turn = harness.turn({ input: 'go', sessionId, ownerId: 'u' });
      const turnEvents: RuntimeEvent[] = [];
      const consumed = (async function () {
        for await (const event of turn.events) {
          turnEvents.push(event);
        }
      })();

      await inCommit;
      const started = Date.now();
      const closed = await harness.close();
      const elapsed = Date.now() - started;
      const terminals = events.filter(function (event) {
        return event.executionId === harness.executionId && (event.type === 'execution.completed' || event.type === 'execution.failed');
      });

      expect(closed.drained).toBe(false);
      expect(progressMessages(events)).toEqual(expect.arrayContaining(['interrupting', 'close unwind exceeded', 'extension closed', 'store closed']));
      expect(closed.errors.map(function (error) { return error.code; })).toEqual([DEADLINE_EXCEEDED]);
      expect([extensionClosed, storeClosed]).toEqual([true, true]);
      expect(harness.signal.aborted).toBe(true);
      expect(terminals).toEqual([expect.objectContaining({ type: 'execution.completed', result: { drained: false, errors: [expect.objectContaining({ code: DEADLINE_EXCEEDED })] } })]);
      expect(elapsed).toBeLessThan(2 * closeTimeoutMs + FINALIZER_BUDGET_MS + 500);

      // The turn's own stream ends one invocation finalizer budget after the interrupt, outside the close.
      await consumed;
      const turnRoot = turnEvents[0]!.executionId;

      expect(turnEvents.filter(function (event) {
        return event.executionId === turnRoot && (event.type === 'execution.completed' || event.type === 'execution.failed');
      })).toHaveLength(1);
      expect(turnEvents.at(-1)).toMatchObject({ type: 'execution.failed', executionId: turnRoot });
      expect(await turn.result).toMatchObject({ outcome: 'failure', error: { code: HARNESS_CLOSED } });
      expect(await turn.committed).toBeUndefined();
    }, 15_000);

    test('loopConfig is the resolved configuration: defaults filled and independent of the caller\'s object', async () => {
      const caller = { loopConfig: { hookTimeoutMs: 50 } };
      const harness = await open({ model: calling('x'), ...caller });

      caller.loopConfig.hookTimeoutMs = 0;

      expect(harness.loopConfig.hookTimeoutMs).toBe(50);
      expect(harness.loopConfig.budget.maxIterations).toBe(25);
      await harness.close();
    });

    test('a turn after the interrupt resolves a failed HARNESS_CLOSED result and its stream ends failed', async () => {
      let entered!: () => void;
      const inTool = new Promise<void>(function (resolve) { entered = resolve; });
      const harness = await open({ model: calling('stuck'), closeTimeoutMs: 10, executables: [tool('stuck', () => { entered(); return never(); })] });
      void drain(harness.turn({ input: 'go' })).catch(function () { });
      await inTool;
      await harness.close();

      const turn = harness.turn({ input: 'too late', sessionId: 's-late' });
      const events = await collect(turn.events);

      expect(events.at(-1)?.type).toBe('execution.failed');
      expect(await turn.result).toMatchObject({ sessionId: 's-late', outcome: 'failure', error: { code: HARNESS_CLOSED } });
    });

    test('a drained close leaves the signal unaborted, and a resume after it is refused', async () => {
      const harness = await open({ model: calling('x') });

      expect(harness.closed).toBe(false);

      await harness.close();

      expect(harness.closed).toBe(true);
      expect(harness.signal.aborted).toBe(false);
      expect((await drain(harness.resume('s-1', 'yes'))).error?.code).toBe(HARNESS_CLOSED);
    });

    test('a turn asked for before close and first pulled after ends as a failed HARNESS_CLOSED result, never a throw', async () => {
      const harness = await open({ model: calling('x') });
      const turn = harness.turn({ input: 'early', sessionId: 's-early' });
      await harness.close();
      const events = await collect(turn.events);

      expect(events.map(function (event) { return event.type; })).toEqual(['execution.started', 'execution.failed']);
      expect(await turn.result).toMatchObject({ sessionId: 's-early', outcome: 'failure', error: { code: HARNESS_CLOSED } });
      expect(await turn.committed).toBeUndefined();
    });

    test('close() is idempotent and Symbol.asyncDispose closes', async () => {
      let closes = 0;
      const harness = await open({ model: calling('x'), extensions: [extension('ext', async () => contributes(), async () => { ++closes; })] });

      expect(harness.close()).toBe(harness.close());
      await harness[Symbol.asyncDispose]();
      expect(closes).toBe(1);

      const disposed = await open({ model: calling('x'), extensions: [extension('ext', async () => contributes(), async () => { ++closes; })] });
      await disposed[Symbol.asyncDispose]();
      expect(closes).toBe(2);
    });

    test('observe replays the open, then delivers the close; a listener that throws is dropped and observer dropped follows', async () => {
      const harness = await open({ model: calling('x'), extensions: [extension('ext', async () => contributes(tool('x')))] });
      const seen: string[] = [];
      let thrown = 0;

      harness.observe(function (event) { seen.push(event.type === 'execution.progress' ? event.message : event.type); });
      harness.observe(function () { ++thrown; throw new Error('listener broke'); });

      expect(seen).toEqual(['execution.started', 'extension opened', 'harness opened', 'observer dropped']);

      await harness.close();

      expect(thrown).toBe(1);
      expect(seen.slice(3)).toEqual(['observer dropped', 'draining', 'extension closed', ...(storeName === 'sqliteStore' ? ['store closed'] : []), 'execution.completed']);
    });

    test('the root execution ends in exactly one terminal, execution.completed with { drained, errors }', async () => {
      const harness = await open({ model: calling('x') });
      await drain(harness.turn({ input: 'go' }));
      await harness.close();

      const terminals = recorded(harness).filter(function (event) {
        return event.executionId === harness.executionId && (event.type === 'execution.completed' || event.type === 'execution.failed');
      });

      expect(terminals).toEqual([expect.objectContaining({ type: 'execution.completed', producer: expect.objectContaining({ kind: 'harness' }), result: { drained: true, errors: [] } })]);
    });

    test('a sub-harness given as a tool runs its branch under the parent\'s turn, not its own harness\'s', async () => {
      let parentClosing: Promise<unknown> | undefined;
      let childDrained: boolean | undefined;
      const childModel = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
        parentClosing = parent.close();
        yield { type: 'message_stop', stopReason: 'end_turn' };
        return { message: { role: 'assistant', content: [{ type: 'text', text: 'helped' }] }, stopReason: 'end_turn' };
      });
      const child = await openHarness({
        store: memoryStore(),
        model: childModel,
        closeTimeoutMs: 50,
        on: { afterTurn: async () => { childDrained = (await child.close()).drained; } },
      });
      const parent: Harness<RecordStore> = await open({ model: calling('helper'), executables: [child.asExecutable({ name: 'helper', description: 'helps', schema: z.object({}).passthrough(), input: () => 'help' })] });
      const parentEvents = recorded(parent);
      const childEvents = recorded(child);

      expect((await drain(parent.turn({ input: 'go', ownerId: 'u' }))).outcome).toBe('success');
      await parentClosing;

      expect(progress(parentEvents, 'draining')).toEqual({ inFlight: 1 });
      expect(progress(childEvents, 'draining')).toEqual({ inFlight: 0 });
      expect(childDrained).toBe(true);
    });
  });
}

describe('HarnessClosed.store', () => {
  test('is what a sqliteStore with blobs reported imaging, and undefined for a memoryStore', async () => {
    const root = mkdtempSync(join(tmpdir(), 'harness-close-'));
    roots.push(root);
    const imaging = await openHarness({ store: sqliteStore({ dir: root, slots: 1, blobs: new MemoryBlobs() }), model: calling('x') });
    await drain(imaging.turn({ input: 'go' }));
    const plain = await openHarness({ store: memoryStore(), model: calling('x') });

    expect((await imaging.close()).store).toEqual([{ kind: 'imaged', slot: 0, key: expect.any(String) }]);
    expect((await plain.close()).store).toBeUndefined();
  });

  test('a store whose close throws is reported, not thrown, and the report has no store', async () => {
    const store = Object.assign(memoryStore(), { close: async () => { throw CoreErrors.VALIDATION_FAILED.create('disk gone'); } });
    const harness = await openHarness({ store, model: calling('x') });

    const closed = await harness.close();

    expect(closed.store).toBeUndefined();
    expect(closed.errors.map(function (error) { return error.code; })).toEqual(['VALIDATION_FAILED']);
    expect(progress(recorded(harness), 'store close failed')).toMatchObject({ code: 'VALIDATION_FAILED' });
  });

  test('a store whose close never settles is detached at closeTimeoutMs: aborted through its signal, DEADLINE_EXCEEDED in errors, no store', async () => {
    let signal: AbortSignal | undefined;
    const store = Object.assign(memoryStore(), {
      close(bound?: StoreCloseBound) {
        signal = bound?.signal;
        return never<unknown>();
      },
    });
    const harness = await openHarness({ store, model: calling('x'), closeTimeoutMs: 20 });
    const started = Date.now();

    const closed = await harness.close();

    expect(Date.now() - started).toBeLessThan(500);
    expect(signal?.aborted).toBe(true);
    expect(closed.store).toBeUndefined();
    expect(closed.errors.map(function (error) { return error.code; })).toEqual([DEADLINE_EXCEEDED]);
    expect(progress(recorded(harness), 'store detached')).toEqual({ timeoutMs: 20 });
  });

  test('the store\'s close receives closeTimeoutMs as its own bound', async () => {
    const store = sqliteStore({ dir: ':memory:' });
    const close = spyOn(store, 'close');
    // One bound, not sqlite's default under the harness's. Sqlite arms its timer after the
    // harness's, so the harness's fires first; were sqlite's to win, the close would reject with
    // its own timeout and read as `store close failed`, still bounded.
    const harness = await openHarness({ store, model: calling('x'), closeTimeoutMs: 20 });

    await harness.close();

    expect(close).toHaveBeenCalledWith({ timeoutMs: 20, signal: expect.any(AbortSignal) });
  });

  test('the harness exposes the close bound it was given, 30 s when unset', async () => {
    const given = await openHarness({ store: sqliteStore({ dir: ':memory:' }), model: calling('x'), closeTimeoutMs: 20 });
    const unset = await openHarness({ store: sqliteStore({ dir: ':memory:' }), model: calling('x') });

    expect([given.closeTimeoutMs, unset.closeTimeoutMs]).toEqual([20, 30_000]);
    await Promise.all([given.close(), unset.close()]);
  });
});

function createMockModel(): Model {
  return scriptedModel(['Mock response']);
}

function createSpyModel(): { model: Model; receivedTools: () => string[] } {
  let toolNames: string[] = [];

  const model: Model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
    toolNames = (params.tools ?? []).map((t: ExecutableSpec) => t.name);

    yield { type: 'content_block_start', contentType: 'text' };
    yield { type: 'text_delta', text: 'done' };
    yield { type: 'content_block_stop' };
    yield { type: 'message_stop', stopReason: 'end_turn' };

    return {
      message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] },
      stopReason: 'end_turn',
    };
  });

  return { model, receivedTools: () => toolNames };
}

function createToolCallingModel(actionName: string): Model {
  return scriptedModel([[{ name: actionName, toolUseId: 'tu-1', input: {} }], 'done']);
}

function makeTools(...names: string[]) {
  return names.map((name) =>
    createExecutable({
      name,
      kind: 'action',
      description: `Mock tool: ${name}`,
      schema: z.object({}),
      execute: async () => `${name} result`,
    }),
  );
}

// A scripted model counts its calls, so each config gets a fresh one.
function baseConfig(): { model: Model } {
  return { model: createMockModel() };
}

describe('openHarness turns', () => {
  test('a harness with no tools runs a turn', async () => {
    const harness = await openHarness({ store: memoryStore(), ...baseConfig() });
    const result = await drain(harness.turn({ input: 'test' }));
    expect(result).toBeDefined();
  });

  // Every subscriber, hook and replay ring holds these events, and a sharded host posts them across
  // threads: none may carry the loop's machinery (model, registry, the session's record writer).
  test('every event a turn emits is plain data, and the loop announces only a transcript summary', async () => {
    const harness = await openHarness({ store: memoryStore(), ...baseConfig(), model: scriptedModel([[{ name: 'inline-tool', toolUseId: 'tu-1', input: {} }], 'done'], []), executables: makeTools('inline-tool') });
    const events = await collect(harness.turn({ input: 'test' }).events);

    const loopStarted = events.find((e) => e.type === 'execution.started' && e.producer.kind === 'turn');

    expect(loopStarted).toMatchObject({ input: { kind: 'summary', entryCount: 1 } });

    for (const event of events) {
      expect(() => structuredClone(event)).not.toThrow();
    }
  });

  test('runs end to end against a plain process and gets the TurnResult a chat-adapted model produces', async () => {
    const plain: Model = transcriptModel(async function* (_call, ctx) {
      const emit = eventsFor(ctx.executionId, { id: 'model:plain', kind: 'model', name: 'plain' });

      yield emit.started();
      yield emit.partial('Mock response');
      yield emit.completed({ kind: 'finish', text: 'Mock response' });
    });

    const fromPlain = await drain((await openHarness({ store: memoryStore(), ...baseConfig(), model: plain })).turn({ input: 'test' }));
    const fromChat = await drain((await openHarness({ store: memoryStore(), ...baseConfig() })).turn({ input: 'test' }));

    expect(fromPlain).toMatchObject({ outcome: 'success', text: 'Mock response', stopReason: 'finished' });
    expect(fromPlain).toMatchObject({ outcome: fromChat.outcome, text: fromChat.text, stopReason: fromChat.stopReason, terminationReason: fromChat.terminationReason });
  });

  test('a model process that ends without a terminal still leaves one model start and one failure', async () => {
    const model: Model = transcriptModel(async function* (_call, ctx) {
      yield eventsFor(ctx.executionId, { id: 'model:raw', kind: 'model', name: 'raw' }).started();
    });
    const events: RuntimeEvent[] = [];

    const harness = await openHarness({ store: memoryStore(), ...baseConfig(), model });

    for await (const event of harness.turn({ input: 'test' }).events) {
      events.push(event);
    }

    const own = events.filter((event) => event.producer.kind === 'model');

    expect(own.filter((event) => event.type === 'execution.started')).toHaveLength(1);
    expect(own.filter((event): event is ExecutionFailedEvent => event.type === 'execution.failed').map((event) => event.error.code)).toEqual([CoreErrors.UNHANDLED.code]);
  });

  test('works with a plain Executable tool', async () => {
    const harness = await openHarness({
      store: memoryStore(),
      ...baseConfig(),
      executables: makeTools('inline-tool'),
    });

    const result = await drain(harness.turn({ input: 'test' }));
    expect(result).toBeDefined();
  });

  test('resolves all registered tools to the model', async () => {
    const { model: spyModel, receivedTools } = createSpyModel();

    const harness = await openHarness({
      store: memoryStore(),
      ...baseConfig(),
      model: spyModel,
      executables: makeTools('tool-a', 'tool-b'),
    });

    await drain(harness.turn({ input: 'test' }));

    expect(receivedTools()).toContain('tool-a');
    expect(receivedTools()).toContain('tool-b');
  });

  test('a duplicate tool name rejects the open with VALIDATION_FAILED (boundary validation)', async () => {
    await expect(openHarness({
      store: memoryStore(),
      ...baseConfig(),
      executables: [...makeTools('dup'), ...makeTools('dup')],
    })).rejects.toMatchObject({ code: 'VALIDATION_FAILED', message: expect.stringMatching(/already registered/) });
  });

  test('a tool beforeExecutableSelection hides is refused when the model calls it anyway', async () => {
    const harness = await openHarness({
      store: memoryStore(),
      ...baseConfig(),
      model: createToolCallingModel('denied-tool'),
      executables: makeTools('allowed-tool', 'denied-tool'),
      on: { beforeExecutableSelection: (selection) => ({ executables: selection.executables.filter((tool) => tool.name !== 'denied-tool') }) },
    });

    const events = await collect(harness.turn({ input: 'test policy' }).events);

    const toolFailed = events.find(
      (e) => e.type === 'execution.failed' && e.producer?.kind === 'action' && e.producer?.name === 'denied-tool',
    );
    expect(toolFailed).toBeDefined();
  });

  test('loopConfig.actionTimeoutMs propagates to agent loop', async () => {
    const harness = await openHarness({
      store: memoryStore(),
      ...baseConfig(),
      model: createToolCallingModel('slow-tool'),
      executables: [
        createExecutable({
          name: 'slow-tool',
          kind: 'action',
          description: 'A slow tool',
          schema: z.object({}),
          execute: () => new Promise((resolve) => setTimeout(() => resolve('done'), 500)),
        }),
      ],
      loopConfig: { actionTimeoutMs: 50 },
    });

    const events = await collect(harness.turn({ input: 'test' }).events);

    const timeoutEvent = events.find(
      (e) => e.type === 'execution.failed' && e.error?.code === 'ACTION_TIMEOUT',
    );
    expect(timeoutEvent).toBeDefined();
  });

  test('loopConfig.retry propagates to agent loop', async () => {
    let callCount = 0;

    const failOnceModel: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      callCount++;

      if (callCount === 1) {
        throw new RokeError('Bedrock API error: 429 Too Many Requests', {
          code: 'MODEL_REQUEST_FAILED',
          kind: 'failure',
          retryable: true,
        });
      }

      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'ok' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return {
        message: { role: 'assistant', content: [{ type: 'text', text: 'ok' }] },
        stopReason: 'end_turn',
      };
    });

    const harness = await openHarness({
      store: memoryStore(),
      ...baseConfig(),
      model: failOnceModel,
      loopConfig: {
        retry: { maxRetries: 2, baseDelayMs: 1, jitter: false },
      },
    });

    const result = await drain(harness.turn({ input: 'test' }));

    expect(result).toBeDefined();
    expect(callCount).toBe(2);
  });

  describe('loopConfig.approval is a compile-time error', () => {
    // `approval` belongs on `LoopConfig` (the harness's internal resolved shape) but is read
    // from the top level, so it is narrowed out of the public `loopConfig` input: a caller gets
    // a compile error instead of a silent no-op.
    test('rejects approval on loopConfig (documented via ts-expect-error)', () => {
      const config: Omit<HarnessConfig, 'store'> = {
        ...baseConfig(),
        loopConfig: {
          // @ts-expect-error — approval is not part of the public loopConfig input;
          // use the top-level approval field instead.
          approval: { approved: () => ({ kind: 'allow' }) },
        },
      };
      expect(config).toBeDefined();
    });

    // The excess-property check above only fires on a fresh object literal. Assembling
    // `loopConfig` through an intermediately-typed variable (env/JSON config, a spread) is
    // structurally assignable and compiles clean, so `buildLoopConfig` backs the narrowing
    // with a runtime check.
    test('rejects approval smuggled through an intermediately-typed loopConfig variable at runtime', async () => {
      const loopConfig: Partial<LoopConfig> = { approval: { approved: () => ({ kind: 'allow' }) } };
      const config = { ...baseConfig(), loopConfig } as Omit<HarnessConfig, 'store'>;

      await expect(openHarness({ store: memoryStore(), ...config })).rejects.toThrow(/loopConfig\.approval is not read by openHarness; use the top-level approval field/);
    });
  });

  describe('a key openHarness does not know', () => {
    const stale = { beforeToolExecution: () => ({ decision: 'deny' as const }) } as OnConfig;

    function opening(config: Record<string, unknown>): Promise<Harness> {
      return openHarness({ store: memoryStore(), ...baseConfig(), ...config } as HarnessConfig);
    }

    test('at the top level, in loopConfig and in a loopConfig group, is refused naming the key and the keys its place takes', async () => {
      await expect(opening({ tools: [] })).rejects.toThrow(/^config\.tools is not read by openHarness; config takes model, executables, loopConfig, /);
      await expect(opening({ loopConfig: { toolTimeoutMs: 1_000 } })).rejects.toThrow(/^loopConfig\.toolTimeoutMs is not read by openHarness; loopConfig takes budget, stuckDetection, /);
      await expect(opening({ loopConfig: { budget: { maxIters: 3 } } })).rejects.toThrow('loopConfig.budget.maxIters is not read by openHarness; loopConfig.budget takes maxIterations, maxDurationMs');
    });

    test('is refused when its value is undefined', async () => {
      await expect(opening({ tools: undefined })).rejects.toThrow(/^config\.tools /);
    });

    test('in the harness\'s on, one or in a list, is refused at open with VALIDATION_FAILED', async () => {
      await expect(opening({ on: stale })).rejects.toMatchObject({ code: CoreErrors.VALIDATION_FAILED.code, details: { position: 'on', key: 'beforeToolExecution' } });
      await expect(opening({ on: [{ name: 'audit' }, stale] })).rejects.toMatchObject({ code: CoreErrors.VALIDATION_FAILED.code, details: { position: 'on[1]', key: 'beforeToolExecution' } });
    });

    test('in an extension\'s contribution or its on fails that extension with VALIDATION_FAILED: nothing of it registers, it is still closed, and its sibling opens', async () => {
      const fired: string[] = [];
      const closed: string[] = [];
      const closing = (name: string) => async () => { closed.push(name); };
      const harness = await openHarness({
        store: memoryStore(),
        model: calling('b'),
        extensions: [
          extension('stale', async () => ({ tools: [tool('a')], errors: [] }) as unknown as ExtensionContribution, closing('stale')),
          extension('retired', async () => ({ executables: [tool('c')], on: { ...stale, beforeModelCall: () => { fired.push('retired'); } } as OnConfig, errors: [] }), closing('retired')),
          extension('fine', async () => contributes(tool('b')), closing('fine')),
        ],
      });
      const events = await collect(harness.turn({ input: 'go' }).events);

      expect(harness.opened.extensions).toMatchObject([
        { kind: 'failed', name: 'stale', phase: 'open', error: { code: 'VALIDATION_FAILED' } },
        { kind: 'failed', name: 'retired', phase: 'open', error: { code: 'VALIDATION_FAILED' } },
        { kind: 'opened', name: 'fine', executables: ['b'] },
      ]);
      expect(harness.opened.errors.map(function (error) { return error.code; })).toEqual(['VALIDATION_FAILED', 'VALIDATION_FAILED']);
      expect(fired).toEqual([]);
      expect(toolResults(events, 'b')).toHaveLength(1);
      await harness.close();
      expect(closed).toEqual(['fine', 'retired', 'stale']);
    });

    test('in a request\'s on fails its turn with VALIDATION_FAILED before any model call, for a turn and a resume, and never rejects', async () => {
      let calls = 0;
      const base = scriptedModel(['ok', 'ok'], []);
      const model: typeof base = { ...base, decide(...args) { ++calls; return base.decide(...args); } };
      const harness = await openHarness({ store: memoryStore(), model });
      const turn = harness.turn({ input: 'go', on: stale });
      const events = await collect(turn.events);

      expect((await turn.result).error).toMatchObject({ code: CoreErrors.VALIDATION_FAILED.code, details: { key: 'beforeToolExecution' } });
      expect(events.at(-1)).toMatchObject({ type: 'execution.failed', error: { code: CoreErrors.VALIDATION_FAILED.code } });

      const { sessionId } = await drain(harness.turn({ input: 'go' }));
      const resumed = harness.resume(sessionId, 'yes', { on: [stale] });
      await collect(resumed.events);

      expect((await resumed.result).error).toMatchObject({ code: CoreErrors.VALIDATION_FAILED.code, details: { position: 'on[0]', key: 'beforeToolExecution' } });
      expect(calls).toBe(1);
      await harness.close();
    });
  });
});

describe('Harness.acceptedInput', () => {
  test('is the turn\'s acceptance over the harness\'s model: the JSON for a passing value, INPUT_SCHEMA_INVALID for a failing one', async () => {
    const model: Model = { ...scriptedModel(['ok']), input: z.object({ sensor: z.string() }) };
    const harness = await openHarness({ store: memoryStore(), model });

    expect(harness.acceptedInput({ sensor: 'boiler', at: new Date(0) })).toEqual({ sensor: 'boiler', at: '1970-01-01T00:00:00.000Z' });
    expect(() => harness.acceptedInput({ sensor: 1 })).toThrow(expect.objectContaining({ code: CoreErrors.INPUT_SCHEMA_INVALID.code }));
    await harness.close();
  });
});

describe('openHarness reducer typing', () => {
  // The loop's custom state is always a record (`initialSessionState` is one), so a reducer typed over
  // records is accepted as it is. Typed over `unknown`, it needed a cast wrapper (parameter
  // contravariance); this test stops compiling if the field regresses.
  test('takes a SessionReducer<Record<string, unknown>> with no cast', () => {
    const countReducer: SessionReducer<Record<string, unknown>> = function (state, action) {
      return action.type === 'executed' ? { ...state, calls: (state.calls as number) + 1 } : state;
    };
    const config: Omit<HarnessConfig, 'store'> = { ...baseConfig(), sessionReducer: countReducer, initialSessionState: { calls: 0 } };

    expect(config.sessionReducer).toBe(countReducer);
  });
});

describe('openHarness with a list of on sources', () => {
  test('harness sources fire in list order, then request sources, and the model sees the stacked context', async () => {
    const seen: Message[][] = [];
    const model = scriptedModel(['ok'], seen);
    const injecting = (text: string) => ({ beforeModelCall: () => ({ data: [chatContext([{ role: 'user' as const, content: [{ type: 'text' as const, text }] }])] }) });

    const harness = await openHarness({
      store: memoryStore(),
      model,
      executables: [],
      on: [injecting('harness-1'), injecting('harness-2')],
    });

    await drain(harness.turn({ input: 'hi', on: [injecting('request-1'), injecting('request-2')] }));

    expect(seen[0]!.flatMap((m) => m.content).flatMap((b) => (b.type === 'text' ? [b.text] : []))).toEqual(['hi', 'harness-1', 'harness-2', 'request-1', 'request-2']);
  });

  test('each opened extension\'s registration fires after the harness\'s, in declaration order, before the request\'s', async () => {
    const seen: Message[][] = [];
    const model = scriptedModel(['ok'], seen);
    const injecting = (text: string) => ({ beforeModelCall: () => ({ data: [chatContext([{ role: 'user' as const, content: [{ type: 'text' as const, text }] }])] }) });
    const contributing = (name: string, text: string) => extension(name, async () => ({ executables: [], on: injecting(text), errors: [] }));

    const harness = await openHarness({
      store: memoryStore(),
      model,
      executables: [],
      on: [injecting('harness-1'), injecting('harness-2')],
      extensions: [contributing('first', 'ext-1'), contributing('second', 'ext-2')],
    });

    await drain(harness.turn({ input: 'hi', on: [injecting('request-1'), injecting('request-2')] }));

    expect(seen[0]!.flatMap((m) => m.content).flatMap((b) => (b.type === 'text' ? [b.text] : []))).toEqual(['hi', 'harness-1', 'harness-2', 'ext-1', 'ext-2', 'request-1', 'request-2']);
  });

  test('a tool an extension\'s beforeExecutableSelection hides is refused when the model calls it anyway', async () => {
    let ran = 0;
    const hidden = tool('denied-tool', async () => { ++ran; return 'ran'; });
    const harness = await openHarness({
      store: memoryStore(),
      model: createToolCallingModel('denied-tool'),
      executables: [...makeTools('allowed-tool'), hidden],
      extensions: [extension('narrowing', async () => ({
        executables: [],
        on: { beforeExecutableSelection: (selection) => ({ executables: selection.executables.filter((offered) => offered.name !== 'denied-tool') }) },
        errors: [],
      }))],
    });

    const events = await collect(harness.turn({ input: 'test policy' }).events);
    const denied = events.find((event) => event.type === 'execution.failed' && event.producer.kind === 'action' && event.producer.name === 'denied-tool');

    expect(denied?.type === 'execution.failed' ? denied.error.code : undefined).toBe('POLICY_DENIED');
    expect(ran).toBe(0);
  });

  test('an extension whose open throws registers no hook, while its sibling\'s fires and the report shows each', async () => {
    const fired: string[] = [];
    const observing = (name: string) => ({ beforeModelCall: () => { fired.push(name); } });

    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel(['ok'], []),
      executables: [],
      extensions: [
        extension('broken', async () => { throw CoreErrors.VALIDATION_FAILED.create('cannot reach it'); }),
        extension('fine', async () => ({ executables: [], on: observing('fine'), errors: [] })),
      ],
    });

    await drain(harness.turn({ input: 'hi' }));

    expect(fired).toEqual(['fine']);
    expect(harness.opened.extensions).toMatchObject([
      { kind: 'failed', name: 'broken', phase: 'open', error: { code: 'VALIDATION_FAILED' } },
      { kind: 'opened', name: 'fine', executables: [], hooks: ['beforeModelCall'] },
    ]);
  });
});

describe('openHarness guards', () => {
  const sink = createExecutable({
    name: 'post',
    kind: 'action',
    description: 'Sends bytes out',
    schema: z.object({ body: z.string() }),
    execute: async () => 'sent',
  });

  function sinkCallingModel(): Model {
    return scriptedModel([[{ toolUseId: 'tu-1', name: 'post', input: { body: 'x'.repeat(200) } }], 'done'], []);
  }

  test('a guard passed in guards that terminates on a tool call stops the turn', async () => {
    const noPosts: GuardPolicy = {
      name: 'noPosts',
      observe(event, state) {
        const posted = event.type === 'execution.started' && event.producer.kind === 'action' && event.producer.name === 'post';

        return posted ? { state, terminate: { code: CoreErrors.POLICY_DENIED.code, message: 'No posts', kind: 'failure' } } : { state };
      },
    };
    const harness = await openHarness({
      store: memoryStore(),
      ...baseConfig(),
      model: sinkCallingModel(),
      executables: [sink],
      guards: [noPosts],
    });

    const result = await drain(harness.turn({ input: 'go' }));

    expect(result.outcome).toBe('failure');
    expect(result.terminationReason).toContain('No posts');
  });

  test('the built-in iteration limit still applies beside a custom guard', async () => {
    const observed: string[] = [];
    const watcher: GuardPolicy = {
      name: 'watcher',
      observe(event, state) {
        observed.push(event.type);
        return { state };
      },
    };
    const harness = await openHarness({
      store: memoryStore(),
      ...baseConfig(),
      model: createToolCallingModel('loop-tool'),
      executables: makeTools('loop-tool'),
      guards: [watcher],
      loopConfig: { budget: { maxIterations: 1, maxDurationMs: 30_000 } },
    });

    const result = await drain(harness.turn({ input: 'go' }));

    expect(result.outcome).toBe('budget_exhausted');
    expect(observed).toContain('execution.started');
  });
});

describe('openHarness compaction', () => {
  /** Runs `turns` one-message turns in one session and counts the applied compactions. */
  async function compactionsOver(turns: number, overrides: Partial<Omit<HarnessConfig, 'store'>> = {}): Promise<number> {
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([], []),
      ...overrides,
    });
    let sessionId: string | undefined;
    let applied = 0;

    for (let i = 0; i < turns; ++i) {
      for await (const event of harness.turn({ input: `turn ${i}`, sessionId }).events) {
        sessionId = event.sessionId;

        if (event.type === 'execution.progress' && event.details?.kind === 'compaction' && event.details.status === 'applied') {
          applied += 1;
        }
      }
    }

    return applied;
  }

  test('unset, nothing compacts however long the transcript grows: the kernel ships no strategy', async () => {
    expect(await compactionsOver(52)).toBe(0);
  });

  test('a configured strategy compacts once its own rule says so', async () => {
    expect(await compactionsOver(52, { model: compactingModel([], [], { strategy: keepRecent({ maxMessages: 100, keepExchanges: 10 }) }) })).toBe(1);
  });

  test('the harness config takes no compaction: it is the model\'s, so one passed there is refused at open', async () => {
    await expect(compactionsOver(1, {
      // @ts-expect-error compaction is the model's now
      compaction: keepRecent({ maxMessages: 100, keepExchanges: 10 }),
    })).rejects.toThrow(/^config\.compaction is not read by openHarness/);
  });
});

describe('openHarness session residency', () => {
  test('sessions live in the store it is given', async () => {
    const store = memoryStore();
    const harness = await openHarness({ store, ...baseConfig() });
    const result = await drain(harness.turn({ input: 'hello', ownerId: 'u1' }));
    const stored = await store.read(result.sessionId);

    expect(stored?.rows.map((row) => row.kind)).toEqual(['entry', 'entry', 'state']);
    expect((await store.meta(result.sessionId))?.ownerId).toBe('u1');
  });

  test('maxResidentSessions bounds the sessions the agent keeps resident: a session past it is read from the store again', async () => {
    const store = memoryStore();
    const agent = await openHarness({ store, maxResidentSessions: 2, ...baseConfig() });
    const [a, b, c] = [await drain(agent.turn({ input: 'a', ownerId: 'u1' })), await drain(agent.turn({ input: 'b', ownerId: 'u1' })), await drain(agent.turn({ input: 'c', ownerId: 'u1' }))];
    const reads = spyOn(store, 'read');
    const again = async (turn: { sessionId: string }) => drain(agent.turn({ input: 'again', ownerId: 'u1', sessionId: turn.sessionId }));

    await again(b);
    await again(c);
    expect(reads).toHaveBeenCalledTimes(0);

    await again(a);
    expect(reads).toHaveBeenCalledTimes(1);

    await again(b);
    expect(reads).toHaveBeenCalledTimes(2);
  });

  test('more turns at once than maxResidentSessions all run, and none rewrites the spine it hydrated', async () => {
    const store = memoryStore();
    const agent = await openHarness({ store, maxResidentSessions: 1, ...baseConfig() });
    const first = await Promise.all([1, 2, 3].map(function (i) { return drain(agent.turn({ input: `first ${i}`, ownerId: 'u1' })); }));
    const again = await Promise.all(first.map(function (turn) { return drain(agent.turn({ input: 'again', ownerId: 'u1', sessionId: turn.sessionId })); }));

    expect([...first, ...again].map(function (turn) { return turn.outcome; })).toEqual(Array(6).fill('success'));

    for (const turn of first) {
      const kinds = (await store.read(turn.sessionId))!.rows.map(function (row) { return row.kind; });

      expect(kinds.filter(function (kind) { return kind === 'entry'; })).toHaveLength(4);
      expect(kinds).not.toContain('compaction');
    }
  });

  test('a turn that fails while opening releases its session: a duplicate request leaves nothing held', async () => {
    const agent = await openHarness({ store: memoryStore(), ...baseConfig() });
    const log = agent.log;
    const turn = await drain(agent.turn({ input: 'once', ownerId: 'u1', requestId: 'req-1' }));
    const duplicate = await drain(agent.turn({ input: 'twice', ownerId: 'u1', sessionId: turn.sessionId, requestId: 'req-1' }));

    expect(duplicate.error).toMatchObject({ code: 'DUPLICATE_REQUEST' });

    log.evict(turn.sessionId);

    expect(log.residentCursors).toBe(0);
  });

  test('window and compaction contexts carry search over a store that offers it, and none over one that does not', async () => {
    const withoutSearch = Object.create(memoryStore(), { search: { value: undefined } }) as RecordStore;
    const seen: Array<{ store: string; window: string; compaction: string }> = [];

    for (const [name, store] of [['memoryStore', memoryStore()], ['sqliteStore', sqliteStore({ dir: ':memory:' })], ['no search', withoutSearch]] as const) {
      const found = { store: name, window: '', compaction: '' };
      const agent = await openHarness({
        store,
        model: chatModel({
          provider: scriptedProvider(['ok'], []),
          system: SYSTEM,
          window: (ask) => {
            found.window = typeof ask.search;

            return ask.spine();
          },
          compaction: {
            strategy: {
              compact: (ctx) => {
                found.compaction = typeof ctx.search;

                return { messages: [...ctx.messages] };
              },
            },
          },
        }),
      });

      await drain(agent.turn({ input: 'hello', ownerId: 'u1' }));
      seen.push(found);
    }

    expect(seen).toEqual([
      { store: 'memoryStore', window: 'function', compaction: 'function' },
      { store: 'sqliteStore', window: 'function', compaction: 'function' },
      { store: 'no search', window: 'undefined', compaction: 'undefined' },
    ]);
  });
});

describe('a turn that fails ends in a failed event and a failed result, never a throw', () => {
  async function consumed(turn: StreamingTurn): Promise<{ events: RuntimeEvent[]; result: TurnResult }> {
    const events = await collect(turn.events);

    return { events, result: await turn.result };
  }

  test('a turn that cannot open: its stream ends failed, and its result carries the code', async () => {
    const agent = await openHarness({ store: memoryStore(), ...baseConfig() });

    const { events, result } = await consumed(agent.resume('0.missing.session', 'yes'));

    expect(events.at(-1)).toMatchObject({ type: 'execution.failed', error: { code: CoreErrors.SESSION_NOT_FOUND.code } });
    expect(result.outcome).toBe('failure');
    expect(result.error?.code).toBe(CoreErrors.SESSION_NOT_FOUND.code);
  });

  test.each([['0.missing.session'], ['']])('a new turn on %j, which the log does not hold, is refused with SESSION_NOT_FOUND under that id and creates nothing', async (sessionId) => {
    const agent = await openHarness({ store: memoryStore(), ...baseConfig() });

    const { events, result } = await consumed(agent.turn({ input: 'hi', sessionId, ownerId: 'u1' }));

    expect(events.map((event) => event.type)).toEqual(['execution.started', 'execution.failed']);
    expect(events.at(-1)).toMatchObject({ type: 'execution.failed', error: { code: CoreErrors.SESSION_NOT_FOUND.code, details: { sessionId } } });
    expect(result).toMatchObject({ outcome: 'failure', sessionId, error: { code: CoreErrors.SESSION_NOT_FOUND.code } });
    expect((await agent.log.listByOwner('u1', { delegates: true })).sessions).toEqual([]);
  });

  test('a turn that cannot commit: its stream ends failed, and its result carries the code', async () => {
    const agent = await openHarness({ store: memoryStore(), ...baseConfig() });
    onTurnSave(agent.log, async function () {
      throw new RokeError('the store refused the save', { code: 'STORE_REFUSED', kind: 'failure' });
    });

    const { events, result } = await consumed(agent.turn({ input: 'hi', ownerId: 'u1' }));

    expect(events.at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'STORE_REFUSED' } });
    expect(result.outcome).toBe('failure');
    expect(result.error?.code).toBe('STORE_REFUSED');
  });
});

describe('a new turn on a paused session folds as its stream does', () => {
  async function pausedWith(pauseMetadata: PauseMetadata): Promise<{ agent: Harness; sessionId: string }> {
    const agent = await openHarness({ store: memoryStore(), ...baseConfig() });
    const log = agent.log;
    const { session } = await log.create('agent', 'u1');
    const reply: Message = pauseMetadata.reason === 'budget_exhausted'
      ? { role: 'assistant', content: [{ type: 'text', text: 'working on it' }] }
      : { role: 'assistant', content: [{ type: 'tool_use', name: 'send', toolUseId: 'tu-1', input: {} }] };
    session.pauseMetadata = pauseMetadata;
    await saveWith(log, session, [{ role: 'user', content: [{ type: 'text', text: 'send it' }] }, reply]);

    return { agent, sessionId: session.sessionId };
  }

  const toolPause = { timestamp: 1, terminationMessage: 'awaits approval' } as const;
  const sendCall = { actionId: 'tu-1', actionName: 'send', actionInput: {} };

  test('suspended: the text is the pause value', async () => {
    const { agent, sessionId } = await pausedWith({ ...toolPause, reason: 'immediate', calls: [{ ...sendCall, value: 'Send the email?' }] });

    const result = await drain(agent.turn({ input: 'again', sessionId, ownerId: 'u1' }));

    expect(result.outcome).toBe('suspended');
    expect(result.text).toBe('Send the email?');
  });

  test('suspended on a value that is not text: the text is empty, not the termination message', async () => {
    const { agent, sessionId } = await pausedWith({ ...toolPause, reason: 'immediate', calls: [{ ...sendCall, value: { to: 'team' } }] });

    const result = await drain(agent.turn({ input: 'again', sessionId, ownerId: 'u1' }));

    expect(result.outcome).toBe('suspended');
    expect(result.text).toBe('');
  });

  test('budget exhausted: the text is empty, and the error carries the stored code', async () => {
    const { agent, sessionId } = await pausedWith({ reason: 'budget_exhausted', timestamp: 1, terminationMessage: 'Iteration limit reached', code: CoreErrors.ITERATION_LIMIT.code });

    const result = await drain(agent.turn({ input: 'again', sessionId, ownerId: 'u1' }));

    expect(result.outcome).toBe('budget_exhausted');
    expect(result.text).toBe('');
    expect(result.error?.code).toBe(CoreErrors.ITERATION_LIMIT.code);
  });
});

describe('openHarness over a directory of SQLite files', () => {
  const root = mkdtempSync(join(tmpdir(), 'open-harness-sqlite-'));

  afterAll(() => rmSync(root, { recursive: true, force: true }));

  test('opens SQLite files in its directory, and close() closes them so another harness can pick the session up', async () => {
    const dir = join(root, 'local');
    const harness = await openHarness({ store: sqliteStore({ dir, slots: 2 }), ...baseConfig() });
    const first = await drain(harness.turn({ input: 'hello', ownerId: 'u1' }));

    expect(readdirSync(dir).some((name) => name.endsWith('.db'))).toBe(true);
    expect((await harness.close()).store).toEqual([]);

    const next = await openHarness({ store: sqliteStore({ dir, slots: 2 }), ...baseConfig() });
    const second = await drain(next.turn({ input: 'again', ownerId: 'u1', sessionId: first.sessionId }));

    expect(second.sessionId).toBe(first.sessionId);
    await next.close();
  });
});

describe('the harness\'s reducer receives the loop\'s action as its type', () => {
  test('a reducer reads a tool_result\'s fields with no cast, a type the loop never dispatches does not compile, and one over SessionAction still fits', () => {
    const typed: HarnessConfig['sessionReducer'] = function (state, action) {
      const ran: unknown = action.ran?.input;
      const labels: Readonly<Record<string, string>> | undefined = action.labels;
      const bytes: number = action.inputBytes;

      return { ...state, last: { ran, labels, bytes } };
    };
    const narrowing: HarnessConfig['sessionReducer'] = function (state, action) {
      // @ts-expect-error: the loop dispatches only tool_result, so no other type overlaps it
      return action.type === 'other' ? {} : state;
    };
    const wide: HarnessConfig['sessionReducer'] = function (state: Record<string, unknown>, action: SessionAction) {
      return { ...state, last: action.type };
    };

    expect([typed, narrowing, wide]).toHaveLength(3);
  });
});

describe('search over a chat session', () => {
  const PNG = { type: 'base64', media_type: 'image/png', data: 'iVBORw0KGgo=' } as const;

  // The rule the session log indexed every entry by before a model said what to index, verbatim.
  function masterText(content: readonly ContentBlock[]): string {
    function toolResultText(result: ToolResultBlock): string {
      return result.content.flatMap((item) => (item.type === 'text' ? [item.text] : [])).join('\n');
    }

    return content.flatMap((block) => {
      if (block.type === 'text') {
        return [block.text];
      }

      if (block.type === 'tool_result') {
        return [toolResultText(block)];
      }

      return [];
    }).join('\n');
  }

  function said(text: string): ContentBlock {
    return { type: 'text', text };
  }

  function result(toolUseId: string, status: 'success' | 'error', content: ToolResultBlock['content']): ContentBlock[] {
    return [{ type: 'tool_result', toolUseId, status, content }];
  }

  test('a chat session\'s words are indexed as the session log indexed its chat content, and each is found under its kind', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'chat-search-'));
    const log = new SessionLog(sqliteStore({ dir, slots: 1 }));
    const { session } = await log.create('agent', 'u1');
    const writer = (await log.open(session.sessionId, { index: chatIndex }))!.writer();
    // Each entry beside the content the log once recorded for it.
    const written: Array<{ id: string; kind: EntryKind; content: ContentBlock[] }> = [];
    function wrote(entry: SpineEntry, content: ContentBlock[]): SpineEntry {
      written.push({ id: entry.id, kind: entry.kind, content });

      return entry;
    }

    const earlier = wrote(writer.append({ kind: 'entry', entry: 'opening', input: 'earlier question about lisbon' }), [said('earlier question about lisbon')]);
    const earlierAnswer = wrote(writer.append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'earlier answer about porto' }), [said('earlier answer about porto')]);
    const opening = wrote(writer.append({ kind: 'entry', entry: 'opening', input: chatContent([{ type: 'text', text: 'look at this kiln' }, { type: 'image', source: PNG }]) }), [said('look at this kiln'), { type: 'image', source: PNG }]);
    wrote(writer.append({
      kind: 'entry',
      entry: 'decision',
      op: 'act',
      actions: [{ id: 'a', name: 'lookup', input: { q: 'secret input' } }, { id: 'b', name: 'lookup', input: {} }],
      body: { kind: 'chat.layout', blocks: [{ type: 'thinking', text: 'two lookups' }, { type: 'text', text: 'first the glaze' }, { type: 'action', index: 0 }, { type: 'text', text: 'then the clay' }, { type: 'action', index: 1 }] },
    }), [{ type: 'thinking', text: 'two lookups' }, said('first the glaze'), { type: 'tool_use', name: 'lookup', toolUseId: 'a', input: { q: 'secret input' } }, said('then the clay'), { type: 'tool_use', name: 'lookup', toolUseId: 'b', input: {} }]);
    wrote(writer.answer({ actionId: 'a', status: 'success', output: 'notes about glaze' }), result('a', 'success', [{ type: 'text', text: 'notes about glaze' }]));
    wrote(writer.answer({ actionId: 'b', status: 'success', output: chatContent([{ type: 'text', text: 'chart of firing' }, { type: 'image', source: PNG }]) }), result('b', 'success', [{ type: 'text', text: 'chart of firing' }, { type: 'image', source: PNG }]));
    wrote(writer.append({ kind: 'entry', entry: 'opening', steer: true, input: 'steer toward celadon' }), [said('steer toward celadon')]);
    wrote(writer.append({ kind: 'entry', entry: 'decision', op: 'act', actions: [{ id: 'c', name: 'gated', input: {} }] }), [{ type: 'tool_use', name: 'gated', toolUseId: 'c', input: {} }]);
    wrote(writer.answer({ actionId: 'c', status: 'error', output: { code: 'RESUME_REJECTED', message: 'denied by the potter' } }), result('c', 'error', [{ type: 'text', text: 'denied by the potter' }]));
    wrote(writer.append({ kind: 'entry', entry: 'opening', resume: true, input: 'approved by the potter after all' }), [said('approved by the potter after all')]);
    wrote(writer.append({ kind: 'entry', entry: 'decision', op: 'act', actions: [{ id: 'd', name: 'lookup', input: {} }, { id: 'e', name: 'lookup', input: {} }] }), [{ type: 'tool_use', name: 'lookup', toolUseId: 'd', input: {} }, { type: 'tool_use', name: 'lookup', toolUseId: 'e', input: {} }]);
    wrote(writer.answer({ actionId: 'd', status: 'success', output: { kiln: 'stoneware', celsius: 1280 } }), result('d', 'success', [{ type: 'text', text: JSON.stringify({ kiln: 'stoneware', celsius: 1280 }) }]));
    wrote(writer.answer({ actionId: 'e', status: 'success', output: 'head of a long log', cut: { kind: 'clipped', cap: 'record', bytes: 9_000, limit: 512 } }), result('e', 'success', [{ type: 'text', text: 'head of a long log\n[truncated -- result exceeded the session record cap of 512 bytes]' }]));
    wrote(writer.append({ kind: 'entry', entry: 'decision', op: 'finish', structured: { done: true } }), []);
    writer.compaction({
      drop: [earlier.id, earlierAnswer.id],
      insert: [{ before: opening.id, summaries: [chatSummaryOf('user', 'asked earlier about lisbon'), chatSummaryOf('assistant', 'answered earlier about porto')] }],
    }, 'compaction (test)');
    const summaries = writer.entries.slice(0, 2).map((entry, i) => ({ id: entry.id, kind: entry.kind, content: [said(['asked earlier about lisbon', 'answered earlier about porto'][i]!)] }));
    wrote(writer.append({ kind: 'entry', entry: 'opening', input: 'last question' }), [said('last question')]);
    wrote(writer.append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'last reply' }), [said('last reply')]);
    await writer.flush('commit');
    log.store.closeHandles();

    const db = new Database(join(dir, 'slot-0000.db'), { readonly: true });
    const rows = db.prepare<{ id: string; kind: string; text: string }, [string]>('SELECT id, kind, text FROM entry_text WHERE session_id = ? ORDER BY seq, id').all(session.sessionId);
    db.close();
    const live = new Set(writer.entries.map((entry) => entry.id));
    const byId = (a: { id: string }, b: { id: string }) => Number(a.id) - Number(b.id) || a.id.localeCompare(b.id);
    // An entry with no words once got a row of empty text; it gets none now.
    const expected = [...written, ...summaries].filter((entry) => live.has(entry.id)).map(({ id, kind, content }) => ({ id, kind, text: masterText(content) })).filter((row) => row.text !== '').sort(byId);

    expect(rows.map((row) => ({ ...row })).sort(byId)).toEqual(expected);
    expect(expected.map((row) => row.id)).toEqual(['3', '4', '5', '6', '7', '9', '10', '12', '13', '15.0', '15.1', '16', '17']);

    const words: Record<string, string> = { 3: 'look', 4: 'clay', 5: 'notes', 6: 'firing', 7: 'celadon', 9: 'denied', 10: 'approved', 12: 'stoneware', 13: 'truncated', '15.0': 'lisbon', '15.1': 'porto', 16: 'question', 17: 'reply' };

    for (const row of expected) {
      const hits = await log.search(session.sessionId, words[row.id]!);

      expect(hits.map((hit) => ({ id: hit.id, kind: hit.kind }))).toEqual([{ id: row.id, kind: row.kind }]);
    }

    log.store.closeHandles();
    log.evictAll();
    rmSync(dir, { recursive: true, force: true });
  });

  function kilnProvider(): ChatProvider<ChatDetail> {
    let calls = 0;

    return chatProvider({
      modelId: 'kiln-1',
      async *streamChat() {
        calls += 1;

        if (calls === 1) {
          yield { type: 'message_stop', stopReason: 'tool_use' };

          return { message: { role: 'assistant', content: [{ type: 'text', text: 'checking the kiln' }, { type: 'tool_use', name: 'kiln', toolUseId: 'k1', input: {} }] }, stopReason: 'tool_use' };
        }

        yield { type: 'message_stop', stopReason: 'end_turn' };

        return { message: { role: 'assistant', content: [{ type: 'text', text: 'the glaze held' }] }, stopReason: 'end_turn' };
      },
    });
  }

  async function turnOver(model: Model): Promise<{ agent: Harness<SqliteStore>; sessionId: string }> {
    const kiln = createExecutable({ name: 'kiln', kind: 'action', description: 'reads the kiln', schema: z.object({}), execute: () => ({ reading: 'stoneware at temperature' }) });
    const agent = await openHarness({ store: sqliteStore({ dir: ':memory:' }), model, executables: [kiln] });
    const done = await drain(agent.turn({ input: chatContent([{ type: 'text', text: 'inspect the porcelain' }, { type: 'image', source: PNG }]), ownerId: 'u1' }));

    expect(done.outcome).toBe('success');

    return { agent, sessionId: done.sessionId };
  }

  test('a chatModel turn is found by its words, the model\'s index reaching the log through the turn\'s open', async () => {
    const { agent, sessionId } = await turnOver(chatModel({ provider: kilnProvider(), system: SYSTEM }));
    const found = async (query: string) => (await agent.log.search(sessionId, query)).map((hit) => hit.kind);

    expect(await found('porcelain')).toEqual(['opening']);
    expect(await found('checking')).toEqual(['decision']);
    expect(await found('stoneware')).toEqual(['answer']);
    expect(await found('glaze')).toEqual(['decision']);
  });

  test('the same turn under a model with no index is found by nothing', async () => {
    const { index: _index, ...unindexed } = chatModel({ provider: kilnProvider(), system: SYSTEM });
    const { agent, sessionId } = await turnOver(unindexed);

    expect(await agent.log.search(sessionId, 'porcelain checking stoneware glaze')).toEqual([]);
  });
});

describe('harness reliability and extension validation', () => {
  test('malformed extension contributions fail with VALIDATION_FAILED rather than TypeError and still close on harness.close()', async () => {
    const closed: string[] = [];
    const badShapes: Array<[string, unknown]> = [
      ['null-contrib', null],
      ['array-contrib', []],
      ['bad-executables', { executables: 'nope', errors: [] }],
      ['bad-executable-item', { executables: [null], errors: [] }],
      ['bad-errors', { executables: [], errors: 'nope' }],
    ];

    const extensions: Extension[] = badShapes.map(([name, value]) => ({
      name,
      async open() {
        return value as ExtensionContribution;
      },
      async close() {
        closed.push(name);
      },
    }));

    const agent = await openHarness({
      store: memoryStore(),
      model: scriptedModel(['ok'], []),
      extensions,
    });

    for (const outcome of agent.opened.extensions) {
      expect(outcome.kind).toBe('failed');
      if (outcome.kind === 'failed') {
        expect(outcome.error.code).toBe(CoreErrors.VALIDATION_FAILED.code);
      }
    }

    await agent.close();
    expect(closed).toHaveLength(badShapes.length);
  });

  test('already-opened extensions are closed when post-open setup throws during openHarness()', async () => {
    let closedGood = false;
    const good: Extension = {
      name: 'good',
      async open() {
        return { executables: [], errors: [] };
      },
      async close() {
        closedGood = true;
      },
    };
    const throwingDuringRegister: Extension = {
      name: 'throws-on-register',
      async open() {
        const badErrors: never[] = [];
        Object.defineProperty(badErrors, Symbol.iterator, {
          value() {
            throw new Error('register setup exploded');
          },
        });

        return { executables: [], errors: badErrors };
      },
      async close() { },
    };

    await expect(openHarness({
      store: memoryStore(),
      model: scriptedModel(['ok'], []),
      extensions: [good, throwingDuringRegister],
    })).rejects.toThrow('register setup exploded');

    expect(closedGood).toBe(true);
  });

  test('observer dropped is delivered to remaining observers after the triggering event, in causal order', async () => {
    const agent = await openHarness({
      store: memoryStore(),
      model: scriptedModel(['ok'], []),
    });
    const seenByB: string[] = [];

    agent.observe((event) => {
      if (event.type === 'execution.progress' && event.message === 'draining') {
        throw new Error('observer A crashed');
      }
    });

    agent.observe((event) => {
      if (event.type === 'execution.progress' && (event.message === 'draining' || event.message === 'observer dropped')) {
        seenByB.push(event.message);
      }
    });

    await agent.close();

    expect(seenByB).toEqual(['draining', 'observer dropped']);
  });

  test('synchronous mid-replay publication in observe() delivers all events in order without drops or duplicates', async () => {
    const agent = await openHarness({
      store: memoryStore(),
      model: scriptedModel(['ok'], []),
    });
    const existing: RuntimeEvent[] = [];
    agent.observe((event) => {
      existing.push(event);
    });

    const replayed: RuntimeEvent[] = [];
    let registeredInner = false;
    agent.observe((event) => {
      replayed.push(event);

      if (!registeredInner) {
        registeredInner = true;
        agent.observe(() => {
          throw new Error('inner observer crashed during replay');
        });
      }
    });

    await agent.close();

    expect(replayed).toEqual(existing);
    expect(replayed.filter((event) => event.type === 'execution.progress' && event.message === 'observer dropped')).toHaveLength(1);
  });
});
