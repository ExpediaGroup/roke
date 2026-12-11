import { describe, expect, expectTypeOf, test } from 'bun:test';
import { z } from 'zod';
import type { AfterTurnContext, TurnResult, BeforeModelCallResult, Decision, JsonObject, Model, JsonValue, ModelAsk, SpineEntry, TurnOpening } from '../core/index.js';
import { asModel, asProcess, createExecutable, stateless } from '../runtime/index.js';
import type { UsageNote } from '../runtime/index.js';
import { memoryStore, sqliteStore } from '../session/index.js';
import type { SqliteStore } from '../session/index.js';
import type { HostStore, Turn } from '../host/index.js';
import { drain, decisionProcess } from '../loop/test-helpers.fixtures.js';
import { openHarness } from './harness.js';
import type { Harness, HarnessConfig } from './harness.js';

const rules = asModel<{ ruleId: string }>({ ...stateless, decide: async function* () {
  return { kind: 'finish', text: 'ruled', detail: { ruleId: 'r-1' } };
} }, { id: 'rules:test', name: 'test' });

describe('the model slot, by type', () => {
  test('turn on an agent opened with a Model<{ ruleId }> returns TurnResult<T, { ruleId }>', async () => {
    const harness = await openHarness({ store: memoryStore(), model: rules });
    const plain = drain(harness.turn({ input: 'go' }));
    const typed = drain(harness.turn({ input: 'go', outputSchema: z.object({ n: z.number() }) }));

    expectTypeOf(plain).toEqualTypeOf<Promise<TurnResult<unknown, { ruleId: string }>>>();
    expectTypeOf(typed).toEqualTypeOf<Promise<TurnResult<{ n: number }, { ruleId: string }>>>();
    expect((await plain).detail).toEqual({ ruleId: 'r-1' });
    await harness.close();
  });

  test('the host\'s Turn.result sees JsonObject, since the host serves an Harness<HostStore>, whose detail is erased', () => {
    expectTypeOf<Turn['result']>().toEqualTypeOf<Promise<TurnResult<unknown, JsonObject>>>();
  });

  test('a hand-written Model fits the slot, and its detail is JsonObject', async () => {
    const handWritten: Model = decisionProcess(() => ({ kind: 'finish', text: 'hi' }));
    const slot: Model = handWritten;
    const harness = await openHarness({ store: memoryStore(), model: handWritten });

    expectTypeOf(slot).toEqualTypeOf<Model>();
    expectTypeOf(drain(harness.turn({ input: 'go' }))).toEqualTypeOf<Promise<TurnResult<unknown, JsonObject>>>();
    await harness.close();
  });

  test('an Harness<SqliteStore, { ruleId }> fits where an Harness<HostStore> is taken, its detail erased', async () => {
    const harness = await openHarness({ store: sqliteStore({ dir: ':memory:' }), model: rules });

    function served(host: Harness<HostStore>): string {
      return host.executionId;
    }

    expectTypeOf(harness).toEqualTypeOf<Harness<SqliteStore, { ruleId: string }>>();
    expect(served(harness)).toBe(harness.executionId);
    await harness.close();
  });

  test('a harness takes a store, a model and tools, and knows nothing of prompts or windows', async () => {
    const echo = createExecutable({ name: 'echo', kind: 'action', description: 'Echoes.', schema: z.object({}), execute: () => 'echoed' });
    const decide = asModel({ ...stateless, decide: async function* (ask) {
      return ask.iteration === 1 ? { kind: 'act', actions: [{ name: 'echo', input: {} }] } : { kind: 'finish', text: 'done' };
    } }, { id: 'rules:echo', name: 'echo' });
    const harness = await openHarness({ store: memoryStore(), model: decide, executables: [echo] });

    expectTypeOf<HarnessConfig>().not.toHaveProperty('promptConfig');
    expectTypeOf<HarnessConfig>().not.toHaveProperty('promptAssembler');
    expectTypeOf<HarnessConfig>().not.toHaveProperty('window');
    expect(await drain(harness.turn({ input: 'go' }))).toMatchObject({ outcome: 'success', text: 'done' });
    await harness.close();
  });

  test('a model is seeded from the turn\'s request alone, and no decision rides an entry it folds', () => {
    expectTypeOf<Parameters<Model['init']>[0]>().toEqualTypeOf<TurnOpening>();
    expectTypeOf<Parameters<Model['evolve']>[1]>().toEqualTypeOf<SpineEntry>();
    expectTypeOf<SpineEntry>().not.toHaveProperty('decision');
  });

  test('a Decision has no suspend: a model suspends only through a tool', () => {
    // @ts-expect-error `suspend` is not a kind of decision
    const suspend: Decision = { kind: 'suspend' };

    expect(String(suspend.kind)).toBe('suspend');
  });
});

describe('the notes a model may yield, by type', () => {
  const ref = { id: 'rules:note', name: 'note' };

  test('a decide yielding a UsageNote compiles', () => {
    const note: UsageNote = { type: 'usage', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } };
    const model = asModel({ ...stateless, decide: async function* () {
      yield note;

      return { kind: 'finish' } satisfies Decision;
    } }, ref);

    expectTypeOf(model).toExtend<Model>();
  });

  test('a decide yielding a terminal event still does not compile', () => {
    asModel({ ...stateless,
      // @ts-expect-error a model cannot speak its own outcome
      decide: async function* () {
        yield { type: 'execution.completed' };

        return { kind: 'finish' } satisfies Decision;
      } }, ref);
  });

  test('asProcess\'s body still rejects a usage note', () => {
    asProcess<unknown, string>(
      // @ts-expect-error only a model may report usage
      async function* () {
        yield { type: 'usage', usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } };

        return 'done';
      }, { id: 'p', kind: 'action', name: 'p' });
  });
});

describe('the hook inputs a model and afterTurn are handed, by type', () => {
  test('afterTurn\'s request is a TurnOpening: its input is read only after narrowing on kind', () => {
    function unnarrowed(context: AfterTurnContext): unknown {
      // @ts-expect-error a resume carries a payload, not an input
      return context.request.input;
    }

    function narrowed(context: AfterTurnContext): JsonValue | undefined {
      return context.request.kind === 'request' ? context.request.input : undefined;
    }

    expectTypeOf<AfterTurnContext['request']>().toEqualTypeOf<TurnOpening>();
    expectTypeOf(unnarrowed).returns.toBeUnknown();
    expectTypeOf(narrowed).returns.toEqualTypeOf<JsonValue | undefined>();
  });

  test('a ModelAsk literal without data does not compile', () => {
    // @ts-expect-error data is required, as guidance and context are
    const missing: ModelAsk<undefined> = { state: undefined, executables: [], listedExecutables: [], iteration: 1 };
    const given: ModelAsk<undefined> = { state: undefined, executables: [], listedExecutables: [], data: [], iteration: 1 };

    expectTypeOf(missing.data).toEqualTypeOf<readonly unknown[]>();
    expectTypeOf(given.data).toEqualTypeOf<readonly unknown[]>();
  });

  test('BeforeModelCallResult takes data of any element type', () => {
    const result: BeforeModelCallResult = { data: [1, 'two', null, { kind: 'memories', texts: ['aisle seats'] }] };

    expectTypeOf<NonNullable<BeforeModelCallResult['data']>>().toEqualTypeOf<readonly unknown[]>();
    expect(result.data).toHaveLength(4);
  });
});
