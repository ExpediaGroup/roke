import { describe, expect, jest, test } from 'bun:test';
import { z } from 'zod';
import type { AfterModelCallOutcome, Answer, ExecutionProgressEvent, OnConfig, RuntimeEvent, SpineEntry, Model } from '../core/index.js';
import type { Message, ModelStreamEvent, StreamResult } from '../chat/index.js';
import { CoreErrors } from '../core/index.js';
import { createExecutable } from '../runtime/index.js';
import { memoryStore } from '../session/index.js';
import { openHarness } from '../harness/index.js';
import { chatContext } from '../chat/index.js';
import { assertOnConfigs, attempt, buildHookError, DEFAULT_HOOK_TIMEOUT_MS, ON_CONFIG_KEYS, runHook, withCounters } from './hook-runner.js';
import { LoopState } from '../runtime/index.js';
import { drain as drainTurn, scriptedModel, chatProcess } from './test-helpers.fixtures.js';
import type { ToolCall } from './test-helpers.fixtures.js';
import { collect, collectWithReturn } from '../runtime/stream/stream.fixtures.js';

const CALL: ToolCall = { name: 'send', toolUseId: 'tu-1', input: {} };
const ctx = { executionId: 'e1' };

function hookErrors(events: readonly RuntimeEvent[], hookPoint: string): Record<string, unknown>[] {
  return events.flatMap((event) => event.type === 'execution.progress' && event.message === 'hook error' && event.details?.hookPoint === hookPoint ? [event.details] : []);
}

function sendTool(ran: string[]) {
  return createExecutable({
    name: 'send',
    kind: 'action',
    description: 'Sends.',
    schema: z.object({}),
    execute: (_input, toolCtx) => {
      ran.push(toolCtx.actionId ?? '?');

      return 'sent';
    },
  });
}

async function harnessWith(on: OnConfig | readonly OnConfig[], options: { seen?: Message[][]; script?: Array<string | ToolCall[]>; tools?: ReturnType<typeof sendTool>[]; model?: Model } = {}) {
  return openHarness({
    store: memoryStore(),
    model: options.model ?? scriptedModel(options.script ?? ['done'], options.seen ?? []),
    executables: options.tools ?? [],
    on,
  });
}

describe('the hook runner', () => {
  test('a registration that hangs times out on its own bound and the next still runs', async () => {
    const hang: OnConfig = { name: 'slow', beforeModelCall: () => new Promise(() => { /* never settles */ }) };
    const fast: OnConfig = { beforeModelCall: () => ({ data: ['second ran'] }) };
    const { events, returned: value } = await collectWithReturn(runHook({ sources: [hang, fast], point: 'beforeModelCall', ctx, timeoutMs: 20, call: (hook) => hook({} as never) }));

    expect(value.map((outcome) => outcome.kind)).toEqual(['failed', 'ok']);
    expect(hookErrors(events, 'beforeModelCall')).toEqual([
      expect.objectContaining({ code: CoreErrors.HOOK_TIMEOUT.code, registration: 0, name: 'slow' }),
    ]);
  });

  test('a hook error names its registration by index when it has no name', async () => {
    const ok: OnConfig = { beforeModelCall: () => undefined };
    const broken: OnConfig = { beforeModelCall: () => { throw new Error('boom'); } };
    const { events } = await collectWithReturn(runHook({ sources: [ok, broken], point: 'beforeModelCall', ctx, call: (hook) => hook({} as never) }));
    const [error] = hookErrors(events, 'beforeModelCall');

    expect(error).toMatchObject({ code: CoreErrors.HOOK_ERROR.code, registration: 1 });
    expect(error).not.toHaveProperty('name');
  });

  test('a registration with no explicit bound gets the finite default', async () => {
    jest.useFakeTimers();

    try {
      const hang: OnConfig = { beforeModelCall: () => new Promise(() => { /* never settles */ }) };
      const run = collectWithReturn(runHook({ sources: hang, point: 'beforeModelCall', ctx, call: (hook) => hook({} as never) }));

      jest.advanceTimersByTime(DEFAULT_HOOK_TIMEOUT_MS);

      expect(hookErrors((await run).events, 'beforeModelCall')[0]).toMatchObject({ code: CoreErrors.HOOK_TIMEOUT.code });
    }
    finally {
      jest.useRealTimers();
    }
  });

  test('transient context from several registrations reaches the model in registration order', async () => {
    const seen: Message[][] = [];
    const say = (text: string): OnConfig => ({ beforeModelCall: () => ({ data: [chatContext([{ role: 'user', content: [{ type: 'text', text }] }])] }) });
    const harness = await harnessWith([say('first'), say('second')], { seen });

    await drainTurn(harness.turn({ input: 'go' }));

    const texts = seen[0]!.flatMap((message) => message.content.flatMap((block) => block.type === 'text' ? [block.text] : []));
    const order = ['first', 'second'].map((word) => texts.findIndex((text) => text.includes(word)));

    expect(order[0]).toBeGreaterThan(0);
    expect(order[1]).toBeGreaterThan(order[0]!);
  });

  test('tools hidden by any registration are hidden from the model', async () => {
    const offered: string[][] = [];
    const model: Model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
      offered.push((params.tools ?? []).map((tool) => tool.name));
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] }, stopReason: 'end_turn' };
    });
    const named = (name: string) => createExecutable({ name, kind: 'action', description: name, schema: z.object({}), execute: () => 'ok' });
    const harness = await openHarness({
      store: memoryStore(),
      model,
      executables: [named('a'), named('b'), named('c')],
      on: [
        { beforeExecutableSelection: (selection) => ({ executables: selection.executables.filter((tool) => tool.name !== 'a') }) },
        { beforeExecutableSelection: (selection) => ({ executables: selection.executables.filter((tool) => tool.name !== 'c') }) },
      ],
    });

    await drainTurn(harness.turn({ input: 'go' }));

    expect(offered[0]).toEqual(['b']);
  });

  test('a failing gate registration blocks the tool and the others still run', async () => {
    const ran: string[] = [];
    const audited: string[] = [];
    const harness = await harnessWith([
      { beforeActionExecution: () => { throw new Error('policy down'); } },
      { beforeActionExecution: () => { audited.push('second'); return { decision: 'allow', audit: { ok: true } }; } },
    ], { tools: [sendTool(ran)], script: [[CALL], 'done'] });

    const events = await collect(harness.turn({ input: 'go' }).events);

    expect(ran).toEqual([]);
    expect(audited).toEqual(['second']);
    expect(hookErrors(events, 'beforeActionExecution')[0]).toMatchObject({ code: CoreErrors.HOOK_ERROR.code, registration: 0 });
    expect(events.filter((event) => event.type === 'execution.progress' && event.message === 'gate audit')).toHaveLength(1);
  });

  test('audits from every registration are emitted, none overwritten', async () => {
    const harness = await harnessWith([
      { beforeActionExecution: () => ({ decision: 'allow', audit: { by: 'harness' } }) },
      { beforeActionExecution: () => ({ decision: 'allow', audit: { by: 'request' } }) },
    ], { tools: [sendTool([])], script: [[CALL], 'done'] });

    const events = await collect(harness.turn({ input: 'go' }).events);
    const audits = events.flatMap((event) => event.type === 'execution.progress' && event.message === 'gate audit' ? [event.details?.by] : []);

    expect(audits).toEqual(['harness', 'request']);
  });

  test('a failing afterActionExecution registration is reported and the others still observe the call', async () => {
    const observed: string[] = [];
    const harness = await harnessWith([
      { afterActionExecution: () => { throw new Error('audit sink down'); } },
      { afterActionExecution: (_ctx, outcome) => { observed.push(outcome.action.name); } },
    ], { tools: [sendTool([])], script: [[CALL], 'done'] });

    const events = await collect(harness.turn({ input: 'go' }).events);

    expect(observed).toEqual(['send']);
    expect(hookErrors(events, 'afterActionExecution')[0]).toMatchObject({ code: CoreErrors.HOOK_ERROR.code, registration: 0 });
  });

  test('a hook cannot append to the spine it is handed', async () => {
    const seen: Message[][] = [];
    const harness = await harnessWith({
      beforeModelCall: (hookCtx) => {
        (hookCtx.spine as SpineEntry[]).push(hookCtx.spine[0]!);
      },
    }, { seen });

    const run = harness.turn({ input: 'go' });
    const events = await collect(run.events);
    const { sessionId } = await run.result;

    expect(hookErrors(events, 'beforeModelCall')).toHaveLength(1);
    expect(seen[0]).toHaveLength(1);
    expect((await harness.log.inspect(sessionId))!.entries.map((entry) => entry.kind)).toEqual(['opening', 'decision']);
  });

  test('a hook cannot write through an entry', async () => {
    const seen: Message[][] = [];
    const harness = await harnessWith([
      { beforeModelCall: (hookCtx) => { (hookCtx.spine[0] as { kind: string }).kind = 'decision'; } },
      { beforeModelCall: (hookCtx) => { (hookCtx.spine[0] as { input: unknown }).input = 'smuggled'; } },
    ], { seen });

    const run = harness.turn({ input: 'go' });
    const events = await collect(run.events);
    const { sessionId } = await run.result;
    const [opening] = (await harness.log.inspect(sessionId))!.entries;

    expect(hookErrors(events, 'beforeModelCall').map((error) => error.registration)).toEqual([0, 1]);
    expect(seen[0]).toEqual([{ role: 'user', content: [{ type: 'text', text: 'go' }] }]);
    expect(opening).toMatchObject({ kind: 'opening', input: 'go' });
  });

  test('a throwing eachEvent registration does not stop the next from seeing the event', async () => {
    const seen: string[] = [];
    const harness = await harnessWith([
      { eachEvent: () => { throw new Error('sink down'); } },
      { eachEvent: (event) => { seen.push(event.type); } },
    ]);

    const events = await collect(harness.turn({ input: 'go' }).events);

    expect(seen).toContain('execution.completed');
    expect(hookErrors(events, 'eachEvent')[0]).toMatchObject({ registration: 0 });
  });

  test('every afterTurn registration runs, and a failure in one fails the execution after the rest', async () => {
    const ran: string[] = [];
    const harness = await harnessWith([
      { afterTurn: () => { ran.push('first'); throw new Error('index down'); } },
      { afterTurn: () => { ran.push('second'); } },
    ]);

    const events = await collect(harness.turn({ input: 'go' }).events);
    const afterTurn = events.filter((event) => event.producer.name === 'on:afterTurn');

    expect(ran).toEqual(['first', 'second']);
    expect(afterTurn.at(-1)?.type).toBe('execution.failed');
    expect(hookErrors(events, 'afterTurn')).toHaveLength(1);
  });
});

describe('on at resume', () => {
  test('a resume applies the hooks it is given', async () => {
    const ran: string[] = [];
    const seen: string[] = [];
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[CALL], 'done'], []),
      executables: [sendTool(ran)],
      approval: { approved: (payload) => payload === 'yes' ? { kind: 'allow' } : { kind: 'deny' } },
      on: { beforeActionExecution: () => ({ decision: 'approve', message: 'send?' }) },
    });
    const paused = await drainTurn(harness.turn({ input: 'go' }));

    await drainTurn(harness.resume(paused.sessionId, 'yes', { on: { beforeModelCall: () => { seen.push('resume hook'); } } }));

    expect(seen).toEqual(['resume hook']);
  });
});

function progressDetails(events: readonly RuntimeEvent[], message: string): Record<string, unknown>[] {
  return events.flatMap((event) => event.type === 'execution.progress' && event.message === message ? [event.details ?? {}] : []);
}

describe('the hook points', () => {
  test('beforeModelCall is told when it is the first call of the turn and when it is a resume', async () => {
    const calls: Array<{ first: boolean; resumed: boolean }> = [];
    const on: OnConfig = {
      beforeActionExecution: (_context, { action }) => action.name === 'send' ? { decision: 'approve', message: 'ok?' } : { decision: 'allow' },
      beforeModelCall: (context) => { calls.push({ first: context.firstCallOfTurn, resumed: context.resumed }); },
    };
    const read = createExecutable({ name: 'read', kind: 'action', description: 'Reads.', schema: z.object({}), execute: () => 'ok' });
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[CALL], [{ name: 'read', toolUseId: 'tu-2', input: {} }], 'done'], []),
      executables: [sendTool([]), read],
      approval: { approved: () => ({ kind: 'allow' }) },
      on,
    });

    const paused = await drainTurn(harness.turn({ input: 'go' }));
    await drainTurn(harness.resume(paused.sessionId, 'yes'));

    expect(calls).toEqual([{ first: true, resumed: false }, { first: true, resumed: true }, { first: false, resumed: true }]);
  });

  test('afterModelCall observes a failed call', async () => {
    const outcomes: AfterModelCallOutcome[] = [];
    const model: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      throw new Error('provider down');
    });
    const harness = await harnessWith({ afterModelCall: (_context, outcome) => { outcomes.push(outcome); } }, { model });

    await drainTurn(harness.turn({ input: 'go' }));

    expect(outcomes).toHaveLength(1);
    expect(outcomes[0]).toMatchObject({ kind: 'failed', error: { code: CoreErrors.UNHANDLED.code } });
  });

  test('afterModelCall sees the decision already on the spine', async () => {
    let last: SpineEntry | undefined;
    const harness = await harnessWith({ afterModelCall: (context) => { last = context.spine.at(-1); } });

    await drainTurn(harness.turn({ input: 'go' }));

    expect(last).toMatchObject({ kind: 'decision', op: 'finish', text: 'done' });
  });

  test('a hook sees the spine as entries of their kinds', async () => {
    const kinds: string[][] = [];
    const harness = await harnessWith({ afterModelCall: (context) => { kinds.push(context.spine.map((entry) => entry.kind)); } }, { tools: [sendTool([])], script: [[CALL], 'done'] });

    await drainTurn(harness.turn({ input: 'go' }));

    expect(kinds).toEqual([['opening', 'decision'], ['opening', 'decision', 'answer', 'decision']]);
  });

  test('every hook in a turn reads the same frozen entries, never a copy of them', async () => {
    const spines: Array<readonly SpineEntry[]> = [];
    let afterTurnOpening: SpineEntry | undefined;
    const harness = await harnessWith({
      beforeModelCall: (context) => { spines.push(context.spine); },
      beforeActionExecution: (context) => { spines.push(context.spine); return { decision: 'allow' }; },
      afterTurn: (context) => { afterTurnOpening = context.spine[0]; },
    }, { tools: [sendTool([])], script: [[CALL], 'done'] });

    await drainTurn(harness.turn({ input: 'go' }));

    expect(spines).toHaveLength(3);
    expect(spines[1]).toBe(spines[0]!);
    expect(spines[2]).toBe(spines[0]!);
    expect(afterTurnOpening).toBe(spines[0]![0]!);
    expect(Object.isFrozen(spines[0]![0])).toBe(true);
    expect((spines[0]![0]!.actions ?? []).every(Object.isFrozen)).toBe(true);
  });

  test('a tool hook is handed the action, and its outcome the action and the answer', async () => {
    const calls: unknown[] = [];
    const outcomes: unknown[] = [];
    const harness = await harnessWith({
      beforeActionExecution: (_context, info) => { calls.push(info.action); return { decision: 'allow' }; },
      afterActionExecution: (_context, outcome) => { outcomes.push({ action: outcome.action, answer: outcome.answer }); },
    }, { tools: [sendTool([])], script: [[CALL], 'done'] });

    await drainTurn(harness.turn({ input: 'go' }));

    const action = { id: 'tu-1', name: 'send', input: {} };

    expect(calls).toEqual([action]);
    expect(outcomes).toEqual([{ action, answer: { actionId: 'tu-1', status: 'success', output: 'sent' } }]);
  });

  test('a gate is handed a frozen copy of the recorded action, never the spine\'s own object', async () => {
    const handed: { action: unknown; recorded: unknown }[] = [];
    const harness = await harnessWith({
      beforeActionExecution: (context, info) => {
        handed.push({ action: info.action, recorded: context.spine.at(-1)!.actions![0] });
        return { decision: 'allow' };
      },
    }, { tools: [sendTool([])], script: [[CALL], 'done'] });

    await drainTurn(harness.turn({ input: 'go' }));

    expect(handed).toHaveLength(1);
    expect(handed[0]!.action).toEqual(handed[0]!.recorded);
    expect(handed[0]!.action).not.toBe(handed[0]!.recorded);
    expect(Object.isFrozen(handed[0]!.action)).toBe(true);
  });

  test('the approval is handed the paused action', async () => {
    const approvedWith: unknown[] = [];
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[CALL], 'done'], []),
      executables: [sendTool([])],
      approval: {
        approved: (payload, call) => { approvedWith.push(call); return payload === 'yes' ? { kind: 'allow' } : { kind: 'deny' }; },
        toInput: (_payload, calls) => { approvedWith.push(...calls); return undefined; },
      },
      on: { beforeActionExecution: () => ({ decision: 'approve', message: 'send?' }) },
    });
    const paused = await drainTurn(harness.turn({ input: 'go' }));

    await drainTurn(harness.resume(paused.sessionId, 'yes'));

    const action = { id: 'tu-1', name: 'send', input: {} };

    expect(approvedWith).toEqual([action, action]);
  });

  test('the strictest decision across registrations wins: deny over approve over allow', async () => {
    const ran: string[] = [];
    const gate = (decision: 'allow' | 'approve' | 'deny'): OnConfig => ({ beforeActionExecution: () => ({ decision }) });
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[CALL], 'done'], []),
      executables: [sendTool(ran)],
      approval: { approved: () => ({ kind: 'allow' }) },
      on: [gate('allow'), gate('approve'), gate('deny')],
    });

    const result = await drainTurn(harness.turn({ input: 'go' }));

    expect(result.outcome).toBe('success');
    expect(ran).toEqual([]);
  });

  test('a gate that answers with no decision denies the call', async () => {
    const ran: string[] = [];
    const harness = await harnessWith({ beforeActionExecution: (() => undefined) as unknown as NonNullable<OnConfig['beforeActionExecution']> }, { tools: [sendTool(ran)], script: [[CALL], 'done'] });

    const events = await collect(harness.turn({ input: 'go' }).events);

    expect(ran).toEqual([]);
    expect(events.some((event) => event.type === 'execution.failed' && event.producer.kind === 'action' && event.error.code === CoreErrors.HOOK_ERROR.code)).toBe(true);
  });

  test('data injected reports how many values each registration added, and nothing for one that added none', async () => {
    const hand = (count: number, name: string): OnConfig => ({ name, beforeModelCall: () => ({ data: Array.from({ length: count }, (_, i) => i) }) });
    const events = await collect((await harnessWith([hand(2, 'recall'), hand(0, 'quiet'), hand(1, 'date'), hand(3, 'values')])).turn({ input: 'go' }).events);

    expect(progressDetails(events, 'data injected')).toEqual([
      { registration: 0, name: 'recall', count: 2 },
      { registration: 2, name: 'date', count: 1 },
      { registration: 3, name: 'values', count: 3 },
    ]);
  });

  test('tools selected reports how many tools were shown and hidden', async () => {
    const named = (name: string) => createExecutable({ name, kind: 'action', description: name, schema: z.object({}), execute: () => 'ok' });
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel(['done'], []),
      executables: [named('a'), named('b'), named('c')],
      on: { beforeExecutableSelection: (selection) => ({ executables: selection.executables.filter((tool) => tool.name === 'b') }) },
    });

    const events = await collect(harness.turn({ input: 'go' }).events);

    expect(progressDetails(events, 'executables selected')).toEqual([{ shown: 1, hidden: 2 }]);
  });

  test('afterActionExecution sees the answer the loop recorded, after the bound', async () => {
    let seen: Answer | undefined;
    const big = createExecutable({ name: 'send', kind: 'action', description: 'Sends.', schema: z.object({}), execute: () => 'x'.repeat(500) });
    const harness = await openHarness({
      store: memoryStore(),
      model: scriptedModel([[CALL], 'done'], []),
      executables: [big],
      loopConfig: { maxOutputBytes: 50 },
      on: { afterActionExecution: (_context, outcome) => { seen = outcome.answer; } },
    });

    await drainTurn(harness.turn({ input: 'go' }));

    expect(seen).toEqual({ actionId: CALL.toolUseId, status: 'success', output: 'x'.repeat(50), cut: { kind: 'clipped', cap: 'result', bytes: 500, limit: 50 } });
    expect(Object.isFrozen(seen)).toBe(true);
  });
});

describe('withCounters', () => {
  test('reads the snapshot\'s counters, and copies its action log only when a hook reads it', () => {
    const state = new LoopState({ seen: 1 });
    state.addAction({ type: 'action_call', timestamp: 1, name: 'probe' });
    const snapshot = state.snapshot();
    const slices = { count: 0 };
    const counted = new Proxy(snapshot, {
      get(target, key) {
        if (key === 'actionLog') {
          slices.count += 1;
        }

        return Reflect.get(target, key);
      },
    });

    const ctx = withCounters({ executionId: 'e' }, counted);

    expect([ctx.executionId, ctx.iterations, ctx.sessionState]).toEqual(['e', 0, { seen: 1 }]);
    expect(slices.count).toBe(0);
    expect(ctx.actionLog.map((entry) => entry.name)).toEqual(['probe']);
    expect(slices.count).toBe(1);
  });
});

describe('assertOnConfigs', () => {
  function refusal(run: () => void): unknown {
    try {
      run();
      return undefined;
    }
    catch (error) {
      return error;
    }
  }

  test('a key OnConfig lacks is refused with VALIDATION_FAILED, naming its position and the key; a list entry by its index', () => {
    const stale = { beforeToolExecution: () => ({ decision: 'deny' as const }) } as OnConfig;

    expect(refusal(() => assertOnConfigs(stale, 'on'))).toMatchObject({ code: CoreErrors.VALIDATION_FAILED.code, details: { position: 'on', key: 'beforeToolExecution' } });
    expect(refusal(() => assertOnConfigs([{ name: 'audit' }, stale], 'on'))).toMatchObject({ code: CoreErrors.VALIDATION_FAILED.code, details: { position: 'on[1]', key: 'beforeToolExecution' } });
  });

  test('the refusal lists every key a registration takes', () => {
    const error = refusal(() => assertOnConfigs({ beforeToolExecution() { } } as OnConfig, 'on')) as Error;

    expect(error.message).toBe(`on.beforeToolExecution is not a hook; on takes ${Object.keys(ON_CONFIG_KEYS).join(', ')}`);
  });

  test('a key set to undefined is still a key', () => {
    expect(refusal(() => assertOnConfigs({ beforeToolExecution: undefined } as OnConfig, 'on'))).toMatchObject({ details: { key: 'beforeToolExecution' } });
  });

  test('every OnConfig key, and none at all, passes', () => {
    const every = Object.fromEntries(Object.keys(ON_CONFIG_KEYS).map((key) => [key, undefined])) as OnConfig;

    expect(refusal(() => assertOnConfigs([every, {}], 'on'))).toBeUndefined();
    expect(refusal(() => assertOnConfigs(undefined, 'on'))).toBeUndefined();
  });

  test('the key set is typed by OnConfig, so a hook added without a listing does not compile', () => {
    // @ts-expect-error a set for an OnConfig with one more hook lacks that hook
    const widened: { readonly [K in keyof (OnConfig & { beforeEverything?: () => void })]-?: true } = ON_CONFIG_KEYS;

    expect(Object.hasOwn(widened, 'beforeEverything')).toBe(false);
  });
});

describe('attempt', () => {
  test('no timeoutMs, no signal: runs the hook to completion', async () => {
    const result = await attempt(async () => 'ok', {});
    expect(result).toBe('ok');
  });

  test('no timeoutMs, with signal: races against the signal alone', async () => {
    const controller = new AbortController();
    controller.abort('CANCELLED');

    await expect(attempt(() => new Promise(() => { /* never resolves */ }), { signal: controller.signal }))
      .rejects.toMatchObject({ code: 'CANCELLED', kind: 'interrupted' });
  });

  test('timeoutMs set, hook resolves first: returns the hook value', async () => {
    const result = await attempt(async () => 'ok', { timeoutMs: 200 });
    expect(result).toBe('ok');
  });

  test('timeoutMs set, hook hangs: rejects with HOOK_TIMEOUT', async () => {
    await expect(attempt(() => new Promise(() => { /* never resolves */ }), { timeoutMs: 10 }))
      .rejects.toMatchObject({ code: CoreErrors.HOOK_TIMEOUT.code, kind: 'interrupted' });
  }, 2_000);

  test('timeoutMs set, parent aborts before the timer fires: rejects with the parent\'s own reason', async () => {
    const controller = new AbortController();
    setTimeout(() => controller.abort('CANCELLED'), 5);

    await expect(attempt(() => new Promise(() => { /* never resolves */ }), { timeoutMs: 10_000, signal: controller.signal }))
      .rejects.toMatchObject({ code: 'CANCELLED', kind: 'interrupted' });
  }, 2_000);

  test('the hook\'s own throw propagates unchanged, not swallowed or wrapped', async () => {
    const boom = new Error('hook boom');
    await expect(attempt(() => Promise.reject(boom), { timeoutMs: 200 })).rejects.toBe(boom);
  });
});

describe('buildHookError', () => {
  const hookCtx = { executionId: 'test-exec' };

  test('a plain thrown Error fails closed as HOOK_ERROR, reason "error"', () => {
    const hookError = buildHookError(hookCtx, 'beforeActionExecution', new Error('boom'));

    expect(hookError.code).toBe(CoreErrors.HOOK_ERROR.code);
    expect(hookError.message).toBe('boom');
    expect(hookError.event).toMatchObject({ details: expect.objectContaining({
      hookPoint: 'beforeActionExecution',
      code: CoreErrors.HOOK_ERROR.code,
      reason: 'error',
      error: 'boom',
    }) });
  });

  test('this call\'s own attempt() timeout classifies as HOOK_TIMEOUT, reason "timeout"', () => {
    const hookError = buildHookError(hookCtx, 'beforeActionExecution', CoreErrors.HOOK_TIMEOUT.create('hook timed out'));

    expect(hookError.code).toBe(CoreErrors.HOOK_TIMEOUT.code);
    expect(hookError.event).toMatchObject({ details: expect.objectContaining({ code: CoreErrors.HOOK_TIMEOUT.code, reason: 'timeout' }) });
  });

  test('a parent cancel classifies via the interrupted error\'s own code, not HOOK_ERROR', () => {
    const hookError = buildHookError(hookCtx, 'beforeActionExecution', CoreErrors.CANCELLED.create('caller cancelled'));

    expect(hookError.code).toBe('CANCELLED');
    expect(hookError.event).toMatchObject({ details: expect.objectContaining({ code: 'CANCELLED', reason: 'cancelled' }) });
  });

  test('a thrown value that merely equals an abort code is the hook\'s own failure, not a cancel', () => {
    const hookError = buildHookError(hookCtx, 'beforeActionExecution', 'CANCELLED');

    expect(hookError.code).toBe(CoreErrors.HOOK_ERROR.code);
  });

  test('a hook that throws a non-interrupted RokeError fails closed as HOOK_ERROR', () => {
    const hookError = buildHookError(hookCtx, 'beforeActionExecution', CoreErrors.POLICY_DENIED.create('nope'));

    expect(hookError.code).toBe(CoreErrors.HOOK_ERROR.code);
  });

  test('the event is an execution.progress event', () => {
    const event: ExecutionProgressEvent = buildHookError(hookCtx, 'beforeActionExecution', new Error('boom')).event;

    expect(event.type).toBe('execution.progress');
    expect(event.message).toBe('hook error');
  });

  test('extraDetails merge onto the event', () => {
    const hookError = buildHookError(hookCtx, 'afterActionExecution', new Error('boom'), { extraDetails: { degraded: true } });

    expect(hookError.event).toMatchObject({ details: expect.objectContaining({ degraded: true }) });
  });
});
