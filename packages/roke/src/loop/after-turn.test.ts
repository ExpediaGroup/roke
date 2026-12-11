import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import type { AfterTurnContext, OnConfig, RuntimeEvent, Model, SpineEntry, SteeringSource } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { createExecutable } from '../runtime/index.js';
import { messagesOf } from '../chat/index.js';
import { sqliteStore } from '../session/index.js';
import { currentLineage } from '../session/change-feed.fixtures.js';
import { openHarness } from '../harness/index.js';
import type { HarnessConfig } from '../harness/index.js';
import { drain, onTurnSave, scriptedModel } from './test-helpers.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';

async function harness(on: OnConfig | readonly OnConfig[], overrides: Partial<Omit<HarnessConfig, 'store'>> = {}, model: Model = scriptedModel(['hello'], [])) {
  return openHarness({
    store: sqliteStore({ dir: ':memory:' }),
    model,
    on,
    ...overrides,
  });
}

function afterTurnEvents(events: readonly RuntimeEvent[]): RuntimeEvent[] {
  return events.filter(function (event) { return event.producer.name === 'on:afterTurn'; });
}

function texts(messages: readonly Message[]): string[] {
  return messages.flatMap(function (message) {
    return message.content.flatMap(function (block) { return block.type === 'text' ? [block.text] : []; });
  });
}

const never = new Promise<void>(function () { });

const gate = createExecutable({
  name: 'gate',
  kind: 'action',
  description: 'Pauses for approval.',
  schema: z.object({}),
  suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'Approve?' }), approved: () => true },
  execute: async () => 'ran',
});

describe('afterTurn', () => {
  test('stream: the turn\'s events, then the afterTurn execution correlated to the turn, then the end', async () => {
    let seen: AfterTurnContext | undefined;
    let committed: readonly Message[] = [];
    const h = await harness({
      async afterTurn(context) {
        seen = context;
        committed = messagesOf((await h.log.inspect(context.sessionId))!.entries);
        context.emit({ type: 'execution.progress', executionId: context.executionId, timestamp: 1, producer: { id: 'x', kind: 'action', name: 'x' }, message: 'from the hook' });
      },
    });

    const events = await collect<RuntimeEvent>(h.turn({ input: 'hi', ownerId: 'u1', metadata: { tenant: 't' } }).events);
    const root = events.find(function (event) { return event.producer.kind === 'turn' && event.type === 'execution.started'; })!;
    const after = afterTurnEvents(events);
    const lastTurnIndex = events.findIndex(function (event) { return event.type === 'execution.completed' && event.executionId === root.executionId; });

    expect(after.map(function (event) { return event.type; })).toEqual(['execution.started', 'execution.completed']);
    expect(events.indexOf(after[0]!)).toBeGreaterThan(lastTurnIndex);
    expect(events.at(-1)).toBe(after[1]);
    expect(after[0]!.producer.parentExecutionId).toBe(root.executionId);
    expect(events.some(function (event) { return event.type === 'execution.progress' && event.message === 'from the hook'; })).toBe(true);
    expect(seen).toMatchObject({ ownerId: 'u1', metadata: { tenant: 't' }, result: { outcome: 'success', text: 'hello' } });
    expect(texts(messagesOf(seen!.spine))).toEqual(['hi', 'hello']);
    expect(texts(committed)).toEqual(['hi', 'hello']);
  });

  test('spine is this turn\'s exchange, not the whole session', async () => {
    const exchanges: string[][] = [];
    const h = await harness({ afterTurn(context) { exchanges.push(texts(messagesOf(context.spine))); } }, {}, scriptedModel(['one', 'two'], []));
    const first = await drain(h.turn({ input: 'a' }));
    await drain(h.turn({ input: 'b', sessionId: first.sessionId }));

    expect(exchanges).toEqual([['a', 'one'], ['b', 'two']]);
  });

  test('a turn that sends what the turn before it sent, and takes a steer of the same, is handed its own exchange from its own opening', async () => {
    const spines: (readonly SpineEntry[])[] = [];
    let armed = false;
    const steering: SteeringSource = {
      pending: () => armed,
      take() {
        armed = false;

        return [{ requestId: 'steer-1', input: 'same' }];
      },
    };
    const h = await harness({ afterTurn(context) { spines.push(context.spine); } }, {}, scriptedModel(['one', 'two'], []));
    const first = await drain(h.turn({ input: 'same' }));

    armed = true;
    await drain(h.turn({ input: 'same', sessionId: first.sessionId, steering }));

    const entries = (await h.log.inspect(first.sessionId))!.entries;

    expect(entries.map((entry) => [entry.kind, entry.input, entry.steer])).toEqual([
      ['opening', 'same', undefined],
      ['decision', undefined, undefined],
      ['opening', 'same', undefined],
      ['opening', 'same', true],
      ['decision', undefined, undefined],
    ]);
    expect(spines.map((spine) => spine.map((entry) => entry.id))).toEqual([entries.slice(0, 2).map((entry) => entry.id), entries.slice(2).map((entry) => entry.id)]);
  });

  test('run() resolves with the turn\'s result; a hook that throws is reported on on.eachEvent and leaves the result alone', async () => {
    const events: RuntimeEvent[] = [];
    const h = await harness([{ eachEvent(event) { events.push(event); } }, { afterTurn() { throw new Error('boom'); } }]);
    const result = await drain(h.turn({ input: 'hi' }));
    const after = afterTurnEvents(events);

    expect(result).toMatchObject({ outcome: 'success', text: 'hello' });
    expect(after.map(function (event) { return event.type; })).toEqual(['execution.started', 'execution.progress', 'execution.failed']);
    expect(after[1]).toMatchObject({ details: { hookPoint: 'afterTurn', code: 'HOOK_ERROR', reason: 'error' } });
    expect(after[2]).toMatchObject({ error: { code: 'HOOK_ERROR' } });
  });

  test('a hook that outlives hookTimeoutMs fails with HOOK_TIMEOUT, is signalled, and its late emit is dropped', async () => {
    let signal: AbortSignal | undefined;
    let emit: AfterTurnContext['emit'] | undefined;
    const h = await harness({
      async afterTurn(context) {
        signal = context.signal;
        emit = context.emit;
        await never;
      },
    }, { loopConfig: { hookTimeoutMs: 20 } });

    const events = await collect(h.turn({ input: 'hi' }).events);
    emit!({ type: 'execution.progress', executionId: 'late', timestamp: 1, producer: { id: 'x', kind: 'action', name: 'x' }, message: 'late' });

    expect(afterTurnEvents(events).at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'HOOK_TIMEOUT' } });
    expect(signal!.aborted).toBe(true);
    expect(events.some(function (event) { return event.type === 'execution.progress' && event.message === 'late'; })).toBe(false);
  });

  test('aborting the request signal cancels the hook', async () => {
    const controller = new AbortController();
    const h = await harness({
      async afterTurn(context) {
        controller.abort();
        await new Promise(function (resolve) { context.signal.addEventListener('abort', resolve); });
      },
    });

    const events = await collect(h.turn({ input: 'hi', signal: controller.signal }).events);

    expect(afterTurnEvents(events).at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'CANCELLED' } });
  });

  test('a fresh turn\'s request is the TurnOpening it was seeded with, and its requestId is the opening entry\'s', async () => {
    let seen: AfterTurnContext | undefined;
    const h = await harness({ afterTurn(context) { seen = context; } });
    await drain(h.turn({ input: 'hi', requestId: 'req-1', metadata: { tenant: 't' } }));

    expect(seen!.request).toEqual({ kind: 'request', input: 'hi', metadata: { tenant: 't' } });
    expect(seen!.spine[0]!.requestId).toBe('req-1');
  });

  test('a resume\'s request is the resume it was seeded with, its non-string payload as given', async () => {
    const requests: AfterTurnContext['request'][] = [];
    const h = await harness({ afterTurn(context) { requests.push(context.request); } }, { executables: [gate] }, scriptedModel([[{ name: 'gate', toolUseId: 't1', input: {} }], 'done'], []));
    const payload = { approve: true, by: 'ops' };
    const paused = await drain(h.turn({ input: 'go' }));
    await drain(h.resume(paused.sessionId, payload, { metadata: { tenant: 't' } }));

    expect(requests).toEqual([{ kind: 'resume', payload, metadata: { tenant: 't' } }]);
    expect(requests[0]!.kind === 'resume' && requests[0]!.payload).toBe(payload);
  });

  test('aborting a resume\'s own signal cancels the hook', async () => {
    const controller = new AbortController();
    const h = await harness({
      async afterTurn(context) {
        controller.abort();
        await new Promise(function (resolve) { context.signal.addEventListener('abort', resolve); });
      },
    }, { executables: [gate] }, scriptedModel([[{ name: 'gate', toolUseId: 't1', input: {} }], 'done'], []));
    const paused = await drain(h.turn({ input: 'go' }));
    const events = await collect(h.resume(paused.sessionId, 'yes', { signal: controller.signal }).events);

    expect(afterTurnEvents(events).at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'CANCELLED' } });
  });

  test('a paused turn does not run it', async () => {
    let calls = 0;
    const handoff = createExecutable({
      name: 'handoff',
      kind: 'action',
      description: 'Pause.',
      schema: z.object({}),
      suspend: { willSuspend: () => ({ mode: 'immediate' as const, value: 'wait' }), approved: () => true },
      execute: async () => 'done',
    });
    const h = await harness({ afterTurn() { calls += 1; } }, { executables: [handoff] }, scriptedModel([[{ name: 'handoff', toolUseId: 't1', input: {} }]], []));
    const result = await drain(h.turn({ input: 'go' }));
    const streamed = await collect(h.turn({ input: 'again', sessionId: result.sessionId }).events);

    expect(result.outcome).toBe('suspended');
    expect(calls).toBe(0);
    expect(afterTurnEvents(streamed)).toEqual([]);
  });

  test('a turn that ends in failure still runs it, with the outcome visible', async () => {
    const outcomes: string[] = [];
    const loops = [{ name: 'echo', toolUseId: 't', input: {} }];
    const echo = createExecutable({ name: 'echo', kind: 'action', description: 'Echo.', schema: z.object({}), execute: async () => 'ok' });
    const h = await harness({ afterTurn(context) { outcomes.push(context.result.outcome); } }, { executables: [echo], loopConfig: { budget: { maxIterations: 2, maxDurationMs: 60_000 } } }, scriptedModel([loops, loops, loops], []));
    await drain(h.turn({ input: 'go' }));

    expect(outcomes).toEqual(['failure']);
  });

  test('context.committed equals the slot and position session committed carried, and changes from one below it holds the turn\'s state record', async () => {
    let seen: AfterTurnContext | undefined;
    const h = await harness({ afterTurn(context) { seen = context; } });
    const events = await collect(h.turn({ input: 'hi', ownerId: 'u1' }).events);
    const committed = events.find(function (event) { return event.type === 'execution.progress' && event.message === 'session committed'; });

    expect(committed).toMatchObject({ details: { slot: seen!.committed.slot, position: seen!.committed.position } });
    expect(seen!.committed.lineage).toBe(await currentLineage(h.log.store, seen!.committed.slot));

    const page = await h.log.store.changes(seen!.committed.slot, { after: seen!.committed.position - 1, lineage: seen!.committed.lineage });
    const kinds = page.kind === 'changes' ? page.changes.flatMap((change) => (change.kind === 'records' ? change.records.map((record) => record.kind) : [])) : [];

    expect(kinds.at(-1)).toBe('state');
  });

  test('a failed save runs no afterTurn: the stream yields none and the result fails without calling it', async () => {
    let calls = 0;
    const h = await harness({ afterTurn() { calls += 1; } });
    onTurnSave(h.log, async function () {
      throw new Error('save exploded');
    });

    const streamed = await collect(h.turn({ input: 'hi', ownerId: 'u1' }).events);

    expect(streamed.at(-1)).toMatchObject({ type: 'execution.failed', error: { message: 'save exploded' } });
    expect(afterTurnEvents(streamed)).toEqual([]);
    expect((await drain(h.turn({ input: 'hi', ownerId: 'u1' }))).error?.message).toContain('save exploded');
    expect(calls).toBe(0);
  });

  test('a per-request afterTurn runs after the harness\'s', async () => {
    const order: string[] = [];
    const h = await harness({ afterTurn() { order.push('harness'); } });
    await drain(h.turn({ input: 'hi', on: { afterTurn() { order.push('request'); } } }));

    expect(order).toEqual(['harness', 'request']);
  });

  test('afterTurn does not leak earlier turns when compaction drops the current turn\'s opening', async () => {
    const seen: (readonly SpineEntry[])[] = [];
    const base = scriptedModel(['one', 'two'], []);
    let compacted = false;
    const model: typeof base = {
      ...base,
      async compact({ entries }) {
        const last = entries.at(-1);

        // On turn 2, drop turn 2's opening while leaving turn 1's entries in place.
        if (!compacted && last?.kind === 'opening' && last.input === 'turn-2') {
          compacted = true;

          return { drop: [last.id], reason: 'drop-opening' };
        }

        return undefined;
      },
    };
    const h = await harness({ afterTurn(context) { seen.push(context.spine); } }, {}, model);
    const first = await drain(h.turn({ input: 'turn-1' }));
    await drain(h.turn({ input: 'turn-2', sessionId: first.sessionId }));

    expect(seen).toHaveLength(2);
    expect(texts(messagesOf(seen[0]!))).toEqual(['turn-1', 'one']);
    expect(texts(messagesOf(seen[1]!))).toEqual(['two']);
  });

  test('afterTurn receives an empty spine when a turn fails with no surviving non-summary entries past heldSeq', async () => {
    const seen: (readonly SpineEntry[])[] = [];
    const base = scriptedModel(['one'], []);
    let compacted = false;
    const model: typeof base = {
      ...base,
      async compact({ entries }) {
        const last = entries.at(-1);

        // On turn 2, drop turn 2's opening and insert a summary, then let decide fail.
        if (!compacted && last?.kind === 'opening' && last.input === 'turn-2') {
          compacted = true;

          return {
            drop: [last.id],
            summary: { content: 'prior summary', coversThroughSeq: entries[1]!.seq },
            reason: 'drop-opening-and-summarize',
          };
        }

        return undefined;
      },
      decide(ask, ctx) {
        if (compacted) {
          throw new Error('model failed');
        }

        return base.decide(ask, ctx);
      },
    };
    const h = await harness({ afterTurn(context) { seen.push(context.spine); } }, {}, model);
    const first = await drain(h.turn({ input: 'turn-1' }));
    const second = await drain(h.turn({ input: 'turn-2', sessionId: first.sessionId }));

    expect(second.outcome).toBe('failure');
    expect(seen).toHaveLength(2);
    expect(texts(messagesOf(seen[0]!))).toEqual(['turn-1', 'one']);
    expect(seen[1]).toEqual([]);
  });
});
