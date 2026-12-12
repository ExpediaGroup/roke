import { describe, expect, jest, spyOn, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import type { TurnResult, Decision, ExecutionContext, JsonObject, JsonValue, OnConfig, RequestRecord, RuntimeEvent, SpineEntry, Model, TurnOpening } from '../core/index.js';
import type { Message, ModelStreamEvent, StreamResult } from '../chat/index.js';
import { CoreErrors, isRequestNotice, isTerminalEvent } from '../core/index.js';
import { asModel, createExecutable } from '../runtime/index.js';
import { openHarness } from '../harness/index.js';
import type { HarnessConfig, Harness } from '../harness/index.js';
import { DirectoryBlobs, MemoryBlobs, SessionLog, sqliteStore, memoryStore } from '../session/index.js';
import type { AdmitResult, Blobs, RequestAdmission, SlotEvent, SlotImageResult, SqliteStore } from '../session/index.js';
import { currentHead, currentLineage } from '../session/change-feed.fixtures.js';
import { leasingStore } from '../session/leasing-store.fixtures.js';
import { countingStore } from '../session/counting-store.fixtures.js';
import { createResultFold, createTurnAnswer } from '../loop/index.js';
import { chatModel, validateMessageStructure, messagesOf } from '../chat/index.js';
import type { ChatCompactionOptions, WindowAsk, WindowPolicy } from '../chat/index.js';
import { SYSTEM, playProvider } from '../chat/chat.fixtures.js';
import { RECOVERY_MESSAGE } from '../loop/recovery.js';
import { keepRecent } from '../chat/compaction.fixtures.js';
import { collect } from '../runtime/stream/stream.fixtures.js';
import { drain, gate, userTexts, messagesIn, writeInterruptedTurn, chatProcess, onTurnSave, toolResultsIn, until, untilStreaming } from '../loop/test-helpers.fixtures.js';
import { createHost } from './host.js';
import type { CreateHostOptions, Host, HostPolicy, HostStore, Turn } from './host.js';
import type { HostEvent } from './channel.js';
import { foldRequestView, seedRequestView } from './request-status.js';
import type { RequestStatus, RequestView, RequestViewChange } from './request-status.js';

interface ToolCall {
  name: string;
  toolUseId: string;
  input: Record<string, unknown>;
}

interface Call {
  messages: readonly Message[];
  startedAt: number;
  endedAt: number;
}

interface ModelOptions {
  reply?: (messages: readonly Message[], call: number) => string | ToolCall[];
  tokens?: number;
  tokenMs?: number;
  throwOnCall?: boolean;
  /** Set, the model is the chat composition over the scripted provider: it asks for and extracts JSON, and windows the spine. */
  chat?: { window?: WindowPolicy; compaction?: ChatCompactionOptions };
}

/** The kernel's per-scope finalizer budget: how long the harness's root waits for a turn that would not stop. */
const FINALIZER_BUDGET_MS = 1_000;

function sleep(ms: number): Promise<void> {
  return new Promise(function (resolve) { setTimeout(resolve, ms); });
}

/** A model that streams a scripted answer one token at a time and records every call it saw. */
function createModel(options: ModelOptions = {}): { model: Model; calls: Call[]; concurrent: { now: number; max: number } } {
  const calls: Call[] = [];
  const concurrent = { now: 0, max: 0 };
  const tokens = options.tokens ?? 4;
  const tokenMs = options.tokenMs ?? 5;
  let count = 0;

  async function* play(params: { messages: readonly Message[]; ctx: ExecutionContext }): AsyncGenerator<ModelStreamEvent, StreamResult> {
    const call: Call = { messages: structuredClone(params.messages), startedAt: performance.now(), endedAt: 0 };
    calls.push(call);
    concurrent.now += 1;
    concurrent.max = Math.max(concurrent.max, concurrent.now);

    try {
      if (options.throwOnCall) {
        throw new Error('model exploded');
      }

      const reply = options.reply?.(params.messages, count++) ?? 'ok';

      if (typeof reply !== 'string') {
        for (const toolCall of reply) {
          yield { type: 'content_block_start', contentType: 'tool_use', name: toolCall.name, toolUseId: toolCall.toolUseId };
          yield { type: 'tool_use_input_delta', input: JSON.stringify(toolCall.input) };
          yield { type: 'content_block_stop' };
        }

        yield { type: 'message_stop', stopReason: 'tool_use' };

        return { message: { role: 'assistant', content: reply.map(function (toolCall) { return { type: 'tool_use' as const, ...toolCall }; }) }, stopReason: 'tool_use' };
      }

      yield { type: 'content_block_start', contentType: 'text' };

      for (let i = 0; i < tokens; ++i) {
        if (params.ctx.signal?.aborted) {
          throw params.ctx.signal.reason;
        }

        yield { type: 'text_delta', text: i === 0 ? reply : ` ${reply}` };
        await sleep(tokenMs);
      }

      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: Array.from({ length: tokens }, function () { return reply; }).join(' ') }] }, stopReason: 'end_turn' };
    }
    finally {
      concurrent.now -= 1;
      call.endedAt = performance.now();
    }
  }

  const model: Model = options.chat ? chatModel({ provider: playProvider(play), system: SYSTEM, window: options.chat.window, compaction: options.chat.compaction }) : chatProcess(play);

  return { model, calls, concurrent };
}


type HostConfig = Omit<HarnessConfig, 'store'>;

function config(model: Model, overrides: Partial<HostConfig> = {}): HostConfig {
  return {
    model,
    loopConfig: { budget: { maxIterations: 6, maxDurationMs: 10_000 } },
    ...overrides,
  };
}

interface Served<S extends HostStore = SqliteStore> {
  readonly host: Host<S>;
  readonly log: SessionLog<S>;
  readonly harness: Harness<S>;
}

type ServeOptions = Omit<CreateHostOptions, 'harness'> & { readonly closeTimeoutMs?: number; readonly maxResidentSessions?: number };

/** A harness over `store` and a host serving it; `closeTimeoutMs` and `maxResidentSessions` are the harness's. */
async function serve<S extends HostStore>(store: S, hostConfig: HostConfig, options: ServeOptions = {}): Promise<Served<S>> {
  const { closeTimeoutMs, maxResidentSessions, ...hostOptions } = options;
  const harness = await openHarness({ store, closeTimeoutMs, maxResidentSessions, ...hostConfig });

  return { host: createHost({ harness, ...hostOptions }), log: harness.log, harness };
}

function setup(model: Model, policy?: Partial<HostPolicy>, overrides?: Partial<HostConfig>): Promise<Served> {
  return serve(sqliteStore({ dir: ':memory:' }), config(model, overrides), { policy });
}

function terminals(events: readonly HostEvent[]): HostEvent[] {
  return events.filter(function (event) { return isTerminalEvent(event) && event.producer.kind === 'turn'; });
}

/** What a consumer that folds the stream would read as the turn's result. */
function foldedResult(events: readonly HostEvent[]): TurnResult {
  const fold = createResultFold();

  for (const event of events) {
    fold.observe(event);
  }

  return fold.result('folded', { iterations: 0, elapsedMs: 0, actionLog: [] }).result;
}

/** What a retry of a settled request hands back: the result as stored, which keeps no action log. */
function asSettled(result: TurnResult): TurnResult {
  return { ...result, metadata: { ...result.metadata, actionLog: [] } };
}

function progressDetail(event: HostEvent | undefined, key: string): number {
  const value = event?.type === 'execution.progress' ? event.details?.[key] : undefined;

  return typeof value === 'number' ? value : Number.NaN;
}

/** Every request record in the slot's feed, in commit order. */
async function requestRecords(log: SessionLog<SqliteStore>, slot = 0): Promise<RequestRecord[]> {
  const page = await log.store.changes(slot, { after: 0, limit: 1000 });

  if (page.kind !== 'changes') {
    return [];
  }

  return page.changes.flatMap(function (change) {
    return change.kind === 'records' ? change.records.filter(function (record): record is RequestRecord { return record.kind === 'request'; }) : [];
  });
}

/** The ops of the request records, as `op:requestId`, a halt as `halt:action`. */
async function requestOps(log: SessionLog<SqliteStore>, slot = 0): Promise<string[]> {
  return (await requestRecords(log, slot)).map(function (record) { return record.op === 'halt' ? `halt:${record.action}` : `${record.op}:${record.requestId}`; });
}

/** What a process that died after admitting left in the log. */
function owe<S extends HostStore>(log: SessionLog<S>, sessionId: string, requestId: string, message: string, extra: Partial<RequestAdmission> = {}): Promise<AdmitResult> {
  return log.admit(sessionId, { requestId, input: { kind: 'input', input: message }, ...extra });
}

/** The first host notice with `message` on the session's channel, listening from now. */
function notice(host: Host, sessionId: string, message: string): Promise<HostEvent | undefined> {
  return (async function () {
    for await (const event of host.subscribe(sessionId)) {
      if (event.type === 'execution.progress' && event.producer.kind === 'host' && event.message === message) {
        return event;
      }
    }

    return undefined;
  })();
}

type Notice = { message: string; details: Record<string, unknown> };

/** Every host notice on the session's channel from now, as it arrives. */
function notices(host: Host, sessionId: string): Notice[] {
  const seen: Notice[] = [];

  void (async function () {
    for await (const event of host.subscribe(sessionId)) {
      if (event.type === 'execution.progress' && event.producer.kind === 'host') {
        seen.push({ message: event.message, details: (event.details ?? {}) as Record<string, unknown> });
      }
    }
  })();

  return seen;
}

function noticed(seen: readonly Notice[], message: string): Record<string, unknown>[] {
  return seen.filter(function (entry) { return entry.message === message; }).map(function (entry) { return entry.details; });
}

interface StatusFollow {
  readonly view: RequestView;
  /** Every change the fold reported, one entry per changed id, with the status right after. */
  readonly changes: (readonly [string, RequestStatus | undefined])[];
  /** Each event folded, by message for progress, with the answer. */
  readonly folds: { readonly event: HostEvent; readonly change: RequestViewChange }[];
  /** Detaches and waits for the fold to end; rejects if any event asked for a reseed. */
  stop(): Promise<void>;
}

/** The session's channel from now, folded into a view seeded from the log as the README does; a reseed fails the follow. */
async function followStatus<S extends HostStore>(host: Host<S>, log: SessionLog<S>, sessionId: string): Promise<StatusFollow> {
  const events = host.subscribe(sessionId)[Symbol.asyncIterator]();
  const view = seedRequestView(await log.requests(sessionId));
  const changes: (readonly [string, RequestStatus | undefined])[] = [];
  const folds: { event: HostEvent; change: RequestViewChange }[] = [];
  const ended = (async function () {
    for (let next = await events.next(); !next.done; next = await events.next()) {
      const change = foldRequestView(view, next.value);
      folds.push({ event: next.value, change });

      if (change.kind === 'reseed') {
        throw new Error(`reseed asked on ${next.value.type === 'execution.progress' ? next.value.message : next.value.type}`);
      }

      if (change.kind === 'changed') {
        for (const requestId of change.requestIds) {
          changes.push([requestId, view.get(requestId)]);
        }
      }
    }
  })();

  return {
    view,
    changes,
    folds,
    async stop() {
      await events.return?.();
      await ended;
    },
  };
}

function changesOf(follow: StatusFollow, requestId: string): (RequestStatus | undefined)[] {
  return follow.changes.filter(function ([id]) { return id === requestId; }).map(function ([, status]) { return status; });
}

function sortedView(view: RequestView): [string, RequestStatus][] {
  return [...view].sort(function ([a], [b]) { return a < b ? -1 : a > b ? 1 : 0; });
}

const needsHuman = createExecutable({
  name: 'needs_human',
  kind: 'action',
  description: 'Hand off.',
  schema: z.object({ reason: z.string() }),
  suspend: {
    willSuspend() {
      return { mode: 'defer' as const, value: 'Waiting for a human' };
    },
  },
  execute: async function () { return 'handed off'; },
});

describe('host mailbox', () => {
  test('turns on one session run serially; turns on different sessions overlap', async () => {
    const { model, calls } = createModel({ tokenMs: 10 });
    const { host } = await setup(model);
    const a = await host.create({ ownerId: 'u1' });
    const b = await host.create({ ownerId: 'u2' });

    const [a1, a2, b1] = [host.send(a, { input: 'a1' }), host.send(a, { input: 'a2' }), host.send(b, { input: 'b1' })];
    await Promise.all([a1.result, a2.result, b1.result]);

    const byMessage = new Map(calls.map(function (call) { return [userTexts(call.messages).at(-1), call]; }));
    const [ca1, ca2, cb1] = [byMessage.get('a1')!, byMessage.get('a2')!, byMessage.get('b1')!];

    expect(ca2.startedAt).toBeGreaterThanOrEqual(ca1.endedAt);
    expect(cb1.startedAt).toBeLessThan(ca1.endedAt);
    await host.close();
  });

  test('a send that repeats a requestId shares the queued turn, and a retry of a settled request returns the stored result on its own lifecycle and runs nothing', async () => {
    const { model, calls } = createModel({ tokenMs: 10 });
    const { host, log } = await setup(model);
    const sessionId = await host.create({ ownerId: 'u1' });

    const first = host.send(sessionId, { input: 'pay the invoice', requestId: 'req-1' });
    const retry = host.send(sessionId, { input: 'pay the invoice', requestId: 'req-1' });
    const [firstResult, retryResult] = await Promise.all([first.result, retry.result]);
    const retryEvents = await collect(retry.events);
    const headBefore = await currentHead(log.store);
    const late = host.send(sessionId, { input: 'pay the invoice', requestId: 'req-1' });
    const lateEvents = await collect(late.events);
    const session = (await log.get(sessionId))!;

    expect(retryResult).toBe(firstResult);
    expect(await retry.admitted).toEqual({ kind: 'repeated', requestId: 'req-1' });
    expect(retryEvents).toEqual([]);
    expect(await late.admitted).toEqual({ kind: 'repeated', requestId: 'req-1' });
    expect(await late.result).toEqual(asSettled(firstResult));
    expect(lateEvents.map(function (event) { return event.type === 'execution.progress' ? event.message : event.type; })).toEqual(['execution.started', 'request settled earlier', 'execution.completed']);
    expect(lateEvents[1]).toMatchObject({ details: { requestId: 'req-1', attempt: 1, outcome: 'success' } });
    expect(lateEvents.map(function (event) { return event.rootExecutionId; })).toEqual(lateEvents.map(function () { return lateEvents[0]!.executionId; }));
    const lateCompleted = lateEvents[2];
    expect(lateCompleted?.type === 'execution.completed' && lateCompleted.result).toEqual(asSettled(firstResult));
    expect(calls).toHaveLength(1);
    expect(await currentHead(log.store)).toBe(headBefore);
    expect(userTexts(messagesOf(session.spine))).toEqual(['pay the invoice']);
    await host.close();
  });

  test('events stream before the result settles', async () => {
    const { model } = createModel({ tokens: 6, tokenMs: 15 });
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const turn = host.send(id, { input: 'hi' });
    let settled = false;
    turn.result.then(function () { settled = true; });
    let settledAtFirstToken: boolean | undefined;

    for await (const event of turn.events) {
      if (event.type === 'execution.partial' && settledAtFirstToken === undefined) {
        settledAtFirstToken = settled;
      }
    }

    expect(settledAtFirstToken).toBe(false);
    expect((await turn.result).outcome).toBe('success');
    await host.close();
  });

  test('a turn\'s result is the pipeline\'s: the same counters run() reports, not a fold of the events', async () => {
    const options: ModelOptions = {
      reply(_messages, call) {
        return call === 0 ? [{ name: 'probe', toolUseId: 'tu-1', input: {} }] : 'done';
      },
    };
    const probe = createExecutable({ name: 'probe', kind: 'action', description: 'Probes.', schema: z.object({}), execute: async function () { return 'probed'; } });
    const { host } = await setup(createModel(options).model, undefined, { executables: [probe] });
    const id = await host.create({ ownerId: 'u' });

    const result = await host.send(id, { input: 'hi' }).result;
    const harness = await openHarness({ store: memoryStore(), ...config(createModel(options).model, { executables: [probe] }) });
    const direct = await drain(harness.turn({ input: 'hi', ownerId: 'u' }));
    await harness.close();

    expect(result.metadata.iterations).toBe(2);
    expect(result.metadata.iterations).toBe(direct.metadata.iterations);
    expect(result.metadata.actionLog.filter(function (entry) { return entry.type === 'action_call'; }).map(function (entry) { return entry.name; })).toEqual(['probe']);
    expect(result.metadata.tokenUsage).toBeDefined();
    await host.close();
  });

  test('a turn runs the hooks it is sent with', async () => {
    const { host } = await setup(createModel().model);
    const id = await host.create({ ownerId: 'u' });
    const seen: string[] = [];

    await host.send(id, { input: 'hi', on: { beforeModelCall: function () { seen.push('turn hook'); } } }).result;
    await host.send(id, { input: 'again' }).result;

    expect(seen).toEqual(['turn hook']);
    await host.close();
  });

  test('a subscription spans turns', async () => {
    const { model } = createModel();
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const seen: HostEvent[] = [];
    const subscription = (async function () {
      for await (const event of host.subscribe(id)) {
        seen.push(event);

        if (terminals(seen).length === 2) {
          break;
        }
      }
    })();

    await host.send(id, { input: 'one' }).result;
    await host.send(id, { input: 'two' }).result;
    await subscription;

    expect(terminals(seen)).toHaveLength(2);
    expect(seen.map(function (event) { return event.seq; })).toEqual([...seen].map(function (event) { return event.seq; }).sort(function (x, y) { return x - y; }));
    await host.close();
  });

  test('maxReplayEvents applies at creation and reconfigures existing sessions immediately', async () => {
    const { host } = await setup(createModel().model, { maxReplayEvents: 2 });
    const id = await host.create({ ownerId: 'u' });
    const events = await collect(host.send(id, { input: 'hello' }).events);
    const head = events.at(-1)!.seq;

    async function firstAfter(after: number) {
      const iterator = host.subscribe(id, { after })[Symbol.asyncIterator]();
      const first = await iterator.next();
      await iterator.return?.();

      return first.value;
    }

    expect(await firstAfter(head - 2)).toMatchObject({ seq: head - 1 });
    expect(await firstAfter(head - 3)).toMatchObject({ message: 'ring reset' });
    host.configure({ maxReplayEvents: 0 });
    expect(await firstAfter(head - 1)).toMatchObject({ message: 'ring reset' });

    const next = await collect(host.send(id, { input: 'again' }).events);
    expect(terminals(next)).toHaveLength(1);
    expect(await firstAfter(next.at(-1)!.seq - 1)).toMatchObject({ message: 'ring reset' });
    await host.close();
  });

  test('reconnecting with `after` replays the gap exactly once, then continues live', async () => {
    const { model } = createModel();
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const first = await collect(host.send(id, { input: 'one' }).events);
    const cutoff = first[Math.floor(first.length / 2)]!.seq;
    const expectedReplay = first.filter(function (event) { return event.seq > cutoff; }).map(function (event) { return event.seq; });

    const seen: HostEvent[] = [];
    const subscription = (async function () {
      for await (const event of host.subscribe(id, { after: cutoff })) {
        seen.push(event);

        if (terminals(seen).length === 2) {
          break;
        }
      }
    })();

    await host.send(id, { input: 'two' }).result;
    await subscription;

    const seqs = seen.map(function (event) { return event.seq; });
    expect(seqs.slice(0, expectedReplay.length)).toEqual(expectedReplay);
    expect(new Set(seqs).size).toBe(seqs.length);
    expect(seqs.at(-1)).toBeGreaterThan(first.at(-1)!.seq);
    await host.close();
  });

  test('a listener that falls behind is told what it missed and the turn still completes', async () => {
    const { model } = createModel({ tokens: 1500, tokenMs: 0 });
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const turn = host.send(id, { input: 'flood' });
    const result = await turn.result;
    const events = await collect(turn.events);
    const notices = events.filter(function (event) { return event.type === 'execution.progress' && event.message === 'events dropped'; });

    expect(result.outcome).toBe('success');
    expect(notices).toHaveLength(1);
    const dropped = progressDetail(notices[0], 'dropped');
    expect(dropped).toBeGreaterThan(0);
    expect(events.length + dropped).toBeGreaterThan(1500);
    await host.close();
  });

  test('an unknown session fails with SESSION_NOT_FOUND and one closed lifecycle', async () => {
    const { model, calls } = createModel();
    const { host } = await setup(model);
    const turn = host.send('nope', { input: 'hi' });
    const events = await collect(turn.events);
    const result = await turn.result;

    expect(events.map(function (event) { return event.type; })).toEqual(['execution.started', 'execution.failed']);
    expect(events[1]).toMatchObject({ error: { code: 'SESSION_NOT_FOUND', details: { sessionId: 'nope' } } });
    expect(result.outcome).toBe('failure');
    expect(result.terminationReason).toContain('nope');
    expect(calls).toHaveLength(0);
    expect(host.stats().resident).toBe(0);
    await host.close();
  });

  test('a full mailbox refuses with MAILBOX_FULL, writes nothing, and tells subscribers', async () => {
    const { model } = createModel({ tokens: 20, tokenMs: 10 });
    const { host, log } = await setup(model, { mailboxDepth: 2 });
    const id = await host.create({ ownerId: 'u' });
    const signals: HostEvent[] = [];
    const subscription = (async function () {
      for await (const event of host.subscribe(id)) {
        if (event.producer.kind === 'host' && event.type === 'execution.progress' && event.message === 'mailbox rejected') {
          signals.push(event);
          break;
        }
      }
    })();

    const running = host.send(id, { input: 'one' });
    await untilStreaming(running.events);
    const accepted = [running, host.send(id, { input: 'two' }), host.send(id, { input: 'three' })];
    const refused = host.send(id, { input: 'four', requestId: 'req-four' });
    const refusedEvents = await collect(refused.events);

    expect(await refused.admitted).toMatchObject({ kind: 'refused', requestId: 'req-four', error: { code: 'MAILBOX_FULL' } });
    expect((await refused.result).outcome).toBe('failure');
    expect((await refused.result).stopReason).toBeUndefined();
    expect(refusedEvents.at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'MAILBOX_FULL' } });
    expect(refusedEvents.map(function (event) { return event.rootExecutionId; })).toEqual([refusedEvents[0]!.executionId, refusedEvents[0]!.executionId]);
    await subscription;
    expect(signals).toHaveLength(1);
    expect((await Promise.all(accepted.map(function (turn) { return turn.result; }))).map(function (r) { return r.outcome; })).toEqual(['success', 'success', 'success']);
    expect((await requestRecords(log)).filter(function (record) { return record.op !== 'halt' && record.requestId === 'req-four'; })).toEqual([]);
    await host.close();
  });

  test('an idle actor whose turn ran a sub-agent is evicted with no cursor left resident, the branch\'s included', async () => {
    const child = await openHarness({ store: memoryStore(), ...config(createModel().model) });
    const research = child.asExecutable({ name: 'research', description: 'Delegates.', schema: z.object({ query: z.string() }) });
    const { model } = createModel({ reply: function (_messages, call) { return call === 0 ? [{ name: 'research', toolUseId: 'tu-1', input: { query: 'q' } }] : 'done'; } });
    const { host, log } = await setup(model, { idleMs: 30 }, { executables: [research] });
    const id = await host.create({ ownerId: 'u' });
    const evicted = (async function () {
      for await (const event of host.subscribe(id)) {
        if (event.type === 'execution.progress' && event.message === 'actor evicted') {
          break;
        }
      }
    })();

    expect((await host.send(id, { input: 'go' }).result).outcome).toBe('success');
    await evicted;

    expect(await log.branches(id)).toHaveLength(1);
    expect(log.residentCursors).toBe(0);
    await host.close();
  });

  test('maxInFlight caps concurrent model calls across sessions', async () => {
    const { model, concurrent } = createModel({ tokenMs: 10 });
    const { host } = await setup(model, { maxInFlight: 2 });
    const ids = await Promise.all(Array.from({ length: 6 }, function (_, i) { return host.create({ ownerId: `u${i}` }); }));
    const results = await Promise.all(ids.map(function (id) { return host.send(id, { input: 'go' }).result; }));

    expect(results.every(function (r) { return r.outcome === 'success'; })).toBe(true);
    expect(concurrent.max).toBe(2);
    expect(host.stats()).toEqual({ resident: 6, inFlight: 0, queued: 0 });
    await host.close();
  });

  test('an idle actor is evicted and the next send continues the conversation from the log', async () => {
    const { model, calls } = createModel();
    const { host, log } = await setup(model, { idleMs: 30 });
    const id = await host.create({ ownerId: 'u' });
    const seen: HostEvent[] = [];
    const subscription = (async function () {
      for await (const event of host.subscribe(id)) {
        seen.push(event);

        if (event.type === 'execution.progress' && event.message === 'actor evicted') {
          break;
        }
      }
    })();

    await host.send(id, { input: 'my name is Ada' }).result;
    await subscription;

    expect(host.stats().resident).toBe(0);
    expect(log.residentCursors).toBe(0);

    const result = await host.send(id, { input: 'what is my name?' }).result;
    expect(result.outcome).toBe('success');
    expect(userTexts(calls.at(-1)!.messages)).toEqual(['my name is Ada', 'what is my name?']);
    expect(host.stats().resident).toBe(1);
    await host.close();
  });

  test('stop aborts the in-flight turn and cancels the queued ones', async () => {
    const { model, calls } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'long' });
    const waiting = host.send(id, { input: 'next' });

    for await (const event of running.events) {
      if (event.type === 'execution.partial') {
        break;
      }
    }

    await host.stop(id, { reason: 'operator' });
    const [first, second] = await Promise.all([running.result, waiting.result]);
    const waitingEvents = await collect(waiting.events);

    expect(first.outcome).toBe('failure');
    expect(first.terminationReason?.toLowerCase()).toContain('cancelled');
    expect(second.outcome).toBe('failure');
    expect(waitingEvents.map(function (event) { return event.type; })).toEqual(['execution.started', 'execution.failed']);
    expect(waitingEvents[1]).toMatchObject({ error: { code: 'CANCELLED' } });
    expect(calls).toHaveLength(1);
    expect(host.stats().resident).toBe(0);
    expect(await log.get(id)).toBeDefined();
    await host.close();
  });

  test('a log that throws while learning the owner refuses the turn without rejecting, and the session stays usable', async () => {
    const { model, calls } = createModel();
    const { host, log } = await setup(model);
    const { session: { sessionId } } = await log.create('default', 'u');
    const ownerOf = log.ownerOf.bind(log);
    let throwOnce = true;
    log.ownerOf = async function (id: string) {
      if (throwOnce) {
        throwOnce = false;
        throw new Error('object store unreachable');
      }

      return ownerOf(id);
    };

    const turn = host.send(sessionId, { input: 'hi' });
    const events = await collect(turn.events);
    const result = await turn.result;

    expect(events.map(function (event) { return event.type; })).toEqual(['execution.started', 'execution.failed']);
    expect(events[1]).toMatchObject({ error: { message: expect.stringContaining('object store unreachable') } });
    expect(result.outcome).toBe('failure');
    expect(host.stats()).toEqual({ resident: 0, inFlight: 0, queued: 0 });

    expect((await host.send(sessionId, { input: 'again' }).result).outcome).toBe('success');
    expect(calls).toHaveLength(1);
    await host.close();
  });

  test('stop followed at once by send runs one turn at a time, and the new turn completes on the same session', async () => {
    const { model, calls, concurrent } = createModel({ tokens: 50, tokenMs: 5 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    await host.send(id, { input: 'zero' }).result;
    const running = host.send(id, { input: 'first' });

    for await (const event of running.events) {
      if (event.type === 'execution.partial') {
        break;
      }
    }

    const stopping = host.stop(id, { reason: 'operator' });
    const next = host.send(id, { input: 'second' });
    const [first, second] = await Promise.all([running.result, next.result]);
    await stopping;

    expect(first.outcome).toBe('failure');
    expect(second.outcome).toBe('success');
    expect(concurrent.max).toBe(1);
    expect(calls).toHaveLength(3);
    expect(userTexts(calls[2]!.messages)).toEqual(['zero', 'first', 'second']);
    expect(messagesOf((await log.inspect(id))!.entries).map(function (message) { return message.role; })).toEqual(['user', 'assistant', 'user', 'user', 'assistant']);
    expect(host.stats()).toEqual({ resident: 1, inFlight: 0, queued: 0 });
    await host.close();
  });

  test('a listener that falls behind still sees the root lifecycle: one start, one terminal, one notice', async () => {
    const { model } = createModel({ tokens: 1500, tokenMs: 0 });
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const turn = host.send(id, { input: 'flood' });
    const result = await turn.result;
    const events = await collect(turn.events);
    const notices = events.filter(function (event) { return event.type === 'execution.progress' && event.message === 'events dropped'; });
    const starts = events.filter(function (event) { return event.type === 'execution.started' && event.producer.kind === 'turn'; });

    expect(result.outcome).toBe('success');
    expect(starts).toHaveLength(1);
    expect(terminals(events)).toHaveLength(1);
    expect(events.at(-1)!.type).toBe('execution.completed');
    expect(notices).toHaveLength(1);
    await host.close();
  });

  test('a model call\'s start through the host carries the summary, not the transcript', async () => {
    const { model } = createModel();
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const events = await collect(host.send(id, { input: 'hi' }).events);
    const modelStart = events.find(function (event) { return event.type === 'execution.started' && event.producer.kind === 'model'; });

    expect(modelStart).toMatchObject({ input: { kind: 'summary', entryCount: 1 } });
    expect(JSON.stringify(modelStart)).not.toContain('"messages"');
    await host.close();
  });

  test('subscribing with an `after` the ring cannot replay from gets one `ring reset` before live events', async () => {
    const { model } = createModel();
    const { host } = await setup(model, { idleMs: 30 });
    const id = await host.create({ ownerId: 'u' });
    const first = await collect(host.send(id, { input: 'one' }).events);
    const lastSeq = first.at(-1)!.seq;
    await sleep(80);
    expect(host.stats().resident).toBe(0);

    const seen: HostEvent[] = [];
    const subscription = (async function () {
      for await (const event of host.subscribe(id, { after: lastSeq })) {
        seen.push(event);

        if (terminals(seen).length === 1) {
          break;
        }
      }
    })();

    await host.send(id, { input: 'two' }).result;
    await subscription;

    // The recreated channel counts on from the old one's head, the `actor evicted` notice one past the turn's last event.
    expect(seen[0]).toMatchObject({ type: 'execution.progress', message: 'ring reset', details: { from: lastSeq + 1, after: lastSeq } });
    expect(seen.filter(function (event) { return event.type === 'execution.progress' && event.message === 'ring reset'; })).toHaveLength(1);
    expect(seen[1]!.seq).toBe(lastSeq + 2);
    await host.close();
  });

  test('subscribing mid-turn with an `after` ahead of a recreated channel\'s head, as one from a restart or another worker is, gets one `ring reset` before live events', async () => {
    const held = gate();
    let holding = false;
    const hold = createExecutable({
      name: 'hold',
      kind: 'action',
      description: 'Waits until the test lets it finish.',
      schema: z.object({}),
      execute: async function () {
        holding = true;
        await held.opened;

        return 'held';
      },
    });
    const model = createModel({
      reply(_messages, call) {
        return call === 1 ? [{ name: 'hold', toolUseId: 'tu-hold', input: {} }] : 'ok';
      },
    }).model;
    const { host } = await setup(model, { idleMs: 30 }, { executables: [hold] });
    const id = await host.create({ ownerId: 'u' });
    const first = await collect(host.send(id, { input: 'one' }).events);
    const lastSeq = first.at(-1)!.seq;
    await sleep(80);
    expect(host.stats().resident).toBe(0);

    // A cursor from this process sits below the recreated channel's base; one this host never issued can sit above its head.
    const ahead = lastSeq + 1000;
    const second = host.send(id, { input: 'two' });
    const opening = await second.events[Symbol.asyncIterator]().next();
    expect(opening.value).toMatchObject({ seq: lastSeq + 2 });
    await until(function () { return holding; });

    const seen: HostEvent[] = [];
    const subscription = (async function () {
      for await (const event of host.subscribe(id, { after: ahead })) {
        seen.push(event);

        if (terminals(seen).length === 1) {
          break;
        }
      }
    })();

    held.open();
    await second.result;
    await subscription;

    expect(seen[0]).toMatchObject({ type: 'execution.progress', message: 'ring reset', details: { after: ahead } });
    const from = Number((seen[0] as Extract<HostEvent, { type: 'execution.progress' }>).details?.from);
    expect(from).toBeLessThan(ahead);
    expect(seen.filter(function (event) { return event.type === 'execution.progress' && event.message === 'ring reset'; })).toHaveLength(1);
    expect(seen[1]!.seq).toBe(from + 1);
    await host.close();
  });

  /** Turn one is a plain reply; turn two runs a `noop` round, then holds in `hold` until `held` opens, so its head passes turn one's. */
  function heldSecondTurn() {
    const held = gate();
    let holding = false;
    const noop = createExecutable({
      name: 'noop',
      kind: 'action',
      description: 'Returns at once.',
      schema: z.object({}),
      execute: async function () {
        return 'noop';
      },
    });
    const hold = createExecutable({
      name: 'hold',
      kind: 'action',
      description: 'Waits until the test lets it finish.',
      schema: z.object({}),
      execute: async function () {
        holding = true;
        await held.opened;

        return 'held';
      },
    });
    const model = createModel({
      reply(_messages, call) {
        if (call === 1) {
          return [{ name: 'noop', toolUseId: 'tu-noop', input: {} }];
        }

        if (call === 2) {
          return [{ name: 'hold', toolUseId: 'tu-hold', input: {} }];
        }

        return 'ok';
      },
    }).model;

    return { held, isHolding: function () { return holding; }, model, tools: [noop, hold] };
  }

  function isRingReset(event: HostEvent): boolean {
    return event.type === 'execution.progress' && event.message === 'ring reset';
  }

  /** Subscribes with `after` and collects through one turn's end. */
  function subscribeThroughTurn(host: Host, sessionId: string, after: number): { seen: HostEvent[]; done: Promise<void> } {
    const seen: HostEvent[] = [];
    const done = (async function () {
      for await (const event of host.subscribe(sessionId, { after })) {
        seen.push(event);

        if (terminals(seen).length === 1) {
          break;
        }
      }
    })();

    return { seen, done };
  }

  test('a resubscriber after a sub-agent\'s tool call tells the root\'s answer from the sub-agent\'s by the events\' root execution id', async () => {
    const lookup = createExecutable({ name: 'lookup', kind: 'action', description: 'Looks up.', schema: z.object({}), execute: async function () { return 'found'; } });
    const { model: childModel } = createModel({ reply: function (_messages, call) { return call === 0 ? [{ name: 'lookup', toolUseId: 'tu-lookup', input: {} }] : 'child'; } });
    const child = await openHarness({ store: memoryStore(), ...config(childModel, { executables: [lookup] }) });
    const research = child.asExecutable({ name: 'research', description: 'Delegates.', schema: z.object({ query: z.string() }) });
    const { model } = createModel({ reply: function (_messages, call) { return call === 0 ? [{ name: 'research', toolUseId: 'tu-1', input: { query: 'q' } }] : 'root'; } });
    const { host } = await setup(model, undefined, { executables: [research] });
    const id = await host.create({ ownerId: 'u' });
    const turn = host.send(id, { input: 'go' });
    const sent = await collect(turn.events);
    const started = sent.find(function (event) { return event.type === 'execution.progress' && event.message === 'request started'; });
    const rootId = started?.type === 'execution.progress' ? started.details?.executionId : undefined;
    const after = sent.find(function (event) { return event.type === 'execution.completed' && event.producer.name === 'lookup'; })!.seq;

    const resumed: HostEvent[] = [];

    for await (const event of host.subscribe(id, { after })) {
      resumed.push(event);

      if (isTerminalEvent(event) && event.executionId === rootId) {
        break;
      }
    }

    const partials = resumed.filter(function (event) { return event.type === 'execution.partial'; });
    const answer = createTurnAnswer(resumed[0]!.rootExecutionId);
    const owned = resumed.map(function (event) { return answer.observe(event); });
    const answered = owned.map(function (observed) { return observed.delta?.kind === 'text' ? observed.delta.value : ''; }).join('');

    function isRootOwn(event: HostEvent): boolean {
      return event.executionId === event.rootExecutionId || event.producer.parentExecutionId === event.rootExecutionId;
    }

    expect(typeof rootId).toBe('string');
    expect(resumed.every(function (event) { return event.rootExecutionId === rootId; })).toBe(true);
    expect(partials.filter(isRootOwn).map(function (event) { return event.value; }).join('')).toBe('root root root root');
    expect(partials.filter(function (event) { return !isRootOwn(event); }).map(function (event) { return event.value; }).join('')).toBe('child child child child');
    expect(resumed.some(function (event, i) { return event.producer.name === 'child' && owned[i]!.owned; })).toBe(false);
    expect(answered).toBe((await turn.result).text);
    expect(answered).toBe('root root root root');
    await host.close();
    await child.close();
  });

  test('subscribing mid-turn with a cursor from an evicted channel, below the recreated channel\'s head, gets one `ring reset` before live events', async () => {
    const { held, isHolding, model, tools } = heldSecondTurn();
    const { host } = await setup(model, { idleMs: 30 }, { executables: tools });
    const id = await host.create({ ownerId: 'u' });
    const first = await collect(host.send(id, { input: 'one' }).events);
    const lastSeq = first.at(-1)!.seq;
    await sleep(80);
    expect(host.stats().resident).toBe(0);

    const second = host.send(id, { input: 'two' });
    const turnTwo = collect(second.events);
    await until(isHolding);

    const subscriber = subscribeThroughTurn(host, id, lastSeq);
    held.open();
    await second.result;
    await subscriber.done;
    const turnTwoEvents = await turnTwo;

    // Turn two had passed the old cursor before the subscribe: a count that restarted would replay its tail as if it followed turn one.
    expect(turnTwoEvents.filter(function (event) { return event.producer.name === 'hold' && event.type === 'execution.started'; })[0]!.seq).toBeGreaterThan(lastSeq);
    expect(subscriber.seen[0]).toMatchObject({ type: 'execution.progress', message: 'ring reset', details: { after: lastSeq } });
    expect(subscriber.seen.filter(isRingReset)).toHaveLength(1);
    await host.close();
  });

  test('after an eviction, a cursor at the `actor evicted` notice replays the next turn whole with no reset, and one inside the old channel gets one `ring reset`', async () => {
    const { held, isHolding, model, tools } = heldSecondTurn();
    const { host } = await setup(model, { idleMs: 30 }, { executables: tools });
    const id = await host.create({ ownerId: 'u' });
    const watched: HostEvent[] = [];
    const watching = (async function () {
      for await (const event of host.subscribe(id)) {
        watched.push(event);

        if (event.type === 'execution.progress' && event.message === 'actor evicted') {
          break;
        }
      }
    })();
    const first = await collect(host.send(id, { input: 'one' }).events);
    await watching;
    const evictedSeq = watched.at(-1)!.seq;
    const insideOld = first[1]!.seq;
    expect(host.stats().resident).toBe(0);

    const second = host.send(id, { input: 'two' });
    const turnTwo = collect(second.events);
    await until(isHolding);

    const caughtUp = subscribeThroughTurn(host, id, evictedSeq);
    const behind = subscribeThroughTurn(host, id, insideOld);
    held.open();
    await second.result;
    await Promise.all([caughtUp.done, behind.done]);
    const turnTwoSeqs = (await turnTwo).map(function (event) { return event.seq; });

    expect(caughtUp.seen.filter(isRingReset)).toHaveLength(0);
    expect(caughtUp.seen.map(function (event) { return event.seq; })).toEqual(turnTwoSeqs);
    expect(turnTwoSeqs[0]).toBe(evictedSeq + 1);
    expect(behind.seen[0]).toMatchObject({ type: 'execution.progress', message: 'ring reset', details: { after: insideOld } });
    expect(behind.seen.filter(isRingReset)).toHaveLength(1);
    await host.close();
  });

  test('the host serves whoever holds the id: a send for another user runs as the stored owner, and a subscription names no caller', async () => {
    const seen: string[] = [];
    const probe = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Records the user it runs as.',
      schema: z.object({}),
      execute: async function (_input, ctx) {
        seen.push(`tool:${ctx.ownerId}`);

        return 'probed';
      },
    });
    const model = createModel({
      reply(messages, call) {
        const answered = messages.at(-1)?.content.some(function (block) { return block.type === 'tool_result'; }) ?? false;

        return answered ? 'done' : [{ name: 'probe', toolUseId: `tu-${call}`, input: {} }];
      },
    }).model;
    const { host } = await setup(model, undefined, { executables: [probe], on: { afterTurn(context) { seen.push(`afterTurn:${context.ownerId}`); } } });
    const id = await host.create({ ownerId: 'ada' });
    const subscribed = collectUntilTurnTerminal(host.subscribe(id));
    const turn = host.send(id, { input: 'hi', metadata: { principal: 'bob' } });

    expect(await turn.admitted).toMatchObject({ kind: 'admitted' });
    expect((await turn.result).outcome).toBe('success');
    expect((await subscribed).at(-1)).toMatchObject({ type: 'execution.completed', producer: { kind: 'turn' } });
    expect(seen).toEqual(['tool:ada', 'afterTurn:ada']);
    await host.close();

    async function collectUntilTurnTerminal(events: AsyncIterable<HostEvent>): Promise<HostEvent[]> {
      const collected: HostEvent[] = [];

      for await (const event of events) {
        collected.push(event);

        if (isTerminalEvent(event) && event.producer.kind === 'turn') {
          break;
        }
      }

      return collected;
    }
  });

  test('a channel refuses subscribers past its cap with one notice', async () => {
    const { model } = createModel();
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const iterators = Array.from({ length: 256 }, function () { return host.subscribe(id)[Symbol.asyncIterator](); });
    const refused = await collect(host.subscribe(id));

    expect(refused.map(function (event) { return event.type === 'execution.progress' ? event.message : event.type; })).toEqual(['subscription refused']);
    await Promise.all(iterators.map(function (iterator) { return iterator.return?.(); }));
    await host.close();
  });

  test('subscribers that leave before their first pull give their places back', async () => {
    const { model } = createModel();
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const left = Array.from({ length: 256 }, function () { return host.subscribe(id)[Symbol.asyncIterator](); });
    await Promise.all(left.map(function (iterator) { return iterator.return?.(); }));

    const iterator = host.subscribe(id)[Symbol.asyncIterator]();
    await host.send(id, { input: 'hi' }).result;
    const { value } = await iterator.next();

    expect(value?.sessionId).toBe(id);
    expect(value).not.toMatchObject({ message: 'subscription refused' });
    await iterator.return?.();
    await host.close();
  });

  test('subscriptions made before a send each see the turn\'s one start and one end', async () => {
    const { model } = createModel({ tokens: 20 });
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'ada' });
    const first = host.subscribe(id)[Symbol.asyncIterator]();
    const second = host.subscribe(id)[Symbol.asyncIterator]();
    const turn = host.send(id, { input: 'hi' });
    const seen = await untilTerminal(first);
    const executionId = seen[0]!.executionId;

    expect(seen.map(function (event) { return [event.type, event.executionId]; })).toEqual([['execution.started', executionId], ['execution.completed', executionId]]);
    expect((await untilTerminal(second)).map(function (event) { return [event.type, event.executionId]; })).toEqual([['execution.started', executionId], ['execution.completed', executionId]]);
    expect((await turn.result).outcome).toBe('success');
    await host.close();

    async function untilTerminal(iterator: AsyncIterator<HostEvent>): Promise<HostEvent[]> {
      const lifecycle: HostEvent[] = [];

      for (let next = await iterator.next(); !next.done; next = await iterator.next()) {
        if (next.value.producer.kind === 'turn' && (next.value.type === 'execution.started' || isTerminalEvent(next.value))) {
          lifecycle.push(next.value);
        }

        if (isTerminalEvent(next.value) && next.value.producer.kind === 'turn') {
          await iterator.return?.();
          break;
        }
      }

      return lifecycle;
    }
  });

  test('a subscription to a session the log does not hold is one SESSION_NOT_FOUND refusal, and ends', async () => {
    const { host } = await setup(createModel().model);

    expect(await collect(host.subscribe('never-created'))).toEqual([expect.objectContaining({ message: 'subscription refused', details: { reason: 'session unreadable', code: 'SESSION_NOT_FOUND' }, seq: 0 })]);
    expect(host.stats().resident).toBe(0);
    await host.close();
  });

  test('a subscription whose session read fails is one refusal carrying the read\'s code', async () => {
    const { host, log } = await setup(createModel().model);
    const { session: { sessionId } } = await log.create('default', 'ada');
    log.evict(sessionId);
    log.ownerOf = async function () {
      throw new Error('object store unreachable');
    };

    expect(await collect(host.subscribe(sessionId))).toEqual([expect.objectContaining({ message: 'subscription refused', details: { reason: 'session unreadable', code: 'UNHANDLED' }, seq: 0 })]);
    await host.close();
  });

  test('subscribers that leave before or during the session check yield nothing and give their places back', async () => {
    const { model } = createModel();
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'ada' });
    const before = Array.from({ length: 128 }, function () { return host.subscribe(id)[Symbol.asyncIterator](); });
    const during = Array.from({ length: 128 }, function () { return host.subscribe(id)[Symbol.asyncIterator](); });
    const returned = await Promise.all(before.map(function (iterator) { return iterator.return?.(); }));
    const pulls = during.map(function (iterator) { return iterator.next(); });
    await Promise.all(during.map(function (iterator) { return iterator.return?.(); }));

    expect(returned.every(function (result) { return result?.done === true; })).toBe(true);
    expect(await Promise.all(pulls)).toEqual(during.map(function () { return { done: true, value: undefined }; }));
    expect(await Promise.all(before.map(function (iterator) { return iterator.next(); }))).toEqual(before.map(function () { return { done: true, value: undefined }; }));

    const iterator = host.subscribe(id)[Symbol.asyncIterator]();
    await host.send(id, { input: 'hi' }).result;
    const { value } = await iterator.next();

    expect(value?.sessionId).toBe(id);
    expect(value).not.toMatchObject({ message: 'subscription refused' });
    await iterator.return?.();
    await host.close();
  });

  test('a throwing harness closes the lifecycle once with a failed result', async () => {
    const { model } = createModel();
    const { host } = await setup(model, undefined, { sessionStateSchema: z.object({ required: z.string() }) });
    const id = await host.create({ ownerId: 'u' });
    const signals: string[] = [];
    const subscription = (async function () {
      for await (const event of host.subscribe(id)) {
        if (event.producer.kind === 'host' && event.type === 'execution.progress') {
          signals.push(event.message);

          if (event.message === 'defect caught') {
            break;
          }
        }
      }
    })();

    const turn = host.send(id, { input: 'hi' });
    const events = await collect(turn.events);
    const result = await turn.result;

    const lifecycle = events.filter(function (event) { return event.producer.kind === 'turn'; });
    expect(lifecycle.map(function (event) { return event.type; })).toEqual(['execution.started', 'execution.failed']);
    expect(lifecycle[1]).toMatchObject({ error: { kind: 'defect', message: expect.stringContaining('sessionStateSchema validation failed on restore') } });
    expect(result.outcome).toBe('failure');
    await subscription;
    expect(signals).toContain('defect caught');
    await host.close();
  });

  test('a throwing model yields exactly one terminal event and a failed result', async () => {
    const { model } = createModel({ throwOnCall: true });
    const { host } = await setup(model, undefined, { loopConfig: { budget: { maxIterations: 3, maxDurationMs: 10_000 }, retry: { maxRetries: 0 } } });
    const id = await host.create({ ownerId: 'u' });
    const turn = host.send(id, { input: 'hi' });
    const events = await collect(turn.events);
    const result = await turn.result;

    expect(terminals(events)).toHaveLength(1);
    expect(result.outcome).toBe('failure');
    await host.close();
  });

  test('a send with `resume` continues a paused session', async () => {
    const { model, calls } = createModel({
      reply(_messages, call) {
        return call === 0 ? [{ name: 'needs_human', toolUseId: 'tu-1', input: { reason: 'approval' } }] : 'resumed';
      },
    });
    const { host } = await setup(model, undefined, { executables: [needsHuman] });
    const id = await host.create({ ownerId: 'u' });

    const paused = await host.send(id, { input: 'do the thing' }).result;
    expect(paused.outcome).toBe('suspended');

    const resumed: TurnResult = await host.send(id, { resume: 'approved by Ada' }).result;
    expect(resumed.outcome).toBe('success');
    expect(resumed.text).toContain('resumed');
    expect(JSON.stringify(calls.at(-1)!.messages)).toContain('approved by Ada');
    await host.close();
  });

  test('after a crash mid-tool, the next send answers the unknown call as interrupted and the turn completes', async () => {
    const { model, calls } = createModel();
    const ran: string[] = [];
    const probe = createExecutable({ name: 'probe', kind: 'action', description: 'Probes.', schema: z.object({}), execute: async function () { ran.push('probe'); return 'probed'; } });
    const { host, log } = await setup(model, undefined, { executables: [probe] });
    const { session: { sessionId } } = await log.create('default', 'u');
    await writeInterruptedTurn(log, sessionId, { calls: [{ name: 'probe', toolUseId: 'tu-1', input: {} }], intent: ['tu-1'] });

    const turn = host.send(sessionId, { input: 'still there?' });
    const events = await collect(turn.events);
    const result = await turn.result;

    expect(result.outcome).toBe('success');
    expect(ran).toEqual([]);
    expect(events.find(function (event) { return event.type === 'execution.progress' && event.message === RECOVERY_MESSAGE; })).toMatchObject({ details: { recovered: { ran: [], interrupted: ['tu-1'] } } });
    expect(terminals(events)).toHaveLength(1);

    const seen = calls.at(-1)!.messages;
    const lastResult = seen.flatMap(function (message) { return message.content.filter(function (block) { return block.type === 'tool_result'; }); }).at(-1)!;
    expect(lastResult).toMatchObject({ toolUseId: 'tu-1', status: 'error' });
    expect(lastResult.content).toEqual([{ type: 'text', text: expect.stringContaining('Action "probe" was interrupted') }]);
    expect(userTexts(seen)).toEqual(['go', 'still there?']);
    expect((await log.inspect(sessionId))!.actionExecution).toEqual({ kind: 'idle' });
    await host.close();
  });

  test('after a crash before an idempotent tool started, the next send runs it once and continues', async () => {
    const { model, calls } = createModel();
    const ran: string[] = [];
    const probe = createExecutable({ name: 'probe', kind: 'action', description: 'Probes.', schema: z.object({}), idempotent: true, execute: async function () { ran.push('probe'); return 'probed'; } });
    const { host, log } = await setup(model, undefined, { executables: [probe] });
    const { session: { sessionId } } = await log.create('default', 'u');
    await writeInterruptedTurn(log, sessionId, { calls: [{ name: 'probe', toolUseId: 'tu-1', input: {} }] });

    const turn = host.send(sessionId, { input: 'still there?' });
    const events = await collect(turn.events);

    expect((await turn.result).outcome).toBe('success');
    expect(ran).toEqual(['probe']);
    expect(events.find(function (event) { return event.type === 'execution.progress' && event.message === RECOVERY_MESSAGE; })).toMatchObject({ details: { recovered: { ran: ['tu-1'], interrupted: [] } } });
    expect(events.some(function (event) { return event.type === 'execution.completed' && event.producer.kind === 'action' && event.producer.name === 'probe'; })).toBe(true);
    expect(JSON.stringify(calls.at(-1)!.messages)).toContain('probed');
    await host.close();
  });

  test('close images every slot to blobs, and a host on another node restores the slot and continues the conversation', async () => {
    const root = mkdtempSync(join(tmpdir(), 'host-blobs-'));
    const blobs = new DirectoryBlobs(join(root, 'blobs'));
    const dir = join(root, 'node-a');
    const { model, calls } = createModel();

    const { host: hostA } = await serve(sqliteStore({ dir, slots: 4, blobs }), config(model));
    const id = await hostA.create({ ownerId: 'u' });
    expect((await hostA.send(id, { input: 'remember the word pelican' }).result).outcome).toBe('success');
    await hostA.close();
    rmSync(dir, { recursive: true, force: true });

    const { host: hostB } = await serve(sqliteStore({ dir, slots: 4, blobs }), config(model));
    const turn = hostB.send(id, { input: 'what was the word?' });

    expect((await turn.result).outcome).toBe('success');
    expect(userTexts(calls.at(-1)!.messages)).toEqual(['remember the word pelican', 'what was the word?']);
    expect(calls.at(-1)!.messages.map(function (message) { return message.role; })).toEqual(['user', 'assistant', 'user']);
    await hostB.close();
    rmSync(root, { recursive: true, force: true });
  });

  test('a slot event reaches every open channel on its slot and no other', async () => {
    const root = mkdtempSync(join(tmpdir(), 'host-slot-events-'));
    // Of two slots, `u2` hashes to slot 0 and `u1` to slot 1.
    const { model } = createModel();
    const { host, log } = await serve(sqliteStore({ dir: root, slots: 2, blobs: new MemoryBlobs() }), config(model));
    const ids = [await host.create({ ownerId: 'u2' }), await host.create({ ownerId: 'u2' }), await host.create({ ownerId: 'u1' })];
    const iterators = ids.map(function (id) { return host.subscribe(id)[Symbol.asyncIterator](); });

    const first = await log.store.imageSlot(0);
    const second = await log.store.imageSlot(1);
    const heard = await Promise.all(iterators.map(async function (iterator) {
      const { value } = await iterator.next();
      await iterator.return?.();

      return value;
    }));

    expect(heard.map(function (event) { return event?.details; })).toEqual([{ slot: 0, key: first }, { slot: 0, key: first }, { slot: 1, key: second }]);
    expect(heard.every(function (event) { return event?.type === 'execution.progress' && event.message === 'slot imaged'; })).toBe(true);
    await host.close();
    rmSync(root, { recursive: true, force: true });
  });

  test('a feed row the read cannot parse publishes slot change unreadable to the slot\'s channels', async () => {
    const root = mkdtempSync(join(tmpdir(), 'host-unreadable-'));
    const { model } = createModel();
    const { host, log } = await serve(sqliteStore({ dir: root, slots: 1 }), config(model));
    const id = await host.create({ ownerId: 'u1' });
    const iterator = host.subscribe(id)[Symbol.asyncIterator]();
    const file = new Database(join(root, 'slot-0000.db'));
    file.prepare("INSERT INTO changes (pos, session_id, kind, at) VALUES (1, ?, 'bogus', 1)").run(id);
    file.close();

    await log.store.changes(0, { after: 0 });
    const { value } = await iterator.next();
    await iterator.return?.();

    expect(value).toMatchObject({ type: 'execution.progress', message: 'slot change unreadable', details: { slot: 0, position: 1, sessionId: id, rowKind: 'bogus', cause: 'unknown kind' } });
    await host.close();
    rmSync(root, { recursive: true, force: true });
  });

  test('a fork under the host publishes session branched with the origin; a sub-agent branch opened in a host turn publishes it on the parent\'s channel', async () => {
    // The tool opens a branch in the log the harness builds, which exists only once it is open.
    const served: { log?: SessionLog<SqliteStore> } = {};
    const opened: string[] = [];
    const spawn = createExecutable({
      name: 'spawn',
      kind: 'action',
      description: 'Spawns.',
      schema: z.object({}),
      execute: async function (_input, ctx) {
        const { branch } = await served.log!.openBranch({ origin: { sessionId: ctx.sessionId ?? '', seq: 2, actionId: ctx.actionId ?? '' }, harnessId: 'child' });
        opened.push(branch.sessionId);

        return 'spawned';
      },
    });
    const { model } = createModel({ reply: function (_messages, call) { return call === 0 ? [{ name: 'spawn', toolUseId: 'tu-1', input: {} }] : 'done'; } });
    const { host, log } = await serve(sqliteStore({ dir: ':memory:' }), config(model, { executables: [spawn] }));
    served.log = log;
    const id = await host.create({ ownerId: 'u' });
    const iterator = host.subscribe(id)[Symbol.asyncIterator]();

    expect((await host.send(id, { input: 'hi' }).result).outcome).toBe('success');
    const page = await log.store.changes(0, { after: 0 });
    const turnEnd = page.kind === 'changes' ? [...page.changes].reverse().find(function (change) { return change.kind === 'records' && change.sessionId === id; }) : undefined;
    const through = turnEnd?.kind === 'records' ? turnEnd.to : 0;
    const forkId = await host.fork(id, { throughSeq: through });
    const heard: unknown[] = [];

    while (heard.length < 2) {
      const { value } = await iterator.next();

      if (value?.type === 'execution.progress' && value.message === 'session branched') {
        heard.push(value.details);
      }
    }

    await iterator.return?.();

    expect(heard).toEqual([
      { slot: 0, sessionId: opened[0], branch: 'delegate', origin: { sessionId: id, seq: 2, actionId: 'tu-1' } },
      { slot: 0, sessionId: forkId, branch: 'fork', origin: { sessionId: id, seq: through } },
    ]);
    await host.close();
  });

  test('close returns what the final imaging said about each slot, a fenced one included', async () => {
    const root = mkdtempSync(join(tmpdir(), 'host-close-results-'));
    const blobs = new MemoryBlobs();
    const { model } = createModel();
    const { host, log } = await serve(sqliteStore({ dir: join(root, 'a'), slots: 1, blobs }), config(model));
    const id = await host.create({ ownerId: 'u' });
    await host.send(id, { input: 'hi' }).result;
    await log.store.imageSlot(0);
    const claimant = new SessionLog(sqliteStore({ dir: join(root, 'b'), slots: 1, blobs }));
    await claimant.get(id);
    await claimant.store.imageSlot(0);
    // A slot unchanged since its last image is not read again, so only a turn after the claim meets it.
    await host.send(id, { input: 'again' }).result;

    expect((await host.close()).store).toEqual([{ kind: 'fenced', slot: 0, epoch: 1, claimedBy: 2 }]);
    claimant.store.closeHandles();
    claimant.evictAll();
    rmSync(root, { recursive: true, force: true });
  });

  test('close reports a store close that throws in its errors, with no store report', async () => {
    const { model } = createModel();
    const store = sqliteStore({ dir: ':memory:' });
    const closeStore = store.close.bind(store);
    store.close = async function () {
      await closeStore();
      throw CoreErrors.VALIDATION_FAILED.create('disk gone');
    };
    const { host } = await serve(store, config(model));

    const closed = await host.close();

    expect(closed.store).toBeUndefined();
    expect(closed.errors.map(function (error) { return error.code; })).toEqual(['VALIDATION_FAILED']);
  });

  /** The dialogue plus the request's top full-text hit. */
  async function dialogueAndTopHit(ask: WindowAsk): Promise<Set<SpineEntry>> {
    const chosen = new Set(ask.spine().filter(function (entry) { return entry.kind !== 'answer' && (entry.actions ?? []).length === 0; }));

    const query = ask.state.request.kind === 'request' && typeof ask.state.request.input === 'string' ? ask.state.request.input : '';

    for (const hit of await ask.search!(query, { limit: 1 })) {
      chosen.add(hit);
    }

    return chosen;
  }

  test('a window on the host\'s chat model shapes each model call: fewer messages than the spine, the full-text hit among them', async () => {
    const { model, calls } = createModel({
      reply(_messages, call) {
        if (call === 0 || call === 2) {
          return [{ name: 'lookup', toolUseId: `tu-${call}`, input: { topic: call === 0 ? 'lisbon' : 'porto' } }];
        }

        return 'noted';
      },
      chat: { window: dialogueAndTopHit },
    });
    const lookup = createExecutable({ name: 'lookup', kind: 'action', description: 'Looks up.', schema: z.object({ topic: z.string() }), execute: function (input) { return `notes on ${input.topic}`; } });
    const { host, log } = await setup(model, undefined, { executables: [lookup] });
    const id = await host.create({ ownerId: 'u' });

    await host.send(id, { input: 'Tell me about Lisbon.' }).result;
    await host.send(id, { input: 'Tell me about Porto.' }).result;
    const turn = host.send(id, { input: 'Which lisbon notes did we read?' });
    const events = await collect(turn.events);
    await turn.result;

    const sent = calls.at(-1)!.messages;
    expect((await log.inspect(id))!.entries).toHaveLength(10);
    expect(sent).toHaveLength(7);
    expect(JSON.stringify(sent)).toContain('notes on lisbon');
    expect(JSON.stringify(sent)).not.toContain('notes on porto');
    expect(events.find(function (event) { return event.type === 'execution.progress' && event.message === 'window applied'; })).toMatchObject({ details: { window: { selected: 7, of: 9 } } });
    await host.close();
  });

  test('close lets the in-flight turn finish and refuses what comes after', async () => {
    const { model } = createModel({ tokens: 5, tokenMs: 10 });
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'finish me' });
    await sleep(5);
    await host.close();

    expect((await running.result).outcome).toBe('success');

    const late = host.send(id, { input: 'too late' });
    expect((await collect(late.events)).at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'HOST_CLOSED' } });
    expect((await late.result).outcome).toBe('failure');
  });

  test('more turns at once than the log keeps idle cursors for all run', async () => {
    const { model } = createModel({ tokenMs: 5 });
    const { host } = await serve(sqliteStore({ dir: ':memory:' }), config(model), { maxResidentSessions: 1 });
    const ids = await Promise.all([1, 2, 3, 4].map(function (i) { return host.create({ ownerId: `u${i}` }); }));
    const results = await Promise.all(ids.map(function (id) { return host.send(id, { input: 'hi' }).result; }));

    expect(results.map(function (result) { return result.outcome; })).toEqual(['success', 'success', 'success', 'success']);
    await host.close();
  });

  test('close leaves no session cursor resident in the log it closed', async () => {
    const { model } = createModel();
    const { host, log } = await setup(model);
    const ids = await Promise.all([host.create({ ownerId: 'u1' }), host.create({ ownerId: 'u2' })]);
    await Promise.all(ids.map(function (id) { return host.send(id, { input: 'hi' }).result; }));
    expect(log.residentCursors).toBe(2);

    await host.close();

    expect(log.residentCursors).toBe(0);
  });
});

describe('host forced close', () => {
  test('a close past its drain bound ends queued turns with HOST_CLOSED instead of running them', async () => {
    const { model, calls } = createModel({ tokens: 500, tokenMs: 10 });
    const { host } = await serve(sqliteStore({ dir: ':memory:' }), config(model), { closeTimeoutMs: 50 });
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'long' });
    const queued = [host.send(id, { input: 'q1' }), host.send(id, { input: 'q2' })];
    await sleep(20);

    const startedAt = performance.now();
    await host.close();

    const results = await Promise.all(queued.map(function (turn) { return turn.result; }));
    const queuedEvents = await Promise.all(queued.map(function (turn) { return collect(turn.events); }));

    expect(performance.now() - startedAt).toBeLessThan(1_000);
    expect((await running.result).outcome).toBe('failure');
    expect(results.map(function (result) { return result.outcome; })).toEqual(['failure', 'failure']);
    expect(queuedEvents.map(function (events) { return events.at(-1); })).toEqual([
      expect.objectContaining({ type: 'execution.failed', error: expect.objectContaining({ code: 'HOST_CLOSED' }) }),
      expect.objectContaining({ type: 'execution.failed', error: expect.objectContaining({ code: 'HOST_CLOSED' }) }),
    ]);
    expect(calls).toHaveLength(1);
  });

  test('a turn that ignores the abort does not hold close past the unwind bound and the finalizer budget, and the overrun is a harness event', async () => {
    const stuck: Model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      await new Promise<never>(function () { });
      throw new Error('unreachable');
    });
    const { host, harness } = await serve(sqliteStore({ dir: ':memory:' }), config(stuck), { closeTimeoutMs: 30 });
    const lifecycle: RuntimeEvent[] = [];
    harness.observe(function (event) { lifecycle.push(event); });
    const id = await host.create({ ownerId: 'u' });
    host.send(id, { input: 'hang' });
    await sleep(10);

    const startedAt = performance.now();
    await host.close();

    expect(performance.now() - startedAt).toBeLessThan(2 * 30 + FINALIZER_BUDGET_MS + 500);
    expect(lifecycle.find(function (event) { return event.type === 'execution.progress' && event.message === 'close unwind exceeded'; })).toMatchObject({ details: { timeoutMs: 30 } });
  });
});

describe('host slot release', () => {
  // Of two slots, `u2` hashes to slot 0 and `u1` to slot 1.
  function twoSlots(): { store: SqliteStore; dir: string } {
    const dir = mkdtempSync(join(tmpdir(), 'host-release-'));

    return { store: sqliteStore({ dir, slots: 2, blobs: new MemoryBlobs() }), dir };
  }

  test('a released slot drains, images and closes its handle while a turn on the other slot runs to the end during the release', async () => {
    const { store, dir } = twoSlots();
    const { model } = createModel({ tokens: 10, tokenMs: 10 });
    const { host, log } = await serve(store, config(model));
    const leaving = await host.create({ ownerId: 'u2' });
    const staying = await host.create({ ownerId: 'u1' });
    const running = host.send(leaving, { input: 'running' });
    const queued = host.send(leaving, { input: 'queued' });
    await untilStreaming(running.events);
    const order: string[] = [];

    const released = host.release(0).then(function (report) { order.push('released'); return report; });
    const other = host.send(staying, { input: 'meanwhile' });
    const otherResult = await other.result;
    order.push('other slot');
    const report = await released;

    expect(report).toEqual({ slot: 0, drained: true, image: { kind: 'imaged', slot: 0, key: expect.stringMatching(/^slots\/0\//) }, errors: [] });
    expect(order).toEqual(['other slot', 'released']);
    expect(otherResult.outcome).toBe('success');
    expect((await running.result).outcome).toBe('success');
    expect((await queued.result).outcome).toBe('success');
    expect(log.store.openHandles).toBe(1);
    await host.close();
    rmSync(dir, { recursive: true, force: true });
  });

  test('a released slot refuses send, stop, fork, create and recover with the slot fence, writes nothing, and reopens no handle', async () => {
    const { store, dir } = twoSlots();
    const { model, calls } = createModel();
    const { host, log } = await serve(store, config(model));
    const id = await host.create({ ownerId: 'u2' });
    await host.send(id, { input: 'hi' }).result;
    const ops = await requestOps(log);
    await host.release(0);
    const fence = { code: 'SESSION_FENCED', details: { slot: 0, scope: 'slot' } };

    const refused = host.send(id, { input: 'too late' });

    expect(await refused.admitted).toMatchObject({ kind: 'refused', error: { ...fence, details: { ...fence.details, sessionId: id } } });
    expect((await collect(refused.events)).at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'SESSION_FENCED' } });
    expect(await host.stop(id)).toMatchObject({ kind: 'not-durable', error: fence });
    await expect(host.fork(id)).rejects.toMatchObject(fence);
    await expect(host.create({ ownerId: 'u2' })).rejects.toMatchObject(fence);
    await expect(host.recover({ slots: [0] })).rejects.toMatchObject(fence);
    expect(await host.recover()).toEqual({ sessions: 0, pending: 0, failed: [] });
    // Slot 1 has no file, so the scan opens nothing.
    expect(log.store.openHandles).toBe(0);
    expect(calls).toHaveLength(1);
    expect(await requestOps(log)).toEqual(ops);
    await host.close();
    rmSync(dir, { recursive: true, force: true });
  });

  test('past the drain bound the running turn is interrupted with HARNESS_CLOSED and the queued end fenced without running, still pending', async () => {
    const { store, dir } = twoSlots();
    const { model, calls } = createModel({ tokens: 500, tokenMs: 10 });
    const { host, log } = await serve(store, config(model), { closeTimeoutMs: 50 });
    const id = await host.create({ ownerId: 'u2' });
    const running = host.send(id, { input: 'long', requestId: 'running' });
    const queued = [host.send(id, { input: 'q1', requestId: 'q1' }), host.send(id, { input: 'q2', requestId: 'q2' })];
    await untilStreaming(running.events);

    const report = await host.release(0);
    const queuedResults = await Promise.all(queued.map(function (turn) { return turn.result; }));

    expect(report).toMatchObject({ slot: 0, drained: false, errors: [] });
    expect((await running.result).error?.code).toBe('HARNESS_CLOSED');
    expect(queuedResults.map(function (result) { return result.error?.code; })).toEqual(['SESSION_FENCED', 'SESSION_FENCED']);
    expect(calls).toHaveLength(1);
    expect((await log.requests(id)).pending.map(function (request) { return request.requestId; })).toEqual(['q1', 'q2']);
    await host.close();
    rmSync(dir, { recursive: true, force: true });
  });

  test('a second release of a slot returns the first\'s promise, and a release after close rejects HOST_CLOSED', async () => {
    const { store, dir } = twoSlots();
    const { model } = createModel();
    const { host } = await serve(store, config(model));

    const first = host.release(0);

    expect(host.release(0)).toBe(first);
    await first;
    await host.close();
    await expect(host.release(1)).rejects.toMatchObject({ code: 'HOST_CLOSED' });
    rmSync(dir, { recursive: true, force: true });
  });
});

describe('host imaging', () => {
  const IMAGE_EVERY_MS = 60_000;

  interface Sink {
    readonly blobs: Blobs;
    readonly inner: MemoryBlobs;
    /** Every `get` and `put` asked of the sink, as `op:key`. */
    readonly calls: string[];
    /** Set, the next image put rejects. */
    failImage: boolean;
    /** Set, every put waits for it. */
    held: Promise<void> | undefined;
  }

  function sink(): Sink {
    const inner = new MemoryBlobs();
    const counted: Sink = {
      inner,
      calls: [],
      failImage: false,
      held: undefined,
      blobs: {
        async get(key) {
          counted.calls.push(`get:${key}`);

          return inner.get(key);
        },
        async put(key, bytes, options) {
          counted.calls.push(`put:${key}`);
          await counted.held;

          if (counted.failImage && key.endsWith('.db')) {
            counted.failImage = false;
            throw new Error('sink down');
          }

          return inner.put(key, bytes, options);
        },
        list: function (prefix) { return inner.list(prefix); },
        delete: function (key) { return inner.delete(key); },
      },
    };

    return counted;
  }

  function detailsOf(event: HostEvent | undefined): Record<string, unknown> | undefined {
    return event?.type === 'execution.progress' ? event.details : undefined;
  }

  async function pointerOf(blobs: MemoryBlobs): Promise<{ key: string; epoch: number; head: number } | undefined> {
    const stored = await blobs.get('slots/0/current');

    return stored ? JSON.parse(new TextDecoder().decode(stored.bytes)) : undefined;
  }

  /** The host's imager under the fake clock: `elapse` advances it and waits for each tick it started, the host's handling included. */
  function imagerClock(store: SqliteStore): { elapse(ms: number): Promise<SlotImageResult[][]> } {
    const ticks = spyOn(store, 'imageAll');

    return {
      async elapse(ms) {
        const before = ticks.mock.results.length;
        jest.advanceTimersByTime(ms);
        const results = await Promise.all(ticks.mock.results.slice(before).map(function (result) { return result.value as Promise<SlotImageResult[]>; }));
        // Not faked, so it runs once the tick's own continuation has.
        await new Promise(function (resolve) { setImmediate(resolve); });

        return results;
      },
    };
  }

  /** The scripted model sleeps on real timers, so a test runs its turns first and re-arms the imager under the fake clock. */
  async function underFakeClock(host: Host, policy: Partial<HostPolicy>, body: () => Promise<void>): Promise<void> {
    jest.useFakeTimers();

    try {
      host.configure(policy);
      await body();
    }
    finally {
      host.configure({ imageEveryMs: Infinity });
      jest.useRealTimers();
    }
  }

  /** Starts one imager tick under the fake clock and leaves it running on real timers. */
  function startOneTick(host: Host): void {
    jest.useFakeTimers();

    try {
      host.configure({ imageEveryMs: IMAGE_EVERY_MS });
      jest.advanceTimersByTime(IMAGE_EVERY_MS);
    }
    finally {
      jest.useRealTimers();
    }
  }

  test('a slot whose head moved is imaged once imageEveryMs elapses, and a subscriber hears it', async () => {
    const { blobs, inner } = sink();
    const { model } = createModel();
    const { host, log } = await serve(sqliteStore({ dir: ':memory:', blobs }), config(model));
    const id = await host.create({ ownerId: 'u' });
    await host.send(id, { input: 'hi' }).result;
    const imaged = notice(host, id, 'slot imaged');
    const clock = imagerClock(log.store);

    await underFakeClock(host, { imageEveryMs: IMAGE_EVERY_MS }, async function () {
      expect(await clock.elapse(IMAGE_EVERY_MS - 1)).toEqual([]);
      expect(await clock.elapse(1)).toEqual([[{ kind: 'imaged', slot: 0, key: 'slots/0/1-3.db' }]]);
    });

    expect(await pointerOf(inner)).toMatchObject({ key: 'slots/0/1-3.db', epoch: 1, head: 3 });
    expect(detailsOf(await imaged)).toEqual({ slot: 0, key: 'slots/0/1-3.db' });
    await host.close();
  });

  test('a slot unchanged since its last image is not imaged again and costs no Blobs call', async () => {
    const { blobs, calls } = sink();
    const { model } = createModel();
    const { host, log } = await serve(sqliteStore({ dir: ':memory:', blobs }), config(model));
    const id = await host.create({ ownerId: 'u' });
    await host.send(id, { input: 'hi' }).result;
    const clock = imagerClock(log.store);

    await underFakeClock(host, { imageEveryMs: IMAGE_EVERY_MS }, async function () {
      await clock.elapse(IMAGE_EVERY_MS);
      const after = [...calls];

      expect(await clock.elapse(IMAGE_EVERY_MS)).toEqual([[{ kind: 'imaged', slot: 0, key: 'slots/0/1-3.db' }]]);
      expect(calls).toEqual(after);
    });

    await host.close();
  });

  test('a root create alone moves the slot, so the next tick images it', async () => {
    const { blobs, inner } = sink();
    const { model } = createModel();
    const { host, log } = await serve(sqliteStore({ dir: ':memory:', blobs }), config(model));
    await host.create({ ownerId: 'u1' });
    const clock = imagerClock(log.store);

    await underFakeClock(host, { imageEveryMs: IMAGE_EVERY_MS }, async function () {
      await clock.elapse(IMAGE_EVERY_MS);
      const before = (await pointerOf(inner))!.head;
      await host.create({ ownerId: 'u2' });
      await clock.elapse(IMAGE_EVERY_MS);

      expect((await pointerOf(inner))!.head).toBe(before + 1);
    });

    await host.close();
  });

  test('imageEveryMs Infinity images nothing, and configuring it after a finite one stops the interval', async () => {
    const { blobs, calls } = sink();
    const { model } = createModel();
    const { host, log } = await serve(sqliteStore({ dir: ':memory:', blobs }), config(model), { policy: { imageEveryMs: Infinity } });
    const id = await host.create({ ownerId: 'u' });
    calls.length = 0;
    const clock = imagerClock(log.store);

    await underFakeClock(host, {}, async function () {
      expect(await clock.elapse(2 * IMAGE_EVERY_MS)).toEqual([]);
      expect(calls).toEqual([]);

      host.configure({ imageEveryMs: IMAGE_EVERY_MS });
      await clock.elapse(IMAGE_EVERY_MS);
      host.configure({ imageEveryMs: Infinity });
      await log.updateTitle(id, 'moved');
      const before = [...calls];

      expect(await clock.elapse(2 * IMAGE_EVERY_MS)).toEqual([]);
      expect(calls).toEqual(before);
    });

    await host.close();
  });

  test('a host over a store without blobs takes no image and publishes no image event', async () => {
    const { model } = createModel();
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const heard: string[] = [];
    const iterator = host.subscribe(id)[Symbol.asyncIterator]();
    const listening = (async function () {
      for (let next = await iterator.next(); !next.done; next = await iterator.next()) {
        heard.push(next.value.type === 'execution.progress' ? next.value.message : next.value.type);
      }
    })();
    const clock = imagerClock(log.store);

    await underFakeClock(host, { imageEveryMs: IMAGE_EVERY_MS }, async function () {
      expect(await clock.elapse(IMAGE_EVERY_MS)).toEqual([[]]);
    });

    await iterator.return?.();
    await listening;
    expect(heard.filter(function (message) { return message.startsWith('slot '); })).toEqual([]);
    await host.close();
  });

  test('a failed image reaches every session in the slot as slot image failed, and the next tick retries', async () => {
    const counted = sink();
    const { model } = createModel();
    const { host, log } = await serve(sqliteStore({ dir: ':memory:', blobs: counted.blobs }), config(model));
    const ids = [await host.create({ ownerId: 'u1' }), await host.create({ ownerId: 'u2' })];
    const failed = ids.map(function (id) { return notice(host, id, 'slot image failed'); });
    const clock = imagerClock(log.store);
    counted.failImage = true;

    await underFakeClock(host, { imageEveryMs: IMAGE_EVERY_MS }, async function () {
      expect((await clock.elapse(IMAGE_EVERY_MS)).flat().map(function (result) { return result.kind; })).toEqual(['failed']);
      expect((await Promise.all(failed)).map(detailsOf)).toEqual([
        { slot: 0, code: 'UNHANDLED', error: 'sink down' },
        { slot: 0, code: 'UNHANDLED', error: 'sink down' },
      ]);
      expect(await clock.elapse(IMAGE_EVERY_MS)).toEqual([[{ kind: 'imaged', slot: 0, key: 'slots/0/1-2.db' }]]);
    });

    await host.close();
  });

  test('a failed tick reaches a store observer as image failed with no session subscribed', async () => {
    const counted = sink();
    const { model } = createModel();
    const { host, log } = await serve(sqliteStore({ dir: ':memory:', blobs: counted.blobs }), config(model));
    await host.create({ ownerId: 'u' });
    const events: SlotEvent[] = [];
    log.store.observe(function (event) { events.push(event); });
    const clock = imagerClock(log.store);
    counted.failImage = true;

    await underFakeClock(host, { imageEveryMs: IMAGE_EVERY_MS }, async function () {
      await clock.elapse(IMAGE_EVERY_MS);
    });

    expect(events.filter(function (event) { return event.kind === 'image failed'; })).toEqual([{ kind: 'image failed', slot: 0, code: 'UNHANDLED', error: 'sink down' }]);
    await host.close();
  });

  test('a store observer that throws on image failed neither fails the tick nor stops the next one', async () => {
    const counted = sink();
    const { model } = createModel();
    const { host, log } = await serve(sqliteStore({ dir: ':memory:', blobs: counted.blobs }), config(model));
    await host.create({ ownerId: 'u' });
    log.store.observe(function (event) {
      if (event.kind === 'image failed') {
        throw new Error('listener down');
      }
    });
    const clock = imagerClock(log.store);
    counted.failImage = true;

    await underFakeClock(host, { imageEveryMs: IMAGE_EVERY_MS }, async function () {
      expect((await clock.elapse(IMAGE_EVERY_MS)).flat().map(function (result) { return result.kind; })).toEqual(['failed']);
      expect(await clock.elapse(IMAGE_EVERY_MS)).toEqual([[{ kind: 'imaged', slot: 0, key: 'slots/0/1-1.db' }]]);
    });

    await host.close();
  });

  test('close waits for the tick in flight, and its report holds the slot imaged, not failed', async () => {
    const counted = sink();
    const { model } = createModel();
    const { host, log } = await serve(sqliteStore({ dir: ':memory:', blobs: counted.blobs }), config(model));
    await host.create({ ownerId: 'u' });
    const ticks = spyOn(log.store, 'imageAll');
    const held = gate();
    counted.held = held.opened;

    startOneTick(host);

    expect(ticks.mock.results).toHaveLength(1);
    let settled = false;
    const closing = host.close().then(function (report) { settled = true; return report; });
    await sleep(20);

    expect(settled).toBe(false);
    held.open();
    const report = await closing;

    expect(await ticks.mock.results[0]!.value).toEqual([{ kind: 'imaged', slot: 0, key: 'slots/0/1-1.db' }]);
    expect(report.store).toEqual([{ kind: 'imaged', slot: 0, key: 'slots/0/1-1.db' }]);
  });

  test('a slot restored from its image is imaged at once, without a tick, under this owner\'s lineage', async () => {
    const root = mkdtempSync(join(tmpdir(), 'host-restore-image-'));
    const dir = join(root, 'node');
    const blobs = new MemoryBlobs();
    const { model } = createModel();
    const { host: before } = await serve(sqliteStore({ dir, slots: 1, blobs }), config(model), { policy: { imageEveryMs: Infinity } });
    const id = await before.create({ ownerId: 'u' });
    await before.send(id, { input: 'hi' }).result;
    await before.close();
    rmSync(dir, { recursive: true, force: true });

    const { host, log } = await serve(sqliteStore({ dir, slots: 1, blobs }), config(model), { policy: { imageEveryMs: Infinity } });
    const imaged = notice(host, id, 'slot imaged');
    await host.send(id, { input: 'again' }).result;

    expect(detailsOf(await imaged)).toMatchObject({ slot: 0, key: expect.stringMatching(/^slots\/0\/2-/) });
    expect(await pointerOf(blobs)).toMatchObject({ epoch: 2, lineage: await currentLineage(log.store) });
    await host.close();
    rmSync(root, { recursive: true, force: true });
  });

  test('a tick in flight at close that fails reaches a subscriber before its stream ends', async () => {
    const counted = sink();
    const { model } = createModel();
    const { host } = await serve(sqliteStore({ dir: ':memory:', blobs: counted.blobs }), config(model));
    const id = await host.create({ ownerId: 'u' });
    const failed = notice(host, id, 'slot image failed');
    const held = gate();
    counted.held = held.opened;
    counted.failImage = true;

    startOneTick(host);

    const closing = host.close();
    await sleep(20);
    held.open();
    await closing;

    expect(detailsOf(await failed)).toEqual({ slot: 0, code: 'UNHANDLED', error: 'sink down' });
  });
});

describe('host in-flight semaphore', () => {
  test('stop ends a turn waiting for a permit without waiting for another session to release one', async () => {
    const { model, calls } = createModel({ tokens: 500, tokenMs: 10 });
    const { host } = await setup(model, { maxInFlight: 1 });
    const [a, b] = [await host.create({ ownerId: 'u1' }), await host.create({ ownerId: 'u2' })];
    const holding = host.send(a, { input: 'holds the permit' });
    await sleep(20);
    const waiting = host.send(b, { input: 'waits' });
    await sleep(20);

    const startedAt = performance.now();
    await host.stop(b);
    const result = await waiting.result;

    expect(performance.now() - startedAt).toBeLessThan(200);
    expect(result.outcome).toBe('failure');
    expect((await collect(waiting.events)).at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'CANCELLED' } });
    expect(calls).toHaveLength(1);
    expect(host.stats().inFlight).toBe(1);

    await host.stop(a);
    await holding.result;
    await host.close();
  });
});

describe('host policy validation', () => {
  test('createHost, configure and the harness\'s closeTimeoutMs refuse values that would deadlock or misbehave, naming the field', async () => {
    const { model } = createModel();
    const { host, harness } = await setup(model);

    expect(() => createHost({ harness, policy: { maxInFlight: 0 } })).toThrow('maxInFlight');
    expect(() => createHost({ harness, policy: { mailboxDepth: 1.5 } })).toThrow('mailboxDepth');
    await expect(serve(sqliteStore({ dir: ':memory:' }), config(model), { closeTimeoutMs: Infinity })).rejects.toThrow('closeTimeoutMs');
    expect(() => host.configure({ idleMs: -1 })).toThrow('idleMs');
    expect(() => host.configure({ maxResident: NaN })).toThrow('maxResident');
    expect(() => host.configure({ maxInFlight: undefined })).toThrow('maxInFlight');
    await host.close();
  });

  test('maxReplayEvents accepts only finite non-negative integers', async () => {
    const { host, harness } = await setup(createModel().model);

    for (const maxReplayEvents of [-1, 0.5, NaN, Infinity]) {
      expect(() => createHost({ harness, policy: { maxReplayEvents } })).toThrow('maxReplayEvents');
      expect(() => host.configure({ maxReplayEvents })).toThrow('maxReplayEvents');
    }

    await host.close();
  });

  test('imageEveryMs refuses zero, a negative and a non-number, naming the field, and accepts Infinity', async () => {
    const { model } = createModel();
    const { host } = await setup(model);

    for (const imageEveryMs of [0, -1, NaN]) {
      expect(() => host.configure({ imageEveryMs })).toThrow('imageEveryMs');
    }

    expect(() => host.configure({ imageEveryMs: Infinity })).not.toThrow();
    await host.close();
  });

  test('createHost refuses a harness that has stopped taking turns', async () => {
    const { model } = createModel();
    const harness = await openHarness({ store: sqliteStore({ dir: ':memory:' }), ...config(model) });
    await harness.close();

    expect(() => createHost({ harness })).toThrow('stopped taking turns');
  });

  test('maxAttempts is validated: 0, a fraction and Infinity throw naming the field', async () => {
    const { model } = createModel();
    const { host, harness } = await setup(model);

    for (const maxAttempts of [0, 1.5, Infinity]) {
      expect(() => createHost({ harness, policy: { maxAttempts } })).toThrow('maxAttempts');
    }

    expect(() => createHost({ harness, policy: { maxAttempts: 1 } })).not.toThrow();
    await host.close();
  });

  test('maxResident 0 is accepted and evicts every idle actor', async () => {
    const { model } = createModel();
    const { host } = await setup(model);
    await host.create({ ownerId: 'u1' });

    host.configure({ maxResident: 0 });

    expect(host.stats().resident).toBe(0);
    await host.close();
  });

  test('a retry answered from the log leaves no idle actor above maxResident', async () => {
    const { model } = createModel();
    const { host } = await setup(model, { maxResident: 0, idleMs: Infinity });
    const sessionId = await host.create({ ownerId: 'u1' });
    const request = { input: 'hello', requestId: 'retry' };
    const first = await host.send(sessionId, request).result;

    expect(host.stats().resident).toBe(0);
    const retry = host.send(sessionId, request);

    expect((await retry.admitted).kind).toBe('repeated');
    expect((await retry.result).text).toBe(first.text);
    expect(host.stats().resident).toBe(0);
    await host.close();
  });

  test('maxResident evicts idle actors least recently active first, a session that ran again counting as recent', async () => {
    const { model } = createModel();
    const { host, log } = await setup(model);
    const [a, b, c] = [await host.create({ ownerId: 'u1' }), await host.create({ ownerId: 'u2' }), await host.create({ ownerId: 'u3' })];

    for (const id of [a, b, c, a]) {
      await host.send(id, { input: 'hello' }).result;
    }

    const evicted = spyOn(log, 'evict');
    host.configure({ maxResident: 2 });
    expect(evicted.mock.calls.map((call) => call[0])).toEqual([b]);

    host.configure({ maxResident: 1 });
    expect(evicted.mock.calls.map((call) => call[0])).toEqual([b, c]);
    expect(host.stats().resident).toBe(1);
    await host.close();
  });

  test('a refused configure leaves the policy as it was', async () => {
    const { model } = createModel();
    const { host } = await setup(model);
    await host.create({ ownerId: 'u1' });
    await host.create({ ownerId: 'u2' });

    expect(() => host.configure({ maxResident: 1, mailboxDepth: 0 })).toThrow('mailboxDepth');

    expect(host.stats().resident).toBe(2);
    await host.close();
  });

  test('recovery runs a never-started idempotent call under the current turn\'s metadata, and metadata is never persisted', async () => {
    const { model } = createModel();
    const seenByTool: unknown[] = [];
    const probe = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Records the metadata it runs under.',
      schema: z.object({}),
      idempotent: true,
      execute: async function (_input, ctx) {
        seenByTool.push(ctx.metadata);

        return 'probed';
      },
    });
    const { host, log } = await setup(model, undefined, { executables: [probe] });
    const { session: { sessionId } } = await log.create('default', 'u');
    await writeInterruptedTurn(log, sessionId, { calls: [{ name: 'probe', toolUseId: 'tu-1', input: {} }] });

    const principal = { ownerId: 'u', token: 'tok-current-secret' };
    expect((await host.send(sessionId, { input: 'still there?', metadata: principal }).result).outcome).toBe('success');

    expect(seenByTool).toEqual([principal]);
    expect(JSON.stringify(await log.get(sessionId))).not.toContain('tok-current-secret');
    expect(JSON.stringify((await log.inspect(sessionId)))).not.toContain('tok-current-secret');
    await host.close();
  });
});

describe('host afterTurn', () => {
  test('the result settles at the terminal, the events run on through afterTurn, and the next turn waits for it', async () => {
    const release = gate();
    const order: string[] = [];
    const { model } = createModel({ tokens: 1, tokenMs: 1 });
    const { host } = await setup(model, undefined, {
      on: {
        async afterTurn(context) {
          order.push(`after:${userTexts(messagesOf(context.spine)).at(-1)}`);
          await release.opened;
          order.push('after done');
        },
        beforeModelCall(context) {
          order.push(`model:${userTexts(messagesOf(context.spine)).at(-1)}`);
        },
      },
    });
    const id = await host.create({ ownerId: 'u' });
    const first = host.send(id, { input: 'one' });
    const second = host.send(id, { input: 'two' });
    const firstEvents = collect(first.events);

    const result = await first.result;
    await sleep(30);

    expect(result.outcome).toBe('success');
    expect(order).toEqual(['model:one', 'after:one']);

    release.open();
    await second.result;
    const events = await firstEvents;

    expect(order).toEqual(['model:one', 'after:one', 'after done', 'model:two', 'after:two', 'after done']);
    expect(events.at(-1)).toMatchObject({ type: 'execution.completed', producer: { name: 'on:afterTurn' } });
    await host.close();
  });

  test('under the host, session committed on the channel carries the position, and afterTurn\'s committed equals it', async () => {
    const seen: unknown[] = [];
    const { model } = createModel({ tokens: 1, tokenMs: 1 });
    const { host, log } = await setup(model, undefined, { on: { afterTurn(context) { seen.push(context.committed); } } });
    const id = await host.create({ ownerId: 'u' });
    const events = await collect(host.send(id, { input: 'one' }).events);
    const committed = events.find(function (event) { return event.type === 'execution.progress' && event.message === 'session committed'; });

    // Position 1 is the session's creation, 2 the request's admission; the turn's commit is the next.
    expect(committed).toMatchObject({ details: { slot: 0, position: 3 } });
    expect(seen).toEqual([{ slot: 0, position: 3, lineage: await currentLineage(log.store) }]);
    await host.close();
  });

  test('stop aborts a running afterTurn through its signal, and the failure reaches the turn\'s events', async () => {
    const started = gate();
    const { model } = createModel({ tokens: 1, tokenMs: 1 });
    const { host } = await setup(model, undefined, {
      on: {
        async afterTurn(context) {
          started.open();
          await new Promise(function (resolve) { context.signal.addEventListener('abort', resolve); });
        },
      },
    });
    const id = await host.create({ ownerId: 'u' });
    const turn = host.send(id, { input: 'one' });
    const events = collect(turn.events);

    await started.opened;
    await host.stop(id);

    expect((await turn.result).outcome).toBe('success');
    expect((await events).at(-1)).toMatchObject({ type: 'execution.failed', producer: { name: 'on:afterTurn' }, error: { code: 'CANCELLED' } });
    await host.close();
  });

  test('host.close() with a parked afterTurn hook resolves only after the hook saw the abort, and the turn ends on:afterTurn failed HARNESS_CLOSED', async () => {
    const started = gate();
    let aborted: string | undefined;
    const { model } = createModel({ tokens: 1, tokenMs: 1 });
    const hostConfig = config(model);
    const { host } = await serve(sqliteStore({ dir: ':memory:' }), config(model, {
      loopConfig: { ...hostConfig.loopConfig, hookTimeoutMs: 60_000 },
      on: {
        async afterTurn(context) {
          started.open();
          await new Promise(function (resolve) { context.signal.addEventListener('abort', resolve); });
          aborted = String(context.signal.reason);
        },
      },
    }), { closeTimeoutMs: 10 });
    const id = await host.create({ ownerId: 'u' });
    const turn = host.send(id, { input: 'one' });
    const events = collect(turn.events);

    await started.opened;
    await host.close();

    expect(aborted).toBe('HARNESS_CLOSED');
    expect((await turn.result).outcome).toBe('success');
    expect((await events).at(-1)).toMatchObject({ type: 'execution.failed', producer: { name: 'on:afterTurn' }, error: { code: 'HARNESS_CLOSED' } });
  });
});

describe('host inbox', () => {
  function tempDir(prefix: string): string {
    return mkdtempSync(join(tmpdir(), prefix));
  }

  /** Calls `name` once per user message, then answers. */
  function callsTool(name: string): ModelOptions {
    return {
      reply(messages, call) {
        const answered = messages.at(-1)?.content.some(function (block) { return block.type === 'tool_result'; }) ?? false;

        return answered ? 'done' : [{ name, toolUseId: `tu-${call}`, input: {} }];
      },
    };
  }

  function metadataProbe(seen: unknown[]): ReturnType<typeof createExecutable> {
    return createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Records the metadata it runs under.',
      schema: z.object({}),
      execute: async function (_input, ctx) {
        seen.push(ctx.metadata);

        return 'probed';
      },
    });
  }

  test('Turn.admitted resolves admitted after the record is in the log, and the record is on the feed before the first model call', async () => {
    const { model } = createModel();
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    let atFirstCall: string[] | undefined;
    const turn = host.send(id, { input: 'hi', requestId: 'req-1', on: { async beforeModelCall() { atFirstCall ??= await requestOps(log); } } });
    const admitted = await turn.admitted;

    expect(admitted).toEqual({ kind: 'admitted', requestId: 'req-1', committed: { slot: 0, position: 2, lineage: await currentLineage(log.store) } });
    expect(await log.store.changes(0, { after: 0, limit: 1 })).toMatchObject({ changes: [{ kind: 'records', position: 2, records: [{ kind: 'request', op: 'admitted', requestId: 'req-1', sessionId: id }] }] });

    await turn.result;
    expect(atFirstCall).toEqual(['admitted:req-1']);
    // Settled, the admission is below the retention floor and pruned with the turn's earlier rows.
    expect(await requestOps(log)).toEqual(['settled:req-1']);
    await host.close();
  });

  test('a cold admission over a lease is released before its turn\'s open: the request settles with no wait', async () => {
    const store = leasingStore(sqliteStore({ dir: ':memory:' }));
    const { host } = await serve(store, config(createModel().model));
    const id = await host.create({ ownerId: 'u' });

    expect((await host.send(id, { input: 'hi', requestId: 'req-1' }).result).outcome).toBe('success');
    expect(store.holding(id)).toBeUndefined();
    await host.close();
  });

  test('a send without a requestId mints one, Turn.requestId names it, and the admission carries it', async () => {
    const { host, log } = await setup(createModel().model);
    const id = await host.create({ ownerId: 'u' });
    const turn = host.send(id, { input: 'hi' });
    await turn.result;

    expect(turn.requestId).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/);
    expect(await turn.admitted).toMatchObject({ kind: 'admitted', requestId: turn.requestId });
    expect(await requestOps(log)).toEqual([`settled:${turn.requestId}`]);
    await host.close();
  });

  test('a retry whose result was pruned is refused with DUPLICATE_REQUEST and retained false', async () => {
    const { model, calls } = createModel();
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    await host.send(id, { input: 'one', requestId: 'req-1' }).result;
    await host.send(id, { input: 'two', requestId: 'req-2' }).result;
    const session = (await log.get(id))!;
    const open = (await log.open(id))!;
    const writer = open.writer();
    writer.compaction({ drop: writer.entries.slice(0, -1).map((entry) => entry.id), insert: [{ before: writer.entries.at(-1)!.id, summaries: [{ body: 'summary' }] }] }, 'test compaction');
    await open.save(session);
    await open.release();

    const retry = host.send(id, { input: 'one', requestId: 'req-1' });

    expect(await retry.admitted).toMatchObject({ kind: 'refused', requestId: 'req-1', error: { code: 'DUPLICATE_REQUEST', details: { requestId: 'req-1', sessionId: id, retained: false } } });
    expect((await collect(retry.events)).at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'DUPLICATE_REQUEST' } });
    expect(calls).toHaveLength(2);
    expect((await log.requests(id)).settled.get('req-1')).toEqual({ requestId: 'req-1' });
    await host.close();
  });

  /** `old-a` and `old-b` run first; each later turn's compaction drops the exchange two turns back. */
  async function repeatedAfter(unnamed: number): Promise<{ resident: Turn; cold: Turn; calls: Call[]; callsBefore: number }> {
    const { model, calls } = createModel({ tokenMs: 0, chat: { compaction: { strategy: keepRecent({ maxMessages: 4, keepExchanges: 1 }) } } });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    await host.send(id, { input: 'a', requestId: 'old-a' }).result;
    await host.send(id, { input: 'b', requestId: 'old-b' }).result;

    for (let i = 0; i < unnamed; ++i) {
      await host.send(id, { input: `m${i}` }).result;
    }

    const callsBefore = calls.length;
    const resident = host.send(id, { input: 'a', requestId: 'old-a' });
    await resident.result;
    log.evict(id);
    const cold = host.send(id, { input: 'b', requestId: 'old-b' });
    await cold.result;
    await host.close();

    return { resident, cold, calls, callsBefore };
  }

  test('a repeat the ledger forgot is admitted and runs, resident and cold alike', async () => {
    const { resident, cold, calls, callsBefore } = await repeatedAfter(80);

    for (const turn of [resident, cold]) {
      expect((await turn.admitted).kind).toBe('admitted');
      expect((await turn.result).outcome).toBe('success');
    }

    expect(calls).toHaveLength(callsBefore + 2);
  });

  test('a repeat the ledger remembers is refused, resident and cold alike', async () => {
    const { resident, cold, calls, callsBefore } = await repeatedAfter(8);

    for (const turn of [resident, cold]) {
      expect(await turn.admitted).toMatchObject({ kind: 'refused', error: { code: 'DUPLICATE_REQUEST', details: { retained: false } } });
    }

    expect(calls).toHaveLength(callsBefore);
  });

  test('a retry of a pending request shares its turn, after the host rebuilt the queue from the log', async () => {
    const { model, calls } = createModel();
    const { host, log } = await setup(model);
    const { session: { sessionId } } = await log.create('default', 'u');
    await owe(log, sessionId, 'req-1', 'owed');
    log.evict(sessionId);

    const retry = host.send(sessionId, { input: 'owed', requestId: 'req-1' });

    expect(await retry.admitted).toEqual({ kind: 'repeated', requestId: 'req-1' });
    expect((await retry.result).outcome).toBe('success');
    expect(await collect(retry.events)).toEqual([]);
    expect(calls.map(function (call) { return userTexts(call.messages); })).toEqual([['owed']]);
    expect((await log.requests(sessionId)).settled.get('req-1')?.attempt).toBe(2);
    await host.close();
  });

  test('a new request to a session that owes pending work runs after the replays, in admission order', async () => {
    const { model, calls } = createModel();
    const { host, log } = await setup(model);
    const { session: { sessionId } } = await log.create('default', 'u');
    await owe(log, sessionId, 'req-1', 'owed first');
    await owe(log, sessionId, 'req-2', 'owed second');
    log.evict(sessionId);

    const fresh = host.send(sessionId, { input: 'new', requestId: 'req-new' });

    expect(await fresh.admitted).toMatchObject({ kind: 'admitted', requestId: 'req-new' });
    expect((await fresh.result).outcome).toBe('success');
    expect(calls.map(function (call) { return userTexts(call.messages).at(-1); })).toEqual(['owed first', 'owed second', 'new']);
    const settled = (await log.requests(sessionId)).settled;
    const seqs = ['req-1', 'req-2', 'req-new'].map(function (requestId) { return settled.get(requestId)!.seq!; });

    expect(seqs).toEqual([...seqs].sort(function (a, b) { return a - b; }));
    expect(settled.get('req-1')?.attempt).toBe(2);
    expect(settled.get('req-new')?.attempt).toBe(1);
    await host.close();
  });

  test('a queued request survives the host: forced close leaves it pending with no settlement, a new host over the same log runs it once on recover()', async () => {
    const dir = tempDir('host-inbox-close-');
    const slow = createModel({ tokens: 500, tokenMs: 10 });
    const { host: first } = await serve(sqliteStore({ dir, slots: 1 }), config(slow.model), { closeTimeoutMs: 50 });
    const id = await first.create({ ownerId: 'u' });
    const running = first.send(id, { input: 'long', requestId: 'req-long' });
    await untilStreaming(running.events);
    const queued = first.send(id, { input: 'queued', requestId: 'req-q' });
    await queued.admitted;
    await first.close();

    expect((await collect(queued.events)).at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'HOST_CLOSED' } });

    const fast = createModel();
    const { host: second, log } = await serve(sqliteStore({ dir, slots: 1 }), config(fast.model));

    expect(await requestOps(log)).toEqual(['admitted:req-q', 'settled:req-long']);
    expect(await second.recover()).toEqual({ sessions: 1, pending: 1, failed: [] });
    expect((await second.send(id, { input: 'queued', requestId: 'req-q' }).result).outcome).toBe('success');
    expect(fast.calls.map(function (call) { return userTexts(call.messages).at(-1); })).toEqual(['queued']);
    expect((await log.requests(id)).settled.get('req-q')?.attempt).toBe(2);
    expect((await requestOps(log)).filter(function (op) { return op.endsWith(':req-q'); })).toEqual(['admitted:req-q', 'attempt:req-q', 'settled:req-q']);
    await second.close();
    rmSync(dir, { recursive: true, force: true });
  });

  test('stop settles queued requests CANCELLED in the log, and a retry returns CANCELLED', async () => {
    const { model, calls } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'long', requestId: 'req-run' });
    const waiting = host.send(id, { input: 'next', requestId: 'req-wait' });
    await untilStreaming(running.events);
    await host.stop(id, { reason: 'operator' });
    const waited = await waiting.result;

    expect((await collect(waiting.events)).at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'CANCELLED' } });
    expect((await log.requests(id)).settled.get('req-wait')).toEqual({ requestId: 'req-wait', seq: expect.any(Number), attempt: 1, result: waited });
    expect((await log.requests(id)).pending).toEqual([]);

    const retry = host.send(id, { input: 'next', requestId: 'req-wait' });
    const retryEvents = await collect(retry.events);
    const folded = foldedResult(retryEvents);

    expect(await retry.admitted).toEqual({ kind: 'repeated', requestId: 'req-wait' });
    expect(await retry.result).toEqual(waited);
    expect(terminals(retryEvents)).toEqual([expect.objectContaining({ type: 'execution.failed', error: expect.objectContaining({ code: 'REQUEST_SETTLED', message: waited.terminationReason, details: { requestId: 'req-wait', outcome: 'failure' } }) })]);
    expect({ outcome: folded.outcome, terminationReason: folded.terminationReason }).toEqual({ outcome: waited.outcome, terminationReason: waited.terminationReason });
    expect(calls).toHaveLength(1);
    await host.close();
  });

  test('a retry of a suspended request replays the pause it ended in, so its events fold to the stored result', async () => {
    const { model, calls } = createModel({
      reply() {
        return [{ name: 'needs_human', toolUseId: 'tu-1', input: { reason: 'approval' } }];
      },
    });
    const { host, log } = await setup(model, undefined, { executables: [needsHuman] });
    const id = await host.create({ ownerId: 'u' });
    const paused = await host.send(id, { input: 'do the thing', requestId: 'req-1' }).result;

    const retry = host.send(id, { input: 'do the thing', requestId: 'req-1' });
    const retryEvents = await collect(retry.events);
    const folded = foldedResult(retryEvents);

    expect(paused.outcome).toBe('suspended');
    expect(await retry.result).toEqual(asSettled(paused));
    expect((await log.requests(id)).settled.get('req-1')?.pause).toMatchObject({ reason: 'defer', actionId: 'tu-1', actionName: 'needs_human' });
    expect(terminals(retryEvents)).toEqual([expect.objectContaining({ type: 'control.suspended', details: expect.objectContaining({ actionId: 'tu-1', actionName: 'needs_human', mode: 'defer', actionInput: { reason: 'approval' } }) })]);
    expect({ outcome: folded.outcome, text: folded.text }).toEqual({ outcome: paused.outcome, text: paused.text });
    expect(calls).toHaveLength(1);
    await host.close();
  });

  test('an in-flight turn aborted by stop commits and settles CANCELLED', async () => {
    const { model } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'long', requestId: 'req-run' });
    await untilStreaming(running.events);
    await host.stop(id);
    const result = await running.result;
    const page = await log.store.changes(0, { after: 0 });
    const commit = page.kind === 'changes' ? page.changes.find(function (change) { return change.kind === 'records' && change.records.some(function (record) { return record.kind === 'request' && record.op === 'settled'; }); }) : undefined;

    expect(result.outcome).toBe('failure');
    expect(result.terminationReason?.toLowerCase()).toContain('cancelled');
    expect(commit?.kind === 'records' && commit.records.slice(-2).map(function (record) { return record.kind; })).toEqual(['request', 'state']);
    expect((await log.requests(id)).settled.get('req-run')?.result).toEqual(result);
    await host.close();
  });

  test('a request at maxAttempts settles REQUEST_ABANDONED without running, and the event names the attempts', async () => {
    const { model, calls } = createModel();
    const { host, log } = await setup(model, { maxAttempts: 3 });
    const { session: { sessionId } } = await log.create('default', 'u');
    await owe(log, sessionId, 'req-1', 'poison');
    await log.attempt(sessionId, 'req-1');
    await log.attempt(sessionId, 'req-1');
    log.evict(sessionId);
    const abandoned = notice(host, sessionId, 'request abandoned');

    expect(await host.recover()).toEqual({ sessions: 1, pending: 1, failed: [] });
    const result = await host.send(sessionId, { input: 'poison', requestId: 'req-1' }).result;

    expect(await abandoned).toMatchObject({ details: { requestId: 'req-1', attempts: 3 } });
    expect(result.outcome).toBe('failure');
    expect(result.terminationReason).toBe('Request req-1 was abandoned after 3 attempts');
    expect(calls).toHaveLength(0);
    expect(await requestOps(log)).toEqual(['admitted:req-1', 'attempt:req-1', 'attempt:req-1', 'settled:req-1']);
    expect((await log.requests(sessionId)).settled.get('req-1')).toEqual({ requestId: 'req-1', seq: 4, attempt: 3, result });

    const retryEvents = await collect(host.send(sessionId, { input: 'poison', requestId: 'req-1' }).events);

    expect(foldedResult(retryEvents).outcome).toBe('failure');
    expect(terminals(retryEvents).at(-1)).toMatchObject({ type: 'execution.failed', error: { code: 'REQUEST_SETTLED', message: result.terminationReason } });
    await host.close();
  });

  test('replayMetadata is called for a replayed attempt with the delegation and the owner, not for a live one, and its metadata reaches the tool', async () => {
    const seenByTool: unknown[] = [];
    const asked: unknown[] = [];
    const { host, log } = await serve(sqliteStore({ dir: ':memory:' }), config(createModel(callsTool('probe')).model, { executables: [metadataProbe(seenByTool)] }), {
      async replayMetadata(request) {
        asked.push(request);

        return { principal: 'svc-ada' };
      },
    });
    const { session: { sessionId } } = await log.create('default', 'ada');
    await owe(log, sessionId, 'req-1', 'probe it', { delegation: { scopes: ['probe'] } });
    log.evict(sessionId);

    await host.recover();
    expect((await host.send(sessionId, { input: 'probe it', requestId: 'req-1' }).result).outcome).toBe('success');
    expect((await host.send(sessionId, { input: 'again', metadata: { principal: 'live' } }).result).outcome).toBe('success');

    expect(asked).toEqual([{ sessionId, ownerId: 'ada', harnessId: 'default', requestId: 'req-1', attempt: 2, delegation: { scopes: ['probe'] } }]);
    expect(seenByTool).toEqual([{ principal: 'svc-ada' }, { principal: 'live' }]);
    expect(JSON.stringify((await log.inspect(sessionId)))).not.toContain('svc-ada');
    await host.close();
  });

  test('a replay with no provider runs with metadata undefined and its request started says metadata none and the ephemeral fields', async () => {
    const seenByTool: unknown[] = [];
    const { host, log } = await setup(createModel(callsTool('probe')).model, undefined, { executables: [metadataProbe(seenByTool)] });
    const { session: { sessionId } } = await log.create('default', 'u');
    await owe(log, sessionId, 'req-1', 'probe it', { ephemeral: ['metadata', 'on'] });
    log.evict(sessionId);
    const started = notice(host, sessionId, 'request started');

    await host.recover();
    expect((await host.send(sessionId, { input: 'probe it', requestId: 'req-1' }).result).outcome).toBe('success');

    expect(await started).toMatchObject({ details: { requestId: 'req-1', attempt: 2, deliver: 'queue', replay: { metadata: 'none', ephemeral: ['metadata', 'on'] } } });
    expect(seenByTool).toEqual([undefined]);
    await host.close();
  });

  test('an owed steer replayed with no turn to join starts a turn of its own, and its request started says steer', async () => {
    const { host, log } = await setup(createModel().model);
    const { session: { sessionId } } = await log.create('default', 'u');
    await owe(log, sessionId, 'req-1', 'steer me', { deliver: 'steer' });
    log.evict(sessionId);
    const started = notice(host, sessionId, 'request started');

    await host.recover();
    expect((await host.send(sessionId, { input: 'steer me', requestId: 'req-1' }).result).outcome).toBe('success');

    expect(await started).toMatchObject({ details: { requestId: 'req-1', attempt: 2, deliver: 'steer', replay: { metadata: 'none' } } });
    await host.close();
  });

  test('the replay bound is the harness\'s resolved hookTimeoutMs, not what the caller\'s config says later', async () => {
    const { model, calls } = createModel();
    const loopConfig = { budget: { maxIterations: 6, maxDurationMs: 10_000 }, hookTimeoutMs: 30 };
    const { host, log } = await serve(sqliteStore({ dir: ':memory:' }), config(model, { loopConfig }), { replayMetadata: () => new Promise(() => { }) });
    // `serve` spreads the config, so the harness was opened with this very object.
    loopConfig.hookTimeoutMs = 0;
    const { session: { sessionId } } = await log.create('default', 'u');
    await owe(log, sessionId, 'req-1', 'pay');
    log.evict(sessionId);

    await host.recover();
    const result = await host.send(sessionId, { input: 'pay', requestId: 'req-1' }).result;

    expect(result.outcome).toBe('failure');
    expect(result.error?.code).toBe(CoreErrors.HOOK_TIMEOUT.code);
    expect(calls).toHaveLength(0);
    await host.close();
  });

  test('a provider that throws fails the attempt as a non-committed failure and settles the request', async () => {
    const { model, calls } = createModel();
    const { host, log } = await serve(sqliteStore({ dir: ':memory:' }), config(model), { async replayMetadata() { throw new Error('credential service down'); } });
    const { session: { sessionId } } = await log.create('default', 'u');
    await owe(log, sessionId, 'req-1', 'pay');
    log.evict(sessionId);
    const settled = notice(host, sessionId, 'request settled');

    await host.recover();
    const result = await host.send(sessionId, { input: 'pay', requestId: 'req-1' }).result;

    expect(result.outcome).toBe('failure');
    expect(result.terminationReason).toContain('credential service down');
    expect(calls).toHaveLength(0);
    expect(await settled).toMatchObject({ details: { requestId: 'req-1', attempt: 2, outcome: 'failure' } });
    expect(await requestOps(log)).toEqual(['admitted:req-1', 'attempt:req-1', 'settled:req-1']);
    expect((await log.requests(sessionId)).settled.get('req-1')?.result).toEqual(result);
    await host.close();
  });

  test('a cold recovery bounds concurrent reads and visits every requested slot', async () => {
    const blobs = new MemoryBlobs();
    let active = 0;
    let peak = 0;
    const read = spyOn(blobs, 'get').mockImplementation(async () => {
      peak = Math.max(peak, ++active);
      await Promise.resolve();
      --active;

      return undefined;
    });
    const store = sqliteStore({ dir: tempDir('host-cold-'), slots: 16, blobs });
    const { host } = await serve(store, config(createModel().model));

    await host.recover({ slots: [1, 2, 4, 6, 8, 9, 12] });
    expect(read).toHaveBeenCalledTimes(7);
    expect(peak).toBe(4);

    await host.recover();
    expect(read).toHaveBeenCalledTimes(16);
    expect(peak).toBe(4);
    await host.close();
  });

  test('a slot released during a boot scan is skipped before its read starts', async () => {
    const store = sqliteStore({ dir: tempDir('host-scan-'), slots: 8 });
    const barrier = Promise.withResolvers<void>();
    const read = spyOn(store, 'pendingSessions').mockImplementation(async () => {
      await barrier.promise;

      return [];
    });
    const { host } = await serve(store, config(createModel().model));
    const scan = host.recover();
    await host.release(7);
    barrier.resolve();

    expect(await scan).toEqual({ sessions: 0, pending: 0, failed: [] });
    expect(read).not.toHaveBeenCalledWith(7);
    expect(read).toHaveBeenCalledTimes(7);
    await host.close();
  });

  test('recover() over a fresh directory creates no slot file', async () => {
    const dir = join(tempDir('host-fresh-recover-'), 'store');
    const { host, log } = await serve(sqliteStore({ dir, slots: 16 }), config(createModel().model));

    expect(await host.recover()).toEqual({ sessions: 0, pending: 0, failed: [] });
    expect(readdirSync(dir)).toEqual([]);
    expect(log.store.openHandles).toBe(0);
    await host.close();
  });

  test('recover() spawns every session with pending work across the slots it is given, drains them serially per session, and a second call finds nothing', async () => {
    const dir = tempDir('host-inbox-recover-');
    // Of two slots, `u2` hashes to slot 0 and `u1` to slot 1.
    const { model, calls } = createModel({ tokenMs: 5 });
    const { host, log } = await serve(sqliteStore({ dir, slots: 2 }), config(model));
    const a = (await log.create('default', 'u2')).session.sessionId;
    const b = (await log.create('default', 'u1')).session.sessionId;
    await log.create('default', 'u2');
    await owe(log, a, 'a-1', 'a one');
    await owe(log, a, 'a-2', 'a two');
    await owe(log, b, 'b-1', 'b one');
    log.evictAll();

    expect(await host.recover({ slots: [1] })).toEqual({ sessions: 1, pending: 1, failed: [] });
    expect(await host.recover()).toEqual({ sessions: 1, pending: 2, failed: [] });
    expect(host.stats().resident).toBe(2);

    const owed: [string, string][] = [['a-1', a], ['a-2', a], ['b-1', b]];
    const retries = owed.map(function ([requestId, sessionId]) { return host.send(sessionId, { input: '', requestId }).result; });
    expect((await Promise.all(retries)).map(function (result) { return result.outcome; })).toEqual(['success', 'success', 'success']);

    const byText = new Map(calls.map(function (call) { return [userTexts(call.messages).at(-1), call]; }));
    expect(calls).toHaveLength(3);
    expect(byText.get('a two')!.startedAt).toBeGreaterThanOrEqual(byText.get('a one')!.endedAt);
    expect(await host.recover()).toEqual({ sessions: 0, pending: 0, failed: [] });
    expect([await log.store.pendingSessions(0), await log.store.pendingSessions(1)]).toEqual([[], []]);
    await host.close();
    rmSync(dir, { recursive: true, force: true });
  });

  test('recover() reports a session whose log cannot be read and goes on with the rest, and the next scan tries it again', async () => {
    const { model } = createModel();
    const { host, log } = await setup(model);
    const broken = (await log.create('default', 'u')).session.sessionId;
    const healthy = (await log.create('default', 'u')).session.sessionId;
    await owe(log, broken, 'b-1', 'broken');
    await owe(log, healthy, 'h-1', 'healthy');
    log.evictAll();
    const ownerOf = log.ownerOf.bind(log);
    let unreadable = true;
    log.ownerOf = async function (sessionId) {
      if (sessionId === broken && unreadable) {
        throw new Error('disk read failed');
      }

      return ownerOf(sessionId);
    };

    const first = await host.recover();
    unreadable = false;

    expect(first).toMatchObject({ sessions: 1, pending: 1, failed: [{ sessionId: broken, error: { message: expect.stringContaining('disk read failed') } }] });
    expect(await host.recover()).toEqual({ sessions: 1, pending: 1, failed: [] });
    expect((await host.send(healthy, { input: '', requestId: 'h-1' }).result).outcome).toBe('success');
    expect((await host.send(broken, { input: '', requestId: 'b-1' }).result).outcome).toBe('success');
    await host.close();
  });

  test('a turn that fails before committing is settled by the host in its own transaction, and a retry returns that failure', async () => {
    const { model } = createModel();
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    let failNext = true;
    onTurnSave(log, async function (session, saveOptions, save) {
      if (failNext) {
        failNext = false;
        throw new Error('disk full');
      }

      return save(session, saveOptions);
    });
    const settled = notice(host, id, 'request settled');

    const failed = await host.send(id, { input: 'hi', requestId: 'req-1' }).result;
    const event = await settled;
    const page = await log.store.changes(0, { lineage: await currentLineage(log.store), after: 0 });
    // The settlement is the slot's last commit: nothing wrote after the host settled it.
    const last = page.kind === 'changes' ? page.changes.at(-1) : undefined;

    expect(failed.outcome).toBe('failure');
    expect(event?.type === 'execution.progress' ? event.details : undefined).toEqual({ requestId: 'req-1', attempt: 1, outcome: 'failure' });
    expect(Object.hasOwn(event!, 'rootExecutionId')).toBe(false);
    expect(last?.kind === 'records' && last.records.map(function (record) { return record.kind; }).at(-1)).toBe('request');
    expect(last?.kind === 'records' && last.records.some(function (record) { return record.kind === 'state'; })).toBe(false);
    expect((await log.requests(id)).settled.get('req-1')?.result).toEqual(asSettled(failed));

    const retry = host.send(id, { input: 'hi', requestId: 'req-1' });

    expect(await retry.admitted).toEqual({ kind: 'repeated', requestId: 'req-1' });
    expect(await retry.result).toEqual(asSettled(failed));
    await host.close();
  });

  test('a structured answer over the record cap still commits and settles: the stored copy leaves structured out and says so, and a retry returns it', async () => {
    const answer = JSON.stringify({ items: 'x'.repeat(140 * 1024) });
    const { model, calls } = createModel({ tokens: 1, tokenMs: 0, reply: function () { return answer; }, chat: {} });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });

    const turn = host.send(id, { input: 'list them', requestId: 'req-1', outputSchema: z.object({ items: z.string() }) });
    const events = await collect(turn.events);
    const first = await turn.result;
    const committed = events.find(function (event) { return event.type === 'execution.progress' && event.message === 'session committed'; });
    const retry = host.send(id, { input: 'list them', requestId: 'req-1' });
    const retryEvents = await collect(retry.events);

    expect(first).toMatchObject({ outcome: 'success', text: answer, structured: { items: 'x'.repeat(140 * 1024) } });
    expect(committed).toMatchObject({ details: { trimmed: ['structured'] } });
    expect(await retry.result).toEqual({ ...asSettled(first), structured: undefined });
    expect(retryEvents[1]).toMatchObject({ message: 'request settled earlier', details: { requestId: 'req-1', outcome: 'success', trimmed: ['structured'] } });
    expect(calls).toHaveLength(1);
    expect(userTexts(messagesOf((await log.get(id))!.spine))).toEqual(['list them']);
    await host.close();
  });

  test('a turn whose save is refused part way leaves nothing behind: the host\'s settlement commits alone, a retry returns it without running, and the log stays readable', async () => {
    const { model, calls } = createModel({ tokens: 1, tokenMs: 0 });
    const { host, log } = await setup(model, undefined, { initialSessionState: { blob: 'x'.repeat(300 * 1024) } });
    const id = await host.create({ ownerId: 'u' });
    const settled = notice(host, id, 'request settled');

    const failed = await host.send(id, { input: 'hi', requestId: 'req-1' }).result;
    await settled;
    const retry = host.send(id, { input: 'hi', requestId: 'req-1' });
    const retried = await retry.result;
    log.evictAll();

    expect(failed.outcome).toBe('failure');
    expect(await retry.admitted).toEqual({ kind: 'repeated', requestId: 'req-1' });
    expect(retried).toEqual(asSettled(failed));
    expect(calls).toHaveLength(1);
    expect(await requestOps(log)).toEqual(['admitted:req-1', 'settled:req-1']);
    expect((await log.get(id))!.spine).toEqual([]);
    expect((await log.requests(id)).settled.get('req-1')?.result).toEqual(asSettled(failed));
    await host.close();
  });

  test('a replayed turn with no listener ends at the loop\'s duration bound and settles', async () => {
    const endless: Model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
      await new Promise<never>(function (_, reject) {
        params.ctx.signal?.addEventListener('abort', function () { reject(params.ctx.signal?.reason); });
      });
      throw new Error('unreachable');
    });
    const { host, log } = await serve(sqliteStore({ dir: ':memory:' }), config(endless, { loopConfig: { budget: { maxIterations: 6, maxDurationMs: 100 }, retry: { maxRetries: 0 } } }));
    const { session: { sessionId } } = await log.create('default', 'u');
    await owe(log, sessionId, 'req-1', 'never ends');
    log.evict(sessionId);
    const startedAt = performance.now();

    await host.recover();
    await until(async function () { return host.stats().queued === 0 && host.stats().inFlight === 0 && (await log.requests(sessionId)).pending.length === 0; });

    expect(performance.now() - startedAt).toBeLessThan(2_000);
    expect((await log.requests(sessionId)).settled.get('req-1')?.result?.outcome).toBe('budget_exhausted');
    expect(host.stats()).toEqual({ resident: 1, inFlight: 0, queued: 0 });
    await host.close();
  });

  test('two sends in one tick admit in send order and run in that order after a rebuild', async () => {
    const dir = tempDir('host-inbox-order-');
    const slow = createModel({ tokens: 500, tokenMs: 10 });
    const { host: first } = await serve(sqliteStore({ dir, slots: 1 }), config(slow.model), { closeTimeoutMs: 50 });
    const id = await first.create({ ownerId: 'u' });
    const running = first.send(id, { input: 'busy' });
    await untilStreaming(running.events);
    const sent = [first.send(id, { input: 'a', requestId: 'req-a' }), first.send(id, { input: 'b', requestId: 'req-b' })];
    const admitted = await Promise.all(sent.map(function (turn) { return turn.admitted; }));
    await first.close();

    expect(admitted.map(function (admission) { return admission.kind === 'admitted' ? admission.committed.position : undefined; })).toEqual([3, 4]);

    const fast = createModel();
    const { host: second } = await serve(sqliteStore({ dir, slots: 1 }), config(fast.model));
    await second.recover();
    await Promise.all([second.send(id, { input: 'b', requestId: 'req-b' }).result, second.send(id, { input: 'a', requestId: 'req-a' }).result]);

    expect(fast.calls.map(function (call) { return userTexts(call.messages).at(-1); })).toEqual(['a', 'b']);
    expect(fast.calls[1]!.startedAt).toBeGreaterThanOrEqual(fast.calls[0]!.endedAt);
    await second.close();
    rmSync(dir, { recursive: true, force: true });
  });

  test('a settled request\'s afterTurn still runs once, after the settlement is durable', async () => {
    const seen: string[][] = [];
    const { model } = createModel({ tokens: 1, tokenMs: 1 });
    const { host, log } = await serve(sqliteStore({ dir: ':memory:' }), config(model, { on: { async afterTurn() { seen.push(await requestOps(log)); } } }));
    const id = await host.create({ ownerId: 'u' });

    await collect(host.send(id, { input: 'one', requestId: 'req-1' }).events);
    await host.send(id, { input: 'one', requestId: 'req-1' }).result;

    expect(seen).toEqual([['settled:req-1']]);
    await host.close();
  });

  test('a delegation that is not JSON, or a requestId over 256 characters, refuses VALIDATION_FAILED before admission', async () => {
    const { model, calls } = createModel();
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const notJson = host.send(id, { input: 'hi', delegation: { scopes: [1n] } as unknown as JsonValue });
    const tooLong = host.send(id, { input: 'hi', requestId: 'r'.repeat(257) });

    expect(await notJson.admitted).toMatchObject({ kind: 'refused', error: { code: 'VALIDATION_FAILED' } });
    expect(await tooLong.admitted).toMatchObject({ kind: 'refused', error: { code: 'VALIDATION_FAILED' } });
    expect((await notJson.result).outcome).toBe('failure');
    expect(calls).toHaveLength(0);
    expect(await requestRecords(log)).toEqual([]);
    await host.close();
  });

  test('a replay refused SESSION_BUSY leaves the request pending, settles nothing, evicts the actor, and a later recover() on the same host retries it', async () => {
    const store = leasingStore(sqliteStore({ dir: ':memory:' }));
    const { host, log } = await serve(store, config(createModel().model));
    const { session: { sessionId: id } } = await log.create('default', 'u');
    await owe(log, id, 'req-1', 'one');
    log.evictAll();
    const held = (await new SessionLog(store).open(id))!;
    const seen = notices(host, id);

    expect(await host.recover()).toEqual({ sessions: 1, pending: 1, failed: [] });
    await until(function () { return noticed(seen, 'actor evicted').some(function (details) { return details.reason === 'busy'; }); });
    expect(host.stats().resident).toBe(0);
    expect(await requestOps(log)).toEqual(['admitted:req-1']);
    expect(noticed(seen, 'request write failed')).toMatchObject([{ op: 'attempt', code: 'SESSION_BUSY' }]);

    await held.release();
    expect(await host.recover()).toEqual({ sessions: 1, pending: 1, failed: [] });
    expect((await host.send(id, { input: '', requestId: 'req-1' }).result).outcome).toBe('success');
    // Settled, the admission and the attempt are below the retention floor and pruned.
    expect(await requestOps(log)).toEqual(['settled:req-1']);
    expect((await log.requests(id)).settled.get('req-1')?.attempt).toBe(2);
    await host.close();
  });

  test('a turn whose open is refused SESSION_BUSY leaves its request pending, settles nothing, evicts the actor, and a retry once the lease is released runs it', async () => {
    const store = leasingStore(sqliteStore({ dir: ':memory:' }));
    const { host, log } = await serve(store, config(createModel().model));
    const id = await host.create({ ownerId: 'u' });
    const holder = new SessionLog(store);
    let held: Awaited<ReturnType<typeof holder.open>> | undefined;
    const admit = log.admit.bind(log);
    // The lease is taken between the admission's release and the turn's open.
    log.admit = async function (sessionId, admission) {
      const outcome = await admit(sessionId, admission);
      held = await holder.open(sessionId);

      return outcome;
    };
    const seen = notices(host, id);
    const turn = host.send(id, { input: 'go', requestId: 'req-1' });

    expect((await turn.result).error?.code).toBe('SESSION_BUSY');
    await until(function () { return noticed(seen, 'actor evicted').some(function (details) { return details.reason === 'busy'; }); });
    expect(noticed(seen, 'request write failed')).toEqual([]);
    expect(await requestOps(log)).toEqual(['admitted:req-1']);

    log.admit = admit;
    await held!.release();
    expect((await host.send(id, { input: 'go', requestId: 'req-1' }).result).outcome).toBe('success');
    expect((await log.requests(id)).settled.get('req-1')?.attempt).toBe(2);
    await host.close();
  });
});

describe('request notices on the session channel', () => {
  /** The session's channel from now until `done` says the events seen so far are enough. */
  function follow(host: Host, sessionId: string, done: (seen: readonly HostEvent[]) => boolean, after?: number): { seen: HostEvent[]; ended: Promise<void> } {
    const seen: HostEvent[] = [];
    const ended = (async function () {
      for await (const event of host.subscribe(sessionId, after === undefined ? undefined : { after })) {
        seen.push(event);

        if (done(seen)) {
          break;
        }
      }
    })();

    return { seen, ended };
  }

  function isTopLevelStart(event: HostEvent): boolean {
    return event.type === 'execution.started' && event.producer.kind === 'turn' && event.producer.parentExecutionId === undefined;
  }

  function messageOf(event: HostEvent): string | undefined {
    return event.type === 'execution.progress' ? event.message : undefined;
  }

  test.each(['queue', 'steer'] as const)('a %s send that runs alone: request admitted carries deliver, and request started names the turn immediately before its start', async (deliver) => {
    const { model } = createModel();
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const channel = follow(host, id, function (seen) { return terminals(seen).length === 1; });

    await host.send(id, { input: 'hi', requestId: 'req-1', deliver }).result;
    await channel.ended;

    const admitted = channel.seen.findIndex(function (event) { return messageOf(event) === 'request admitted'; });
    const started = channel.seen.findIndex(function (event) { return messageOf(event) === 'request started'; });
    const start = channel.seen[started + 1]!;

    expect(channel.seen[admitted]).toMatchObject({ producer: { kind: 'host' }, details: { requestId: 'req-1', deliver } });
    expect(admitted).toBeLessThan(started);
    expect(channel.seen[started]).toMatchObject({ producer: { kind: 'host' }, details: { requestId: 'req-1', attempt: 1, deliver, executionId: start.executionId } });
    expect(channel.seen[started]!.type === 'execution.progress' && channel.seen[started]!.details).not.toHaveProperty('replay');
    expect(isTopLevelStart(start)).toBe(true);
    await host.close();
  });

  test('a turn that compacts at entry: request started comes immediately before the root\'s start, ahead of the compaction', async () => {
    const keepLast = { compact: (ctx: { messages: readonly Message[] }) => ({ messages: ctx.messages.slice(-1) }) };
    const { model } = createModel({ tokenMs: 0, chat: { compaction: { strategy: keepLast } } });
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    await host.send(id, { input: 'one' }).result;
    await host.send(id, { input: 'two' }).result;
    const channel = follow(host, id, function (seen) { return terminals(seen).length === 1; });

    await host.send(id, { input: 'three', requestId: 'req-3' }).result;
    await channel.ended;

    const started = channel.seen.findIndex(function (event) { return messageOf(event) === 'request started'; });
    const compaction = channel.seen.findIndex(function (event) { return event.producer.id === 'middleware:compaction-strategy'; });
    const start = channel.seen[started + 1]!;

    expect(compaction).toBeGreaterThan(started + 1);
    expect(channel.seen[compaction]).toMatchObject({ type: 'execution.started', producer: { parentExecutionId: start.executionId } });
    expect(isTopLevelStart(start)).toBe(true);
    expect(channel.seen[started]).toMatchObject({ details: { requestId: 'req-3', executionId: start.executionId } });
    await host.close();
  });

  test('a subscription with `after` at the last seq before the turn began, opened during the turn, replays request started first', async () => {
    const { model } = createModel();
    const { host } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    await host.send(id, { input: 'one' }).result;
    const held = gate();
    const reached = gate();
    const live = follow(host, id, function (seen) { return seen.some(function (event) { return messageOf(event) === 'request started'; }); });
    const turn = host.send(id, { input: 'two', requestId: 'req-2', on: { async beforeModelCall() { reached.open(); await held.opened; } } });
    await reached.opened;
    await live.ended;
    const admitted = live.seen.find(function (event) { return messageOf(event) === 'request admitted'; })!;

    const reconnected = follow(host, id, function (seen) { return terminals(seen).length === 1; }, admitted.seq);
    await until(function () { return reconnected.seen.length > 0; });
    held.open();
    await turn.result;
    await reconnected.ended;

    expect(reconnected.seen[0]).toMatchObject({ seq: admitted.seq + 1, type: 'execution.progress', message: 'request started', details: { requestId: 'req-2' } });
    expect(isTopLevelStart(reconnected.seen[1]!)).toBe(true);
    await host.close();
  });
});

describe('request status folded from the channel', () => {
  function isTopLevelStart(event: HostEvent): boolean {
    return event.type === 'execution.started' && event.producer.kind === 'turn' && event.producer.parentExecutionId === undefined;
  }

  function settledIn(view: RequestView, requestIds: readonly string[]): boolean {
    return requestIds.every(function (requestId) { return view.get(requestId)?.kind === 'settled'; });
  }

  test('a live request goes owed, running on its turn\'s root, then settled, and the seed agrees', async () => {
    const { model } = createModel();
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const status = await followStatus(host, log, id);

    await host.send(id, { input: 'hi', requestId: 'req-1' }).result;
    await until(function () { return settledIn(status.view, ['req-1']); });
    await status.stop();
    const start = status.folds.map(function (fold) { return fold.event; }).find(isTopLevelStart)!;

    expect(changesOf(status, 'req-1')).toEqual([
      { kind: 'owed', seq: expect.any(Number), attempts: 1, deliver: 'queue' },
      { kind: 'running', seq: expect.any(Number), attempt: 1, executionId: start.executionId, deliver: 'queue' },
      { kind: 'settled', attempt: 1, outcome: 'success' },
    ]);
    expect(sortedView(status.view)).toEqual(sortedView(seedRequestView(await log.requests(id))));
    await host.close();
  });

  test('a stop covers the running and the queued request with its halt, both end settled failures, and request cancelled changes nothing', async () => {
    const { model } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const status = await followStatus(host, log, id);
    const running = host.send(id, { input: 'long', requestId: 'req-1' });
    const waiting = host.send(id, { input: 'next', requestId: 'req-2' });
    await untilStreaming(running.events);

    await host.stop(id, { reason: 'operator' });
    await Promise.all([running.result, waiting.result]);
    await until(function () { return settledIn(status.view, ['req-1', 'req-2']); });
    await status.stop();
    const halted = status.folds.find(function (fold) { return fold.event.type === 'execution.progress' && fold.event.message === 'request halted'; })!;
    const cancelled = status.folds.filter(function (fold) { return fold.event.type === 'execution.progress' && fold.event.message === 'request cancelled'; });

    expect(halted.change).toEqual({ kind: 'changed', requestIds: ['req-1', 'req-2'] });
    expect(changesOf(status, 'req-1').map(function (entry) { return entry?.kind === 'settled' ? undefined : entry?.halt?.reason; })).toEqual([undefined, undefined, 'operator', undefined]);
    expect(changesOf(status, 'req-2').map(function (entry) { return entry?.kind === 'settled' ? undefined : entry?.halt?.reason; })).toEqual([undefined, 'operator', undefined]);
    expect(cancelled.map(function (fold) { return fold.change; })).toEqual([{ kind: 'kept' }]);
    expect(status.view.get('req-1')).toEqual({ kind: 'settled', attempt: 1, outcome: 'failure' });
    expect(status.view.get('req-2')).toEqual({ kind: 'settled', attempt: 1, outcome: 'failure' });
    expect(sortedView(status.view)).toEqual(sortedView(seedRequestView(await log.requests(id))));
    await host.close();
  });

  test('a request abandoned at maxAttempts changes once, to settled at its last attempt, and the seed agrees', async () => {
    const { model } = createModel();
    const { host, log } = await setup(model, { maxAttempts: 3 });
    const { session: { sessionId } } = await log.create('default', 'u');
    await owe(log, sessionId, 'req-1', 'poison');
    await log.attempt(sessionId, 'req-1');
    await log.attempt(sessionId, 'req-1');
    log.evict(sessionId);
    const status = await followStatus(host, log, sessionId);

    expect(status.view.get('req-1')).toEqual({ kind: 'owed', seq: 1, attempts: 3, deliver: 'queue' });
    await host.recover();
    await host.send(sessionId, { input: 'poison', requestId: 'req-1' }).result;
    await until(function () { return settledIn(status.view, ['req-1']); });
    await status.stop();

    expect(changesOf(status, 'req-1')).toEqual([{ kind: 'settled', attempt: 3, outcome: 'failure' }]);
    expect(sortedView(status.view)).toEqual(sortedView(seedRequestView(await log.requests(sessionId))));
    await host.close();
  });

  test('a settlement write that fails after the start returns the request to owed, as the seed has it, and a send again runs and settles it', async () => {
    const { model } = createModel();
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    let failNext = true;
    onTurnSave(log, async function (session, saveOptions, save) {
      if (failNext) {
        failNext = false;
        throw new Error('disk full');
      }

      return save(session, saveOptions);
    });
    const settle = log.settle.bind(log);
    log.settle = async function () {
      throw new Error('store down');
    };
    const status = await followStatus(host, log, id);

    expect((await host.send(id, { input: 'hi', requestId: 'req-1' }).result).outcome).toBe('failure');
    await until(function () { return changesOf(status, 'req-1').length === 3; });

    expect(changesOf(status, 'req-1').map(function (entry) { return entry?.kind; })).toEqual(['owed', 'running', 'owed']);
    expect(status.view.get('req-1')).toEqual({ kind: 'owed', seq: expect.any(Number), attempts: 1, deliver: 'queue' });
    expect(sortedView(status.view)).toEqual(sortedView(seedRequestView(await log.requests(id))));

    log.settle = settle;
    expect((await host.send(id, { input: 'hi', requestId: 'req-1' }).result).outcome).toBe('success');
    await until(function () { return settledIn(status.view, ['req-1']); });
    await status.stop();

    expect(changesOf(status, 'req-1').slice(3)).toEqual([
      { kind: 'running', seq: expect.any(Number), attempt: 2, executionId: expect.any(String), deliver: 'queue' },
      { kind: 'settled', attempt: 2, outcome: 'success' },
    ]);
    expect(sortedView(status.view)).toEqual(sortedView(seedRequestView(await log.requests(id))));
    await host.close();
  });

  test('a duplicate send changes nothing: the request changes three times, owed, running and settled', async () => {
    const { model } = createModel();
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const status = await followStatus(host, log, id);

    await host.send(id, { input: 'hi', requestId: 'req-1' }).result;
    await until(function () { return settledIn(status.view, ['req-1']); });
    const duplicate = host.send(id, { input: 'hi', requestId: 'req-1' });

    expect(await duplicate.admitted).toEqual({ kind: 'repeated', requestId: 'req-1' });
    await duplicate.result;
    await sleep(20);
    await status.stop();

    expect(changesOf(status, 'req-1').map(function (entry) { return entry?.kind; })).toEqual(['owed', 'running', 'settled']);
    expect(sortedView(status.view)).toEqual(sortedView(seedRequestView(await log.requests(id))));
    await host.close();
  });

  test('a subscription with an `after` the ring cannot replay from asks for a reseed on its first event', async () => {
    const { model } = createModel();
    const { host, log } = await setup(model, { idleMs: 30 });
    const id = await host.create({ ownerId: 'u' });
    const first = await collect(host.send(id, { input: 'one' }).events);
    const lastSeq = first.at(-1)!.seq;
    await sleep(80);
    const view = seedRequestView(await log.requests(id));
    const answers: RequestViewChange[] = [];
    const subscription = (async function () {
      for await (const event of host.subscribe(id, { after: lastSeq })) {
        answers.push(foldRequestView(view, event));

        if (answers.length === 1) {
          break;
        }
      }
    })();

    await host.send(id, { input: 'two' }).result;
    await subscription;

    expect(answers).toEqual([{ kind: 'reseed' }]);
    await host.close();
  });
});

describe('host stop', () => {
  /** The root execution's start and terminal, as `type` or `type:code`. */
  function rootLifecycle(events: readonly HostEvent[], rootId = events.find(function (event) { return event.producer.kind === 'turn'; })?.executionId): string[] {
    return events
      .filter(function (event) { return event.executionId === rootId && (event.type === 'execution.started' || isTerminalEvent(event)); })
      .map(function (event) { return event.type === 'execution.failed' ? `${event.type}:${event.error.code}` : event.type; });
  }

  function settledCodes(inbox: { settled: ReadonlyMap<string, { attempt?: number; result?: TurnResult }> }, requestIds: readonly string[]): [string, number | undefined, string | undefined][] {
    return requestIds.map(function (requestId) {
      const settled = inbox.settled.get(requestId);

      return [requestId, settled?.attempt, settled?.result?.error?.code];
    });
  }

  /** A non-idempotent tool that counts the bodies it starts and runs until its call is cancelled. */
  function untilCancelled(name: string, runs: string[]): ReturnType<typeof createExecutable> {
    return createExecutable({
      name,
      kind: 'action',
      description: 'Runs until cancelled.',
      schema: z.object({}),
      execute: function (_input, ctx) {
        runs.push(name);

        return new Promise<string>(function (_resolve, reject) { ctx.signal?.addEventListener('abort', function () { reject(ctx.signal!.reason); }); });
      },
    });
  }

  /** A store that refuses any append carrying a halt, as a full disk would refuse the stop's write. */
  function refuseHalts(log: SessionLog<SqliteStore>): { mockRestore(): void } {
    const append = log.store.append.bind(log.store);

    return spyOn(log.store, 'append').mockImplementation(function (sessionId, request) {
      if (request.rows.some(function (row) { return row.stored.includes('"op":"halt"'); })) {
        throw new Error('disk full');
      }

      return append(sessionId, request);
    });
  }

  function callsOnce(name: string): ModelOptions {
    return {
      reply(_messages, call) {
        return call === 0 ? [{ name, toolUseId: 'tu-0', input: {} }] : 'done';
      },
    };
  }

  function toolResultText(messages: readonly Message[], toolUseId: string): string | undefined {
    const block = toolResultsIn(messages).find(function (candidate) { return candidate.toolUseId === toolUseId; });

    return block?.content.map(function (part) { return part.type === 'text' ? part.text : ''; }).join('');
  }

  test.each([['step'], ['turn']] as const)('stop resolves cancelled once its halt is on the feed and before the stopped turn\'s terminal, at commit %s', async (at) => {
    const { model } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model, undefined, { commit: { at } });
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'long', requestId: 'req-run' });
    const order: string[] = [];
    let stopping: Promise<unknown> | undefined;

    for await (const event of running.events) {
      if (event.type === 'execution.partial' && !stopping) {
        stopping = host.stop(id, { reason: 'operator' }).then(async function (stopped) {
          order.push('acknowledged');

          return { stopped, ops: await requestOps(log) };
        });
      }

      if (isTerminalEvent(event) && event.producer.kind === 'turn') {
        order.push('terminal');
      }
    }

    const { stopped, ops } = (await stopping) as { stopped: unknown; ops: string[] };

    expect(order).toEqual(['acknowledged', 'terminal']);
    expect(stopped).toEqual({ kind: 'cancelled', seq: expect.any(Number), committed: { slot: 0, position: 3, lineage: await currentLineage(log.store) } });
    expect(ops.slice(0, 2)).toEqual(['admitted:req-run', 'halt:cancel']);
    await host.close();
  });

  test('stop with nothing owed resolves idle and writes nothing', async () => {
    const { host, log } = await setup(createModel().model);
    const id = await host.create({ ownerId: 'u' });
    await host.send(id, { input: 'hi' }).result;
    const before = await currentHead(log.store);

    expect(await host.stop(id)).toEqual({ kind: 'idle' });
    expect(await host.stop('never-created')).toEqual({ kind: 'idle' });
    expect(await currentHead(log.store)).toBe(before);
    await host.close();
  });

  test('a stop names no caller: whoever holds the id cancels the running turn and writes the halt', async () => {
    const hold = gate();
    const reached = gate();
    const model = chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      reached.open();
      await hold.opened;
      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'done' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] }, stopReason: 'end_turn' };
    });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'ada' });
    const running = host.send(id, { input: 'first' });
    await reached.opened;

    expect(await host.stop(id)).toMatchObject({ kind: 'cancelled' });
    expect((await requestRecords(log)).filter(function (record) { return record.op === 'halt'; })).toHaveLength(1);
    hold.open();
    expect((await running.result).error?.code).toBe('CANCELLED');
    await host.close();
  });

  test('a stop on a session the log does not hold resolves idle, writes nothing and leaves nothing resident', async () => {
    const { host, log } = await setup(createModel().model);
    const before = await currentHead(log.store);

    expect(await host.stop('never-created')).toEqual({ kind: 'idle' });
    expect(await currentHead(log.store)).toBe(before);
    expect(host.stats().resident).toBe(0);
    await host.close();
  });

  test('the stopped caller and a queued caller each see one start and one CANCELLED terminal, the log holds one settlement per request, and the queued one says the stop\'s reason', async () => {
    const { model, calls } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'long', requestId: 'req-run' });
    const queued = host.send(id, { input: 'next', requestId: 'req-q' });
    const runningEvents: HostEvent[] = [];

    for await (const event of running.events) {
      runningEvents.push(event);

      if (event.type === 'execution.partial' && runningEvents.filter(function (seen) { return seen.type === 'execution.partial'; }).length === 1) {
        await queued.admitted;
        expect(await host.stop(id, { reason: 'operator' })).toMatchObject({ kind: 'cancelled' });
      }
    }

    const queuedEvents = await collect(queued.events);
    await queued.result;

    expect(rootLifecycle(runningEvents)).toEqual(['execution.started', 'execution.failed:CANCELLED']);
    expect(rootLifecycle(queuedEvents)).toEqual(['execution.started', 'execution.failed:CANCELLED']);
    expect((await requestOps(log)).filter(function (op) { return op.startsWith('settled:'); }).sort()).toEqual(['settled:req-q', 'settled:req-run']);
    expect((await log.requests(id)).settled.get('req-q')?.result?.terminationReason).toBe('Turn cancelled: operator');
    expect(calls).toHaveLength(1);
    await host.close();
  });

  test('a stop halts naming no request, since the host admitted every one, and reads back a halt that settled none', async () => {
    const { model } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'long', requestId: 'req-run' });
    const halts = spyOn(log, 'halt');

    for await (const event of running.events) {
      if (event.type === 'execution.partial' && halts.mock.calls.length === 0) {
        expect(await host.stop(id, { reason: 'operator' })).toMatchObject({ kind: 'cancelled' });
      }
    }

    expect(halts.mock.calls.map((call) => call[1])).toEqual([{ action: 'cancel', reason: 'operator' }]);
    expect(await halts.mock.results[0]!.value).toEqual({ kind: 'written', claimed: false, seq: expect.any(Number), committed: expect.any(Object) });
    await host.close();
  });

  test('the running request\'s own settlement carries the stop\'s reason, as the queued one\'s does', async () => {
    const { model } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'long', requestId: 'req-run' });
    const queued = host.send(id, { input: 'next', requestId: 'req-q' });

    let stopped = false;

    for await (const event of running.events) {
      if (event.type === 'execution.partial' && !stopped) {
        stopped = true;
        await queued.admitted;
        await host.stop(id, { reason: 'operator' });
      }
    }

    await Promise.all([running.result, queued.result]);
    const settled = (await log.requests(id)).settled;

    expect(settled.get('req-run')?.result?.error?.code).toBe('CANCELLED');
    expect(settled.get('req-run')?.result?.terminationReason).toBe('turn \'turn\' interrupted: Execution cancelled: operator');
    expect(settled.get('req-q')?.result?.terminationReason).toBe('Turn cancelled: operator');
    await host.close();
  });

  test('a call in flight at the stop lands outcome-unknown and is not re-run; the stored result is CANCELLED, and a retry returns it', async () => {
    const runs: string[] = [];
    const { model, calls } = createModel(callsOnce('slow'));
    const { host, log } = await setup(model, undefined, { executables: [untilCancelled('slow', runs)] });
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'go', requestId: 'req-1' });

    for await (const event of running.events) {
      if (event.type === 'execution.started' && event.producer.name === 'slow') {
        await host.stop(id, { reason: 'operator' });
      }
    }

    const result = await running.result;
    const stored = (await log.requests(id)).settled.get('req-1');
    const retry = host.send(id, { input: 'go', requestId: 'req-1' });

    expect(toolResultText(messagesOf((await log.inspect(id))!.entries), 'tu-0')).toBe('Action "slow" was interrupted: the call was cancelled before it returned a result. Its outcome is unknown, and it was not run again.');
    expect(stored?.result?.error?.code).toBe('CANCELLED');
    expect(await retry.result).toEqual(asSettled(result));
    expect({ runs: runs.length, calls: calls.length }).toEqual({ runs: 1, calls: 1 });
    await host.close();
  });

  test('a batch decided before the stop and started after it runs no body: its calls are answered interrupted', async () => {
    const runs: string[] = [];
    let id = '';
    const { model } = createModel(callsOnce('counter'));
    const { host, log } = await setup(model, undefined, {
      executables: [untilCancelled('counter', runs)],
      on: {
        async afterModelCall() {
          await host.stop(id, { reason: 'operator' });
        },
      },
    });
    id = await host.create({ ownerId: 'u' });

    const result = await host.send(id, { input: 'go', requestId: 'req-1' }).result;
    const messages = messagesOf((await log.inspect(id))!.entries);

    expect(result.error?.code).toBe('CANCELLED');
    expect(runs).toEqual([]);
    expect(toolResultText(messages, 'tu-0')).toStartWith('Action "counter" was interrupted');
    await host.close();
  });

  test('a stop while a sub-agent runs ends the branch\'s turn CANCELLED with a committed state and no request record, and the parent\'s result for the call is the interrupted one', async () => {
    const child = await openHarness({ store: memoryStore(), ...config(createModel({ tokens: 100, tokenMs: 20 }).model) });
    const research = child.asExecutable({ name: 'research', description: 'Delegates.', schema: z.object({ query: z.string() }) });
    const { model } = createModel({ reply: function (_messages, call) { return call === 0 ? [{ name: 'research', toolUseId: 'tu-0', input: { query: 'q' } }] : 'done'; } });
    const { host, log } = await setup(model, undefined, { executables: [research] });
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'go', requestId: 'req-1' });
    const events: HostEvent[] = [];
    let branchRoot: string | undefined;

    for await (const event of running.events) {
      events.push(event);
      const rootId = events.find(function (seen) { return seen.producer.kind === 'turn'; })?.executionId;

      if (branchRoot === undefined && event.type === 'execution.started' && event.producer.kind === 'turn' && event.executionId !== rootId) {
        branchRoot = event.executionId;
      }

      if (branchRoot !== undefined && event.type === 'execution.partial' && event.executionId !== rootId && events.filter(function (seen) { return seen.type === 'execution.partial'; }).length === 1) {
        await host.stop(id, { reason: 'operator' });
      }
    }

    await running.result;
    const branchId = (await log.branches(id))[0]!.sessionId;
    const page = await log.store.changes(0, { after: 0 });
    const branchKinds = page.kind === 'changes' ? page.changes.flatMap(function (change) { return change.kind === 'records' && change.sessionId === branchId ? change.records.map(function (record) { return record.kind; }) : []; }) : [];

    expect(rootLifecycle(events, branchRoot)).toEqual(['execution.started', 'execution.failed:CANCELLED']);
    expect(branchKinds).toContain('state');
    expect(branchKinds).not.toContain('request');
    expect(toolResultText(messagesOf((await log.inspect(id))!.entries), 'tu-0')).toStartWith('Action "research" was interrupted');
    await host.close();
    await child.close();
  });

  test('a turn that finished before the stop keeps its real outcome: the stop finds nothing pending, resolves idle and writes nothing', async () => {
    const started = gate();
    const { host, log } = await setup(createModel({ tokens: 1, tokenMs: 1 }).model, undefined, {
      on: {
        async afterTurn(context) {
          started.open();
          await new Promise(function (resolve) { context.signal.addEventListener('abort', resolve); });
        },
      },
    });
    const id = await host.create({ ownerId: 'u' });
    const turn = host.send(id, { input: 'one', requestId: 'req-1' });

    await started.opened;
    const before = await currentHead(log.store);

    expect(await host.stop(id, { reason: 'operator' })).toEqual({ kind: 'idle' });
    expect((await turn.result).outcome).toBe('success');
    expect(await currentHead(log.store)).toBe(before);
    expect(await requestOps(log)).not.toContain('halt:cancel');
    expect((await log.requests(id)).settled.get('req-1')?.result?.outcome).toBe('success');
    await host.close();
  });

  test('stop on a session that is not resident writes one halt behind its recovery, and the host settles every pending request CANCELLED with no attempt record', async () => {
    const { model, calls } = createModel();
    const { host, log } = await setup(model);
    const { session: { sessionId } } = await log.create('default', 'u');
    await owe(log, sessionId, 'req-1', 'owed first');
    await owe(log, sessionId, 'req-2', 'owed second');
    log.evict(sessionId);

    expect(await host.stop(sessionId, { reason: 'operator' })).toMatchObject({ kind: 'cancelled', seq: 3 });
    await until(async function () { return (await log.requests(sessionId)).pending.length === 0; });

    expect(await requestOps(log)).toEqual(['admitted:req-1', 'admitted:req-2', 'halt:cancel', 'settled:req-1', 'settled:req-2']);
    expect(settledCodes(await log.requests(sessionId), ['req-1', 'req-2'])).toEqual([['req-1', 1, 'CANCELLED'], ['req-2', 1, 'CANCELLED']]);
    expect((await log.requests(sessionId)).settled.get('req-1')?.result?.terminationReason).toBe('Turn cancelled: operator');
    expect(calls).toHaveLength(0);
    await host.close();
  });

  test('a stop whose halt the store refuses still ends the running turn, which cannot commit past the refused write and is settled with that refusal; it holds the queue, says so on the stream, and a later stop that writes covers what it held', async () => {
    const { model, calls } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const refused = refuseHalts(log);
    const failed = notice(host, id, 'request write failed');
    const running = host.send(id, { input: 'long', requestId: 'req-run' });
    const queued = host.send(id, { input: 'next', requestId: 'req-q' });
    await untilStreaming(running.events);
    await queued.admitted;

    const startedAt = performance.now();
    const degraded = await host.stop(id, { reason: 'operator' });
    const result = await running.result;
    const unwound = performance.now() - startedAt;
    await sleep(50);

    expect(degraded).toEqual({ kind: 'not-durable', error: expect.objectContaining({ code: 'UNHANDLED', message: 'disk full' }) });
    expect(result.error).toMatchObject({ code: 'UNHANDLED', message: 'disk full' });
    expect(settledCodes(await log.requests(id), ['req-run'])).toEqual([['req-run', 1, 'UNHANDLED']]);
    expect(unwound).toBeLessThan(4 * FINALIZER_BUDGET_MS);
    expect(await failed).toMatchObject({ details: { op: 'halt', code: 'UNHANDLED' } });
    expect(calls).toHaveLength(1);
    expect((await log.requests(id)).pending.map(function (request) { return request.requestId; })).toEqual(['req-q']);

    refused.mockRestore();

    expect(await host.stop(id, { reason: 'operator' })).toMatchObject({ kind: 'cancelled' });
    expect((await queued.result).error?.code).toBe('CANCELLED');
    expect(settledCodes(await log.requests(id), ['req-q'])).toEqual([['req-q', 1, 'CANCELLED']]);
    expect(calls).toHaveLength(1);
    await host.close();
  });

  test('a send admitted after a not-durable stop joins the hold: it is admitted, runs nothing, and the next stop that writes cancels it', async () => {
    const { model, calls } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const refused = refuseHalts(log);
    const running = host.send(id, { input: 'long', requestId: 'req-run' });
    await untilStreaming(running.events);

    expect(await host.stop(id, { reason: 'operator' })).toMatchObject({ kind: 'not-durable' });
    await running.result;
    const late = host.send(id, { input: 'late', requestId: 'req-late' });
    let settled = false;
    void late.result.then(function () { settled = true; });

    expect(await late.admitted).toMatchObject({ kind: 'admitted', requestId: 'req-late' });
    await sleep(50);
    expect({ settled, calls: calls.length }).toEqual({ settled: false, calls: 1 });

    refused.mockRestore();

    expect(await host.stop(id, { reason: 'operator' })).toMatchObject({ kind: 'cancelled' });
    expect((await late.result).error?.code).toBe('CANCELLED');
    expect(calls).toHaveLength(1);
    await host.close();
  });

  test('a replay flagged by a halt the actor never saw settles CANCELLED when it dequeues, and runs nothing', async () => {
    const { model, calls } = createModel();
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    await host.send(id, { input: 'first' }).result;
    // Another writer's admission and halt, behind the resident actor's back.
    await owe(log, id, 'req-other', 'owed');
    await log.halt(id, { action: 'cancel', reason: 'elsewhere' });

    const retry = host.send(id, { input: 'owed', requestId: 'req-other' });

    expect(await retry.admitted).toEqual({ kind: 'repeated', requestId: 'req-other' });
    expect((await retry.result).error?.code).toBe('CANCELLED');
    expect(calls).toHaveLength(1);
    expect((await requestOps(log)).filter(function (op) { return op.endsWith(':req-other'); })).toEqual(['admitted:req-other', 'settled:req-other']);
    await host.close();
  });

  test('stop on a closed host resolves not-durable with HOST_CLOSED', async () => {
    const { host } = await setup(createModel().model);
    const id = await host.create({ ownerId: 'u' });
    await host.close();

    expect(await host.stop(id)).toEqual({ kind: 'not-durable', error: expect.objectContaining({ code: 'HOST_CLOSED' }) });
  });

  test('stop on a session whose log cannot be read resolves not-durable with the read\'s error and leaves nothing resident', async () => {
    const { host, log } = await setup(createModel().model);
    const { session: { sessionId } } = await log.create('default', 'u');
    log.evict(sessionId);
    const ownerOf = log.ownerOf.bind(log);
    let throwOnce = true;
    log.ownerOf = async function (id: string) {
      if (throwOnce) {
        throwOnce = false;
        throw new Error('object store unreachable');
      }

      return ownerOf(id);
    };

    expect(await host.stop(sessionId)).toEqual({ kind: 'not-durable', error: expect.objectContaining({ code: 'UNHANDLED', message: 'object store unreachable' }) });
    expect(host.stats().resident).toBe(0);
    await host.close();
  });

  test('an empty reason is the default one, in the record and in the settlement', async () => {
    const { model } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'long', requestId: 'req-run' });
    const queued = host.send(id, { input: 'next', requestId: 'req-q' });
    await untilStreaming(running.events);
    await queued.admitted;

    await host.stop(id, { reason: '' });
    await Promise.all([running.result, queued.result]);

    expect((await requestRecords(log)).find(function (record) { return record.op === 'halt'; })).toMatchObject({ reason: 'stopped by host' });
    expect((await log.requests(id)).settled.get('req-q')?.result?.terminationReason).toBe('Turn cancelled: stopped by host');
    await host.close();
  });

  test('a held queue ends HOST_CLOSED at close and stays pending in the log', async () => {
    const { model, calls } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    refuseHalts(log);
    const running = host.send(id, { input: 'long', requestId: 'req-run' });
    const queued = host.send(id, { input: 'next', requestId: 'req-q' });
    await untilStreaming(running.events);
    await queued.admitted;
    await host.stop(id, { reason: 'operator' });
    await running.result;
    const pending = (await log.requests(id)).pending.map(function (request) { return request.requestId; });
    await host.close();

    expect((await queued.result).error?.code).toBe('HOST_CLOSED');
    expect(pending).toEqual(['req-q']);
    expect(calls).toHaveLength(1);
  });

  /** Two hosts, each over its own harness and log, on one store: two nodes sharing a session's store. */
  async function twoNodes(modelA: Model, modelB: Model, overrides: Partial<HostConfig> = {}, policy?: Partial<HostPolicy>): Promise<{ a: Served; b: Served }> {
    const store = sqliteStore({ dir: ':memory:' });

    return { a: await serve(store, config(modelA, overrides), { policy }), b: await serve(store, config(modelB, overrides), { policy }) };
  }

  /** The first model call: streamed, then held until `hold` opens; `reached` opens once it is held. */
  function heldFirstCall(hold: Promise<void>, reached: () => void): Model {
    let calls = 0;

    return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      if (calls++ === 0) {
        reached();
        await hold;
      }

      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'done' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] }, stopReason: 'end_turn' };
    });
  }

  const NOT_RUN = 'Action "lookup" was not run again: the request that made this call ended before its result was recorded.';

  test.each([['step'], ['turn']] as const)('a stop on another node fences the running turn at its next commit, at commit %s: the node it ran on settles nothing and lets the session go, the stopping node settles every request CANCELLED once, and its next send runs over a spine with every call answered', async (at) => {
    const bodies: string[] = [];
    const probeStarted = gate();
    const probeHeld = gate();
    function batchTools(node: string): ReturnType<typeof createExecutable>[] {
      return [
        createExecutable({ name: 'lookup', kind: 'action', description: 'Looks up.', schema: z.object({}), idempotent: true, execute: async function (_input, ctx) { bodies.push(`${node}:${ctx.actionId}`); return 'looked up'; } }),
        createExecutable({ name: 'probe', kind: 'action', description: 'Probes.', schema: z.object({}), execute: async function (_input, ctx) {
          bodies.push(`${node}:${ctx.actionId}`);
          probeStarted.open();
          await probeHeld.opened;

          return 'probed';
        } }),
      ];
    }
    const owner = createModel({ reply: function (_messages, call) { return call === 0 ? [{ name: 'lookup', toolUseId: 'tu-1', input: {} }, { name: 'probe', toolUseId: 'tu-2', input: {} }] : 'done'; } });
    const canceller = createModel();
    const store = sqliteStore({ dir: ':memory:' });
    const a = await serve(store, config(owner.model, { commit: { at }, executables: batchTools('a') }));
    const b = await serve(store, config(canceller.model, { commit: { at }, executables: batchTools('b') }));
    const id = await a.host.create({ ownerId: 'u' });
    const evicted = notice(a.host, id, 'actor evicted');
    const running = a.host.send(id, { input: 'go', requestId: 'req-run' });
    const runningEvents = collect(running.events);
    const queued = a.host.send(id, { input: 'next', requestId: 'req-q' });
    await queued.admitted;
    await probeStarted.opened;

    const stopped = await b.host.stop(id, { reason: 'elsewhere' });
    await until(async function () { return (await b.log.requests(id)).pending.length === 0; });
    probeHeld.open();
    const ranEvents = await runningEvents;
    const queuedEvents = await collect(queued.events);
    const ops = await requestOps(b.log);
    const inbox = await b.log.requests(id);
    const next = await b.host.send(id, { input: 'something else', requestId: 'req-next' }).result;
    const firstCall = canceller.calls[0]!.messages;

    expect(stopped).toMatchObject({ kind: 'cancelled' });
    expect(rootLifecycle(ranEvents)).toEqual(['execution.started', 'execution.failed:SESSION_FENCED']);
    expect((await running.result).error?.code).toBe('SESSION_FENCED');
    expect(await evicted).toMatchObject({ details: { reason: 'fenced' } });
    expect(rootLifecycle(queuedEvents)).toEqual(['execution.started', 'execution.failed:CANCELLED']);
    expect(ops.filter(function (op) { return op.startsWith('settled:'); }).sort()).toEqual(['settled:req-q', 'settled:req-run']);
    expect(settledCodes(inbox, ['req-run', 'req-q'])).toEqual([['req-run', 1, 'CANCELLED'], ['req-q', 1, 'CANCELLED']]);
    expect(inbox.settled.get('req-q')?.result?.terminationReason).toBe('Turn cancelled: elsewhere');
    expect(next.outcome).toBe('success');
    expect(canceller.calls).toHaveLength(1);
    expect(validateMessageStructure(firstCall)).toEqual([]);
    expect(toolResultText(firstCall, 'tu-1')).toBe(NOT_RUN);
    expect(toolResultText(firstCall, 'tu-2')).toStartWith('Action "probe" was interrupted');
    expect(bodies.sort()).toEqual(['a:tu-1', 'a:tu-2']);
    await a.host.close();
    await b.host.close();
  });

  test('a stop on another node that lands after the running turn committed resolves idle, writes nothing, and leaves the turn\'s own settlement', async () => {
    const hold = gate();
    const reached = gate();
    const { a, b } = await twoNodes(heldFirstCall(hold.opened, reached.open), createModel().model);
    const id = await a.host.create({ ownerId: 'u' });
    const running = a.host.send(id, { input: 'go', requestId: 'req-run' });
    await reached.opened;
    const halt = b.log.halt.bind(b.log);
    let before = Number.NaN;
    // The owner's commit lands between the stopping node's decision to halt and its claim.
    b.log.halt = async function (sessionId, request) {
      hold.open();
      await running.result;
      before = await currentHead(b.log.store);

      return halt(sessionId, request);
    };

    expect(await b.host.stop(id, { reason: 'elsewhere' })).toEqual({ kind: 'idle' });
    expect(await currentHead(b.log.store)).toBe(before);
    expect((await running.result).outcome).toBe('success');
    expect((await requestOps(a.log)).filter(function (op) { return op.startsWith('halt:'); })).toEqual([]);
    expect((await b.log.inspect(id))!.requests.settled.get('req-run')?.result?.outcome).toBe('success');
    await a.host.close();
    await b.host.close();
  });

  test('a stop from a node whose idle actor\'s cursor another node moved past finds that node\'s running request and settles it CANCELLED', async () => {
    const hold = gate();
    const reached = gate();
    const { a, b } = await twoNodes(heldFirstCall(hold.opened, reached.open), createModel().model);
    const id = await b.host.create({ ownerId: 'u' });
    await b.host.send(id, { input: 'on b', requestId: 'req-b' }).result;
    const running = a.host.send(id, { input: 'go', requestId: 'req-run' });
    await reached.opened;

    const stopped = await b.host.stop(id, { reason: 'elsewhere' });
    await until(async function () { return (await b.log.requests(id)).pending.length === 0; });
    hold.open();

    expect(stopped).toMatchObject({ kind: 'cancelled' });
    expect(settledCodes(await b.log.requests(id), ['req-run'])).toEqual([['req-run', 1, 'CANCELLED']]);
    expect((await running.result).error?.code).toBe('SESSION_FENCED');
    await a.host.close();
    await b.host.close();
  });

  test('a send on a node that created the session, after another node ran a turn, is admitted and runs over that node\'s exchange', async () => {
    const mine = createModel();
    const { a, b } = await twoNodes(mine.model, createModel().model);
    const id = await a.host.create({ ownerId: 'u' });
    await b.host.send(id, { input: 'on b', requestId: 'req-b' }).result;

    const sent = a.host.send(id, { input: 'on a', requestId: 'req-a' });
    await sent.admitted;

    expect((await sent.result).outcome).toBe('success');
    expect(JSON.stringify(mine.calls[0]!.messages)).toContain('on b');
    await a.host.close();
    await b.host.close();
  });

  test('a send on a node whose cursor another node moved past since its own turn is admitted and runs', async () => {
    const { a, b } = await twoNodes(createModel().model, createModel().model);
    const id = await a.host.create({ ownerId: 'u' });
    await a.host.send(id, { input: 'on a', requestId: 'req-a' }).result;
    await b.host.send(id, { input: 'on b', requestId: 'req-b' }).result;

    const sent = a.host.send(id, { input: 'on a again', requestId: 'req-a2' });
    await sent.admitted;

    expect((await sent.result).outcome).toBe('success');
    await a.host.close();
    await b.host.close();
  });

  test('two sends at once on a node whose cursor another node moved past are both admitted and run in admission order', async () => {
    const { a, b } = await twoNodes(createModel().model, createModel().model);
    const id = await a.host.create({ ownerId: 'u' });
    await b.host.send(id, { input: 'on b', requestId: 'req-b' }).result;

    const first = a.host.send(id, { input: 'one', requestId: 'req-1' });
    const second = a.host.send(id, { input: 'two', requestId: 'req-2' });
    await first.admitted;
    await second.admitted;
    await first.result;
    await second.result;
    const inbox = await a.log.requests(id);

    expect([...inbox.settled.keys()].filter(function (requestId) { return requestId !== 'req-b'; })).toEqual(['req-1', 'req-2']);
    expect(inbox.pending).toEqual([]);
    await a.host.close();
    await b.host.close();
  });

  test('a request queued on a node whose mirror never saw the cut ends CANCELLED at its open, calls no model, and settles once', async () => {
    const hold = gate();
    const reached = gate();
    const store = sqliteStore({ dir: ':memory:' });
    const owner = await serve(store, config(heldFirstCall(hold.opened, reached.open)), { policy: { maxInFlight: 1 } });
    const other = await owner.host.create({ ownerId: 'u' });
    const id = await owner.host.create({ ownerId: 'u' });
    const holding = owner.host.send(other, { input: 'holds the only permit' });
    await reached.opened;
    const queued = owner.host.send(id, { input: 'waits', requestId: 'req-q' });
    await queued.admitted;
    const elsewhere = new SessionLog(store);

    expect(await elsewhere.halt(id, { action: 'cancel', reason: 'elsewhere' })).toMatchObject({ kind: 'written' });
    hold.open();
    await holding.result;
    const events = await collect(queued.events);
    const result = await queued.result;

    expect(result.error).toMatchObject({ code: 'CANCELLED', message: 'Turn cancelled: elsewhere' });
    expect(events.some(function (event) { return event.type === 'execution.progress' && event.message === 'request cancelled before it ran'; })).toBe(true);
    const fold = (await owner.log.inspect(id))!;

    expect([fold.requests.pending, fold.requests.settled.has('req-q')]).toEqual([[], true]);
    expect(fold.entries).toEqual([]);
    await owner.host.close();
  });

  type RequestsFold = { readonly requests: { readonly pending: readonly unknown[]; readonly settled: ReadonlyMap<string, { attempt?: number; result?: TurnResult }> } };

  test.each([
    {
      title: 'a resume queued on a node whose mirror never saw the cut ends CANCELLED at its open: the approved body never runs and the session stays paused',
      input: { resume: 'yes', requestId: 'req-r' },
      settled(fold: RequestsFold) {
        expect([fold.requests.pending, fold.requests.settled.has('req-r')]).toEqual([[], true]);
      },
    },
    {
      title: 'a halted new request queued on a paused session whose mirror never saw the cut ends CANCELLED at its open: the pause stays, no body runs, and the request settles once with CANCELLED',
      input: { input: 'a new request', requestId: 'req-q' },
      settled(fold: RequestsFold) {
        expect(settledCodes(fold.requests, ['req-q'])).toEqual([['req-q', 1, 'CANCELLED']]);
        expect(fold.requests.pending).toEqual([]);
      },
    },
  ])('$title', async ({ input, settled }) => {
    const hold = gate();
    const reached = gate();
    const bodies: string[] = [];
    const approvable = createExecutable({
      name: 'probe',
      kind: 'action',
      description: 'Needs approval.',
      schema: z.object({}),
      suspend: { willSuspend: function () { return { mode: 'immediate' as const, value: 'approve?' }; }, approved: function () { return true; } },
      execute: async function (_input, ctx) {
        bodies.push(ctx.actionId!);

        return 'probed';
      },
    });
    const model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
      if (userTexts(params.messages).includes('hold the permit')) {
        reached.open();
        await hold.opened;
      }

      if (!toolResultsIn(params.messages).length && userTexts(params.messages).includes('approve this')) {
        yield { type: 'content_block_start', contentType: 'tool_use', name: 'probe', toolUseId: 'tu-1' };
        yield { type: 'tool_use_input_delta', input: '{}' };
        yield { type: 'content_block_stop' };
        yield { type: 'message_stop', stopReason: 'tool_use' };

        return { message: { role: 'assistant', content: [{ type: 'tool_use', name: 'probe', toolUseId: 'tu-1', input: {} }] }, stopReason: 'tool_use' };
      }

      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'done' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] }, stopReason: 'end_turn' };
    });
    const store = sqliteStore({ dir: ':memory:' });
    const owner = await serve(store, config(model, { executables: [approvable] }), { policy: { maxInFlight: 1 } });
    const id = await owner.host.create({ ownerId: 'u' });
    const other = await owner.host.create({ ownerId: 'u' });
    expect((await owner.host.send(id, { input: 'approve this' }).result).outcome).toBe('suspended');
    const holding = owner.host.send(other, { input: 'hold the permit' });
    await reached.opened;
    const queued = owner.host.send(id, { ...input });
    await queued.admitted;

    expect(await new SessionLog(store).halt(id, { action: 'cancel', reason: 'elsewhere' })).toMatchObject({ kind: 'written' });
    hold.open();
    await holding.result;
    const result = await queued.result;
    const fold = (await owner.log.inspect(id))!;

    expect(result.error).toMatchObject({ code: 'CANCELLED', message: 'Turn cancelled: elsewhere' });
    expect(bodies).toEqual([]);
    expect(fold.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['tu-1'] });
    settled(fold);
    await owner.host.close();
  });

  /** A model whose first call asks for the unsafe `probe` and whose second is held until `hold` opens. */
  function probingModel(hold: Promise<void> = Promise.resolve(), reached: () => void = function () { }): Model {
    let calls = 0;

    return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      if (calls++ === 0) {
        yield { type: 'content_block_start', contentType: 'tool_use', name: 'probe', toolUseId: 'tu-1' };
        yield { type: 'tool_use_input_delta', input: '{}' };
        yield { type: 'content_block_stop' };
        yield { type: 'message_stop', stopReason: 'tool_use' };

        return { message: { role: 'assistant', content: [{ type: 'tool_use', name: 'probe', toolUseId: 'tu-1', input: {} }] }, stopReason: 'tool_use' };
      }

      reached();
      await hold;
      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'done' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] }, stopReason: 'end_turn' };
    });
  }

  function probeTool(bodies: string[], hold?: Promise<void>, started: () => void = function () { }): ReturnType<typeof createExecutable> {
    return createExecutable({ name: 'probe', kind: 'action', description: 'Probes.', schema: z.object({}), execute: async function (_input, ctx) {
      bodies.push(ctx.actionId!);
      started();
      await hold;

      return 'probed';
    } });
  }

  /** Node B's `settle` waits on the returned gate: its settlement lands only once the test says so. */
  function gateSettle(b: Served): { open(): void } {
    const settle = b.log.settle.bind(b.log);
    const held = gate();
    b.log.settle = async function (sessionId, settlement) {
      await held.opened;

      return settle(sessionId, settlement);
    };

    return { open: held.open };
  }

  test.each([['step'], ['turn']] as const)('a stop on this node after another node\'s stop fenced the turn settles the fenced turn\'s request CANCELLED under its own claim, at commit %s: nothing stays pending, and the other node\'s settlement is fenced', async (at) => {
    const probeStarted = gate();
    const probeHeld = gate();
    const bodies: string[] = [];
    const store = sqliteStore({ dir: ':memory:' });
    const a = await serve(store, config(probingModel(), { commit: { at }, executables: [probeTool(bodies, probeHeld.opened, probeStarted.open)] }));
    const b = await serve(store, config(createModel().model, { commit: { at }, executables: [probeTool([])] }));
    const settleGate = gateSettle(b);
    const id = await a.host.create({ ownerId: 'u' });
    const aSeen = notices(a.host, id);
    const bSeen = notices(b.host, id);
    const running = a.host.send(id, { input: 'go', requestId: 'req-run' });
    const ranEvents = collect(running.events);
    await probeStarted.opened;

    expect(await b.host.stop(id, { reason: 'from b' })).toMatchObject({ kind: 'cancelled' });
    expect(await a.host.stop(id, { reason: 'from a' })).toMatchObject({ kind: 'cancelled' });
    probeHeld.open();
    settleGate.open();
    const events = await ranEvents;

    expect(rootLifecycle(events)).toEqual(['execution.started', 'execution.failed:SESSION_FENCED']);
    await until(async function () { return (await a.log.requests(id)).pending.length === 0; });
    await until(function () { return noticed(bSeen, 'request write failed').length > 0; });
    const inbox = await a.log.requests(id);

    expect((await running.result).error?.code).toBe('SESSION_FENCED');
    expect(settledCodes(inbox, ['req-run'])).toEqual([['req-run', 1, 'CANCELLED']]);
    expect(inbox.settled.get('req-run')?.result?.terminationReason).toBe('Turn cancelled: from a');
    expect(noticed(aSeen, 'request cancelled')).toMatchObject([{ requestId: 'req-run', reason: 'from a' }]);
    expect(noticed(aSeen, 'request settled')).toMatchObject([{ requestId: 'req-run' }]);
    expect(noticed(aSeen, 'actor evicted').map(function (details) { return details.reason; })).not.toContain('fenced');
    expect(noticed(bSeen, 'request write failed')).toMatchObject([{ op: 'settled', code: 'SESSION_FENCED' }]);
    expect(bodies).toEqual(['tu-1']);
    await a.host.close();
    await b.host.close();
  });

  test('a stop whose halt lands after the fence evicted its actor drains the request now through a recovering actor, and that actor is evicted stopped', async () => {
    const probeStarted = gate();
    const probeHeld = gate();
    const bodies: string[] = [];
    const store = sqliteStore({ dir: ':memory:' });
    const a = await serve(store, config(probingModel(), { executables: [probeTool(bodies, probeHeld.opened, probeStarted.open)] }));
    const b = await serve(store, config(createModel().model, { executables: [probeTool([])] }));
    const settleGate = gateSettle(b);
    const id = await a.host.create({ ownerId: 'u' });
    const aSeen = notices(a.host, id);
    const bSeen = notices(b.host, id);
    const evicted = notice(a.host, id, 'actor evicted');
    const residentAtRecovery: number[] = [];
    void notice(a.host, id, 'inbox recovered').then(function () { residentAtRecovery.push(a.host.stats().resident); });
    const halt = a.log.halt.bind(a.log);
    a.log.halt = async function (sessionId, request) {
      await evicted;

      return halt(sessionId, request);
    };
    const running = a.host.send(id, { input: 'go', requestId: 'req-run' });
    await probeStarted.opened;

    expect(await b.host.stop(id, { reason: 'from b' })).toMatchObject({ kind: 'cancelled' });
    const stopping = a.host.stop(id, { reason: 'from a' });
    probeHeld.open();
    expect((await running.result).error?.code).toBe('SESSION_FENCED');
    expect(await stopping).toMatchObject({ kind: 'cancelled' });
    await until(async function () { return (await a.log.requests(id)).pending.length === 0; });
    settleGate.open();
    await until(function () { return noticed(bSeen, 'request write failed').length > 0; });
    await until(function () { return a.host.stats().resident === 0; });
    const inbox = await a.log.requests(id);

    expect(settledCodes(inbox, ['req-run'])).toEqual([['req-run', 1, 'CANCELLED']]);
    expect(inbox.settled.get('req-run')?.result?.terminationReason).toBe('Turn cancelled: from a');
    expect(noticed(aSeen, 'inbox recovered')).toMatchObject([{ pending: 1 }]);
    expect(residentAtRecovery).toEqual([1]);
    expect(noticed(aSeen, 'request cancelled')).toMatchObject([{ requestId: 'req-run' }]);
    expect(noticed(aSeen, 'actor evicted').map(function (details) { return details.reason; })).toEqual(['fenced', 'stopped']);
    expect(bodies).toEqual(['tu-1']);
    await a.host.close();
    await b.host.close();
  });

  test('a stop on this node after its own flush was refused settles the fenced turn\'s request CANCELLED, claiming once for the halt and not again for the settlement', async () => {
    const hold = gate();
    const reachedModel = gate();
    const released = gate();
    const releaseHeld = gate();
    const bodies: string[] = [];
    const store = sqliteStore({ dir: ':memory:' });
    // Holds one release, the fenced turn's: armed after b's halt released its own claim, and a's
    // halt, claimed while the turn's release is held, releases its own past the gate.
    let armed = false;
    async function release(): Promise<void> {
      if (!armed) {
        return;
      }

      armed = false;
      released.open();
      await releaseHeld.opened;
    }
    Object.assign(store, { release });
    const a = await serve(store, config(probingModel(hold.opened, reachedModel.open), { commit: { at: 'step' }, executables: [probeTool(bodies)] }));
    const b = await serve(store, config(createModel().model, { commit: { at: 'step' }, executables: [probeTool([])] }));
    const settleGate = gateSettle(b);
    const id = await a.host.create({ ownerId: 'u' });
    const aSeen = notices(a.host, id);
    const bSeen = notices(b.host, id);
    const running = a.host.send(id, { input: 'go', requestId: 'req-run' });
    await reachedModel.opened;

    expect(await b.host.stop(id, { reason: 'from b' })).toMatchObject({ kind: 'cancelled' });
    armed = true;
    hold.open();
    await released.opened;
    const claim = spyOn(store, 'claim');

    expect(await a.host.stop(id, { reason: 'from a' })).toMatchObject({ kind: 'cancelled' });
    expect(claim.mock.calls.length).toBe(1);
    releaseHeld.open();
    expect((await running.result).error?.code).toBe('SESSION_FENCED');
    await until(async function () { return (await a.log.requests(id)).pending.length === 0; });
    settleGate.open();
    await until(function () { return noticed(bSeen, 'request write failed').length > 0; });
    const inbox = await a.log.requests(id);

    expect(claim.mock.calls.length).toBe(1);
    expect(settledCodes(inbox, ['req-run'])).toEqual([['req-run', 1, 'CANCELLED']]);
    expect(inbox.settled.get('req-run')?.result?.terminationReason).toBe('Turn cancelled: from a');
    expect(noticed(aSeen, 'actor evicted').map(function (details) { return details.reason; })).not.toContain('fenced');
    expect(noticed(bSeen, 'request write failed')).toMatchObject([{ op: 'settled', code: 'SESSION_FENCED' }]);
    expect(bodies).toEqual(['tu-1']);
    await a.host.close();
    await b.host.close();
  });

  test('a stop that reclaimed from a job still waiting for a permit leaves no flag that a later turn\'s fence can use: that turn is evicted fenced and settles nothing', async () => {
    const hold = gate();
    const reached = gate();
    const textHold = gate();
    const textReached = gate();
    const admitGate = gate();
    let calls = 0;
    const model = chatProcess(async function* (params): AsyncGenerator<ModelStreamEvent, StreamResult> {
      if (userTexts(params.messages).includes('holds the only permit') && calls++ === 0) {
        reached.open();
        await hold.opened;
      }

      if (userTexts(params.messages).includes('second')) {
        textReached.open();
        await textHold.opened;
      }

      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'done' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] }, stopReason: 'end_turn' };
    });
    const store = sqliteStore({ dir: ':memory:' });
    const node = await serve(store, config(model), { policy: { maxInFlight: 1 } });
    const other = await node.host.create({ ownerId: 'u' });
    const id = await node.host.create({ ownerId: 'u' });
    const seen = notices(node.host, id);
    const holding = node.host.send(other, { input: 'holds the only permit' });
    await reached.opened;
    const waiting = node.host.send(id, { input: 'first', requestId: 'req-q' });
    await waiting.admitted;

    expect(await node.host.stop(id, { reason: 'here' })).toMatchObject({ kind: 'cancelled' });
    const admit = node.log.admit.bind(node.log);
    node.log.admit = async function (sessionId, admission) {
      await admitGate.opened;

      return admit(sessionId, admission);
    };
    const later = node.host.send(id, { input: 'second', requestId: 'req-2' });
    expect((await waiting.result).error).toMatchObject({ code: 'CANCELLED', message: 'Turn cancelled: here' });
    admitGate.open();
    hold.open();
    await holding.result;
    await textReached.opened;
    const bare = new SessionLog(store);
    await bare.halt(id, { action: 'cancel', reason: 'third writer' });
    textHold.open();

    expect((await later.result).error?.code).toBe('SESSION_FENCED');
    await until(function () { return noticed(seen, 'actor evicted').some(function (details) { return details.reason === 'fenced'; }); });
    const inbox = await bare.requests(id);

    expect(inbox.pending.map(function (request) { return [request.requestId, request.halt?.reason]; })).toEqual([['req-2', 'third writer']]);
    expect(inbox.settled.has('req-2')).toBe(false);
    await node.host.close();
  });

  test('a queued request a stop halts, whose settlement write fails, reports the write failure and does not publish request cancelled: it stays owed', async () => {
    const hold = gate();
    const reached = gate();
    const owner = await setup(heldFirstCall(hold.opened, reached.open), { maxInFlight: 1 });
    const other = await owner.host.create({ ownerId: 'u' });
    const id = await owner.host.create({ ownerId: 'u' });
    const seen = notices(owner.host, id);
    const holding = owner.host.send(other, { input: 'holds the only permit' });
    await reached.opened;
    const queued = owner.host.send(id, { input: 'waits', requestId: 'req-q' });
    await queued.admitted;
    owner.log.settle = async function () {
      throw new Error('store down');
    };

    expect(await owner.host.stop(id, { reason: 'operator' })).toMatchObject({ kind: 'cancelled' });
    expect((await queued.result).error).toMatchObject({ code: 'CANCELLED' });
    hold.open();
    await holding.result;

    expect(noticed(seen, 'request write failed')).toMatchObject([{ requestId: 'req-q', op: 'settled' }]);
    expect(noticed(seen, 'request cancelled')).toEqual([]);
    expect((await owner.log.requests(id)).pending.map(function (request) { return request.requestId; })).toEqual(['req-q']);
    await owner.host.close();
  });

  test('a queued request a stop halts, whose settlement write fails, is owed under the halt in the folded view as in the seed', async () => {
    const hold = gate();
    const reached = gate();
    const owner = await setup(heldFirstCall(hold.opened, reached.open), { maxInFlight: 1 });
    const other = await owner.host.create({ ownerId: 'u' });
    const id = await owner.host.create({ ownerId: 'u' });
    const status = await followStatus(owner.host, owner.log, id);
    const holding = owner.host.send(other, { input: 'holds the only permit' });
    await reached.opened;
    const queued = owner.host.send(id, { input: 'waits', requestId: 'req-q' });
    await queued.admitted;
    const settle = owner.log.settle.bind(owner.log);
    owner.log.settle = async function () {
      throw new Error('store down');
    };

    await owner.host.stop(id, { reason: 'operator' });
    await queued.result;
    hold.open();
    await holding.result;
    await until(function () { return status.folds.some(function (fold) { return fold.event.type === 'execution.progress' && fold.event.message === 'request write failed'; }); });
    await status.stop();
    owner.log.settle = settle;
    const inbox = await owner.log.requests(id);

    expect(status.view.get('req-q')).toEqual({ kind: 'owed', seq: expect.any(Number), attempts: 1, deliver: 'queue', halt: { action: 'cancel', seq: inbox.pending[0]!.halt!.seq, reason: 'operator' } });
    expect(status.folds.some(function (fold) { return fold.event.type === 'execution.progress' && fold.event.message === 'request cancelled'; })).toBe(false);
    expect(sortedView(status.view)).toEqual(sortedView(seedRequestView(inbox)));
    await owner.host.close();
  });

  test('a stop whose halt lands after the host closed spawns no recovering actor', async () => {
    const hold = gate();
    const reached = gate();
    const haltGate = gate();
    const store = sqliteStore({ dir: ':memory:' });
    const a = await serve(store, config(heldFirstCall(hold.opened, reached.open)), { policy: { maxInFlight: 1 } });
    const other = await a.host.create({ ownerId: 'u' });
    const id = await a.host.create({ ownerId: 'u' });
    const holding = a.host.send(other, { input: 'holds the only permit' });
    await reached.opened;
    const queued = a.host.send(id, { input: 'waits', requestId: 'req-q' });
    await queued.admitted;
    const halt = a.log.halt.bind(a.log);
    a.log.halt = async function (sessionId, request) {
      await haltGate.opened;

      return halt(sessionId, request);
    };
    const stopping = a.host.stop(id, { reason: 'operator' });
    const closing = a.host.close();
    // The one read is the halted job's own settlement check; a recovering actor would add its inbox read.
    const reads = spyOn(a.log, 'requests');
    haltGate.open();
    hold.open();
    await stopping;
    await closing;
    await holding.result;

    expect(reads.mock.calls.length).toBe(1);
    expect(a.host.stats().resident).toBe(0);
  });

  test('a stop of the session this node\'s turn holds makes no claim, and an idle stop reads the store\'s metadata once and claims nothing', async () => {
    const { model } = createModel({ tokens: 100, tokenMs: 20 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const claim = spyOn(log.store, 'claim');
    const meta = spyOn(log.store, 'meta');
    const running = host.send(id, { input: 'long', requestId: 'req-run' });
    await untilStreaming(running.events);
    const claims = claim.mock.calls.length;

    expect(await host.stop(id, { reason: 'operator' })).toMatchObject({ kind: 'cancelled' });
    expect(claim.mock.calls.length).toBe(claims);
    await running.result;
    await until(function () { return host.stats().inFlight === 0; });
    await host.send(id, { input: 'again' }).result;
    const idleClaims = claim.mock.calls.length;
    const idleReads = meta.mock.calls.length;

    expect(await host.stop(id, { reason: 'operator' })).toEqual({ kind: 'idle' });
    expect({ claims: claim.mock.calls.length - idleClaims, reads: meta.mock.calls.length - idleReads }).toEqual({ claims: 0, reads: 1 });
    await host.close();
  });

  test('close writes no halt: queued work stays pending and unflagged for the next process', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'host-stop-close-'));
    const slow = createModel({ tokens: 500, tokenMs: 10 });
    const { host } = await serve(sqliteStore({ dir, slots: 1 }), config(slow.model), { closeTimeoutMs: 50 });
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'long', requestId: 'req-long' });
    await untilStreaming(running.events);
    await host.send(id, { input: 'queued', requestId: 'req-q' }).admitted;
    await host.close();

    const log = new SessionLog(sqliteStore({ dir, slots: 1 }));

    expect(await requestOps(log)).not.toContain('halt:cancel');
    expect((await log.requests(id)).pending.map(function (request) { return [request.requestId, request.halt]; })).toEqual([['req-q', undefined]]);
    log.store.closeHandles();
    rmSync(dir, { recursive: true, force: true });
  });
});

describe('steering', () => {
  /** One scripted model call: tool calls or a final text, streamed and then held until `hold` opens. */
  interface Step {
    readonly reply: string | ToolCall[];
    readonly hold?: Promise<void>;
  }

  function onAbort(signal: AbortSignal | undefined): Promise<never> {
    return new Promise<never>(function (_resolve, reject) { signal?.addEventListener('abort', function () { reject(signal.reason); }); });
  }

  /** Call n plays `steps[n]`, then `done`; it has started (and is in `seen`) before it waits on its hold. */
  function steered(steps: readonly Step[]): { model: Model; seen: Message[][] } {
    const seen: Message[][] = [];

    const model = chatProcess(async function* (params) {
      const step = steps[seen.length] ?? { reply: 'done' };
      seen.push(structuredClone(params.messages));
      const blocks = typeof step.reply === 'string' ? [] : step.reply;

      if (typeof step.reply === 'string') {
        yield { type: 'content_block_start', contentType: 'text' };
        yield { type: 'text_delta', text: step.reply };
      }

      for (const toolCall of blocks) {
        yield { type: 'content_block_start', contentType: 'tool_use', name: toolCall.name, toolUseId: toolCall.toolUseId };
        yield { type: 'tool_use_input_delta', input: JSON.stringify(toolCall.input) };
        yield { type: 'content_block_stop' };
      }

      if (step.hold) {
        await Promise.race([step.hold, onAbort(params.ctx.signal)]);
      }

      if (typeof step.reply === 'string') {
        yield { type: 'content_block_stop' };
        yield { type: 'message_stop', stopReason: 'end_turn' };

        return { message: { role: 'assistant', content: [{ type: 'text', text: step.reply }] }, stopReason: 'end_turn' };
      }

      yield { type: 'message_stop', stopReason: 'tool_use' };

      return { message: { role: 'assistant', content: blocks.map(function (toolCall) { return { type: 'tool_use' as const, ...toolCall }; }) }, stopReason: 'tool_use' };
    });

    return { model, seen };
  }

  function probeTool(runs: string[]): ReturnType<typeof createExecutable> {
    return createExecutable({ name: 'probe', kind: 'action', description: 'Probes.', schema: z.object({}), execute: async function () { runs.push('probe'); return 'probed'; } });
  }

  const probeCall: ToolCall = { name: 'probe', toolUseId: 'tu-0', input: {} };
  const handoffCall: ToolCall = { name: 'needs_human', toolUseId: 'tu-1', input: { reason: 'approval' } };

  /** A turn running its first call on `hold`, a steer admitted behind it, then the hold opened: the steer is taken by the call after. */
  async function steerDuring(host: Host, seen: readonly Message[][], id: string, hold: ReturnType<typeof gate>): Promise<{ running: Turn; steer: Turn }> {
    const running = host.send(id, { input: 'start', requestId: 'req-run' });
    await until(function () { return seen.length === 1; });
    const steer = host.send(id, { input: 'actually, go left', requestId: 'req-steer', deliver: 'steer' });
    await steer.admitted;
    hold.open();

    return { running, steer };
  }

  test('the steer\'s own turn ends with the settled notice and the carrying result, never DUPLICATE_REQUEST, and counted as queued until then', async () => {
    const hold = gate();
    const last = gate();
    const runs: string[] = [];
    const { model, seen } = steered([{ reply: [probeCall], hold: hold.opened }, { reply: 'done', hold: last.opened }]);
    const { host, log } = await setup(model, undefined, { executables: [probeTool(runs)] });
    const id = await host.create({ ownerId: 'u' });
    const { running, steer } = await steerDuring(host, seen, id, hold);

    await until(function () { return seen.length === 2; });
    expect(host.stats().queued).toBe(1);
    last.open();

    const steerEvents = await collect(steer.events);
    const carried = await running.result;
    const settled = (await log.requests(id)).settled;

    expect(steerEvents.filter(function (event) { return event.type === 'execution.progress'; })).toEqual([expect.objectContaining({ message: 'request settled earlier', details: expect.objectContaining({ requestId: 'req-steer', outcome: 'success' }) })]);
    expect(terminals(steerEvents)).toEqual([expect.objectContaining({ type: 'execution.completed' })]);
    expect(await steer.result).toEqual(asSettled(carried));
    expect(settled.get('req-steer')?.result?.text).toBe(carried.text);
    expect(host.stats().queued).toBe(0);
    expect({ runs: runs.length, calls: seen.length }).toEqual({ runs: 0, calls: 2 });
    await host.close();
  });

  test('one subscribe stream folded by request id from request notices alone gives every request the outcome the log settled it with', async () => {
    const hold = gate();
    const { model, seen } = steered([{ reply: [probeCall], hold: hold.opened }, { reply: 'joined' }, { reply: 'second' }]);
    const { host, log } = await setup(model, undefined, { executables: [probeTool([])] });
    const id = await host.create({ ownerId: 'u' });
    const ids = ['req-run', 'req-s1', 'req-q2', 'req-s2'];
    const folded = new Map<string, { deliver?: string; executionId?: string; outcome?: string }>();
    const settlements: string[] = [];
    const admittedRoots: (string | undefined)[] = [];
    const channel = (async function () {
      for await (const event of host.subscribe(id)) {
        if (!isRequestNotice(event)) {
          continue;
        }

        if (event.message === 'request admitted') {
          admittedRoots.push(event.rootExecutionId);
          folded.set(event.details.requestId, { ...folded.get(event.details.requestId), deliver: event.details.deliver });
        }

        if (event.message === 'request started') {
          folded.set(event.details.requestId, { ...folded.get(event.details.requestId), executionId: event.details.executionId });
        }

        if (event.message === 'request settled') {
          settlements.push(event.details.requestId);
          folded.set(event.details.requestId, { ...folded.get(event.details.requestId), outcome: event.details.outcome });
        }
      }
    })();

    const running = host.send(id, { input: 'start', requestId: 'req-run' });
    await until(function () { return seen.length === 1; });
    const sends = [
      host.send(id, { input: 'go left', requestId: 'req-s1', deliver: 'steer' }),
      host.send(id, { input: 'then this', requestId: 'req-q2' }),
      host.send(id, { input: 'and right', requestId: 'req-s2', deliver: 'steer' }),
    ];
    await Promise.all(sends.map(function (turn) { return turn.admitted; }));
    hold.open();
    await Promise.all([running.result, ...sends.map(function (turn) { return turn.result; })]);
    const { settled } = await log.requests(id);
    // Closing ends the subscription, so a second settlement of any request would be in the fold.
    await host.close();
    await channel;


    // A steer admitted mid-turn is the host's, not the running turn's.
    expect(admittedRoots).toEqual([undefined, undefined, undefined, undefined]);
    expect(new Map(ids.map(function (requestId) { return [requestId, folded.get(requestId)?.outcome]; }))).toEqual(new Map(ids.map(function (requestId) { return [requestId, settled.get(requestId)?.result?.outcome]; })));
    expect(ids.map(function (requestId) { return folded.get(requestId)?.deliver; })).toEqual(['queue', 'steer', 'queue', 'steer']);
    // The steers joined the running turn, so only the two queue sends started turns of their own.
    expect(ids.map(function (requestId) { return folded.get(requestId)?.executionId !== undefined; })).toEqual([true, false, true, false]);
    expect([...settlements].sort()).toEqual([...ids].sort());
  });

  test('a steer the running turn takes is taken by that turn\'s root and settles with it, while a queued send runs on its own, and the seed agrees', async () => {
    const hold = gate();
    const { model, seen } = steered([{ reply: [probeCall], hold: hold.opened }, { reply: 'joined' }, { reply: 'second' }]);
    const { host, log } = await setup(model, undefined, { executables: [probeTool([])] });
    const id = await host.create({ ownerId: 'u' });
    const status = await followStatus(host, log, id);

    const running = host.send(id, { input: 'start', requestId: 'req-run' });
    await until(function () { return seen.length === 1; });
    const sends = [
      host.send(id, { input: 'go left', requestId: 'req-s1', deliver: 'steer' }),
      host.send(id, { input: 'then this', requestId: 'req-q2' }),
    ];
    await Promise.all(sends.map(function (turn) { return turn.admitted; }));
    hold.open();
    await Promise.all([running.result, ...sends.map(function (turn) { return turn.result; })]);
    await until(function () { return ['req-run', 'req-s1', 'req-q2'].every(function (requestId) { return status.view.get(requestId)?.kind === 'settled'; }); });
    await status.stop();
    const carrier = changesOf(status, 'req-run').find(function (entry) { return entry?.kind === 'running'; });
    const own = changesOf(status, 'req-q2').find(function (entry) { return entry?.kind === 'running'; });

    expect(changesOf(status, 'req-s1')).toEqual([
      { kind: 'owed', seq: expect.any(Number), attempts: 1, deliver: 'steer' },
      { kind: 'taken', seq: expect.any(Number), executionId: carrier?.kind === 'running' ? carrier.executionId : 'none' },
      { kind: 'settled', attempt: 1, outcome: 'success' },
    ]);
    expect(changesOf(status, 'req-q2').map(function (entry) { return entry?.kind; })).toEqual(['owed', 'running', 'settled']);
    expect(own?.kind === 'running' && carrier?.kind === 'running' && own.executionId !== carrier.executionId).toBe(true);
    expect(sortedView(status.view)).toEqual(sortedView(seedRequestView(await log.requests(id))));
    await host.close();
  });

  test('the model sees the steer joined to the batch\'s results, and the log holds it as a steer opening of its request', async () => {
    const hold = gate();
    const { model, seen } = steered([{ reply: [probeCall], hold: hold.opened }]);
    const { host, log } = await setup(model, undefined, { executables: [probeTool([])] });
    const id = await host.create({ ownerId: 'u' });
    const { running, steer } = await steerDuring(host, seen, id, hold);

    await Promise.all([running.result, steer.result]);

    const last = seen[1]!.at(-1)!;
    const opening = (await log.get(id))!.spine.find(function (entry) { return entry.requestId === 'req-steer'; });

    expect(last.role).toBe('user');
    expect(userTexts([last])).toEqual(['actually, go left']);
    expect(toolResultsIn([last]).map(function (block) { return block.toolUseId; })).toEqual(['tu-0']);
    expect(opening).toMatchObject({ kind: 'opening', steer: true, requestId: 'req-steer' });
    await host.close();
  });

  test('a steer admitted after the turn\'s last model call runs as its own turn with its own settlement', async () => {
    const last = gate();
    const { model, seen } = steered([{ reply: [probeCall] }, { reply: 'first answer', hold: last.opened }, { reply: 'second answer' }]);
    const runs: string[] = [];
    const { host, log } = await setup(model, undefined, { executables: [probeTool(runs)] });
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: 'start', requestId: 'req-run' });
    await until(function () { return seen.length === 2; });
    const steer = host.send(id, { input: 'too late', requestId: 'req-steer', deliver: 'steer' });
    await steer.admitted;
    last.open();

    const [carried, own] = [await running.result, await steer.result];
    const { settled } = await log.requests(id);

    expect(carried.text).toBe('first answer');
    expect(own.text).toBe('second answer');
    expect([...settled.keys()]).toEqual(['req-run', 'req-steer']);
    expect(settled.get('req-run')?.attempt).toBe(1);
    expect(settled.get('req-steer')?.attempt).toBe(1);
    expect(userTexts(seen[2]!).at(-1)).toBe('too late');
    expect(seen[1]!.flatMap(function (message) { return userTexts([message]); })).not.toContain('too late');
    expect(runs).toEqual(['probe']);
    await host.close();
  });

  test('a carrying turn that pauses after taking a steer settles the steer suspended with no pause, keeps the pause for itself, and a retry of the steer gets a plain suspended terminal', async () => {
    const hold = gate();
    const { model, seen } = steered([{ reply: [probeCall], hold: hold.opened }, { reply: [handoffCall] }]);
    const { host, log } = await setup(model, undefined, { executables: [probeTool([]), needsHuman] });
    const id = await host.create({ ownerId: 'u' });
    const { running, steer } = await steerDuring(host, seen, id, hold);

    const carried = await running.result;
    await steer.result;
    const { settled } = await log.requests(id);
    const retry = host.send(id, { input: 'actually, go left', requestId: 'req-steer', deliver: 'steer' });
    const retryEvents = await collect(retry.events);

    expect(carried.outcome).toBe('suspended');
    expect(settled.get('req-steer')?.result?.outcome).toBe('suspended');
    expect(settled.get('req-steer')?.pause).toBeUndefined();
    expect(settled.get('req-run')?.pause).toMatchObject({ reason: 'defer', actionId: 'tu-1', actionName: 'needs_human' });
    expect(terminals(retryEvents)).toEqual([expect.objectContaining({ type: 'execution.failed', error: expect.objectContaining({ code: 'REQUEST_SETTLED', details: { requestId: 'req-steer', outcome: 'suspended' } }) })]);
    expect(seen).toHaveLength(2);
    await host.close();
  });

  test('a steer with no turn running runs as an ordinary turn and runs every batch', async () => {
    const runs: string[] = [];
    const { model, seen } = steered([{ reply: [probeCall] }, { reply: 'done' }]);
    const { host, log } = await setup(model, undefined, { executables: [probeTool(runs)] });
    const id = await host.create({ ownerId: 'u' });

    const result = await host.send(id, { input: 'go left', requestId: 'req-steer', deliver: 'steer' }).result;

    expect(result.outcome).toBe('success');
    expect(runs).toEqual(['probe']);
    expect(seen).toHaveLength(2);
    expect((await log.requests(id)).settled.get('req-steer')?.result?.text).toBe('done');
    await host.close();
  });

  test('a steer taken by a turn that host.stop cancels settles CANCELLED with it, and its own job answers from the log without running', async () => {
    const hold = gate();
    const never = gate();
    const { model, seen } = steered([{ reply: [probeCall], hold: hold.opened }, { reply: 'unfinished', hold: never.opened }]);
    const { host, log } = await setup(model, undefined, { executables: [probeTool([])] });
    const id = await host.create({ ownerId: 'u' });
    const { running, steer } = await steerDuring(host, seen, id, hold);

    await until(function () { return seen.length === 2; });
    await host.stop(id, { reason: 'operator' });

    const [carried, own] = [await running.result, await steer.result];
    const { settled } = await log.requests(id);

    expect([carried.error?.code, own.error?.code]).toEqual(['CANCELLED', 'CANCELLED']);
    expect([...settled.keys()].sort()).toEqual(['req-run', 'req-steer']);
    expect((await requestOps(log)).filter(function (op) { return op.startsWith('settled:'); }).sort()).toEqual(['settled:req-run', 'settled:req-steer']);
    expect(seen).toHaveLength(2);
    await host.close();
  });

  test.each([['step', true], ['turn', false]] as const)('a steer the fenced turn took is settled CANCELLED by the stopping node, its message in the spine only if a flush at %s committed it, and steers admitted there after the cut run and steer as ever', async (at, carried) => {
    const hold = gate();
    const second = gate();
    const later = gate();
    // A round of an idempotent call between the take and the cancel: under step its batch-start commits the steer's message.
    const lookup = createExecutable({ name: 'lookup', kind: 'action', description: 'Looks up.', schema: z.object({}), idempotent: true, execute: async function () { return 'looked up'; } });
    const owner = steered([{ reply: [probeCall], hold: hold.opened }, { reply: [{ name: 'lookup', toolUseId: 'tu-2', input: {} }] }, { reply: 'unfinished', hold: second.opened }]);
    const canceller = steered([{ reply: 'heard' }, { reply: [{ ...probeCall, toolUseId: 'tu-b' }], hold: later.opened }, { reply: 'done' }]);
    const runs: string[] = [];
    const store = sqliteStore({ dir: ':memory:' });
    const a = await serve(store, config(owner.model, { commit: { at }, executables: [probeTool(runs), lookup] }));
    const b = await serve(store, config(canceller.model, { commit: { at }, executables: [probeTool(runs), lookup] }));
    const id = await a.host.create({ ownerId: 'u' });
    const { running, steer } = await steerDuring(a.host, owner.seen, id, hold);
    await until(function () { return owner.seen.length === 3; });

    expect(await b.host.stop(id, { reason: 'elsewhere' })).toMatchObject({ kind: 'cancelled' });
    await until(async function () { return (await b.log.requests(id)).pending.length === 0; });
    second.open();
    const [ran, took] = [await running.result, await steer.result];
    const inbox = await b.log.requests(id);
    const spine = messagesOf((await b.log.inspect(id))!.entries);

    expect([ran.error?.code, took.error?.code]).toEqual(['SESSION_FENCED', 'CANCELLED']);
    expect(['req-run', 'req-steer'].map(function (requestId) { return inbox.settled.get(requestId)?.result?.error?.code; })).toEqual(['CANCELLED', 'CANCELLED']);
    expect(inbox.settled.get('req-steer')?.result?.terminationReason).toBe('Turn cancelled: elsewhere');
    expect(userTexts(spine).includes('actually, go left')).toBe(carried);

    const own = await b.host.send(id, { input: 'then this', requestId: 'req-after', deliver: 'steer' }).result;

    expect(own.outcome).toBe('success');
    expect(userTexts(canceller.seen[0]!).at(-1)).toBe('then this');

    const next = b.host.send(id, { input: 'and now', requestId: 'req-next' });
    await until(function () { return canceller.seen.length === 2; });
    const steering = b.host.send(id, { input: 'and also', requestId: 'req-steer-b', deliver: 'steer' });
    await steering.admitted;
    later.open();

    expect((await next.result).outcome).toBe('success');
    expect(await steering.result).toEqual(asSettled(await next.result));
    expect(userTexts(canceller.seen[2]!).at(-1)).toBe('and also');
    await a.host.close();
    await b.host.close();
  });

  test('a steer whose settlement cannot be read at dequeue is refused with that error and stays pending', async () => {
    const { model, seen } = steered([{ reply: 'done' }]);
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const unreadable = spyOn(log, 'settlementOf').mockImplementation(async function () {
      throw CoreErrors.SESSION_LOG_CORRUPT.create('the log cannot be read');
    });

    const result = await host.send(id, { input: 'go left', requestId: 'req-steer', deliver: 'steer' }).result;
    unreadable.mockRestore();

    expect(result.error?.code).toBe(CoreErrors.SESSION_LOG_CORRUPT.code);
    expect(seen).toHaveLength(0);
    expect((await log.requests(id)).pending.map(function (request) { return request.requestId; })).toEqual(['req-steer']);
    await host.close();
  });

  test('a steer settled without a retained result is refused DUPLICATE_REQUEST, retained: false, and runs nothing', async () => {
    const { model, seen } = steered([{ reply: 'done' }]);
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u' });
    const pruned = spyOn(log, 'settlementOf').mockImplementation(async function (_sessionId, requestId) {
      return { requestId };
    });

    const result = await host.send(id, { input: 'go left', requestId: 'req-steer', deliver: 'steer' }).result;
    pruned.mockRestore();

    expect(result.error).toMatchObject({ code: CoreErrors.DUPLICATE_REQUEST.code, details: { requestId: 'req-steer', retained: false } });
    expect(seen).toHaveLength(0);
    await host.close();
  });

  test('a steer carrying a resume is refused VALIDATION_FAILED and writes nothing', async () => {
    const { host, log } = await setup(createModel().model);
    const id = await host.create({ ownerId: 'u' });
    const before = await currentHead(log.store);

    const turn = host.send(id, { resume: 'approved', requestId: 'req-bad', deliver: 'steer' });

    expect(await turn.admitted).toMatchObject({ kind: 'refused', error: { code: 'VALIDATION_FAILED' } });
    expect((await turn.result).error?.code).toBe('VALIDATION_FAILED');
    expect(await currentHead(log.store)).toBe(before);
    await host.close();
  });
});

describe('host create with a handle', () => {
  test('a second create with the same owner and handle returns the id, signals no second session created, and leaves a turn in flight alone', async () => {
    const { model, calls } = createModel({ tokens: 20, tokenMs: 10 });
    const { host, log } = await setup(model);
    const id = await host.create({ ownerId: 'u', handle: 'thread-1' });
    const seen = notices(host, id);
    const turn = host.send(id, { input: 'hi' });
    await until(function () { return calls.length === 1; });
    const resident = host.stats().resident;

    expect(await host.create({ ownerId: 'u', handle: 'thread-1' })).toBe(id);
    expect((await turn.result).outcome).toBe('success');
    expect(host.stats().resident).toBe(resident);
    expect(noticed(seen, 'session created')).toEqual([]);
    expect(userTexts(messagesIn((await log.get(id))!.spine))).toEqual(['hi']);
    expect((await log.listByOwner('u')).sessions.map(function (session) { return session.sessionId; })).toEqual([id]);
    await host.close();
  });

  test('two concurrent creates on one host with the same owner and handle settle on one id and one session', async () => {
    const { host, log } = await setup(createModel().model);
    const ids = await Promise.all([host.create({ ownerId: 'u', handle: 'thread-1' }), host.create({ ownerId: 'u', handle: 'thread-1' })]);

    expect(ids[1]).toBe(ids[0]);
    expect((await log.listByOwner('u')).sessions.map(function (session) { return session.sessionId; })).toEqual([ids[0]]);
    expect((await host.send(ids[0], { input: 'hi' }).result).outcome).toBe('success');
    await host.close();
  });

  test('a create that finds the session and names another agent is refused VALIDATION_FAILED naming the held one; naming none accepts it', async () => {
    const { host, log } = await setup(createModel().model);
    const id = await host.create({ ownerId: 'u', harnessId: 'a1', handle: 'thread-1' });

    await expect(host.create({ ownerId: 'u', harnessId: 'a2', handle: 'thread-1' })).rejects.toMatchObject({ code: CoreErrors.VALIDATION_FAILED.code, details: { sessionId: id, harnessId: 'a1' } });
    expect(await host.create({ ownerId: 'u', handle: 'thread-1' })).toBe(id);
    expect(await host.create({ ownerId: 'u', harnessId: 'a1', handle: 'thread-1' })).toBe(id);
    expect((await log.get(id))!.harnessId).toBe('a1');
    await host.close();
  });
});

describe('host fork', () => {
  /** A tool that says it was reached and then waits for `release`. */
  function holding(name: string, reached: { open(): void }, release: { opened: Promise<void> }) {
    return createExecutable({
      name,
      kind: 'action',
      description: 'Waits.',
      schema: z.object({}),
      execute: async function () {
        reached.open();
        await release.opened;

        return 'released';
      },
    });
  }

  async function stateSeqs(store: SqliteStore, sessionId: string): Promise<number[]> {
    return (await store.read(sessionId))!.rows.filter(function (row) { return row.kind === 'state'; }).map(function (row) { return row.seq; });
  }

  async function originSeq(store: SqliteStore, sessionId: string): Promise<number | undefined> {
    return (await store.meta(sessionId))?.origin?.seq;
  }

  function heard(host: Host, sessionId: string, message: string): Promise<HostEvent | undefined> {
    return (async function () {
      for await (const event of host.subscribe(sessionId)) {
        if (event.type === 'execution.progress' && event.message === message) {
          return event;
        }
      }

      return undefined;
    })();
  }

  test('a fork names no caller: it lists the branch, spawns it resident and publishes session branched', async () => {
    const { host, log } = await setup(createModel().model);
    const id = await host.create({ ownerId: 'u' });
    await host.send(id, { input: 'hi' }).result;
    const resident = host.stats().resident;
    const listening = heard(host, id, 'session branched');

    const branch = await host.fork(id);

    expect(await log.branches(id)).toMatchObject([{ sessionId: branch }]);
    expect(host.stats().resident).toBe(resident + 1);
    expect(await listening).toMatchObject({ details: { sessionId: branch } });
    await host.close();
  });

  test('a fork while a turn is in flight copies through the last state record, not the open decision, and runs while the source is held', async () => {
    const reached = gate();
    const release = gate();
    const { model } = createModel({ reply: function (_messages, call) { return call === 1 ? [{ name: 'hold', toolUseId: 'tu-1', input: {} }] : `reply ${call}`; } });
    const { host, log } = await setup(model, undefined, { executables: [holding('hold', reached, release)] });
    const id = await host.create({ ownerId: 'u' });
    expect((await host.send(id, { input: 'one' }).result).outcome).toBe('success');
    const [firstEnd] = await stateSeqs(log.store, id);
    const running = host.send(id, { input: 'two' });
    await reached.opened;

    const forkId = await host.fork(id);
    const forked = (await log.inspect(forkId))!;

    expect(await originSeq(log.store, forkId)).toBe(firstEnd);
    expect(forked.actionExecution.kind).toBe('idle');
    expect(forked.requests.pending).toEqual([]);
    expect((await host.send(forkId, { input: 'on the fork' }).result).outcome).toBe('success');

    const sourceHead = (await log.store.read(id))!.head;
    release.open();

    expect((await running.result).outcome).toBe('success');
    expect((await log.store.read(id))!.head).toBeGreaterThan(sourceHead);
    expect(messagesIn((await log.inspect(forkId))!.entries).map(function (message) { return message.role; })).toEqual(['user', 'assistant', 'user', 'assistant']);
    await host.close();
  });

  test('a fork during a resumed turn lands on the pause state, not the resume claim, and the fork can still be resumed', async () => {
    const reached = gate();
    const release = gate();
    const { model } = createModel({
      reply: function (_messages, call) {
        if (call === 0) {
          return [{ name: 'needs_human', toolUseId: 'tu-1', input: { reason: 'approval' } }];
        }

        return call === 1 ? [{ name: 'hold', toolUseId: 'tu-2', input: {} }] : `reply ${call}`;
      },
    });
    const { host, log } = await setup(model, undefined, { executables: [needsHuman, holding('hold', reached, release)] });
    const id = await host.create({ ownerId: 'u' });
    expect((await host.send(id, { input: 'do the thing' }).result).outcome).toBe('suspended');
    const [pauseSeq] = await stateSeqs(log.store, id);
    const resuming = host.send(id, { resume: 'approved by Ada' });
    await reached.opened;

    expect(await stateSeqs(log.store, id)).toHaveLength(2);

    const forkId = await host.fork(id);

    expect(await originSeq(log.store, forkId)).toBe(pauseSeq);
    expect((await log.inspect(forkId))!.state!.pause).toMatchObject({ reason: 'defer', actionId: 'tu-1', actionName: 'needs_human' });
    expect((await host.send(forkId, { resume: 'approved on the fork' }).result).outcome).toBe('success');
    release.open();
    expect((await resuming.result).outcome).toBe('success');
    await host.close();
  });

  test('a request queued behind the running turn is not the fork\'s: it folds with nothing pending, runs only its own send, and refolds cold', async () => {
    const reachedFirst = gate();
    const releaseFirst = gate();
    const reachedSecond = gate();
    const releaseSecond = gate();
    const { model, calls } = createModel({
      reply: function (_messages, call) {
        if (call === 0) {
          return [{ name: 'holdFirst', toolUseId: 'tu-1', input: {} }];
        }

        return call === 2 ? [{ name: 'holdSecond', toolUseId: 'tu-2', input: {} }] : `reply ${call}`;
      },
    });
    const tools = [holding('holdFirst', reachedFirst, releaseFirst), holding('holdSecond', reachedSecond, releaseSecond)];
    const { host, log } = await setup(model, undefined, { executables: tools });
    const id = await host.create({ ownerId: 'u' });
    const first = host.send(id, { input: 'first', requestId: 'req-first' });
    await reachedFirst.opened;
    const queued = host.send(id, { input: 'queued', requestId: 'req-queued' });
    await queued.admitted;
    releaseFirst.open();
    await first.result;
    await reachedSecond.opened;

    const forkId = await host.fork(id);

    expect((await log.inspect(forkId))!.requests.pending).toEqual([]);
    expect((await host.send(forkId, { input: 'the fork\'s own', requestId: 'req-fork' }).result).outcome).toBe('success');
    expect(userTexts(calls.at(-1)!.messages)).toEqual(['first', 'the fork\'s own']);

    log.evict(forkId);
    const cold = (await log.inspect(forkId))!;

    expect(cold.requests.pending).toEqual([]);
    expect([...cold.requests.settled.keys()]).toContain('req-fork');
    expect([...cold.requests.settled.keys()]).not.toContain('req-queued');
    releaseSecond.open();
    expect((await queued.result).outcome).toBe('success');
    await host.close();
  });

  test('the default is the latest state record and an explicit seq is the one given; each fork is resident, announced on its channel and on the source\'s, and swept when idle', async () => {
    const { host, log } = await setup(createModel().model);
    const id = await host.create({ ownerId: 'u', harnessId: 'a1' });
    await host.send(id, { input: 'one' }).result;
    await host.send(id, { input: 'two' }).result;
    const [firstEnd, secondEnd] = await stateSeqs(log.store, id);
    const branched = heard(host, id, 'session branched');
    const before = host.stats().resident;

    const latest = await host.fork(id);
    const earlier = await host.fork(id, { throughSeq: firstEnd });

    expect(await originSeq(log.store, latest)).toBe(secondEnd);
    expect(await originSeq(log.store, earlier)).toBe(firstEnd);
    expect(host.stats().resident).toBe(before + 2);
    expect(await branched).toMatchObject({ details: { branch: 'fork', origin: { sessionId: id } } });

    for (const [forkId, seq] of [[latest, secondEnd], [earlier, firstEnd]] as const) {
      const iterator = host.subscribe(forkId, { after: 0 })[Symbol.asyncIterator]();
      const { value } = await iterator.next();
      await iterator.return?.();

      expect(value).toMatchObject({ type: 'execution.progress', message: 'session created', details: { ownerId: 'u', harnessId: 'a1', origin: { sessionId: id, seq } } });
    }

    host.configure({ idleMs: 1 });

    await until(function () { return host.stats().resident === 0; });
    await host.close();
  });

  test('a fork of a session no actor holds does not spawn the source; an unknown id is SESSION_NOT_FOUND; a closed host is HOST_CLOSED', async () => {
    const store = sqliteStore({ dir: ':memory:' });
    const first = await serve(store, config(createModel().model));
    const id = await first.host.create({ ownerId: 'u' });
    await first.host.send(id, { input: 'hi' }).result;
    const second = await serve(store, config(createModel().model));

    const forkId = await second.host.fork(id);

    expect(second.host.stats().resident).toBe(1);
    expect(await originSeq(store, forkId)).toBe((await stateSeqs(store, id)).at(-1));
    await expect(second.host.fork('0.missing.session')).rejects.toMatchObject({ code: CoreErrors.SESSION_NOT_FOUND.code });
    await second.host.close();
    await expect(second.host.fork(id)).rejects.toMatchObject({ code: CoreErrors.HOST_CLOSED.code });
    await first.host.close();
  });

  describe('below the retention floor', () => {
    async function afterCompaction(retention: 'floor' | 'all'): Promise<{ host: Host; id: string; log: SessionLog<SqliteStore>; firstEnd: number }> {
      const { host, log } = await serve(sqliteStore({ dir: ':memory:', retention }), config(createModel().model));
      const id = await host.create({ ownerId: 'u' });
      await host.send(id, { input: 'one' }).result;
      const [firstEnd] = await stateSeqs(log.store, id);
      await host.send(id, { input: 'two' }).result;
      const session = (await log.get(id))!;
      const open = (await log.open(id))!;
      const writer = open.writer();
      const pinned = writer.pinned();
      writer.compaction({
        drop: writer.entries.filter(function (entry) { return !pinned.has(entry.id); }).map(function (entry) { return entry.id; }),
        insert: [{ before: writer.entries.find(function (entry) { return pinned.has(entry.id); })?.id ?? 'end', summaries: [{ body: 'summary' }] }],
      }, 'compaction (test)');
      await open.save(session);
      await open.release();

      return { host, id, log, firstEnd: firstEnd! };
    }

    test('a host over retention all forks a seq the floor has passed, and the fork folds to that exchange', async () => {
      const { host, id, log, firstEnd } = await afterCompaction('all');

      expect((await log.store.read(id))!.floor).toBeGreaterThan(firstEnd);

      const forkId = await host.fork(id, { throughSeq: firstEnd });

      expect(userTexts(messagesIn((await log.inspect(forkId))!.entries))).toEqual(['one']);
      await host.close();
    });

    test('a host over the default refuses it SESSION_NOT_FOUND', async () => {
      const { host, id, firstEnd } = await afterCompaction('floor');

      await expect(host.fork(id, { throughSeq: firstEnd })).rejects.toMatchObject({ code: CoreErrors.SESSION_NOT_FOUND.code });
      await host.close();
    });
  });
});

describe('host over a store without slot ownership', () => {
  /** Every model call: streamed, then held until `hold` opens; `reached` opens once the first is held. */
  function heldModel(hold: Promise<void>, reached: () => void): Model {
    return chatProcess(async function* (): AsyncGenerator<ModelStreamEvent, StreamResult> {
      reached();
      await hold;
      yield { type: 'content_block_start', contentType: 'text' };
      yield { type: 'text_delta', text: 'done' };
      yield { type: 'content_block_stop' };
      yield { type: 'message_stop', stopReason: 'end_turn' };

      return { message: { role: 'assistant', content: [{ type: 'text', text: 'done' }] }, stopReason: 'end_turn' };
    });
  }

  test('recover() over n pending sessions costs one pendingSessions and at most 3n reads: two meta and one read per session, before any turn starts', async () => {
    const store = countingStore();
    const hold = gate();
    const reached = gate();
    const { host, log } = await serve(store, config(heldModel(hold.opened, reached.open)), { policy: { maxInFlight: 1 } });
    // The one permit is taken, so every replay queues at the permit, before its attempt is written.
    const other = await host.create({ ownerId: 'u' });
    const running = host.send(other, { input: 'hold' });
    await reached.opened;
    const n = 3;
    const ids: string[] = [];

    for (let i = 0; i < n; ++i) {
      const { session: { sessionId } } = await log.create('default', 'u');
      await owe(log, sessionId, `req-${i}`, 'owed');
      ids.push(sessionId);
    }

    log.evictAll();
    const before = { pendingSessions: store.calls('pendingSessions'), meta: store.calls('meta'), read: store.calls('read'), claim: store.calls('claim'), append: store.calls('append') };

    expect(await host.recover()).toEqual({ sessions: n, pending: n, failed: [] });
    // The cold cursor's cost: `ownerOf` reads the meta, and `requests` loads the session (its meta, then its rows).
    expect(store.calls('pendingSessions') - before.pendingSessions).toBe(1);
    expect(store.calls('meta') - before.meta).toBeLessThanOrEqual(2 * n);
    expect(store.calls('read') - before.read).toBeLessThanOrEqual(n);
    expect(store.calls('claim') - before.claim).toBe(0);
    expect(store.calls('append') - before.append).toBe(0);

    hold.open();
    expect((await running.result).outcome).toBe('success');

    for (const [i, sessionId] of ids.entries()) {
      expect((await host.send(sessionId, { input: '', requestId: `req-${i}` }).result).outcome).toBe('success');
    }

    await host.close();
  });

  test('a host over memoryStore recovers through the store\'s pendingSessions(), has no release, and its close resolves store undefined', async () => {
    const store = memoryStore();
    const scan = spyOn(store, 'pendingSessions');
    const { host, log } = await serve(store, config(createModel().model));
    const { session: { sessionId } } = await log.create('default', 'u');
    await owe(log, sessionId, 'req-1', 'owed');
    log.evictAll();

    expect(await host.recover()).toEqual({ sessions: 1, pending: 1, failed: [] });
    expect(scan.mock.calls).toEqual([[]]);
    expect((await host.send(sessionId, { input: '', requestId: 'req-1' }).result).outcome).toBe('success');
    expect('release' in host).toBe(false);
    expect((await host.close()).store).toBeUndefined();
  });
});

describe('a request\'s input at send', () => {
  const READING = { sensor: 'boiler', celsius: 95, readings: [95, 96], none: null };

  // Seeds from the request, under a schema; `hold`, when given, keeps the first decision waiting.
  function readingModel(seeds: TurnOpening[], hold?: { readonly started: () => void; readonly opened: Promise<void> }): Model {
    return asModel<JsonObject, null>({
      input: z.object({ sensor: z.string(), celsius: z.number() }).passthrough(),
      init(request) {
        seeds.push(request);

        return null;
      },
      evolve: (state) => state,
      decide: async function* (): AsyncGenerator<never, Decision> {
        if (hold) {
          hold.started();
          await hold.opened;
        }

        return { kind: 'finish', text: 'done' };
      },
    }, { id: 'rules:reading', name: 'reading' });
  }

  test('one the model\'s input refuses is refused with INPUT_SCHEMA_INVALID before admission: no record, no notice, no turn', async () => {
    const seeds: TurnOpening[] = [];
    const { host, log } = await setup(readingModel(seeds));
    const id = await host.create({ ownerId: 'u' });
    const rows = (await log.store.read(id))!.rows.length;
    const seen = notices(host, id);

    const turn = host.send(id, { input: 'boiler', requestId: 'req-bad' });

    expect(await turn.admitted).toMatchObject({ kind: 'refused', requestId: 'req-bad', error: { code: CoreErrors.INPUT_SCHEMA_INVALID.code } });
    expect((await turn.result).error?.code).toBe(CoreErrors.INPUT_SCHEMA_INVALID.code);
    expect((await log.store.read(id))!.rows.length).toBe(rows);
    expect(await requestOps(log)).toEqual([]);
    expect(seen.map((each) => each.message)).not.toContain('request admitted');
    expect(seeds).toEqual([]);
    await host.close();
  });

  test('one whose on has a key OnConfig lacks is refused with VALIDATION_FAILED before admission: no record, no turn', async () => {
    const seeds: TurnOpening[] = [];
    const { host, log } = await setup(readingModel(seeds));
    const id = await host.create({ ownerId: 'u' });
    const rows = (await log.store.read(id))!.rows.length;
    const stale = { beforeToolExecution: () => ({ decision: 'deny' as const }) } as OnConfig;

    const turn = host.send(id, { input: READING, requestId: 'req-stale', on: stale });

    expect(await turn.admitted).toMatchObject({ kind: 'refused', requestId: 'req-stale', error: { code: CoreErrors.VALIDATION_FAILED.code, details: { key: 'beforeToolExecution' } } });
    expect((await turn.result).error?.code).toBe(CoreErrors.VALIDATION_FAILED.code);
    expect((await log.store.read(id))!.rows.length).toBe(rows);
    expect(seeds).toEqual([]);
    await host.close();
  });

  test('a steer the model\'s input refuses is refused the same, and the running turn takes nothing', async () => {
    const hold = gate();
    const reached = gate();
    const seeds: TurnOpening[] = [];
    const { host, log } = await setup(readingModel(seeds, { started: reached.open, opened: hold.opened }));
    const id = await host.create({ ownerId: 'u' });
    const running = host.send(id, { input: READING, requestId: 'req-run' });

    await reached.opened;

    const steer = host.send(id, { input: { sensor: 1 }, requestId: 'req-steer', deliver: 'steer' });

    expect(await steer.admitted).toMatchObject({ kind: 'refused', error: { code: CoreErrors.INPUT_SCHEMA_INVALID.code } });
    hold.open();
    expect((await running.result).outcome).toBe('success');
    expect((await log.inspect(id))!.entries.filter((entry) => entry.steer)).toEqual([]);
    expect([...(await log.requests(id)).settled.keys()]).toEqual(['req-run']);
    await host.close();
  });

  test('an object input reaches init as sent, on the live turn and on the replay of a request admitted and never run', async () => {
    const seeds: TurnOpening[] = [];
    const { host, log } = await setup(readingModel(seeds));
    const { session: { sessionId: owed } } = await log.create('default', 'u');
    await log.admit(owed, { requestId: 'req-owed', input: { kind: 'input', input: { ...READING, celsius: 96 } } });
    log.evict(owed);
    const id = await host.create({ ownerId: 'u' });

    expect((await host.send(id, { input: READING }).result).outcome).toBe('success');
    expect(await host.recover()).toEqual({ sessions: 1, pending: 1, failed: [] });
    expect((await host.send(owed, { input: READING, requestId: 'req-owed' }).result).outcome).toBe('success');
    expect(seeds.map((seed) => (seed.kind === 'request' ? seed.input : undefined))).toStrictEqual([READING, { ...READING, celsius: 96 }]);
    await host.close();
  });

  test('a send with neither an input nor a resume is refused VALIDATION_FAILED', async () => {
    const { host, log } = await setup(readingModel([]));
    const id = await host.create({ ownerId: 'u' });

    expect(await host.send(id, {}).admitted).toMatchObject({ kind: 'refused', error: { code: CoreErrors.VALIDATION_FAILED.code } });
    expect(await requestOps(log)).toEqual([]);
    await host.close();
  });
});

describe('host reliability and lifecycle guards', () => {
  test('create() on a closed host throws HOST_CLOSED', async () => {
    const { model } = createModel();
    const { host } = await setup(model);
    await host.close();

    await expect(host.create({ ownerId: 'u' })).rejects.toMatchObject({ code: CoreErrors.HOST_CLOSED.code });
  });

  test('forced close() wakes turns parked in permit acquire() and settles them as HOST_CLOSED', async () => {
    const started = gate();
    const hold = gate();
    const blockingModel = asModel({
      init: () => null,
      evolve: (state) => state,
      decide: async function* (): AsyncGenerator<never, Decision> {
        started.open();
        await hold.opened;

        return { kind: 'finish', text: 'done' };
      },
    }, { id: 'model:blocking', name: 'blocking' });
    const { host } = await serve(memoryStore(), { ...config(blockingModel), closeTimeoutMs: 50 }, { policy: { maxInFlight: 1 } });
    const a = await host.create({ ownerId: 'u1' });
    const b = await host.create({ ownerId: 'u2' });

    const first = host.send(a, { input: 'holds permit' });
    await started.opened;
    const waiting = host.send(b, { input: 'waits for permit' });
    await sleep(20);

    await host.close();

    const waitingResult = await waiting.result;
    expect(waitingResult.outcome).toBe('failure');
    expect(waitingResult.error?.code).toBe(CoreErrors.HOST_CLOSED.code);
    hold.open();
    await first.result;
  });

  test('permit waiters reserve inFlight synchronously in FIFO order without starvation by new arrivals', async () => {
    const order: string[] = [];
    const firstStarted = gate();
    const firstHold = gate();
    const orderedModel = asModel({
      init: (request) => (request.kind === 'request' && typeof request.input === 'string' ? request.input : ''),
      evolve: (state) => state,
      decide: async function* ({ state: text }): AsyncGenerator<never, Decision> {
        order.push(text);

        if (text === 'first') {
          firstStarted.open();
          await firstHold.opened;
        }

        return { kind: 'finish', text };
      },
    }, { id: 'model:ordered', name: 'ordered' });
    const { host } = await setup(orderedModel, { maxInFlight: 1 });
    const [a, b, c] = [
      await host.create({ ownerId: 'u1' }),
      await host.create({ ownerId: 'u2' }),
      await host.create({ ownerId: 'u3' }),
    ];

    const first = host.send(a, { input: 'first' });
    await firstStarted.opened;

    // Session B enters the permit waiter queue while session A holds the sole permit.
    const second = host.send(b, { input: 'second' });
    await sleep(20);

    // Release A and immediately submit C before B resumes from the microtask queue.
    firstHold.open();
    const third = host.send(c, { input: 'third' });

    await Promise.all([first.result, second.result, third.result]);
    expect(order).toEqual(['first', 'second', 'third']);
    await host.close();
  });

  test('recover() stops when the host closes during recovery', async () => {
    const { model } = createModel();
    const store = memoryStore();
    const { host, log } = await serve(store, config(model));
    const s1 = (await log.create('default', 'u1')).session.sessionId;
    const s2 = (await log.create('default', 'u2')).session.sessionId;
    await log.admit(s1, { requestId: 'r1', input: { kind: 'input', input: 'one' } });
    await log.admit(s2, { requestId: 'r2', input: { kind: 'input', input: 'two' } });
    log.evictAll();

    let closedOnce = false;
    const originalPending = store.pendingSessions.bind(store);
    store.pendingSessions = async function () {
      const ids = await originalPending();

      if (!closedOnce) {
        closedOnce = true;
        void host.close();
      }

      return ids;
    };

    const recovered = await host.recover();
    expect(recovered.sessions).toBe(0);
    expect(recovered.pending).toBe(0);
  });

  test('forced close() while a recovering replay job is inside replayMetadata leaves the request owed for a subsequent recover()', async () => {
    const turnStarted = gate();
    const releaseTurn = gate();
    const providerEntered = gate();
    const blockingModel = asModel({
      init: () => null,
      evolve: (state) => state,
      decide: async function* (): AsyncGenerator<never, Decision> {
        turnStarted.open();
        await releaseTurn.opened;

        return { kind: 'finish', text: 'done' };
      },
    }, { id: 'model:blocking-replay', name: 'blocking-replay' });

    const store = memoryStore();
    const { host: firstHost, log: firstLog } = await serve(
      store,
      { ...config(blockingModel), closeTimeoutMs: 50 },
      {
        replayMetadata: () => {
          providerEntered.open();

          return new Promise(() => { });
        },
      },
    );

    const activeSession = await firstHost.create({ ownerId: 'u1' });
    const activeTurn = firstHost.send(activeSession, { input: 'keep harness open' });
    await turnStarted.opened;

    const { session: { sessionId: replaySession } } = await firstLog.create('default', 'u2');
    await owe(firstLog, replaySession, 'req-replay', 'pay');
    firstLog.evict(replaySession);

    await firstHost.recover();
    await providerEntered.opened;

    const report = await firstHost.close();
    releaseTurn.open();
    await activeTurn.result;
    await sleep(20);

    expect(report.drained).toBe(false);
    const afterClose = await firstLog.requests(replaySession);
    expect(afterClose.settled.has('req-replay')).toBe(false);
    expect(afterClose.pending.map((entry) => entry.requestId)).toEqual(['req-replay']);

    const { model: recoveryModel } = createModel();
    const { host: secondHost } = await serve(store, config(recoveryModel));
    await secondHost.recover();
    const replayed = await secondHost.send(replaySession, { input: 'pay', requestId: 'req-replay' }).result;

    expect(replayed.outcome).toBe('success');
    await secondHost.close();
  });

  test('stats().queued stays exact and never drifts negative when a fenced actor is evicted with queued jobs', async () => {
    const hold = gate();
    const reached = gate();
    const blockingModel = asModel({
      init: () => null,
      evolve: (state) => state,
      decide: async function* (): AsyncGenerator<never, Decision> {
        reached.open();
        await hold.opened;

        return { kind: 'finish', text: 'done' };
      },
    }, { id: 'model:fenced-queued', name: 'fenced-queued' });

    const store = sqliteStore({ dir: ':memory:' });
    const a = await serve(store, config(blockingModel));
    const b = await serve(store, config(createModel().model));
    const id = await a.host.create({ ownerId: 'u' });
    const evicted = notice(a.host, id, 'actor evicted');

    const running = a.host.send(id, { input: 'first', requestId: 'req-1' });
    await reached.opened;

    const q1 = a.host.send(id, { input: 'second', requestId: 'req-2' });
    const q2 = a.host.send(id, { input: 'third', requestId: 'req-3' });
    await Promise.all([q1.admitted, q2.admitted]);
    expect(a.host.stats().queued).toBe(2);

    // Fence node a from node b while q1 and q2 are queued behind the running turn.
    await b.host.stop(id, { reason: 'fenced-elsewhere' });
    hold.open();

    await evicted;
    await Promise.all([running.result, q1.result, q2.result]);
    expect(a.host.stats()).toEqual({ resident: 0, inFlight: 0, queued: 0 });

    await a.host.close();
    await b.host.close();
  });
});
