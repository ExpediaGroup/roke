/**
 * Copyright 2026 Expedia, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// The host's guarantees over any store: what a store served by the host must keep, beyond the
// contract `recordStoreConformance` checks. The factory returns a fresh, empty store each time it
// is called; a case that needs two hosts opens one store and serves it twice. A case about leases
// runs only over a store with `release`, the contract's own signal that it leases. Beyond the
// contract the suite asks two things of a store: one store object serves two harnesses in one
// process, and every harness after the first gets a view of it with `close` hidden and its methods
// bound to the real store (`withoutClose`). A store must work under both.
import assert from 'node:assert/strict';
import { z } from 'zod';
import { CoreErrors } from '../core/index.js';
import type { Decision, Model, Usage } from '../core/index.js';
import { asModel, createExecutable, stateless } from '../runtime/index.js';
import { openHarness } from '../harness/index.js';
import type { Harness } from '../harness/index.js';
import { createHost } from './host.js';
import type { Host, HostPolicy, HostStore } from './host.js';

/** The registration a test runner offers: Bun's and Node's test runners' `describe` and `it` both fit. */
export interface ConformanceRunner {
  describe(name: string, body: () => void): void;
  it(name: string, body: () => Promise<void>): void;
}

export type StoreFactory = () => HostStore | Promise<HostStore>;

const USER = 'u1';
const HARNESS = 'default';
const LOOP = { budget: { maxIterations: 4, maxDurationMs: 10_000 } };
const FORCED_CLOSE_MS = 50;
const UNTIL_MS = 5_000;
const BUSY = CoreErrors.SESSION_BUSY.code;
const CANCELLED = CoreErrors.CANCELLED.code;
const FINISH: Decision = { kind: 'finish', text: 'done' };
const USAGE: Usage = { inputTokens: 1, outputTokens: 1, totalTokens: 2, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };

interface Step {
  readonly decision?: Decision;
  /** The call waits for it, or for its abort. */
  readonly hold?: Promise<void>;
}

interface Scripted {
  readonly model: Model;
  /** Model calls so far. */
  readonly calls: () => number;
}

interface Gate {
  readonly opened: Promise<void>;
  readonly open: () => void;
}

interface Served {
  readonly host: Host;
  readonly harness: Harness<HostStore>;
}

function gate(): Gate {
  let open!: () => void;
  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });

  return { opened, open };
}

function abortOf(signal: AbortSignal | undefined): Promise<void> {
  return new Promise((resolve) => {
    signal?.addEventListener('abort', () => resolve(), { once: true });
  });
}

/** Call `n` plays `steps[n]`, finishing when there is none. */
function scripted(steps: readonly Step[] = []): Scripted {
  let calls = 0;
  const model = asModel({
    ...stateless,
    async* decide(_ask, ctx) {
      const step = steps[calls++] ?? {};

      if (step.hold) {
        await Promise.race([step.hold, abortOf(ctx.signal)]);
      }

      if (ctx.signal?.aborted) {
        throw ctx.signal.reason;
      }

      yield { type: 'usage', usage: USAGE };

      return step.decision ?? FINISH;
    },
  }, { id: 'rules:host-conformance', name: 'host-conformance' });

  return { model, calls: () => calls };
}

async function until(condition: () => boolean | Promise<boolean>): Promise<void> {
  const deadline = Date.now() + UNTIL_MS;

  while (!(await condition())) {
    if (Date.now() > deadline) {
      throw new Error('condition not reached');
    }

    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

// A second harness over a store must not close it under the first, as a process that dies leaves it
// open: one harness per case closes the store, and every other gets this view of it.
function withoutClose(store: HostStore): HostStore {
  return new Proxy(store, {
    get(target, key) {
      if (key === 'close') {
        return undefined;
      }

      const value: unknown = Reflect.get(target, key, target);

      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

async function serve(store: HostStore, model: Model, options: { readonly policy?: Partial<HostPolicy>; readonly closeTimeoutMs?: number } = {}): Promise<Served> {
  const harness = await openHarness({ store, model, loopConfig: LOOP, closeTimeoutMs: options.closeTimeoutMs });

  return { host: createHost({ harness, policy: options.policy }), harness };
}

/** A session that owes `requestIds`, admitted as a process that died after admitting would have left it. */
async function owing(harness: Harness<HostStore>, ...requestIds: string[]): Promise<string> {
  const { session: { sessionId } } = await harness.log.create(HARNESS, USER);

  for (const requestId of requestIds) {
    await harness.log.admit(sessionId, { requestId, input: { kind: 'input', input: requestId } });
  }

  harness.log.evictAll();

  return sessionId;
}

async function pendingOf(store: HostStore, sessionId: string): Promise<number> {
  return (await store.meta(sessionId))?.pending ?? 0;
}

const probe = createExecutable({ name: 'probe', kind: 'action', description: 'Probes.', schema: z.object({}), execute: async () => 'probed' });

export function hostConformance(runner: ConformanceRunner, name: string, open: StoreFactory): void {
  const { describe, it } = runner;

  describe(`host conformance: ${name}`, () => {
    it('a send is admitted before it is acknowledged, and its settlement clears the pending count', async () => {
      const store = await open();
      const hold = gate();
      const { model } = scripted([{ hold: hold.opened }]);
      const { host } = await serve(store, model);

      try {
        const id = await host.create({ ownerId: USER });
        const turn = host.send(id, { input: 'hi', requestId: 'req-1' });

        assert.equal((await turn.admitted).kind, 'admitted');
        assert.equal(await pendingOf(store, id), 1);
        hold.open();
        assert.equal((await turn.result).outcome, 'success');
        assert.equal(await pendingOf(store, id), 0);
      }
      finally {
        await host.close();
      }
    });

    it('creates with one owner and handle, on two hosts over one store, return one id and the store holds one session', async () => {
      const store = await open();
      const a = await serve(withoutClose(store), scripted().model);
      const b = await serve(store, scripted().model);

      try {
        const [first, second] = await Promise.all([a.host.create({ ownerId: USER, handle: 'thread-1' }), b.host.create({ ownerId: USER, handle: 'thread-1' })]);
        const again = await a.host.create({ ownerId: USER, handle: 'thread-1' });

        assert.equal(second, first);
        assert.equal(again, first);
        assert.deepEqual((await store.list(USER, { before: Number.MAX_SAFE_INTEGER, limit: 10, delegates: false })).map((meta) => meta.sessionId), [first]);
        assert.equal((await b.host.send(first, { input: 'hi', requestId: 'req-1' }).result).outcome, 'success');
      }
      finally {
        await a.host.close();
        await b.host.close();
      }
    });

    it('one handle under two owners is two sessions, each its owner\'s and on its owner\'s slot', async () => {
      const store = await open();
      const { host } = await serve(store, scripted().model);

      try {
        const ada = await host.create({ ownerId: USER, handle: 'thread-1' });
        const grace = await host.create({ ownerId: 'u2', handle: 'thread-1' });

        assert.notEqual(grace, ada);
        assert.equal((await store.meta(ada))?.ownerId, USER);
        assert.equal((await store.meta(grace))?.ownerId, 'u2');

        if (store.slotOwnership) {
          assert.equal(store.slotOwnership.slotOf(ada), store.slotOwnership.slotForOwner(USER));
          assert.equal(store.slotOwnership.slotOf(grace), store.slotOwnership.slotForOwner('u2'));
        }
      }
      finally {
        await host.close();
      }
    });

    it('a request queued at a forced close stays pending with no settlement, and a second host runs it once on recover()', async () => {
      const store = await open();
      const first = scripted([{ hold: new Promise(() => { }) }]);
      const second = scripted();
      const a = await serve(withoutClose(store), first.model, { closeTimeoutMs: FORCED_CLOSE_MS });
      let b: Served | undefined;

      try {
        const id = await a.host.create({ ownerId: USER });
        const running = a.host.send(id, { input: 'long', requestId: 'req-long' });
        await until(() => first.calls() === 1);
        const queued = a.host.send(id, { input: 'queued', requestId: 'req-q' });
        await queued.admitted;
        await a.host.close();

        assert.equal((await queued.result).error?.code, CoreErrors.HOST_CLOSED.code);
        await running.result;
        b = await serve(store, second.model);
        assert.equal((await b.harness.log.requests(id)).settled.has('req-q'), false);
        assert.deepEqual(await b.host.recover(), { sessions: 1, pending: 1, failed: [] });
        assert.equal((await b.host.send(id, { input: 'queued', requestId: 'req-q' }).result).outcome, 'success');
        assert.equal((await b.harness.log.requests(id)).settled.get('req-q')?.attempt, 2);
        assert.equal(second.calls(), 1);
      }
      finally {
        await b?.host.close();
      }
    });

    it('a retry of a pending request shares its turn after the host rebuilt the queue from the log', async () => {
      const store = await open();
      const { model, calls } = scripted();
      const { host, harness } = await serve(store, model);

      try {
        const id = await owing(harness, 'req-1');
        const retry = host.send(id, { input: 'req-1', requestId: 'req-1' });

        assert.equal((await retry.admitted).kind, 'repeated');
        assert.equal((await retry.result).outcome, 'success');
        assert.equal(calls(), 1);
        assert.equal((await harness.log.requests(id)).settled.get('req-1')?.attempt, 2);
      }
      finally {
        await host.close();
      }
    });

    it('a request at maxAttempts settles REQUEST_ABANDONED without running', async () => {
      const store = await open();
      const { model, calls } = scripted();
      const { host, harness } = await serve(store, model, { policy: { maxAttempts: 2 } });

      try {
        const id = await owing(harness, 'req-1');
        await harness.log.attempt(id, 'req-1');
        harness.log.evictAll();

        assert.deepEqual(await host.recover(), { sessions: 1, pending: 1, failed: [] });
        const result = await host.send(id, { input: 'req-1', requestId: 'req-1' }).result;

        assert.equal(result.error?.code, CoreErrors.REQUEST_ABANDONED.code);
        assert.equal(calls(), 0);
        assert.equal((await harness.log.requests(id)).settled.get('req-1')?.attempt, 2);
      }
      finally {
        await host.close();
      }
    });

    it('stop is durable: the running turn ends, the queued request settles CANCELLED without running, and a retry returns CANCELLED', async () => {
      const store = await open();
      const { model, calls } = scripted([{ hold: new Promise(() => { }) }]);
      const { host, harness } = await serve(store, model);

      try {
        const id = await host.create({ ownerId: USER });
        const running = host.send(id, { input: 'long', requestId: 'req-run' });
        const queued = host.send(id, { input: 'next', requestId: 'req-q' });
        await until(() => calls() === 1);
        await queued.admitted;

        assert.equal((await host.stop(id, { reason: 'operator' })).kind, 'cancelled');
        assert.equal((await running.result).outcome, 'failure');
        assert.equal((await queued.result).error?.code, CANCELLED);
        assert.equal((await harness.log.requests(id)).pending.length, 0);

        const retry = host.send(id, { input: 'next', requestId: 'req-q' });

        assert.equal((await retry.admitted).kind, 'repeated');
        assert.equal((await retry.result).error?.code, CANCELLED);
        assert.equal(calls(), 1);
      }
      finally {
        await host.close();
      }
    });

    it('a steer sent during a turn is taken by it and settles with it; a steer with no turn running runs as a turn', async () => {
      const store = await open();
      const hold = gate();
      const act: Decision = { kind: 'act', actions: [{ name: 'probe', input: {} }] };
      const { model, calls } = scripted([{ decision: act, hold: hold.opened }, {}, { decision: act }, {}]);
      const harness = await openHarness({ store, model, executables: [probe], loopConfig: LOOP });
      const host = createHost({ harness });

      try {
        const id = await host.create({ ownerId: USER });
        const running = host.send(id, { input: 'start', requestId: 'req-run' });
        await until(() => calls() === 1);
        const steer = host.send(id, { input: 'go left', requestId: 'req-steer', deliver: 'steer' });
        await steer.admitted;
        hold.open();
        const carried = await running.result;

        assert.equal(carried.outcome, 'success');
        assert.equal((await steer.result).text, carried.text);
        assert.equal((await harness.log.requests(id)).settled.get('req-steer')?.result?.text, carried.text);
        assert.equal(calls(), 2);

        const alone = await host.send(id, { input: 'go right', requestId: 'req-alone', deliver: 'steer' }).result;

        assert.equal(alone.outcome, 'success');
        assert.equal(calls(), 4);
      }
      finally {
        await host.close();
      }
    });

    it('recover() is idempotent: a second call while the sessions are resident queues nothing, and each request settles once', async () => {
      const store = await open();
      const { model, calls } = scripted();
      const { host, harness } = await serve(store, model);

      try {
        const first = await owing(harness, 'req-1');
        const second = await owing(harness, 'req-2');

        assert.deepEqual(await host.recover(), { sessions: 2, pending: 2, failed: [] });
        assert.deepEqual(await host.recover(), { sessions: 0, pending: 0, failed: [] });

        for (const [id, requestId] of [[first, 'req-1'], [second, 'req-2']] as const) {
          assert.equal((await host.send(id, { input: requestId, requestId }).result).outcome, 'success');
          assert.equal((await harness.log.requests(id)).settled.get(requestId)?.attempt, 2);
        }

        assert.equal(calls(), 2);
        assert.deepEqual(await store.pendingSessions(), []);
      }
      finally {
        await host.close();
      }
    });

    it('two hosts over one store that both recover settle each request once, and stay live after a rescan', async () => {
      const store = await open();
      const modelA = scripted();
      const modelB = scripted();
      const a = await serve(store, modelA.model);
      const b = await serve(withoutClose(store), modelB.model);

      try {
        const id = await owing(a.harness, 'req-1');
        await Promise.all([a.host.recover(), b.host.recover()]);
        await until(async () => (await store.pendingSessions()).length === 0);

        assert.equal((await a.harness.log.requests(id)).settled.has('req-1'), true);

        for (const { host } of [a, b]) {
          const retry = host.send(id, { input: 'req-1', requestId: 'req-1' });

          assert.equal((await retry.admitted).kind, 'repeated');
          assert.equal((await retry.result).outcome, 'success');
          assert.deepEqual(await host.recover(), { sessions: 0, pending: 0, failed: [] });
        }

        const calls = modelA.calls() + modelB.calls();

        // Over a lease the loser is refused before any model call; without one the epoch fences it at its first append.
        assert.ok(store.release === undefined ? calls === 1 || calls === 2 : calls === 1, `model calls: ${calls}`);
      }
      finally {
        await b.host.close();
        await a.host.close();
      }
    });

    it('a replay refused SESSION_BUSY leaves the request pending, settles nothing and evicts the actor; recover() retries it once the lease is free', async () => {
      const store = await open();

      if (store.release === undefined) {
        return;
      }

      const { model, calls } = scripted();
      const { host, harness } = await serve(store, model);
      const holder = await openHarness({ store: withoutClose(store), model, loopConfig: LOOP });

      try {
        const id = await owing(harness, 'req-1');
        const held = (await holder.log.open(id))!;

        assert.deepEqual(await host.recover(), { sessions: 1, pending: 1, failed: [] });
        await until(() => host.stats().resident === 0);
        assert.equal(calls(), 0);
        assert.equal(await pendingOf(store, id), 1);
        assert.equal((await harness.log.requests(id)).settled.has('req-1'), false);

        await held.release();
        assert.deepEqual(await host.recover(), { sessions: 1, pending: 1, failed: [] });
        assert.equal((await host.send(id, { input: 'req-1', requestId: 'req-1' }).result).outcome, 'success');
        assert.equal(calls(), 1);
      }
      finally {
        await holder.close();
        await host.close();
      }
    });

    it('an admission refused SESSION_BUSY writes nothing and leaves nothing resident', async () => {
      const store = await open();

      if (store.release === undefined) {
        return;
      }

      const { model, calls } = scripted();
      const { host } = await serve(store, model);
      const holder = await openHarness({ store: withoutClose(store), model, loopConfig: LOOP });

      try {
        const id = await host.create({ ownerId: USER });
        const held = (await holder.log.open(id))!;
        const admitted = await host.send(id, { input: 'hi', requestId: 'req-1' }).admitted;

        assert.equal(admitted.kind === 'refused' && admitted.error.code, BUSY);
        assert.equal(await pendingOf(store, id), 0);
        await until(() => host.stats().resident === 0);
        assert.equal(calls(), 0);
        await held.release();
      }
      finally {
        await holder.close();
        await host.close();
      }
    });

    it('stop over a lease another holder has is not durable and holds the queue; a stop once the lease is free cancels what it held', async () => {
      const store = await open();

      if (store.release === undefined) {
        return;
      }

      const { model, calls } = scripted();
      const { host, harness } = await serve(store, model);
      const holder = await openHarness({ store: withoutClose(store), model, loopConfig: LOOP });

      try {
        const id = await owing(harness, 'req-1');
        const held = (await holder.log.open(id))!;
        const degraded = await host.stop(id, { reason: 'operator' });

        assert.equal(degraded.kind === 'not-durable' && degraded.error.code, BUSY);
        assert.equal(await pendingOf(store, id), 1);
        assert.equal(calls(), 0);

        await held.release();
        assert.equal((await host.stop(id, { reason: 'operator' })).kind, 'cancelled');
        assert.equal((await host.send(id, { input: 'req-1', requestId: 'req-1' }).result).error?.code, CANCELLED);
        assert.equal(calls(), 0);
      }
      finally {
        await holder.close();
        await host.close();
      }
    });

    it('over a lease, a second host that recovers while the first runs the replay makes no model call and writes no attempt', async () => {
      const store = await open();

      if (store.release === undefined) {
        return;
      }

      const hold = gate();
      const modelA = scripted([{ hold: hold.opened }]);
      const modelB = scripted();
      const a = await serve(store, modelA.model);
      const b = await serve(withoutClose(store), modelB.model);

      try {
        const id = await owing(a.harness, 'req-1');

        assert.deepEqual(await a.host.recover(), { sessions: 1, pending: 1, failed: [] });
        await until(() => modelA.calls() === 1);
        assert.deepEqual(await b.host.recover(), { sessions: 1, pending: 1, failed: [] });
        await until(() => b.host.stats().resident === 0);

        hold.open();
        await until(async () => (await store.pendingSessions()).length === 0);

        assert.equal((await a.harness.log.requests(id)).settled.get('req-1')?.attempt, 2);
        assert.equal(modelA.calls(), 1);
        assert.equal(modelB.calls(), 0);
        assert.deepEqual(await a.host.recover(), { sessions: 0, pending: 0, failed: [] });
        assert.deepEqual(await b.host.recover(), { sessions: 0, pending: 0, failed: [] });
      }
      finally {
        await b.host.close();
        await a.host.close();
      }
    });

    it('close drains, and reports the store\'s close exactly when the store has one', async () => {
      const store = await open();
      const { model } = scripted();
      const { host } = await serve(store, model);
      const id = await host.create({ ownerId: USER });
      await host.send(id, { input: 'hi' }).result;
      const report = await host.close();

      assert.equal(report.drained, true);
      assert.deepEqual(report.errors, []);
      assert.equal(report.store === undefined, store.close === undefined);
    });
  });
}
