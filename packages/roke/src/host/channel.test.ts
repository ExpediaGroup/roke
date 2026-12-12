import { describe, expect, test } from 'bun:test';
import type { ProducerRef } from '../core/index.js';
import { eventsFor } from '../core/index.js';
import { createChannel, isStreamNotice, refusedListener } from './channel.js';
import type { Channel, HostEvent, Listener, StreamNotice } from './channel.js';
import { collect } from '../runtime/stream/stream.fixtures.js';

const AGENT: ProducerRef = { id: 'agent', kind: 'turn', name: 'agent' };

/** One turn: the root's start, `partials` events, and the root's end. */
function publishTurn(channel: Channel, turn: number, partials: number): void {
  const build = eventsFor(`root-${turn}`, AGENT);
  channel.beginTurn();
  channel.publish(build.started());

  for (let i = 0; i < partials; ++i) {
    channel.publish(build.partial(i));
  }

  channel.publish(build.completed('done'));
}

async function pull(listener: Listener, count: number): Promise<HostEvent[]> {
  const out: HostEvent[] = [];

  for (let i = 0; i < count; ++i) {
    const { value, done } = await listener.events.next();

    if (done) {
      break;
    }

    out.push(value);
  }

  return out;
}

function messageOf(event: HostEvent | undefined): string | undefined {
  return event?.type === 'execution.progress' ? event.message : undefined;
}

function executionIdsOf(events: readonly HostEvent[], type: HostEvent['type']): string[] {
  return events.filter(function (event) { return event.type === type; }).map(function (event) { return event.executionId; });
}

describe('a host event\'s turn', () => {
  test('a turn\'s events carry the root execution id they are published with, a partial included, and a host-scope notice has no key', async () => {
    const channel = createChannel('s', 'host');
    const build = eventsFor('root-0', AGENT);
    const child = eventsFor('child-model', { id: 'model:child', kind: 'model', name: 'child', parentExecutionId: 'child' });

    channel.beginTurn();
    const turn = [build.started(), child.partial('words'), child.partial('more', { thinking: true }), build.completed('done')].map(function (event) { return channel.publish(event, 'root-0'); });
    const hostScope = channel.publish(eventsFor('host', { id: 'host', kind: 'host', name: 'host' }).progress('actor evicted'));
    const replayed = await pull(channel.listen(turn[0]!.seq, function () { }), 3);
    const [reset] = await pull(channel.listen(99, function () { }), 1);

    expect(turn.map(function (event) { return event.rootExecutionId; })).toEqual(['root-0', 'root-0', 'root-0', 'root-0']);
    expect(replayed.map(function (event) { return event.rootExecutionId; })).toEqual(['root-0', 'root-0', 'root-0']);
    expect(Object.hasOwn(hostScope, 'rootExecutionId')).toBe(false);
    expect(messageOf(reset)).toBe('ring reset');
    expect(Object.hasOwn(reset!, 'rootExecutionId')).toBe(false);
  });
});

describe('listener', () => {
  test('a listener that stops pulling is dropped after 128 root lifecycle events past its cap, leaves the channel, and holds no more', async () => {
    const channel = createChannel('s', 'host');
    let detached = 0;
    const listener = channel.listen(undefined, function () { detached += 1; });

    // Fills the queue; the turn's end is the first reserved event past the cap.
    publishTurn(channel, 0, 1100);

    for (let turn = 1; turn <= 100; ++turn) {
      publishTurn(channel, turn, 0);
    }

    expect(channel.open).toBe(0);
    expect(detached).toBe(1);

    const events = await collect(listener.events);

    // The full queue, the gap's notice, then 128 reserved events and the drop notice.
    expect(events).toHaveLength(1024 + 1 + 128 + 1);
    expect(messageOf(events.at(-1))).toBe('subscription dropped');
  });

  test('a listener that keeps pulling is never dropped, however many turns overflow its queue', async () => {
    const channel = createChannel('s', 'host');
    const listener = channel.listen(undefined, function () { });

    for (let turn = 0; turn < 200; ++turn) {
      publishTurn(channel, turn, 1100);
      const events = await pull(listener, 1024 + 2);

      expect(events.at(-1)?.type).toBe('execution.completed');
    }

    expect(channel.open).toBe(1);
    await listener.events.return?.();
  });

  test('a listener that drains part of a full queue still gets the next turn\'s end', async () => {
    const channel = createChannel('s', 'host');
    const listener = channel.listen(undefined, function () { });
    const first = eventsFor('root-0', AGENT);

    channel.beginTurn();
    channel.publish(first.started());

    for (let i = 0; i < 1100; ++i) {
      channel.publish(first.partial(i));
    }

    // The first turn ends below the cap, then the second fills the queue and ends while it is full.
    await pull(listener, 1024);
    channel.publish(first.completed('done'));
    publishTurn(channel, 1, 1100);
    channel.closeAll();

    const events = await collect(listener.events);

    expect(executionIdsOf(events, 'execution.completed')).toEqual(['root-0', 'root-1']);
  });

  test('a sub-agent never takes the root\'s place: the parent\'s end is kept and the child\'s start is not reserved', async () => {
    const channel = createChannel('s', 'host');
    const listener = channel.listen(undefined, function () { });
    const parent = eventsFor('root-0', AGENT);
    const child = eventsFor('child', { id: 'child', kind: 'turn', name: 'child', parentExecutionId: 'root-0' });
    const tool = eventsFor('tool', { id: 'tool', kind: 'action', name: 'tool', parentExecutionId: 'root-0' });

    channel.beginTurn();
    channel.publish(parent.started());

    for (let i = 0; i < 1023; ++i) {
      channel.publish(tool.progress('p'));
    }

    channel.publish(child.started());
    const pulled = await pull(listener, 10);
    channel.publish(child.completed('c'));

    for (let i = 0; i < 1100; ++i) {
      channel.publish(tool.progress('p'));
    }

    channel.publish(parent.completed('done'));
    channel.closeAll();

    const events = [...pulled, ...(await collect(listener.events))];

    expect(executionIdsOf(events, 'execution.started')).toEqual(['root-0']);
    expect(executionIdsOf(events, 'execution.completed')).toEqual(['child', 'root-0']);
  });

  test('a turn against a paused session keeps its lone terminal while the queue is full', async () => {
    const channel = createChannel('s', 'host');
    const listener = channel.listen(undefined, function () { });

    publishTurn(channel, 0, 1100);
    // A paused session's turn yields only its terminal, under a fresh id with no start.
    channel.beginTurn();
    channel.publish(eventsFor('paused', AGENT).suspended('paused', { mode: 'immediate', calls: [] }));
    channel.closeAll();

    const events = await collect(listener.events);

    expect(executionIdsOf(events, 'control.suspended')).toEqual(['paused']);
  });

  test('a listener that joins mid-turn after only tool events still gets the parent\'s end', async () => {
    const channel = createChannel('s', 'host');
    const parent = eventsFor('root-0', AGENT);
    const tool = eventsFor('tool', { id: 'tool', kind: 'action', name: 'tool', parentExecutionId: 'root-0' });

    channel.beginTurn();
    channel.publish(parent.started());

    for (let i = 0; i < 2100; ++i) {
      channel.publish(tool.progress('p'));
    }

    const listener = channel.listen(undefined, function () { });

    for (let i = 0; i < 1100; ++i) {
      channel.publish(tool.progress('p'));
    }

    channel.publish(parent.completed('done'));
    channel.closeAll();

    const events = await collect(listener.events);

    expect(executionIdsOf(events, 'execution.completed')).toEqual(['root-0']);
  });

  test('a top-level progress event after a turn\'s end leaves the next turn\'s end kept', async () => {
    const channel = createChannel('s', 'host');
    const listener = channel.listen(undefined, function () { });

    publishTurn(channel, 0, 10);
    // A throw after the terminal is reported under a fresh id, with the orchestrator's producer.
    channel.publish(eventsFor('orphan', AGENT).progress('turn threw after its terminal event', {}));
    publishTurn(channel, 1, 1100);
    channel.closeAll();

    const events = await collect(listener.events);

    expect(executionIdsOf(events, 'execution.completed')).toEqual(['root-0', 'root-1']);
  });

  test('return before the first pull detaches the listener', async () => {
    const channel = createChannel('s', 'host');
    let detached = 0;
    const listener = channel.listen(undefined, function () { detached += 1; });

    await listener.events.return?.();

    expect(channel.open).toBe(0);
    expect(detached).toBe(1);
  });

  test('return while a pull waits detaches at once and ends that pull', async () => {
    const channel = createChannel('s', 'host');
    let detached = 0;
    const listener = channel.listen(undefined, function () { detached += 1; });
    const waiting = listener.events.next();
    const returned = listener.events.return?.();

    expect(channel.open).toBe(0);
    expect(detached).toBe(1);
    expect(await waiting).toEqual({ done: true, value: undefined });
    await returned;
  });

  test('concurrent next() pulls resolve in FIFO order for events and on close', async () => {
    const channel = createChannel('s', 'host');
    const listener = channel.listen(undefined, function () { });
    const build = eventsFor('root-0', AGENT);

    const first = listener.events.next();
    const second = listener.events.next();
    const third = listener.events.next();

    channel.beginTurn();
    channel.publish(build.partial('a'));
    channel.publish(build.partial('b'));
    channel.closeAll();

    const results = await Promise.all([first, second, third]);

    expect(results[0]).toMatchObject({ done: false, value: { type: 'execution.partial', value: 'a' } });
    expect(results[1]).toMatchObject({ done: false, value: { type: 'execution.partial', value: 'b' } });
    expect(results[2]).toEqual({ done: true, value: undefined });
  });

  test('a lagging subscriber that never drains to empty compacts its queue and releases consumed events', async () => {
    const channel = createChannel('s', 'host');
    const listener = channel.listen(undefined, function () { });
    const build = eventsFor('root-0', AGENT);
    channel.beginTurn();

    async function runLagging(): Promise<WeakRef<HostEvent>> {
      const ref = new WeakRef(channel.publish(build.partial({ idx: 0 })));

      for (let i = 1; i < 4; ++i) {
        channel.publish(build.partial({ idx: i }));
      }

      // Pull one and push one 400 times so the queue stays non-empty (size 4) across the compaction threshold.
      for (let i = 0; i < 400; ++i) {
        const pulled = await listener.events.next();
        expect(pulled.done).toBe(false);
        expect(pulled.value).toMatchObject({ type: 'execution.partial', value: { idx: i } });
        channel.publish(build.partial({ idx: i + 4 }));
      }

      // Overwrite the ring buffer so only the listener's queue could still retain the first event.
      channel.beginTurn();

      return ref;
    }

    const firstRef = await runLagging();
    await new Promise<void>(function (resolve) { setTimeout(resolve, 0); });
    Bun.gc(true);

    expect(firstRef.deref()).toBeUndefined();
    await listener.events.return?.();
  });
});

describe('replay', () => {
  /** What a listener that joins with `after` holds before any live event. */
  async function replayed(channel: Channel, after: number): Promise<HostEvent[]> {
    const listener = channel.listen(after, function () { });
    channel.closeAll();

    return collect(listener.events);
  }

  test('resizing a wrapped ring keeps the newest events in order and never revives discarded events', async () => {
    const channel = createChannel('s', 'host', 0, 4);
    publishTurn(channel, 0, 5);
    channel.resizeReplay(2);
    expect((await replayed(channel, 5)).map((event) => event.seq)).toEqual([6, 7]);
    expect(messageOf((await replayed(channel, 4))[0])).toBe('ring reset');

    channel.resizeReplay(5);
    channel.publish(eventsFor('root-0', AGENT).progress('more'));
    expect((await replayed(channel, 5)).map((event) => event.seq)).toEqual([6, 7, 8]);
    expect(messageOf((await replayed(channel, 4))[0])).toBe('ring reset');
  });

  test('growing a wrapped ring allows more events without losing its retained prefix', async () => {
    const channel = createChannel('s', 'host', 0, 3);
    publishTurn(channel, 0, 3);
    channel.resizeReplay(4);
    channel.publish(eventsFor('root-0', AGENT).progress('more'));

    expect((await replayed(channel, 2)).map((event) => event.seq)).toEqual([3, 4, 5, 6]);
  });

  test('zero replay clears history and continues delivering every event to live listeners', async () => {
    const channel = createChannel('s', 'host');
    publishTurn(channel, 0, 2);
    const listener = channel.listen(channel.head, () => {});
    channel.resizeReplay(0);
    const build = eventsFor('root-0', AGENT);
    const live = [channel.publish(build.partial('first')), channel.publish(build.completed('last'))];

    expect(await pull(listener, 2)).toEqual(live);
    expect(messageOf((await replayed(channel, 5))[0])).toBe('ring reset');
    expect(await replayed(channel, 6)).toEqual([]);

    channel.resizeReplay(1);
    const next = channel.publish(build.progress('next'));
    expect(await replayed(channel, 6)).toEqual([next]);
  });

  test('a channel with a base issues `base + 1` first and reports its head', () => {
    const channel = createChannel('s', 'host', 40);
    expect(channel.head).toBe(40);

    channel.beginTurn();
    const first = channel.publish(eventsFor('root-0', AGENT).started());

    expect(first.seq).toBe(41);
    expect(channel.head).toBe(41);
  });

  // A recreated channel starts at the host's base; every rule holds there as it does at zero.
  for (const base of [0, 100]) {
    describe(`at base ${base}`, () => {
      test('a cursor ahead of the head gets `ring reset` from the head, and nothing replayed', async () => {
        const channel = createChannel('s', 'host', base);
        channel.beginTurn();
        channel.publish(eventsFor('root-0', AGENT).started());

        const events = await replayed(channel, base + 1000);

        expect(events).toHaveLength(1);
        expect(events[0]).toMatchObject({ type: 'execution.progress', message: 'ring reset', seq: base + 1, details: { from: base + 1, after: base + 1000 } });
      });

      test('a cursor at the head gets no notice and no replay', async () => {
        const channel = createChannel('s', 'host', base);
        publishTurn(channel, 0, 1);

        expect(await replayed(channel, base + 3)).toEqual([]);
      });

      test('a cursor at the base replays the whole ring with no notice', async () => {
        const channel = createChannel('s', 'host', base);
        publishTurn(channel, 0, 1);

        const events = await replayed(channel, base);

        expect(events.map(function (event) { return event.seq; })).toEqual([base + 1, base + 2, base + 3]);
        expect(events.map(messageOf)).toEqual([undefined, undefined, undefined]);
      });

      test('a cursor inside the ring replays exactly the later events', async () => {
        const channel = createChannel('s', 'host', base);
        publishTurn(channel, 0, 1);

        const events = await replayed(channel, base + 1);

        expect(events.map(function (event) { return event.seq; })).toEqual([base + 2, base + 3]);
        expect(events.map(messageOf)).toEqual([undefined, undefined]);
      });

      test('a cursor below the ring\'s start gets `ring reset`', async () => {
        const channel = createChannel('s', 'host', base);
        publishTurn(channel, 0, 1);
        publishTurn(channel, 1, 1);

        const events = await replayed(channel, base + 2);

        expect(events).toHaveLength(1);
        expect(events[0]).toMatchObject({ message: 'ring reset', seq: base + 6, details: { from: base + 6, after: base + 2 } });
      });

      test('an empty ring with a cursor that is not the head gets `ring reset`', async () => {
        const channel = createChannel('s', 'host', base);

        const events = await replayed(channel, base + 5);

        expect(events).toHaveLength(1);
        expect(events[0]).toMatchObject({ message: 'ring reset', seq: base, details: { from: base, after: base + 5 } });
      });
    });
  }

  describe('past the ring\'s capacity in one turn', () => {
    // A turn of start, PARTIALS partials and end holds 2,550 events.
    const CAPACITY = 2048;
    const PARTIALS = 2548;
    const HEAD = PARTIALS + 2;
    const OLDEST = HEAD - CAPACITY + 1;

    function seqs(events: readonly HostEvent[]): number[] {
      return events.map(function (event) { return event.seq; });
    }

    function range(from: number, to: number): number[] {
      return Array.from({ length: to - from + 1 }, function (_, i) { return from + i; });
    }

    test('a cursor inside the ring replays the later events in order through the head', async () => {
      const channel = createChannel('s', 'host');
      publishTurn(channel, 0, PARTIALS);

      expect(seqs(await replayed(channel, 2000))).toEqual(range(2001, HEAD));
      expect(seqs(await replayed(channel, OLDEST - 1))).toEqual(range(OLDEST, HEAD));
    });

    test('a cursor older than the oldest held event gets `ring reset`', async () => {
      const channel = createChannel('s', 'host');
      publishTurn(channel, 0, PARTIALS);

      const events = await replayed(channel, OLDEST - 2);

      expect(events).toHaveLength(1);
      expect(events[0]).toMatchObject({ message: 'ring reset', seq: HEAD, details: { from: HEAD, after: OLDEST - 2 } });
    });

    test('the next turn starts an empty ring that replays in order', async () => {
      const channel = createChannel('s', 'host');
      publishTurn(channel, 0, PARTIALS);
      publishTurn(channel, 1, 3);

      expect(seqs(await replayed(channel, HEAD))).toEqual(range(HEAD + 1, HEAD + 5));
      expect(messageOf((await replayed(channel, HEAD - 1))[0])).toBe('ring reset');
    });
  });

  test('a cursor below the base of an empty channel gets `ring reset` from the base', async () => {
    const channel = createChannel('s', 'host', 100);

    const events = await replayed(channel, 5);

    expect(events).toHaveLength(1);
    expect(events[0]).toMatchObject({ message: 'ring reset', seq: 100, details: { from: 100, after: 5 } });
  });
});

describe('isStreamNotice', () => {
  /** Each notice as the channel publishes it, read back through `isStreamNotice`'s narrowing. */
  async function published(): Promise<StreamNotice[]> {
    const full = createChannel('s', 'host');
    const slow = full.listen(undefined, function () { });
    publishTurn(full, 0, 1100);

    for (let turn = 1; turn <= 100; ++turn) {
      publishTurn(full, turn, 0);
    }

    const reset = full.listen(5000, function () { });

    for (let i = 1; i < 256; ++i) {
      full.listen(undefined, function () { });
    }

    const refused = full.listen(undefined, function () { });
    full.closeAll();

    const notices: StreamNotice[] = [];

    for (const event of [...await collect(slow.events), ...await collect(reset.events), ...await collect(refused.events)]) {
      if (isStreamNotice(event)) {
        notices.push(event);
      }
    }

    return notices;
  }

  // A switch over the narrowed union: each case reads its details as the type has them.
  function detailsOf(notice: StreamNotice): readonly number[] {
    switch (notice.message) {
      case 'events dropped':
        return [notice.details.dropped];
      case 'ring reset':
        return [notice.details.from, notice.details.after];
      case 'subscription dropped':
        return [notice.details.queued];
      case 'subscription refused':
        return notice.details.reason === 'listener cap' ? [notice.details.listeners] : [notice.details.code.length];
    }
  }

  test('narrows each notice the channel publishes, with its details typed', async () => {
    const notices = await published();

    expect(notices.map(function (notice) { return notice.message; })).toEqual(['events dropped', 'subscription dropped', 'ring reset', 'subscription refused']);
    // The queue holds the start and 1,023 partials; the gap's notice and 128 reserved events follow it.
    const head = 1102 + 2 * 100;
    expect(notices.map(detailsOf)).toEqual([[1100 - 1023], [1024 + 1 + 128], [head, 5000], [256]]);
  });

  test('narrows the refusal of a session the log does not hold by its reason, to its code', async () => {
    const [event] = await collect(refusedListener('s', 'host', 0, { reason: 'session unreadable', code: 'SESSION_NOT_FOUND' }).events);

    if (!event || !isStreamNotice(event) || event.message !== 'subscription refused' || event.details.reason !== 'session unreadable') {
      throw new Error('not a refusal for an unreadable session');
    }

    const code: string = event.details.code;
    expect(code).toBe('SESSION_NOT_FOUND');
  });

  test('rejects a model\'s, an action\'s or a turn\'s progress with the same message, and the host\'s other progress', () => {
    const others = [
      eventsFor('m', { id: 'model:m', kind: 'model', name: 'm' }).progress('events dropped', { dropped: 3 }),
      eventsFor('t', { id: 'action:t', kind: 'action', name: 't' }).progress('ring reset', { from: 9, after: 2 }),
      eventsFor('x', AGENT).progress('subscription dropped', { queued: 1 }),
      eventsFor('host', { id: 'host', kind: 'host', name: 'host' }).progress('request admitted', { requestId: 'r', seq: 1, deliver: 'queue' }),
      eventsFor('host', { id: 'host', kind: 'host', name: 'host' }).progress('slot released'),
      eventsFor('x', AGENT).started(),
    ];

    expect(others.filter(isStreamNotice)).toEqual([]);
  });

  test('a notice with another notice\'s details does not type', () => {
    const base = eventsFor('host', { id: 'host', kind: 'host', name: 'host' }).progress('ring reset');
    // @ts-expect-error `ring reset` carries `from` and `after`, not `dropped`.
    const wrong: StreamNotice = { ...base, message: 'ring reset', details: { dropped: 3 } };

    expect(wrong.message).toBe('ring reset');
  });

  test('a refusal with another reason\'s details does not type', () => {
    // @ts-expect-error a `listener cap` refusal carries `listeners`, not `code`.
    const refused = refusedListener('s', 'host', 0, { reason: 'listener cap', code: 'x' });
    refused.close();

    expect(refused).toBeDefined();
  });
});

describe('channel circular replay binary search', () => {
  test('replays exact slices across ring wraparound, handles after === seq without scanning, and resets below oldest', async () => {
    const channel = createChannel('s', 'host');
    const build = eventsFor('turn-1', AGENT);

    for (let i = 1; i <= 2100; ++i) {
      channel.publish(build.partial(`c${i}`), 'turn-1');
    }

    // Ring holds seq 53..2100 with physical wraparound between 2048 and 2049.
    const atHead = channel.listen(2100, function () { });
    atHead.close();
    expect(await collect(atHead.events)).toEqual([]);

    const lastOne = channel.listen(2099, function () { });
    lastOne.close();
    expect((await collect(lastOne.events)).map(function (event) { return event.seq; })).toEqual([2100]);

    const acrossWrap = channel.listen(2047, function () { });
    acrossWrap.close();
    const wrapSeqs = (await collect(acrossWrap.events)).map(function (event) { return event.seq; });
    expect(wrapSeqs).toHaveLength(53);
    expect(wrapSeqs[0]).toBe(2048);
    expect(wrapSeqs[wrapSeqs.length - 1]).toBe(2100);

    const fromOldest = channel.listen(52, function () { });
    fromOldest.close();
    const oldestSeqs = (await collect(fromOldest.events)).map(function (event) { return event.seq; });
    expect(oldestSeqs).toHaveLength(2048);
    expect(oldestSeqs[0]).toBe(53);
    expect(oldestSeqs[oldestSeqs.length - 1]).toBe(2100);

    const evicted = channel.listen(51, function () { });
    evicted.close();
    const [reset] = await collect(evicted.events);
    expect(reset && isStreamNotice(reset) && reset.message).toBe('ring reset');

    // A stamped-only event creates a seq gap at the tail without entering the ring.
    channel.stamp(build.partial('stamped-only'), 'turn-1');
    const afterGap = channel.listen(2100, function () { });
    afterGap.close();
    expect(await collect(afterGap.events)).toEqual([]);
  });
});
