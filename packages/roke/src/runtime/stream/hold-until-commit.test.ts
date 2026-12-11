import { describe, test, expect } from 'bun:test';
import type { RuntimeEvent } from '../../core/index.js';
import { RokeError, eventsFor, toRuntimeError } from '../../core/index.js';
import { CONTENT_DETAIL_KEY, MAX_HELD_BEFORE_CONTENT, holdUntilCommit, isContentEvent } from './hold-until-commit.js';
import { partial, completed, fromArray, fromArrayReturning, collect, collectWithReturn } from './stream.fixtures.js';

describe('holdUntilCommit', () => {
  test('holds events until isCommit matches, then flushes the held prefix and the committing event together', async () => {
    const events = [partial('a'), partial('b'), completed('done'), partial('c')];
    const isCommit = (event: RuntimeEvent) => event.type === 'execution.completed';

    const result = await collect(holdUntilCommit(fromArray(events), isCommit));

    expect(result).toEqual(events);
  });

  test('everything after commit streams live, one at a time', async () => {
    const seen: RuntimeEvent[] = [];

    async function* trackedSource(): AsyncGenerator<RuntimeEvent, void> {
      yield partial('held-1');
      seen.push(partial('marker-before-commit'));
      yield completed('commits');
      seen.push(partial('marker-after-commit'));
      yield partial('live');
    }

    const isCommit = (event: RuntimeEvent) => event.type === 'execution.completed';
    const result = await collect(holdUntilCommit(trackedSource(), isCommit));

    expect(result.map((e) => e.type)).toEqual(['execution.partial', 'execution.completed', 'execution.partial']);
  });

  test('reports kind ended and the untouched held buffer when nothing ever commits', async () => {
    const events = [partial('a'), partial('b')];
    const neverCommits = () => false;

    const { events: yielded, returned } = await collectWithReturn(
      holdUntilCommit(fromArrayReturning(events, 'natural-return'), neverCommits),
    );

    expect(yielded).toHaveLength(0);
    expect(returned).toEqual({ kind: 'ended', held: events, returned: 'natural-return' });
  });

  test('reports kind committed and an empty held buffer once flushed', async () => {
    const events = [partial('a'), completed('done')];
    const isCommit = (event: RuntimeEvent) => event.type === 'execution.completed';

    const { returned } = await collectWithReturn(holdUntilCommit(fromArrayReturning(events, 'natural-return'), isCommit));

    expect(returned).toEqual({ kind: 'committed', held: [], returned: 'natural-return' });
  });

  test('closes the source generator when this generator is itself returned early', async () => {
    let cleanedUp = false;

    async function* neverEnds(): AsyncGenerator<RuntimeEvent, void> {
      try {
        while (true) {
          yield partial('a');
        }
      }
      finally {
        cleanedUp = true;
      }
    }

    // Commits immediately so the first `next()` actually yields something --
    // holdUntilCommit never yields at all while still buffering, so a
    // never-committing predicate over a never-ending source would hang.
    const held = holdUntilCommit(neverEnds(), () => true);
    await held.next();
    await held.return({ kind: 'committed', held: [], returned: undefined });

    expect(cleanedUp).toBe(true);
  });
});

// Never ends, and throws past `limit + 10` pulls, so a hold that never stops pulling fails instead of hanging.
function endless(): { source: AsyncGenerator<number, void>; pulls: () => number; closed: () => boolean } {
  let pulls = 0;
  let closed = false;

  async function* source(): AsyncGenerator<number, void> {
    try {
      while (true) {
        pulls += 1;

        if (pulls > MAX_HELD_BEFORE_CONTENT + 10) {
          throw new Error(`pulled ${pulls} times`);
        }

        yield pulls - 1;
      }
    }
    finally {
      closed = true;
    }
  }

  return { source: source(), pulls: () => pulls, closed: () => closed };
}

describe('holdUntilCommit: the held prefix is bounded', () => {
  test('exactly the limit held, then a commit, flushes them all and streams on', async () => {
    const limit = MAX_HELD_BEFORE_CONTENT;
    const tracked = endless();
    const hold = holdUntilCommit(tracked.source, (n) => n >= limit);
    const yielded: number[] = [];

    for (let i = 0; i <= limit + 1; ++i) {
      const next = await hold.next();
      yielded.push(next.value as number);
    }
    await hold.return({ kind: 'ended', held: [], returned: undefined });

    expect(yielded).toEqual(Array.from({ length: limit + 2 }, (_, i) => i));
    expect(tracked.closed()).toBe(true);
  });

  test('one past the limit overflows: it stops pulling, keeps the limit, yields nothing and closes the source', async () => {
    const limit = MAX_HELD_BEFORE_CONTENT;
    const tracked = endless();

    const first = await holdUntilCommit(tracked.source, () => false).next();

    expect(first.done).toBe(true);
    const returned = first.value;
    expect(returned).toEqual({ kind: 'overflowed', held: Array.from({ length: limit }, (_, i) => i), limit });
    expect(tracked.pulls()).toBeLessThanOrEqual(limit + 1);
    expect(tracked.closed()).toBe(true);
  });
});

describe('isContentEvent', () => {
  const emit = eventsFor('call', { id: 'model:test', kind: 'model', name: 'test' });

  test('a partial, a completion, a failure and a progress note marked as content are content', () => {
    const failure = emit.failed(toRuntimeError(new RokeError('down', { code: 'MODEL_REQUEST_FAILED', kind: 'failure', retryable: true })));

    expect([emit.partial('a'), emit.completed({ kind: 'finish' }), failure, emit.progress('tool', { [CONTENT_DETAIL_KEY]: true })].map(isContentEvent)).toEqual([true, true, true, true]);
  });

  test('a start, any other progress, a chat tool_use note without the mark, and a warning are not content', () => {
    const warning = { type: 'control.warning', executionId: 'call', timestamp: 0, producer: { id: 'p', kind: 'model', name: 'p' }, guardName: 'g', message: 'm' } as const;

    expect([emit.started(), emit.progress('note'), emit.progress('note', { contentType: 'text' }), emit.progress('tool', { contentType: 'tool_use' }), emit.progress('note', { [CONTENT_DETAIL_KEY]: 'yes' }), warning].map(isContentEvent)).toEqual([false, false, false, false, false, false]);
  });
});
