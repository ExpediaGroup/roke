import { describe, test, expect } from 'bun:test';
import type {
  RuntimeEvent,
  ExecutionStartedEvent,
  ExecutionCompletedEvent,
  ExecutionFailedEvent,
  ProducerRef,
  GuardObservationResult,
  Usage,
} from '../../core/index.js';
import { CoreErrors, MAX_RECORD_DEPTH } from '../../core/index.js';
import { consecutiveErrors, durationLimit, iterationLimit, spendTokens, tokenBudget } from './guards.js';
import { repeatedPattern } from './repeated-pattern.js';

// --- Fixtures ---

const toolProducer: ProducerRef = {
  id: 'prod-1',
  kind: 'action',
  name: 'search',
};

const modelProducer: ProducerRef = {
  id: 'prod-2',
  kind: 'model',
  name: 'claude',
};

const guardProducer: ProducerRef = {
  id: 'prod-3',
  kind: 'guard',
  name: 'someGuard',
};

function startedEvent(producer: ProducerRef, input?: unknown): ExecutionStartedEvent {
  return {
    type: 'execution.started',
    executionId: 'exec-1',
    timestamp: Date.now(),
    producer,
    input,
  };
}

function completedEvent(producer: ProducerRef, result?: unknown, metadata?: ExecutionCompletedEvent['metadata']): ExecutionCompletedEvent {
  return {
    type: 'execution.completed',
    executionId: 'exec-1',
    timestamp: Date.now(),
    producer,
    result,
    metadata,
  };
}

function failedEvent(producer: ProducerRef): ExecutionFailedEvent {
  return {
    type: 'execution.failed',
    executionId: 'exec-1',
    timestamp: Date.now(),
    producer,
    error: { code: 'UNHANDLED', message: 'something failed', kind: 'failure' },
  };
}

// --- iterationLimit ---

describe('iterationLimit', () => {
  test('does not terminate within limit', () => {
    const guard = iterationLimit(3);
    let state: unknown = null;

    for (let i = 0; i < 3; ++i) {
      const result = guard.observe(startedEvent(modelProducer), state);
      state = result.state;
      expect(result.terminate).toBeUndefined();
    }
  });

  test('terminates when exceeding limit', () => {
    const guard = iterationLimit(3);
    let state: unknown = null;

    for (let i = 0; i < 3; ++i) {
      const result = guard.observe(startedEvent(modelProducer), state);
      state = result.state;
    }

    const result = guard.observe(startedEvent(modelProducer), state);
    expect(result.terminate).toBeDefined();
    expect(result.terminate!.code).toBe(CoreErrors.ITERATION_LIMIT.code);
  });

  test('ignores non-started events', () => {
    const guard = iterationLimit(1);
    const result = guard.observe(completedEvent(modelProducer), null);
    expect(result.terminate).toBeUndefined();
  });

  test('ignores tool and guard producers', () => {
    const guard = iterationLimit(1);
    let state: unknown = null;

    const r1 = guard.observe(startedEvent(toolProducer), state);
    state = r1.state;
    expect(r1.terminate).toBeUndefined();

    const r2 = guard.observe(startedEvent(guardProducer), state);
    expect(r2.terminate).toBeUndefined();
  });

  test('counts only model started events in mixed stream', () => {
    const guard = iterationLimit(2);
    let state: unknown = null;

    // Iteration 1: model + tool
    const r1 = guard.observe(startedEvent(modelProducer), state);
    state = r1.state;
    expect(r1.terminate).toBeUndefined();

    const r2 = guard.observe(startedEvent(toolProducer), state);
    state = r2.state;
    expect(r2.terminate).toBeUndefined();

    // Iteration 2: model + tool
    const r3 = guard.observe(startedEvent(modelProducer), state);
    state = r3.state;
    expect(r3.terminate).toBeUndefined();

    const r4 = guard.observe(startedEvent(toolProducer), state);
    state = r4.state;
    expect(r4.terminate).toBeUndefined();

    // Iteration 3: model — should terminate
    const r5 = guard.observe(startedEvent(modelProducer), state);
    expect(r5.terminate).toBeDefined();
    expect(r5.terminate!.code).toBe(CoreErrors.ITERATION_LIMIT.code);
  });

  test('has scope local', () => {
    const guard = iterationLimit(5);
    expect(guard.scope).toBe('local');
  });
});

// --- durationLimit ---

describe('durationLimit', () => {
  test('does not terminate within limit', () => {
    const guard = durationLimit(5000);
    const event: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: 1000,
      producer: toolProducer,
    };

    const r1 = guard.observe(event, null);
    const event2: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: 5000,
      producer: toolProducer,
    };

    const r2 = guard.observe(event2, r1.state);
    expect(r2.terminate).toBeUndefined();
  });

  test('terminates when exceeding limit', () => {
    const guard = durationLimit(5000);
    const event1: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: 1000,
      producer: toolProducer,
    };

    const r1 = guard.observe(event1, null);

    const event2: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: 7000,
      producer: toolProducer,
    };

    const r2 = guard.observe(event2, r1.state);
    expect(r2.terminate).toBeDefined();
    expect(r2.terminate!.code).toBe(CoreErrors.DURATION_LIMIT.code);
  });

  test('has scope all', () => {
    const guard = durationLimit(5000);
    expect(guard.scope).toBe('all');
  });

  test('records start time from first event', () => {
    const guard = durationLimit(10000);
    const event: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: 5000,
      producer: toolProducer,
    };

    const r1 = guard.observe(event, null);
    const state = r1.state as { startTime: number };
    expect(state.startTime).toBe(5000);
  });
});

// --- consecutiveErrors ---

describe('consecutiveErrors', () => {
  test('does not terminate below threshold', () => {
    const guard = consecutiveErrors(3);
    let state: unknown = null;

    for (let i = 0; i < 2; ++i) {
      const result = guard.observe(failedEvent(modelProducer), state);
      state = result.state;
      expect(result.terminate).toBeUndefined();
    }
  });

  test('terminates at threshold', () => {
    const guard = consecutiveErrors(3);
    let state: unknown = null;

    for (let i = 0; i < 3; ++i) {
      const result = guard.observe(failedEvent(modelProducer), state);
      state = result.state;

      if (i < 2) {
        expect(result.terminate).toBeUndefined();
      }
    }

    const lastResult = guard.observe(failedEvent(modelProducer), state);
    expect(lastResult.terminate).toBeDefined();
    expect(lastResult.terminate!.code).toBe(CoreErrors.CONSECUTIVE_ERRORS.code);
  });

  test('resets on success', () => {
    const guard = consecutiveErrors(3);
    let state: unknown = null;

    const r1 = guard.observe(failedEvent(modelProducer), state);
    state = r1.state;

    const r2 = guard.observe(failedEvent(modelProducer), state);
    state = r2.state;

    const r3 = guard.observe(completedEvent(modelProducer, 'ok'), state);
    state = r3.state;
    expect((state as { streak: number }).streak).toBe(0);

    const r4 = guard.observe(failedEvent(modelProducer), state);
    expect(r4.terminate).toBeUndefined();
  });

  test('ignores unrelated events', () => {
    const guard = consecutiveErrors(1);
    const result = guard.observe(startedEvent(toolProducer), null);
    expect(result.terminate).toBeUndefined();
  });

  test('ignores tool completions between model failures', () => {
    const guard = consecutiveErrors(3);
    let state: unknown = null;

    // Model fails
    const r1 = guard.observe(failedEvent(modelProducer), state);
    state = r1.state;
    expect(r1.terminate).toBeUndefined();
    expect((state as { streak: number }).streak).toBe(1);

    // Tool completes (should be ignored, not reset streak)
    const r2 = guard.observe(completedEvent(toolProducer, 'ok'), state);
    state = r2.state;
    expect((state as { streak: number }).streak).toBe(1);

    // Model fails again
    const r3 = guard.observe(failedEvent(modelProducer), state);
    state = r3.state;
    expect(r3.terminate).toBeUndefined();
    expect((state as { streak: number }).streak).toBe(2);

    // Model fails third time - should terminate
    const r4 = guard.observe(failedEvent(modelProducer), state);
    expect(r4.terminate).toBeDefined();
    expect(r4.terminate!.code).toBe(CoreErrors.CONSECUTIVE_ERRORS.code);
  });

  test('has scope local', () => {
    const guard = consecutiveErrors(3);
    expect(guard.scope).toBe('local');
  });
});

// --- repeatedPattern ---

describe('repeatedPattern: what counts as the same call', () => {
  // Whether the calls, made in order to one tool, trip a threshold of their count.
  function repeats(inputs: readonly unknown[]): boolean {
    const guard = repeatedPattern(inputs.length);
    let state: unknown = null;
    let terminated = false;

    for (const input of inputs) {
      const result = guard.observe(startedEvent(toolProducer, input), state);
      state = result.state;
      terminated = result.terminate?.code === CoreErrors.REPEATED_PATTERN.code;
    }

    return terminated;
  }

  test('the same input with its keys in another order is the same call', () => {
    expect(repeats([{ query: 'q', limit: 5, tags: ['a'] }, { tags: ['a'], limit: 5, query: 'q' }])).toBe(true);
  });

  test('a different string, number or array value is a different call', () => {
    expect([
      repeats([{ query: 'abc' }, { query: 'xyz' }]),
      repeats([{ limit: 1 }, { limit: 2 }]),
      repeats([{ items: [1, 2] }, { items: [1, 2, 3] }]),
    ]).toEqual([false, false, false]);
  });

  test('null, undefined and other primitives never collide with the strings that spell them', () => {
    const pairs: Array<readonly [unknown, string]> = [[null, 'null'], [undefined, 'undefined'], [42, '42'], [true, 'true']];

    expect(pairs.map(([value, spelled]) => [repeats([value, spelled]), repeats([value, value]), repeats([spelled, spelled])])).toEqual(pairs.map(() => [false, true, true]));
  });

  test('inputs that differ only inside a nested object are different calls', () => {
    expect([
      repeats([{ a: { x: 1 } }, { a: { x: 2 } }]),
      repeats([{ a: { x: 1 } }, { a: { x: 1 } }]),
    ]).toEqual([false, true]);
  });

  test('key order never matters at any depth, including objects inside arrays', () => {
    expect([
      repeats([{ a: { x: 1, y: 2 } }, { a: { y: 2, x: 1 } }]),
      repeats([{ items: [{ x: 1, y: 2 }] }, { items: [{ y: 2, x: 1 }] }]),
    ]).toEqual([true, true]);
  });

  test('values whose spellings could run together are different calls', () => {
    const pairs: Array<readonly [unknown, unknown]> = [
      [{ ab: 'c' }, { a: 'bc' }],
      [{ a: [] }, { a: {} }],
      [{ a: '{"x":1}' }, { a: { x: 1 } }],
      [{ a: undefined }, {}],
    ];

    expect(pairs.map(([first, second]) => repeats([first, second]))).toEqual(pairs.map(() => false));
  });

  test('bigints, numbers and dates are told apart', () => {
    expect([
      repeats([1n, 2n]),
      repeats([1n, 1]),
      repeats([new Date(0), new Date(1)]),
      repeats([new Date(0), new Date(0)]),
    ]).toEqual([false, false, false, true]);
  });

  test('a cyclic input terminates and repeats as one call', () => {
    const cyclic: Record<string, unknown> = { name: 'loop' };
    cyclic.self = cyclic;

    expect(repeats([cyclic, cyclic])).toBe(true);
  });

  test('inputs that differ only below MAX_RECORD_DEPTH are one call', () => {
    function nested(leaf: number): unknown {
      let value: unknown = { leaf };

      for (let i = 0; i < MAX_RECORD_DEPTH; ++i) {
        value = { next: value };
      }

      return value;
    }

    expect(repeats([nested(1), nested(2)])).toBe(true);
  });
});

describe('repeatedPattern', () => {
  test('does not terminate below threshold', () => {
    const guard = repeatedPattern(3);
    let state: unknown = null;

    for (let i = 0; i < 2; ++i) {
      const result = guard.observe(
        startedEvent({ ...toolProducer, name: 'search' }, { query: 'test' }),
        state,
      );
      state = result.state;
      expect(result.terminate).toBeUndefined();
    }
  });

  test('terminates at threshold', () => {
    const guard = repeatedPattern(3);
    let state: unknown = null;

    for (let i = 0; i < 3; ++i) {
      const result = guard.observe(
        startedEvent({ ...toolProducer, name: 'search' }, { query: 'test' }),
        state,
      );
      state = result.state;

      if (i < 2) {
        expect(result.terminate).toBeUndefined();
      }
      else {
        expect(result.terminate).toBeDefined();
        expect(result.terminate!.code).toBe(CoreErrors.REPEATED_PATTERN.code);
      }
    }
  });

  test('different signatures do not trigger', () => {
    const guard = repeatedPattern(3);
    let state: unknown = null;

    // Use different tool names to produce distinct signatures
    const tools = ['search', 'fetch', 'read', 'write', 'delete'];

    for (let i = 0; i < 5; ++i) {
      const result = guard.observe(
        startedEvent({ ...toolProducer, name: tools[i]! }, { query: 'test' }),
        state,
      );
      state = result.state;
      expect(result.terminate).toBeUndefined();
    }
  });

  test('sliding window evicts old signatures', () => {
    const guard = repeatedPattern(3);
    let state: unknown = null;

    // Two "search:same" calls
    for (let i = 0; i < 2; ++i) {
      const result = guard.observe(
        startedEvent({ ...toolProducer, name: 'search' }, { query: 'same' }),
        state,
      );
      state = result.state;
    }

    // Inject different calls to push "search:same" out of window
    for (let i = 0; i < 2; ++i) {
      const result = guard.observe(
        startedEvent({ ...toolProducer, name: 'fetch' }, { url: `http://example.com/${i}` }),
        state,
      );
      state = result.state;
    }

    // Third "search:same" — should NOT trigger because first two were evicted
    const result = guard.observe(
      startedEvent({ ...toolProducer, name: 'search' }, { query: 'same' }),
      state,
    );
    expect(result.terminate).toBeUndefined();
  });

  test('counts only the calls still in the window when the evicted call has the same signature', () => {
    const guard = repeatedPattern(3);
    let state: unknown = null;

    function observe(name: string): GuardObservationResult {
      const result = guard.observe(startedEvent({ ...toolProducer, name }, { query: 'same' }), state);
      state = result.state;
      return result;
    }

    expect(observe('a').terminate).toBeUndefined();
    expect(observe('a').terminate).toBeUndefined();
    expect(observe('b').terminate).toBeUndefined();
    expect(observe('a').terminate).toBeUndefined();
    expect(observe('a').terminate).toBeUndefined();

    const terminated = observe('a').terminate;

    expect(terminated?.code).toBe(CoreErrors.REPEATED_PATTERN.code);
    expect(terminated?.message).toEndWith('occurred 3 times');
  });

  test('ignores non-tool producers', () => {
    const guard = repeatedPattern(1);
    const result = guard.observe(startedEvent(modelProducer), null);
    expect(result.terminate).toBeUndefined();
  });

  test('ignores non-started events', () => {
    const guard = repeatedPattern(1);
    const result = guard.observe(completedEvent(toolProducer), null);
    expect(result.terminate).toBeUndefined();
  });

  test('has scope all (tool events run under a non-local child executionId)', () => {
    const guard = repeatedPattern(3);
    expect(guard.scope).toBe('all');
  });

  test('uses fixed-size ring buffer with zero allocation after init', () => {
    const guard = repeatedPattern(3);
    let state: unknown = undefined;

    // Process 10 events with varied signatures — no termination
    for (let i = 0; i < 10; ++i) {
      const result = guard.observe(
        startedEvent({ ...toolProducer, name: `tool-${i}` }, { query: `q${i}` }),
        state,
      );
      state = result.state;
      expect(result.terminate).toBeUndefined();
    }

    // Buffer size is always exactly threshold
    const s = state as { entries: string[]; writeIndex: number };
    expect(s.entries).toHaveLength(3);

    // Array reference should remain stable across calls
    const prevEntries = s.entries;
    const result = guard.observe(
      startedEvent({ ...toolProducer, name: 'tool-10' }, { query: 'q10' }),
      state,
    );
    const s2 = result.state as { entries: string[] };
    expect(s2.entries).toBe(prevEntries); // same array reference
  });

  test('evicts correctly at writeIndex modulo', () => {
    const guard = repeatedPattern(3);
    let state: unknown = undefined;

    // Fill buffer with 3 distinct signatures
    const tools = ['alpha', 'beta', 'gamma'];
    for (const name of tools) {
      const result = guard.observe(
        startedEvent({ ...toolProducer, name }, { query: 'same' }),
        state,
      );
      state = result.state;
    }

    // Add a 4th distinct signature — evicts 'alpha' (oldest at index 0)
    const result = guard.observe(
      startedEvent({ ...toolProducer, name: 'delta' }, { query: 'same' }),
      state,
    );
    state = result.state;

    const s = result.state as { aggregated: Map<string, number> };
    // alpha's signature should be evicted from aggregated
    for (const [key] of s.aggregated) {
      expect(key).not.toContain('alpha');
    }
    // delta, beta, gamma should still be present (3 entries)
    expect(s.aggregated.size).toBe(3);
  });
});

// --- tokenBudget ---

describe('tokenBudget', () => {
  function modelCompleted(totalTokens: number): ExecutionCompletedEvent {
    return {
      type: 'execution.completed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer: modelProducer,
      result: { kind: 'finish' }, metadata: { usage: { inputTokens: 0, outputTokens: 0, totalTokens, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } },
    };
  }

  test('does not terminate below limit', () => {
    const guard = tokenBudget(3000);
    const result = guard.observe(modelCompleted(500), null);
    expect(result.terminate).toBeUndefined();
  });

  test('accumulates across multiple events', () => {
    const guard = tokenBudget(3000);
    const r1 = guard.observe(modelCompleted(1500), null);
    expect(r1.terminate).toBeUndefined();

    const r2 = guard.observe(modelCompleted(1000), r1.state);
    expect(r2.terminate).toBeUndefined();
  });

  test('terminates at hard limit', () => {
    const guard = tokenBudget(3000);
    const r1 = guard.observe(modelCompleted(2500), null);
    const r2 = guard.observe(modelCompleted(600), r1.state);
    expect(r2.terminate).toBeDefined();
    expect(r2.terminate!.code).toBe(CoreErrors.TOKEN_BUDGET_HARD.code);
  });

  test('ignores non-model producers', () => {
    const guard = tokenBudget(100);
    const event = completedEvent(toolProducer, { usage: { totalTokens: 9999 } });
    const result = guard.observe(event, null);
    expect(result.terminate).toBeUndefined();
  });

  test('ignores events without usage', () => {
    const guard = tokenBudget(100);
    const event = completedEvent(modelProducer, { noUsage: true });
    const result = guard.observe(event, null);
    expect(result.terminate).toBeUndefined();
  });

  test('ignores non-completed events', () => {
    const guard = tokenBudget(100);
    const result = guard.observe(startedEvent(modelProducer), null);
    expect(result.terminate).toBeUndefined();
  });

  test('has scope all (bounds the whole nested sub-agent tree)', () => {
    const guard = tokenBudget(3000);
    expect(guard.scope).toBe('all');
  });

  // --- T9: cache-token spend policy (read-side) ---

  function modelCompletedWithCache(totalTokens: number, cacheRead: number, cacheWrite: number): ExecutionCompletedEvent {
    return {
      type: 'execution.completed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer: modelProducer,
      result: { kind: 'finish' }, metadata: { usage: { inputTokens: 0, outputTokens: 0, totalTokens, cacheReadInputTokens: cacheRead, cacheWriteInputTokens: cacheWrite } },
    };
  }

  test('default (policy off) excludes cache tokens from the spend total — matches today', () => {
    const guard = tokenBudget(1000);
    const result = guard.observe(modelCompletedWithCache(500, 900, 100), null);
    // 500 total only; cache excluded, below 1000 → no terminate.
    expect(result.terminate).toBeUndefined();
    expect((result.state as { total: number }).total).toBe(500);
  });

  test('policy on adds cache-read and cache-write tokens to the spend total', () => {
    const guard = tokenBudget(1000, undefined, true);
    const result = guard.observe(modelCompletedWithCache(500, 900, 100), null);
    // 500 + 900 + 100 = 1500 >= 1000 → terminate.
    expect(result.terminate).toBeDefined();
    expect(result.terminate!.code).toBe(CoreErrors.TOKEN_BUDGET_HARD.code);
  });
});

// --- Fresh state handling (session restore safety) ---
// Guards use `state ?? { defaults }` internally. After a session restore,
// guard state is always undefined (not persisted). These tests prove every
// guard handles that correctly -- no errors, correct defaults, correct
// threshold behavior from a fresh baseline.

describe('fresh state handling (session restore safety)', () => {
  test('iterationLimit: undefined state initializes count to 0', () => {
    const guard = iterationLimit(2);
    const result = guard.observe(startedEvent(modelProducer), undefined);

    expect(result.terminate).toBeUndefined();
    expect(result.state).toEqual({ count: 1 });
  });

  test('iterationLimit: reaches threshold from fresh state', () => {
    const guard = iterationLimit(2);
    let state: unknown = undefined;

    // 2 model started events -- within limit
    for (let i = 0; i < 2; ++i) {
      const result = guard.observe(startedEvent(modelProducer), state);
      state = result.state;
      expect(result.terminate).toBeUndefined();
    }

    // 3rd exceeds limit
    const result = guard.observe(startedEvent(modelProducer), state);
    expect(result.terminate).toBeDefined();
    expect(result.terminate!.code).toBe(CoreErrors.ITERATION_LIMIT.code);
  });

  test('durationLimit: undefined state initializes startTime from event timestamp', () => {
    const guard = durationLimit(5000);
    const event: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: 42000,
      producer: modelProducer,
    };

    const result = guard.observe(event, undefined);
    expect(result.terminate).toBeUndefined();
    expect(result.state).toEqual({ startTime: 42000 });
  });

  test('durationLimit: reaches threshold from fresh state', () => {
    const guard = durationLimit(5000);
    const event1: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: 1000,
      producer: modelProducer,
    };

    const r1 = guard.observe(event1, undefined);
    expect(r1.terminate).toBeUndefined();

    const event2: RuntimeEvent = {
      type: 'execution.started',
      executionId: 'exec-1',
      timestamp: 7000,
      producer: modelProducer,
    };

    const r2 = guard.observe(event2, r1.state);
    expect(r2.terminate).toBeDefined();
    expect(r2.terminate!.code).toBe(CoreErrors.DURATION_LIMIT.code);
  });

  test('consecutiveErrors: undefined state initializes streak to 0', () => {
    const guard = consecutiveErrors(3);
    const result = guard.observe(failedEvent(modelProducer), undefined);

    expect(result.terminate).toBeUndefined();
    expect(result.state).toEqual({ streak: 1 });
  });

  test('consecutiveErrors: reaches threshold from fresh state', () => {
    const guard = consecutiveErrors(2);
    let state: unknown = undefined;

    const r1 = guard.observe(failedEvent(modelProducer), state);
    state = r1.state;
    expect(r1.terminate).toBeUndefined();

    const r2 = guard.observe(failedEvent(modelProducer), state);
    expect(r2.terminate).toBeDefined();
    expect(r2.terminate!.code).toBe(CoreErrors.CONSECUTIVE_ERRORS.code);
  });

  test('repeatedPattern: undefined state initializes ring buffer', () => {
    const guard = repeatedPattern(3);
    const result = guard.observe(
      startedEvent({ ...toolProducer, name: 'search' }, { query: 'test' }),
      undefined,
    );

    expect(result.terminate).toBeUndefined();
    const state = result.state as { entries: string[]; writeIndex: number; aggregated: Map<string, number> };
    expect(state.entries).toHaveLength(3); // pre-allocated fixed-size buffer
    expect(state.writeIndex).toBe(1);
    expect(state.aggregated.size).toBe(1);
  });

  test('repeatedPattern: reaches threshold from fresh state', () => {
    const guard = repeatedPattern(3);
    let state: unknown = undefined;

    for (let i = 0; i < 3; ++i) {
      const result = guard.observe(
        startedEvent({ ...toolProducer, name: 'search' }, { query: 'same' }),
        state,
      );
      state = result.state;

      if (i < 2) {
        expect(result.terminate).toBeUndefined();
      }
      else {
        expect(result.terminate).toBeDefined();
        expect(result.terminate!.code).toBe(CoreErrors.REPEATED_PATTERN.code);
      }
    }
  });

  test('tokenBudget: undefined state initializes total to 0 and warned to false', () => {
    const guard = tokenBudget(3000, 2000);
    const event: RuntimeEvent = {
      type: 'execution.completed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer: modelProducer,
      result: { kind: 'finish' }, metadata: { usage: { inputTokens: 0, outputTokens: 0, totalTokens: 500, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } },
    };

    const result = guard.observe(event, undefined);
    expect(result.terminate).toBeUndefined();
    expect(result.state).toEqual({ total: 500, warned: false });
  });

  test('tokenBudget: reaches hard limit from fresh state', () => {
    const guard = tokenBudget(1000);
    let state: unknown = undefined;

    const event1: RuntimeEvent = {
      type: 'execution.completed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer: modelProducer,
      result: { kind: 'finish' }, metadata: { usage: { inputTokens: 0, outputTokens: 0, totalTokens: 600, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } },
    };

    const r1 = guard.observe(event1, state);
    state = r1.state;
    expect(r1.terminate).toBeUndefined();

    const event2: RuntimeEvent = {
      type: 'execution.completed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer: modelProducer,
      result: { kind: 'finish' }, metadata: { usage: { inputTokens: 0, outputTokens: 0, totalTokens: 500, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } },
    };

    const r2 = guard.observe(event2, state);
    expect(r2.terminate).toBeDefined();
    expect(r2.terminate!.code).toBe(CoreErrors.TOKEN_BUDGET_HARD.code);
  });

  test('all guards compose correctly from fresh state through event sequence', () => {
    // Simulate a short agent run with all 5 guards starting from fresh state
    const guards = [
      iterationLimit(10),
      durationLimit(60000),
      consecutiveErrors(3),
      repeatedPattern(5),
      tokenBudget(10000),
    ];

    const states = new Map<string, unknown>();

    function observeAll(event: RuntimeEvent): boolean {
      for (const guard of guards) {
        const currentState = states.get(guard.name);
        const result = guard.observe(event, currentState);
        states.set(guard.name, result.state);

        if (result.terminate) {
          return true;
        }
      }

      return false;
    }

    // Model iteration 1
    expect(observeAll(startedEvent(modelProducer))).toBe(false);
    expect(observeAll({
      type: 'execution.completed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer: modelProducer,
      result: { kind: 'finish' }, metadata: { usage: { inputTokens: 0, outputTokens: 0, totalTokens: 500, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } },
    } as RuntimeEvent)).toBe(false);

    // Tool call
    expect(observeAll(startedEvent(toolProducer, { query: 'test' }))).toBe(false);
    expect(observeAll(completedEvent(toolProducer, 'result'))).toBe(false);

    // Model iteration 2
    expect(observeAll(startedEvent(modelProducer))).toBe(false);
    expect(observeAll(completedEvent(modelProducer, { kind: 'finish' }, { usage: { inputTokens: 0, outputTokens: 0, totalTokens: 500, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 } }))).toBe(false);

    // All guards tracked state correctly from fresh baseline
    const iterState = states.get('iterationLimit') as { count: number };
    expect(iterState.count).toBe(2);

    const durState = states.get('durationLimit') as { startTime: number };
    expect(durState.startTime).toBeGreaterThan(0);

    const errState = states.get('consecutiveErrors') as { streak: number };
    expect(errState.streak).toBe(0);

    const tokenState = states.get('tokenBudget') as { total: number; warned: boolean };
    expect(tokenState.total).toBe(1000);
    expect(tokenState.warned).toBe(false);
  });
});

function tokenUsage(overrides: Partial<Usage> = {}): Usage {
  return {
    inputTokens: 100,
    outputTokens: 20,
    totalTokens: 120,
    cacheReadInputTokens: 50,
    cacheWriteInputTokens: 10,
    ...overrides,
  };
}

describe('spendTokens (T9 read-side policy)', () => {
  test('policy off matches raw totalTokens (today behavior)', () => {
    expect(spendTokens(tokenUsage(), false)).toBe(120);
  });

  test('policy on adds cache-read and cache-write tokens', () => {
    expect(spendTokens(tokenUsage(), true)).toBe(120 + 50 + 10);
  });

  test('does not mutate the usage object', () => {
    const u = tokenUsage();
    spendTokens(u, true);
    expect(u.totalTokens).toBe(120);
  });
});
