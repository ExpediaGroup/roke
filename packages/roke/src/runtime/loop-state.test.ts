import { describe, expect, test } from 'bun:test';
import { LoopState } from './loop-state.js';
import type { SessionReducer } from './loop-state.js';
import type { ActionLogEntry, Decision, RuntimeEvent, Usage } from '../core/index.js';

const LOOP = { executionId: 'loop-1' };

function modelEvent(type: 'execution.started' | 'execution.completed' | 'execution.failed', overrides: { executionId?: string; parentExecutionId?: string; timestamp?: number; usage?: Usage } = {}): RuntimeEvent {
  const { executionId = 'model-1', parentExecutionId = LOOP.executionId, timestamp = 1000, usage } = overrides;
  const producer = { id: 'model:m', kind: 'model' as const, name: 'm', parentExecutionId };

  if (type === 'execution.started') {
    return { type, executionId, timestamp, producer };
  }

  if (type === 'execution.failed') {
    return { type, executionId, timestamp, producer, error: { code: 'MODEL_REQUEST_FAILED', message: 'boom', kind: 'failure' } };
  }

  const result: Decision = { kind: 'finish' };
  return { type, executionId, timestamp, producer, result, metadata: usage ? { usage } : undefined };
}

function addUsage<T>(state: LoopState<T>, usage: Usage): void {
  state.observe(modelEvent('execution.completed', { usage }), LOOP);
}

describe('LoopState', () => {
  describe('structural compatibility', () => {
    test('starts empty', () => {
      const state = new LoopState({});
      expect(state.iterations).toBe(0);
      expect(state.elapsedMs).toBeGreaterThanOrEqual(0);
      expect(state.actionLog).toEqual([]);
    });

    test('iterations delegation works', () => {
      const state = new LoopState({});
      state.incrementIterations();
      state.incrementIterations();
      expect(state.iterations).toBe(2);
    });

    test('elapsedMs delegation works', async () => {
      const state = new LoopState({});
      await Bun.sleep(50);
      expect(state.elapsedMs).toBeGreaterThanOrEqual(25);
    });

    test('actionLog delegation works', () => {
      const state = new LoopState({});
      const entry: ActionLogEntry = {
        type: 'action_call',
        timestamp: Date.now(),
        name: 'search',
        status: 'success',
      };
      state.addAction(entry);
      expect(state.actionLog).toHaveLength(1);
      expect(state.actionLog[0]).toEqual(entry);
    });

    test('addAction accumulates multiple entries', () => {
      const state = new LoopState({});
      const entries: ActionLogEntry[] = [
        { type: 'model_call', timestamp: 1000 },
        { type: 'action_call', timestamp: 2000, name: 'search' },
        { type: 'action_call', timestamp: 3000, status: 'error' },
      ];
      for (const entry of entries) {
        state.addAction(entry);
      }
      expect(state.actionLog).toHaveLength(3);
      expect(state.actionLog).toEqual(entries);
    });
  });

  describe('token usage tracking', () => {
    test('initial tokenUsage is all zeros', () => {
      const state = new LoopState({});
      expect(state.tokenUsage).toEqual({
        inputTokens: 0,
        outputTokens: 0,
        totalTokens: 0,
        cacheReadInputTokens: 0,
        cacheWriteInputTokens: 0,
      });
    });

    test('observed usage accumulates from Usage object', () => {
      const state = new LoopState({});
      const usage: Usage = {
        inputTokens: 100,
        outputTokens: 50,
        totalTokens: 150,
        cacheReadInputTokens: 20,
        cacheWriteInputTokens: 10,
      };
      addUsage(state, usage);
      expect(state.tokenUsage.inputTokens).toBe(100);
      expect(state.tokenUsage.outputTokens).toBe(50);
      expect(state.tokenUsage.totalTokens).toBe(150);
      expect(state.tokenUsage.cacheReadInputTokens).toBe(20);
      expect(state.tokenUsage.cacheWriteInputTokens).toBe(10);
    });

    test('observed usage with zero cache fields', () => {
      const state = new LoopState({});
      const usage: Usage = {
        inputTokens: 100,
        outputTokens: 50,
        totalTokens: 150,
        cacheReadInputTokens: 0,
        cacheWriteInputTokens: 0,
      };
      addUsage(state, usage);
      expect(state.tokenUsage.cacheReadInputTokens).toBe(0);
      expect(state.tokenUsage.cacheWriteInputTokens).toBe(0);
    });

    test('multiple observed calls accumulate correctly', () => {
      const state = new LoopState({});
      addUsage(state, {
        inputTokens: 100,
        outputTokens: 50,
        totalTokens: 150,
        cacheReadInputTokens: 10,
        cacheWriteInputTokens: 5,
      });
      addUsage(state, {
        inputTokens: 200,
        outputTokens: 100,
        totalTokens: 300,
        cacheReadInputTokens: 30,
        cacheWriteInputTokens: 15,
      });
      expect(state.tokenUsage).toEqual({
        inputTokens: 300,
        outputTokens: 150,
        totalTokens: 450,
        cacheReadInputTokens: 40,
        cacheWriteInputTokens: 20,
      });
    });
  });

  describe('custom state + reducer', () => {
    interface CounterState {
      count: number;
    }

    const counterReducer: SessionReducer<CounterState> = (state, action) => {
      if (action.type === 'increment') {
        return { count: state.count + 1 };
      }

      if (action.type === 'add') {
        return { count: state.count + (action.amount as number) };
      }

      return state;
    };

    test('dispatch updates custom state via reducer', () => {
      const state = new LoopState<CounterState>({ count: 0 }, counterReducer);
      state.dispatch({ type: 'increment' });
      expect(state.sessionState.count).toBe(1);
    });

    test('dispatch installs the next state only after staging accepts it', () => {
      const state = new LoopState<CounterState>({ count: 1 }, counterReducer);
      const before = state.snapshot();

      expect(() => state.dispatch({ type: 'increment' }, (next) => {
        expect(next.count).toBe(2);
        expect(state.sessionState.count).toBe(1);
        throw new Error('refused');
      })).toThrow('refused');
      expect(state.snapshot()).toBe(before);
      state.dispatch({ type: 'increment' });
      expect(state.sessionState.count).toBe(2);
    });

    test('reducer receives current state and action', () => {
      const state = new LoopState<CounterState>({ count: 5 }, counterReducer);
      state.dispatch({ type: 'add', amount: 10 });
      expect(state.sessionState.count).toBe(15);
    });

    test('dispatch without reducer throws', () => {
      const state = new LoopState({});
      expect(() => state.dispatch({ type: 'anything' })).toThrow(
        'Cannot dispatch without a reducer'
      );
    });

    test('custom getter returns state', () => {
      const state = new LoopState<CounterState>({ count: 42 }, counterReducer);
      expect(state.sessionState).toEqual({ count: 42 });
    });

    test('a reducer typed for its own action reads it without a cast, and dispatch takes only that action', () => {
      type Add = { readonly type: 'add'; readonly amount: number };
      const adding: SessionReducer<CounterState, Add> = (state, action) => ({ count: state.count + action.amount });
      const state = new LoopState<CounterState, Add>({ count: 1 }, adding);

      // Never called: it only has to fail to compile.
      function dispatchesAnother(): void {
        // @ts-expect-error: an action of another type is not the reducer's
        state.dispatch({ type: 'increment' });
      }

      state.dispatch({ type: 'add', amount: 2 });

      expect(state.sessionState.count).toBe(3);
      expect(dispatchesAnother).toBeInstanceOf(Function);
    });

    test('multiple dispatches accumulate state changes', () => {
      const state = new LoopState<CounterState>({ count: 0 }, counterReducer);
      state.dispatch({ type: 'increment' });
      state.dispatch({ type: 'increment' });
      state.dispatch({ type: 'add', amount: 5 });
      expect(state.sessionState.count).toBe(7);
    });
  });

  describe('snapshot', () => {
    test('includes iterations, elapsedMs, actionLog', () => {
      const state = new LoopState({});
      state.incrementIterations();
      state.incrementIterations();
      state.addAction({ type: 'action_call', timestamp: 1000, name: 'test' });

      const snap = state.snapshot();
      expect(snap.iterations).toBe(2);
      expect(snap.elapsedMs).toBeGreaterThanOrEqual(0);
      expect(snap.actionLog).toHaveLength(1);
    });

    test('includes tokenUsage as copy', () => {
      const state = new LoopState({});
      addUsage(state, {
        inputTokens: 100,
        outputTokens: 50,
        totalTokens: 150,
        cacheReadInputTokens: 0,
        cacheWriteInputTokens: 0,
      });

      const snap = state.snapshot();
      expect(snap.tokenUsage.inputTokens).toBe(100);
      expect(snap.tokenUsage.outputTokens).toBe(50);
      expect(snap.tokenUsage.totalTokens).toBe(150);

      addUsage(state, {
        inputTokens: 200,
        outputTokens: 100,
        totalTokens: 300,
        cacheReadInputTokens: 0,
        cacheWriteInputTokens: 0,
      });

      expect(snap.tokenUsage.inputTokens).toBe(100);
    });

    test('includes custom state as deep copy', () => {
      interface NestedState {
        items: string[];
      }

      const sessionReducer: SessionReducer<NestedState> = (state, action) => {
        if (action.type === 'add') {
          return { items: [...state.items, action.item as string] };
        }

        return state;
      };

      const state = new LoopState<NestedState>({ items: ['a'] }, sessionReducer);
      const snap = state.snapshot();

      state.dispatch({ type: 'add', item: 'b' });
      expect(snap.sessionState.items).toEqual(['a']);
      expect(state.sessionState.items).toEqual(['a', 'b']);
    });

    test('snapshot is frozen', () => {
      const state = new LoopState({});
      const snap = state.snapshot();
      expect(Object.isFrozen(snap)).toBe(true);
    });

    test('snapshot is decoupled from live state', () => {
      const state = new LoopState({});
      state.incrementIterations();
      const snap = state.snapshot();

      state.incrementIterations();
      state.incrementIterations();
      addUsage(state, {
        inputTokens: 100,
        outputTokens: 50,
        totalTokens: 150,
        cacheReadInputTokens: 0,
        cacheWriteInputTokens: 0,
      });

      expect(snap.iterations).toBe(1);
      expect(snap.tokenUsage.inputTokens).toBe(0);
      expect(state.iterations).toBe(3);
      expect(state.tokenUsage.inputTokens).toBe(100);
    });

    test('snapshot actionLog is frozen and decoupled from live state', () => {
      const state = new LoopState({});
      state.addAction({ type: 'action_call', timestamp: 1000 });

      const snap = state.snapshot();

      // frozen — mutation throws
      expect(() => {
        (snap.actionLog as ActionLogEntry[]).push({ type: 'action_call', timestamp: 9999 });
      }).toThrow();

      // decoupled — new entries don't appear in old snapshot
      state.addAction({ type: 'action_call', timestamp: 2000 });
      expect(snap.actionLog).toHaveLength(1);
      expect(state.actionLog).toHaveLength(2);
    });

    test('snapshot taken at iteration 1 shows length-1 log even when accessed after later appends', () => {
      const state = new LoopState({});
      state.addAction({ type: 'action_call', timestamp: 1000 });

      const snap = state.snapshot();

      state.addAction({ type: 'action_call', timestamp: 2000 });
      state.addAction({ type: 'action_call', timestamp: 3000 });

      // getter is accessed for the first time here, after later appends —
      // must still reflect the length captured at snapshot() time
      expect(snap.actionLog).toHaveLength(1);
      expect(snap.actionLog[0]!.timestamp).toBe(1000);
      expect(state.actionLog).toHaveLength(3);
    });
  });

  describe('snapshot per-field dirty flags', () => {
    test('tokenUsage shares reference when tokens unchanged', () => {
      const state = new LoopState({});
      addUsage(state, {
        inputTokens: 100,
        outputTokens: 50,
        totalTokens: 150,
        cacheReadInputTokens: 0,
        cacheWriteInputTokens: 0,
      });

      const snap1 = state.snapshot();
      // Force dirty to be true (incrementIterations marks dirty)
      state.incrementIterations();
      const snap2 = state.snapshot();

      // tokenUsage not changed — should share same frozen reference
      expect(snap1.tokenUsage).toBe(snap2.tokenUsage);
    });

    test('tokenUsage is new reference after observed usage', () => {
      const state = new LoopState({});
      addUsage(state, {
        inputTokens: 100,
        outputTokens: 50,
        totalTokens: 150,
        cacheReadInputTokens: 0,
        cacheWriteInputTokens: 0,
      });

      const snap1 = state.snapshot();

      addUsage(state, {
        inputTokens: 50,
        outputTokens: 25,
        totalTokens: 75,
        cacheReadInputTokens: 0,
        cacheWriteInputTokens: 0,
      });

      const snap2 = state.snapshot();

      // tokenUsage changed — must be a new reference
      expect(snap1.tokenUsage).not.toBe(snap2.tokenUsage);
    });

    test('custom shares reference when dispatch not called', () => {
      interface MyState { count: number }
      const state = new LoopState<MyState>(
        { count: 0 },
        (s, a) => (a.type === 'inc' ? { count: s.count + 1 } : s),
      );

      const snap1 = state.snapshot();
      state.incrementIterations(); // marks dirty, but NOT custom dirty
      const snap2 = state.snapshot();

      expect(snap1.sessionState).toBe(snap2.sessionState);
    });

    test('dispatch causes new custom reference in next snapshot', () => {
      interface MyState { count: number }
      const state = new LoopState<MyState>(
        { count: 0 },
        (s, a) => (a.type === 'inc' ? { count: s.count + 1 } : s),
      );

      const snap1 = state.snapshot();
      state.dispatch({ type: 'inc' });
      const snap2 = state.snapshot();

      expect(snap1.sessionState).not.toBe(snap2.sessionState);
    });

    test('observed usage does not dirty custom', () => {
      interface MyState { count: number }
      const state = new LoopState<MyState>(
        { count: 0 },
        (s, a) => (a.type === 'inc' ? { count: s.count + 1 } : s),
      );

      const snap1 = state.snapshot();
      addUsage(state, {
        inputTokens: 100,
        outputTokens: 50,
        totalTokens: 150,
        cacheReadInputTokens: 0,
        cacheWriteInputTokens: 0,
      });
      const snap2 = state.snapshot();

      // custom was not changed — should share reference
      expect(snap1.sessionState).toBe(snap2.sessionState);
      // but tokenUsage was changed — should NOT share reference
      expect(snap1.tokenUsage).not.toBe(snap2.tokenUsage);
    });
  });

  describe('default generic', () => {
    test('new LoopState({}) works with no explicit generic', () => {
      const state = new LoopState({});
      expect(state.sessionState).toEqual({});
      expect(state.iterations).toBe(0);
    });

    test('typed state works with reducer', () => {
      const state = new LoopState<{ count: number }>(
        { count: 0 },
        (s, a) => (a.type === 'inc' ? { count: s.count + 1 } : s)
      );
      state.dispatch({ type: 'inc' });
      expect(state.sessionState.count).toBe(1);
    });
  });

  describe('observe', () => {
    test('a completed model call logs model_call with its start-to-finish duration and adds usage', () => {
      const state = new LoopState({});
      const usage: Usage = { inputTokens: 4, outputTokens: 2, totalTokens: 6, cacheReadInputTokens: 1, cacheWriteInputTokens: 0 };

      state.observe(modelEvent('execution.started', { timestamp: 1000 }), LOOP);
      state.observe(modelEvent('execution.completed', { timestamp: 1250, usage }), LOOP);

      expect(state.actionLog).toEqual([{ type: 'model_call', timestamp: 1250, durationMs: 250 }]);
      expect(state.tokenUsage).toEqual(usage);
    });

    test('a completed call without usage still logs model_call and leaves tokenUsage at zero', () => {
      const state = new LoopState({});

      state.observe(modelEvent('execution.completed'), LOOP);

      expect(state.actionLog).toHaveLength(1);
      expect(state.tokenUsage.totalTokens).toBe(0);
    });

    test('a nested execution deeper than the loop is not counted', () => {
      const state = new LoopState({});
      const usage: Usage = { inputTokens: 4, outputTokens: 2, totalTokens: 6, cacheReadInputTokens: 0, cacheWriteInputTokens: 0 };

      state.observe(modelEvent('execution.completed', { parentExecutionId: 'sub-agent-1', usage }), LOOP);

      expect(state.actionLog).toEqual([]);
      expect(state.tokenUsage.totalTokens).toBe(0);
    });

    test('a failed model call forgets its start time, so a later call under the same id is not measured from it', () => {
      const state = new LoopState({});

      state.observe(modelEvent('execution.started', { timestamp: 1000 }), LOOP);
      state.observe(modelEvent('execution.failed', { timestamp: 1100 }), LOOP);
      state.observe(modelEvent('execution.completed', { timestamp: 5000 }), LOOP);

      expect(state.actionLog).toEqual([{ type: 'model_call', timestamp: 5000, durationMs: 0 }]);
    });

    test('a started event alone counts nothing, and non-model events are ignored', () => {
      const state = new LoopState({});

      state.observe(modelEvent('execution.started'), LOOP);
      state.observe({ type: 'execution.progress', executionId: LOOP.executionId, timestamp: 1, producer: { id: 'a', kind: 'turn', name: 'a' }, message: 'x' }, LOOP);

      expect(state.actionLog).toEqual([]);
    });

    test('control.terminated, control.suspended, and root terminal events clear retained model start timestamps', () => {
      const state = new LoopState({});

      state.observe(modelEvent('execution.started', { executionId: 'm1', timestamp: 1000 }), LOOP);
      state.observe({ type: 'control.terminated', executionId: 'm1', timestamp: 1100, producer: { id: 'g', kind: 'middleware', name: 'g' }, guardName: 'p', error: { code: 'ITERATION_LIMIT', message: 'stop', kind: 'failure' } }, LOOP);
      state.observe(modelEvent('execution.completed', { executionId: 'm1', timestamp: 5000 }), LOOP);
      expect(state.actionLog[0]).toEqual({ type: 'model_call', timestamp: 5000, durationMs: 0 });

      state.observe(modelEvent('execution.started', { executionId: 'm2', timestamp: 2000 }), LOOP);
      state.observe({ type: 'control.suspended', executionId: 'm2', timestamp: 2100, producer: { id: 'a', kind: 'action', name: 'a' }, reason: 'pause', details: { mode: 'immediate', calls: [] } }, LOOP);
      state.observe(modelEvent('execution.completed', { executionId: 'm2', timestamp: 6000 }), LOOP);
      expect(state.actionLog[1]).toEqual({ type: 'model_call', timestamp: 6000, durationMs: 0 });

      state.observe(modelEvent('execution.started', { executionId: 'm3', timestamp: 3000 }), LOOP);
      state.observe({ type: 'execution.completed', executionId: LOOP.executionId, timestamp: 3500, producer: { id: 'a', kind: 'turn', name: 'a' }, result: 'done' }, LOOP);
      state.observe(modelEvent('execution.completed', { executionId: 'm3', timestamp: 7000 }), LOOP);
      expect(state.actionLog[2]).toEqual({ type: 'model_call', timestamp: 7000, durationMs: 0 });
    });
  });
});
