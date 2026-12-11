import { describe, test, expect } from 'bun:test';
import { CoreErrors, toRuntimeError } from '../core/index.js';
import { createTerminationTracker } from './termination-tracker.js';

const PRODUCER = { id: 'turn:root', kind: 'turn' as const, name: 'root' };

describe('createTerminationTracker — suspend mode contract', () => {
  test('mode: defer is preserved through to pauseMetadata.reason (no immediate default)', () => {
    const tracker = createTerminationTracker();

    tracker.observe({
      type: 'control.suspended',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer: PRODUCER,
      reason: 'handoff',
      details: { mode: 'defer', actionId: 'tu-1', actionName: 'needs_human', actionInput: {}, value: 'connecting' },
    });

    const { pauseMetadata } = tracker.result();
    expect(pauseMetadata).toBeDefined();
    expect(pauseMetadata!.reason).toBe('defer');
  });

  test('mode: immediate is preserved through to pauseMetadata.reason', () => {
    const tracker = createTerminationTracker();

    tracker.observe({
      type: 'control.suspended',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer: PRODUCER,
      reason: 'approval',
      details: { mode: 'immediate', calls: [{ actionId: 'tu-1', actionName: 'needs_human', actionInput: {} }] },
    });

    const { pauseMetadata } = tracker.result();
    expect(pauseMetadata).toBeDefined();
    expect(pauseMetadata!.reason).toBe('immediate');
  });
});

describe('createTerminationTracker — a replayed settlement', () => {
  function replayed(outcome: string): string {
    const tracker = createTerminationTracker();
    tracker.observe({ type: 'execution.started', executionId: 'exec-1', timestamp: Date.now(), producer: PRODUCER });
    tracker.observe({
      type: 'execution.failed',
      executionId: 'exec-1',
      timestamp: Date.now(),
      producer: PRODUCER,
      error: toRuntimeError(CoreErrors.REQUEST_SETTLED.create('stored reason', { requestId: 'req-1', outcome })),
    });

    return tracker.result().outcome;
  }

  test('REQUEST_SETTLED folds to the stored outcome it names, and to failure for any other', () => {
    expect(replayed('stuck')).toBe('stuck');
    expect(replayed('budget_exhausted')).toBe('budget_exhausted');
    expect(replayed('failure')).toBe('failure');
    expect(replayed('success')).toBe('failure');
  });
});

describe('createTerminationTracker — root scoping (C16)', () => {
  const ROOT_REF = { id: 'turn:root', kind: 'turn' as const, name: 'root' };
  const CHILD_REF = { id: 'loop:child', kind: 'turn' as const, name: 'child', parentExecutionId: 'root-1' };

  test('a nested child\'s execution.failed does not affect the root\'s outcome', () => {
    const tracker = createTerminationTracker();

    tracker.observe({ type: 'execution.started', executionId: 'root-1', timestamp: Date.now(), producer: ROOT_REF });
    tracker.observe({
      type: 'execution.failed',
      executionId: 'child-1',
      timestamp: Date.now(),
      producer: CHILD_REF,
      error: { kind: 'failure', code: 'CHILD_FAILED', message: 'child boom', retryable: false },
    });

    expect(tracker.result().outcome).toBe('success');
  });

  test('control.terminated from a nested child still ends the root\'s tracked outcome (guard scope: all)', () => {
    const tracker = createTerminationTracker();

    tracker.observe({ type: 'execution.started', executionId: 'root-1', timestamp: Date.now(), producer: ROOT_REF });
    tracker.observe({
      type: 'control.terminated',
      executionId: 'child-1',
      timestamp: Date.now(),
      producer: { id: 'guard:budget', kind: 'guard', name: 'budget' },
      guardName: 'budget',
      error: { kind: 'failure', code: 'TOKEN_BUDGET_HARD', message: 'budget exceeded' },
    });

    expect(tracker.result().outcome).toBe('budget_exhausted');
  });
});


describe('createTerminationTracker — a model call is never the root', () => {
  test('a model call\'s own non-retryable failure does not set the turn\'s outcome; only the root\'s terminal does', () => {
    const tracker = createTerminationTracker();

    tracker.observe({ type: 'execution.started', executionId: 'root', timestamp: 1, producer: PRODUCER });
    tracker.observe({
      type: 'execution.failed',
      executionId: 'call',
      timestamp: 2,
      producer: { id: 'model:m', kind: 'model', name: 'm', parentExecutionId: 'root' },
      error: toRuntimeError(CoreErrors.MODEL_REQUEST_FAILED.create('boom')),
    });

    expect(tracker.result().outcome).toBe('success');
  });
});

describe('createTerminationTracker — peek', () => {
  test('classifies a terminal event without mutating tracked state', () => {
    const tracker = createTerminationTracker();
    tracker.observe({ type: 'execution.started', executionId: 'root', timestamp: 1, producer: PRODUCER });

    const peeked = tracker.peek({
      type: 'control.terminated',
      executionId: 'root',
      timestamp: 2,
      producer: { id: 'guard:budget', kind: 'guard', name: 'budget' },
      guardName: 'budget',
      error: { kind: 'failure', code: CoreErrors.TOKEN_BUDGET_HARD.code, message: 'budget exceeded' },
    });

    expect(peeked.outcome).toBe('budget_exhausted');
    expect(peeked.pauseMetadata?.reason).toBe('budget_exhausted');
    expect(tracker.isTerminated()).toBe(false);
    expect(tracker.result().outcome).toBe('success');
  });
});
