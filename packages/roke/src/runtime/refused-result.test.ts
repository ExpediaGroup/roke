import { describe, expect, test } from 'bun:test';
import { CoreErrors, toRuntimeError } from '../core/index.js';
import { failedOutcomeOf, refusedResult } from './refused-result.js';

describe('failedOutcomeOf', () => {
  test.each([
    ['a plain failure', toRuntimeError(CoreErrors.CANCELLED.create('Turn cancelled')), 'failure'],
    ['a deadline', toRuntimeError(CoreErrors.DEADLINE_EXCEEDED.create('late')), 'budget_exhausted'],
    ['a replayed settlement that was stuck', toRuntimeError(CoreErrors.REQUEST_SETTLED.create('stuck', { requestId: 'r', outcome: 'stuck' })), 'stuck'],
    ['a replayed settlement that failed', toRuntimeError(CoreErrors.REQUEST_SETTLED.create('failed', { requestId: 'r', outcome: 'failure' })), 'failure'],
  ] as const)('classifies %s', (_name, error, outcome) => {
    expect(failedOutcomeOf(error)).toBe(outcome);
  });
});

describe('refusedResult', () => {
  test('is an empty failed result carrying the error, its message as the termination reason, with nothing run', () => {
    const error = toRuntimeError(CoreErrors.CANCELLED.create('Turn cancelled: operator'));

    expect(refusedResult('s-1', error)).toEqual({
      sessionId: 's-1',
      text: '',
      outcome: 'failure',
      metadata: { iterations: 0, elapsedMs: 0, actionLog: [] },
      terminationReason: 'Turn cancelled: operator',
      error,
    });
  });
});
