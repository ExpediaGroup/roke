import { describe, expect, test } from 'bun:test';
import type { Answer, ApprovalDecision, RecordedAction } from '../core/index.js';
import { CoreErrors } from '../core/index.js';
import { ERROR_TEXT_BYTES, bounded, decidedAnswer, errorAnswer, isApprovalDecision, normalize, outcomeUnknown } from './answer.js';

describe('normalize', () => {
  test('a string is itself, measured in UTF-8 bytes', () => {
    const text = 'héllo';

    expect(normalize(text)).toEqual({ kind: 'value', output: text, bytes: 6 });
  });

  test('an object is a fresh value equal to its JSON round trip, measured by its JSON', () => {
    const returned = { at: new Date(0), gone: undefined, rows: [1, Number.NaN] };
    const normalized = normalize(returned);
    const text = '{"at":"1970-01-01T00:00:00.000Z","rows":[1,null]}';

    expect(normalized).toEqual({ kind: 'value', output: { at: '1970-01-01T00:00:00.000Z', rows: [1, null] }, bytes: text.length });
    expect(normalized.kind === 'value' && normalized.output).not.toBe(returned);
  });

  test('an oversized object keeps only its byte count while a string from toJSON can still be clipped', () => {
    expect(normalize({ a: 'é' }, 4)).toEqual({ kind: 'value', output: undefined, bytes: 10 });
    expect(normalize({ toJSON: () => 'ééé' }, 4)).toEqual({ kind: 'value', output: 'ééé', bytes: 8 });
  });

  test('undefined is no output and no bytes', () => {
    expect(normalize(undefined)).toEqual({ kind: 'value', output: undefined, bytes: 0 });
  });

  test('a cycle, a bigint, a function, a symbol and a throwing toJSON have no JSON form', () => {
    const cyclic: { self?: unknown } = {};
    cyclic.self = cyclic;
    const values = [cyclic, 10n, () => 1, Symbol('s'), { toJSON: () => { throw new Error('refused'); } }];

    expect(values.map((value) => normalize(value).kind)).toEqual(['not-json', 'not-json', 'not-json', 'not-json', 'not-json']);
    expect(normalize(() => 1)).toEqual({ kind: 'not-json', cause: 'a function has no JSON form' });
    expect(normalize({ toJSON: () => { throw new Error('refused'); } })).toEqual({ kind: 'not-json', cause: 'refused' });
  });
});

describe('bounded', () => {
  const ok = (output: Answer['output']): Answer => ({ actionId: 'a', status: 'success', output });

  test('a string over the limit keeps its head within the limit\'s bytes, its status and a clipped cut', () => {
    expect(bounded(ok('ééé'), 6, 4)).toEqual({ actionId: 'a', status: 'success', output: 'éé', cut: { kind: 'clipped', cap: 'result', bytes: 6, limit: 4 } });
  });

  test('any other value over the limit is dropped whole, its status kept', () => {
    expect(bounded(ok({ rows: [1, 2, 3] }), 16, 4)).toEqual({ actionId: 'a', status: 'success', cut: { kind: 'dropped', cap: 'result', bytes: 16, limit: 4 } });
  });

  test('an answer at the limit, with no limit, or an error is the same answer', () => {
    const atLimit = ok('four');
    const failed = errorAnswer('a', CoreErrors.UNHANDLED.code, 'x'.repeat(100));

    expect(bounded(atLimit, 4, 4)).toBe(atLimit);
    expect(bounded(atLimit, 4, undefined)).toBe(atLimit);
    expect(bounded(failed, 120, 4)).toBe(failed);
  });
});

describe('kernel-authored answers', () => {
  test('are errors whose output is a code, a message and details only when given', () => {
    expect(errorAnswer('a', 'POLICY_DENIED', 'no')).toEqual({ actionId: 'a', status: 'error', output: { code: 'POLICY_DENIED', message: 'no' } });
    expect(errorAnswer('a', 'CANCELLED', 'no', { reason: 'steered' })).toEqual({ actionId: 'a', status: 'error', output: { code: 'CANCELLED', message: 'no', details: { reason: 'steered' } } });
  });

  test('the words are clipped to ERROR_TEXT_BYTES of UTF-8, so the code survives the record cap', () => {
    const answer = errorAnswer('a', 'UNHANDLED', 'é'.repeat(ERROR_TEXT_BYTES));

    expect(answer.output).toEqual({ code: 'UNHANDLED', message: 'é'.repeat(ERROR_TEXT_BYTES / 2) });
  });

  test('an unknown outcome says the body may have run and was not run again', () => {
    expect(outcomeUnknown('a', 'send', 'the process ended')).toEqual({
      actionId: 'a',
      status: 'error',
      output: { code: CoreErrors.ACTION_OUTCOME_UNKNOWN.code, message: 'Action "send" was interrupted: the process ended. Its outcome is unknown, and it was not run again.' },
    });
  });
});

describe('decidedAnswer', () => {
  const CALL: RecordedAction = { id: 'tu-1', name: 'send', input: { to: 'bob' } };

  // A reviewer's edit is the input that runs, so the type holds it to JSON as a recorded action's is.
  // @ts-expect-error a Date is not a JSON value
  const NOT_JSON: ApprovalDecision = { kind: 'edit', input: { at: new Date(0) } };
  // @ts-expect-error a function is not a JSON value
  const NOT_JSON_EITHER: ApprovalDecision = { kind: 'edit', input: { run: () => 1 } };
  const JSON_EDIT: ApprovalDecision = { kind: 'edit', input: { to: 'alice', amounts: [1, 2], at: null } };

  void [NOT_JSON, NOT_JSON_EITHER, JSON_EDIT];

  test('allow and edit run the call admitted, with the model\'s input and the edited one', () => {
    expect(decidedAnswer(CALL, { kind: 'allow' })).toEqual({ kind: 'run', seeded: { actionId: 'tu-1', actionName: 'send', actionInput: { to: 'bob' }, admitted: true } });
    expect(decidedAnswer(CALL, { kind: 'edit', input: { to: 'alice' } })).toEqual({ kind: 'run', seeded: { actionId: 'tu-1', actionName: 'send', actionInput: { to: 'alice' }, admitted: true } });
  });

  test('deny answers an error that carries the reason, and respond answers a success with the words verbatim', () => {
    expect(decidedAnswer(CALL, { kind: 'deny', message: 'wrong recipient' })).toEqual({
      kind: 'answered',
      answer: { actionId: 'tu-1', status: 'error', output: { code: CoreErrors.RESUME_REJECTED.code, message: 'Action "send" did not run: the resume was not approved: wrong recipient.' } },
    });
    expect(decidedAnswer(CALL, { kind: 'deny' })).toMatchObject({ answer: { output: { message: 'Action "send" did not run: the resume was not approved.' } } });
    expect(decidedAnswer(CALL, { kind: 'respond', text: 'by hand' })).toEqual({
      kind: 'answered',
      answer: { actionId: 'tu-1', status: 'success', output: 'by hand' },
    });
  });
});

describe('isApprovalDecision', () => {
  test('accepts each kind and refuses a boolean, an unknown kind and a kind missing its field', () => {
    const accepted = [{ kind: 'allow' }, { kind: 'deny' }, { kind: 'deny', message: 'no' }, { kind: 'edit', input: {} }, { kind: 'respond', text: '' }];
    const refused = [true, null, 'allow', { kind: 'maybe' }, { kind: 'deny', message: 3 }, { kind: 'edit' }, { kind: 'edit', input: [] }, { kind: 'respond' }];

    expect(accepted.map(isApprovalDecision)).toEqual(accepted.map(() => true));
    expect(refused.map(isApprovalDecision)).toEqual(refused.map(() => false));
  });
});
