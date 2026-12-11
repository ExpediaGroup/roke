import { describe, expect, it, test } from 'bun:test';
import { z } from 'zod';
import {
  RokeError,
  CoreErrors,
  SDK_ERROR_CODES,
  classifyAbort,
  clientPhrase,
  defineError,
  isRokeError,
  isRetryableHttpStatus,
  toClientError,
  toRuntimeError,
} from './errors.js';
import type { RuntimeError } from './errors.js';

describe('RokeError', () => {
  it('constructs with code, retryable, and details fields', () => {
    const error = new RokeError('something failed', {
      code: 'EXAMPLE_ERROR_A',
      kind: 'failure',
      retryable: true,
      details: { url: 'https://example.com', status: 401, statusText: 'Unauthorized' },
    });

    expect(error.message).toBe('something failed');
    expect(error.code).toBe('EXAMPLE_ERROR_A');
    expect(error.retryable).toBe(true);
    expect(error.details).toEqual({ url: 'https://example.com', status: 401, statusText: 'Unauthorized' });
  });

  it('has name set to RokeError', () => {
    const error = new RokeError('test', { code: 'UNHANDLED', kind: 'defect' });
    expect(error.name).toBe('RokeError');
  });

  it('extends Error', () => {
    const error = new RokeError('test', { code: 'UNHANDLED', kind: 'defect' });
    expect(error).toBeInstanceOf(Error);
    expect(error.stack).toBeDefined();
  });

  it('produces a RuntimeError shape via toRuntimeError', () => {
    const error = new RokeError('msg', {
      code: 'MODEL_RETRYABLE',
      kind: 'failure',
      retryable: true,
      details: { attempt: 3 },
    });

    const runtimeError: RuntimeError = toRuntimeError(error);
    expect(runtimeError.code).toBe('MODEL_RETRYABLE');
    expect(runtimeError.message).toBe('msg');
    expect(runtimeError.retryable).toBe(true);
    expect(runtimeError.details).toEqual({ attempt: 3 });
  });

  it('defaults retryable to false when not specified', () => {
    const error = new RokeError('test', { code: 'UNHANDLED', kind: 'defect' });
    expect(error.retryable).toBe(false);
  });

  it('freezes details object', () => {
    const error = new RokeError('test', {
      code: 'EXAMPLE_ERROR_B',
      kind: 'failure',
      details: { url: 'http://x', status: 500, statusText: 'Internal Server Error' },
    });

    expect(Object.isFrozen(error.details)).toBe(true);
  });

  it('provides empty frozen details when none given', () => {
    const error = new RokeError('test', { code: 'UNHANDLED', kind: 'defect' });
    expect(error.details).toEqual({});
    expect(Object.isFrozen(error.details)).toBe(true);
  });
});

describe('isRokeError', () => {
  it('returns true for RokeError instances', () => {
    const error = new RokeError('test', { code: 'UNHANDLED', kind: 'defect' });
    expect(isRokeError(error)).toBe(true);
  });

  // Symbol.for is realm-global: a separate bundle/copy of this package stamps
  // the identical symbol, so this simulates a real RokeError crossing a
  // bundle boundary where `instanceof` fails.
  const AGENT_ERROR_BRAND = Symbol.for('roke/RokeError');

  it('returns true for a duplicate-bundle RokeError instance carrying the brand (cross-boundary)', () => {
    const duplicateBundleError = {
      name: 'RokeError',
      code: 'EXAMPLE_ERROR_A',
      message: 'auth failed',
      retryable: true,
      details: { url: 'https://example.com' },
      [AGENT_ERROR_BRAND]: true,
    };
    expect(isRokeError(duplicateBundleError)).toBe(true);
  });

  // C15: the pre-fix structural fallback accepted any object sharing just
  // name/code/message — three common field names an unrelated object could
  // plausibly have by coincidence.
  it('returns false for a look-alike missing retryable, details and the brand (C15)', () => {
    const lookAlike = {
      name: 'RokeError',
      code: 'EXAMPLE_ERROR_A',
      message: 'auth failed',
    };
    expect(isRokeError(lookAlike)).toBe(false);
  });

  // The fix is an explicit brand, not a wider set of fields to sniff: even a
  // look-alike with every field a real RokeError carries is rejected
  // without the brand (C15).
  it('returns false for a look-alike with every RokeError field but no brand (C15)', () => {
    const lookAlike = {
      name: 'RokeError',
      code: 'EXAMPLE_ERROR_A',
      message: 'auth failed',
      retryable: false,
      details: {},
    };
    expect(isRokeError(lookAlike)).toBe(false);
  });

  it('returns false for regular Errors', () => {
    expect(isRokeError(new Error('nope'))).toBe(false);
  });

  it('returns false for null', () => {
    expect(isRokeError(null)).toBe(false);
  });

  it('returns false for undefined', () => {
    expect(isRokeError(undefined)).toBe(false);
  });

  it('returns false for non-objects', () => {
    expect(isRokeError('string')).toBe(false);
    expect(isRokeError(42)).toBe(false);
  });

  it('returns false for objects missing code field', () => {
    const obj = { name: 'RokeError', message: 'test' };
    expect(isRokeError(obj)).toBe(false);
  });

  it('returns false for objects missing message field', () => {
    const obj = { name: 'RokeError', code: 'UNHANDLED' };
    expect(isRokeError(obj)).toBe(false);
  });
});

describe('defineError', () => {
  const testError = defineError('EXAMPLE_ERROR_C', {
    kind: 'failure',
    retryable: false,
    clientMessage: 'The upstream service is misconfigured',
  });

  it('create() stamps code, kind, retryable and clientMessage', () => {
    const error = testError.create('bad config');
    expect(error.code).toBe('EXAMPLE_ERROR_C');
    expect(error.kind).toBe('failure');
    expect(error.retryable).toBe(false);
    expect(error.clientMessage).toBe('The upstream service is misconfigured');
    expect(error.message).toBe('bad config');
  });

  it('exposes code, kind, retryable and clientMessage on the definition itself', () => {
    expect(testError.code).toBe('EXAMPLE_ERROR_C');
    expect(testError.kind).toBe('failure');
    expect(testError.retryable).toBe(false);
    expect(testError.clientMessage).toBe('The upstream service is misconfigured');
  });

  it('create() returns a real RokeError', () => {
    expect(testError.create('bad config')).toBeInstanceOf(RokeError);
  });

  it('is() narrows to this error definition by code', () => {
    const error = testError.create('bad config');
    expect(testError.is(error)).toBe(true);
  });

  it('is() rejects an RokeError with a different code', () => {
    const other = new RokeError('other', { code: 'EXAMPLE_ERROR_A', kind: 'failure' });
    expect(testError.is(other)).toBe(false);
  });

  it('is() rejects a non-RokeError value', () => {
    expect(testError.is(new Error('plain'))).toBe(false);
  });

  it('toClientError uses the stamped clientMessage for a defineError-created error', () => {
    const error = testError.create('bad config');
    expect(toClientError(toRuntimeError(error)).message).toBe('The upstream service is misconfigured');
  });

  it('computes retryable from a predicate over the (validated) details', () => {
    const httpLike = defineError('EXAMPLE_ERROR_A', {
      kind: 'failure',
      retryable: (d: { status?: number }) => d.status === 429 || (d.status ?? 0) >= 500,
      clientMessage: 'The upstream request failed',
      details: z.object({ status: z.number().optional() }),
    });

    expect(httpLike.create('boom', { status: 429 }).retryable).toBe(true);
    expect(httpLike.create('boom', { status: 503 }).retryable).toBe(true);
    expect(httpLike.create('boom', { status: 400 }).retryable).toBe(false);
    expect(httpLike.create('boom').retryable).toBe(false);
    // The definition itself still exposes the raw predicate, not a resolved boolean.
    expect(typeof httpLike.retryable).toBe('function');
  });

  it('validates details against the zod schema when provided', () => {
    const withDetails = defineError('VALIDATION_FAILED', {
      kind: 'failure',
      retryable: false,
      clientMessage: 'The request failed validation',
      details: z.object({ field: z.string() }),
    });

    const error = withDetails.create('invalid field', { field: 'email' });
    expect(error.details).toEqual({ field: 'email' });
    expect(() => withDetails.create('invalid field', { field: 42 } as never)).toThrow();
  });
});

describe('classifyAbort', () => {
  it('passes through a known SDK code', () => {
    expect(classifyAbort('DEADLINE_EXCEEDED').code).toBe('DEADLINE_EXCEEDED');
  });

  it('passes through a component\'s own timeout code (the abort-with-own-code convention)', () => {
    expect(classifyAbort('ACTION_TIMEOUT').code).toBe('ACTION_TIMEOUT');
    expect(classifyAbort('MODEL_TIMEOUT').code).toBe('MODEL_TIMEOUT');
  });

  it('classifies a caller cancel (an unrecognized string reason) as CANCELLED', () => {
    expect(classifyAbort('user hit stop').code).toBe('CANCELLED');
  });

  it('classifies a native fetch AbortError as CANCELLED', () => {
    expect(classifyAbort(new DOMException('aborted', 'AbortError')).code).toBe('CANCELLED');
  });

  it('classifies an undefined/unset reason as CANCELLED', () => {
    expect(classifyAbort(undefined).code).toBe('CANCELLED');
  });

  it('never produces a code outside SDK_ERROR_CODES', () => {
    for (const reason of ['DEADLINE_EXCEEDED', 'nonsense', undefined, new DOMException('x', 'AbortError')]) {
      expect((SDK_ERROR_CODES as readonly string[]).includes(classifyAbort(reason).code)).toBe(true);
    }
  });
});

describe('toRuntimeError', () => {
  it('unwraps a non-interrupted RokeError, carrying kind and clientMessage', () => {
    const error = new RokeError('primary failure', {
      code: 'EXAMPLE_ERROR_B',
      retryable: true,
      details: { attempt: 1 },
      kind: 'failure',
      clientMessage: 'The upstream request failed',
    });

    const runtimeError = toRuntimeError(error);
    expect(runtimeError).toEqual({
      code: 'EXAMPLE_ERROR_B',
      message: 'primary failure',
      retryable: true,
      details: { attempt: 1 },
      kind: 'failure',
      clientMessage: 'The upstream request failed',
    });
  });

  it('unwraps an interrupted RokeError, filling reason and scope from the code', () => {
    const error = new RokeError('cancelled by caller', { code: 'CANCELLED', kind: 'interrupted', retryable: false });

    const runtimeError = toRuntimeError(error);
    expect(runtimeError.kind).toBe('interrupted');
    expect(runtimeError.code).toBe('CANCELLED');
    if (runtimeError.kind === 'interrupted') {
      expect(runtimeError.reason).toBe('CANCELLED');
      expect(runtimeError.scope).toBe('all');
    }
  });

  it('classifies a string abort reason as interrupted', () => {
    const runtimeError = toRuntimeError('MODEL_TIMEOUT');
    expect(runtimeError.kind).toBe('interrupted');
    expect(runtimeError.code).toBe('MODEL_TIMEOUT');
    if (runtimeError.kind === 'interrupted') {
      expect(runtimeError.reason).toBe('MODEL_TIMEOUT');
      expect(runtimeError.scope).toBe('all');
    }
  });

  it('classifies a native AbortError as interrupted/CANCELLED', () => {
    const runtimeError = toRuntimeError(new DOMException('aborted', 'AbortError'));
    expect(runtimeError.kind).toBe('interrupted');
    expect(runtimeError.code).toBe('CANCELLED');
  });

  it('treats a plain Error as a defect, not a modeled failure', () => {
    const runtimeError = toRuntimeError(new Error('unexpected null'));
    expect(runtimeError.kind).toBe('defect');
    expect(runtimeError.code).toBe('UNHANDLED');
    expect(runtimeError.message).toBe('unexpected null');
  });

  it('treats a non-Error throw as a defect', () => {
    const runtimeError = toRuntimeError(42);
    expect(runtimeError.kind).toBe('defect');
    expect(runtimeError.code).toBe('UNHANDLED');
    expect(runtimeError.message).toBe('42');
  });

  // An arbitrary thrown string is not an abort reason — only a string that is
  // one of this SDK's own known codes is (see classifyAbort's convention).
  it('treats an arbitrary thrown string as a defect, not an abort', () => {
    const runtimeError = toRuntimeError('oops');
    expect(runtimeError.kind).toBe('defect');
    expect(runtimeError.code).toBe('UNHANDLED');
    expect(runtimeError.message).toBe('oops');
  });
});

describe('isRetryableHttpStatus', () => {
  test.each([429, 500, 501, 502, 503, 504, 599])('%d is retryable', (status) => {
    expect(isRetryableHttpStatus(status)).toBe(true);
  });

  test.each([200, 400, 401, 403, 404, 422])('%d is not retryable', (status) => {
    expect(isRetryableHttpStatus(status)).toBe(false);
  });

  test('a missing or non-numeric status is not retryable', () => {
    expect(isRetryableHttpStatus(undefined)).toBe(false);
    expect(isRetryableHttpStatus('503')).toBe(false);
  });

  test('MODEL_REQUEST_FAILED takes its retryability from the status in its details', () => {
    expect(CoreErrors.MODEL_REQUEST_FAILED.create('x', { status: 500 }).retryable).toBe(true);
    expect(CoreErrors.MODEL_REQUEST_FAILED.create('x', { status: 400 }).retryable).toBe(false);
    expect(CoreErrors.MODEL_REQUEST_FAILED.create('x').retryable).toBe(false);
  });
});

describe('the RecordStore contract\'s codes', () => {
  test('are core\'s, with the retryability the log relies on', () => {
    expect(CoreErrors.SESSION_FENCED.create('x')).toMatchObject({ code: 'SESSION_FENCED', kind: 'failure', retryable: false });
    expect(CoreErrors.SESSION_WRITE_CONFLICT.create('x')).toMatchObject({ code: 'SESSION_WRITE_CONFLICT', kind: 'failure', retryable: true });
    expect(CoreErrors.SESSION_BUSY.create('x')).toMatchObject({ code: 'SESSION_BUSY', kind: 'failure', retryable: true });
  });
});

describe('SDK_ERROR_CODES', () => {
  test('lists exactly the codes CoreErrors defines', () => {
    const defined = Object.values(CoreErrors).map(function (definition) { return definition.code; });

    expect(defined.sort()).toEqual([...SDK_ERROR_CODES].sort());
  });

  test('a code added late to CoreErrors is recognised as an abort reason', () => {
    expect(classifyAbort('DUPLICATE_REQUEST').code).toBe('DUPLICATE_REQUEST');
  });

  test('SESSION_FORBIDDEN is not a code: the kernel refuses no caller', () => {
    // @ts-expect-error SESSION_FORBIDDEN is gone
    expect(CoreErrors.SESSION_FORBIDDEN).toBeUndefined();
    expect(SDK_ERROR_CODES).not.toContain('SESSION_FORBIDDEN');
  });

  test('preserves per-code details schema typing on CoreErrors', () => {
    const error = CoreErrors.RECORD_TOO_LARGE.create('too large', { atLeastBytes: 10, maxBytes: 5 });
    const bytes: number = error.details.atLeastBytes;
    const max: number = error.details.maxBytes;

    expect(bytes).toBe(10);
    expect(max).toBe(5);
  });
});

describe('clientPhrase', () => {
  test('is the phrase CoreErrors defines for a core code, and nothing for any other', () => {
    expect(clientPhrase('ITERATION_LIMIT')).toBe(CoreErrors.ITERATION_LIMIT.clientMessage);
    expect(clientPhrase('SOME_FUTURE_PROVIDER_CODE')).toBeUndefined();
  });
});

describe('toClientError', () => {
  test('never surfaces the raw error message', () => {
    const clientError = toClientError({
      code: 'EXAMPLE_ERROR_A',
      message: 'Upstream 401: token expired for user secret-token-abc',
      kind: 'failure',
      retryable: false,
      details: { url: 'https://upstream.example.com', status: 401, statusText: 'Unauthorized' },
    });

    expect(clientError.message).not.toContain('secret-token-abc');
    expect(clientError.message).not.toContain('401');
    expect(clientError.message).not.toContain('upstream.example.com');
  });

  test('never carries a details field', () => {
    const clientError = toClientError({
      code: 'EXAMPLE_ERROR_B',
      message: 'boom',
      kind: 'failure',
      details: { url: 'https://x', status: 500, statusText: 'Internal Server Error' },
    });

    expect('details' in clientError).toBe(false);
  });

  test('preserves code and retryable', () => {
    const clientError = toClientError({ code: 'MODEL_RETRYABLE', message: 'raw', kind: 'failure', retryable: true });
    expect(clientError.code).toBe('MODEL_RETRYABLE');
    expect(clientError.retryable).toBe(true);
  });

  test('defaults retryable to false when the RuntimeError omits it', () => {
    const clientError = toClientError({ code: 'UNHANDLED', message: 'raw', kind: 'defect' });
    expect(clientError.retryable).toBe(false);
  });

  const GENERIC_FLOOR = 'The request could not be completed';

  test.each(Object.values(CoreErrors).map(function (definition) { return [definition.code, definition.clientMessage] as const; }))('speaks the phrase CoreErrors defines for %s when unstamped', (code, phrase) => {
    const clientError = toClientError({ code, message: 'raw upstream text', kind: 'failure', retryable: false });
    expect(clientError.message).toBe(phrase);
  });

  test('prefers a stamped clientMessage over the phrase CoreErrors defines', () => {
    const clientError = toClientError({
      code: 'ITERATION_LIMIT',
      message: 'raw',
      kind: 'failure',
      clientMessage: 'Custom stamped message',
    });
    expect(clientError.message).toBe('Custom stamped message');
  });

  test('falls to the generic floor for an unmapped code', () => {
    const clientError = toClientError({ code: 'SOME_FUTURE_PROVIDER_CODE', message: 'raw', kind: 'failure', retryable: false });
    expect(clientError.message).toBe(GENERIC_FLOOR);
  });

  test('prefers a stamped clientMessage over the generic floor', () => {
    const clientError = toClientError({
      code: 'EXAMPLE_ERROR_A',
      message: 'raw upstream text',
      kind: 'failure',
      retryable: false,
      clientMessage: 'Custom stamped message',
    });
    expect(clientError.message).toBe('Custom stamped message');
  });

  test('prefers a stamped clientMessage even for an otherwise-unmapped code', () => {
    const clientError = toClientError({
      code: 'SOME_FUTURE_PROVIDER_CODE',
      message: 'raw',
      kind: 'failure',
      retryable: false,
      clientMessage: 'Custom stamped message',
    });
    expect(clientError.message).toBe('Custom stamped message');
  });
});
