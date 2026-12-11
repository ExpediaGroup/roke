import { describe, expect, test } from 'bun:test';
import type { TurnResult, ProducerRef, RequestNoticeDetails, RuntimeEvent } from '../core/index.js';
import { eventsFor } from '../core/index.js';
import type { PendingRequest, RequestInbox, SettledRequest } from '../runtime/index.js';
import { HOST_REF } from './channel.js';
import type { HostEvent } from './channel.js';
import { foldRequestView, seedRequestView } from './request-status.js';
import type { RequestStatus, RequestView } from './request-status.js';

const TURN: ProducerRef = { id: 'turn:orchestrator', kind: 'turn', name: 'orchestrator' };
const MODEL: ProducerRef = { id: 'model:m', kind: 'model', name: 'm' };
const TOOL: ProducerRef = { id: 'action:t', kind: 'action', name: 't' };

let nextSeq = 0;

function onChannel(event: RuntimeEvent): HostEvent {
  nextSeq += 1;

  return { ...event, sessionId: 's', seq: nextSeq };
}

function fromHost(message: string, details?: Record<string, unknown>): HostEvent {
  return onChannel(eventsFor('host-1', HOST_REF).progress(message, details));
}

function fromTurn(message: string, details: Record<string, unknown>, executionId = 'exec-1'): HostEvent {
  return onChannel(eventsFor(executionId, TURN).progress(message, details));
}

function fromProducer(producer: ProducerRef, message: string, details: Record<string, unknown>): HostEvent {
  return onChannel(eventsFor('x', producer).progress(message, details));
}

function viewOf(entries: readonly (readonly [string, RequestStatus])[]): RequestView {
  return new Map(entries);
}

function pending(requestId: string, seq: number, extra: Partial<PendingRequest> = {}): PendingRequest {
  return { requestId, seq, attempts: 1, input: { kind: 'input', input: 'hi' }, ephemeral: [], ...extra };
}

function result(outcome: TurnResult['outcome']): TurnResult {
  return { sessionId: 's', text: '', outcome, metadata: { iterations: 0, elapsedMs: 0, actionLog: [] } };
}

type Sample<M extends keyof RequestNoticeDetails> = { readonly producer: ProducerRef; readonly details: RequestNoticeDetails[M] };

// Keyed by the details map: a notice added there without a sample here does not compile.
const SAMPLES: { readonly [M in keyof RequestNoticeDetails]: Sample<M> } = {
  'request admitted': { producer: HOST_REF, details: { requestId: 'r', seq: 1, deliver: 'queue' } },
  'request started': { producer: HOST_REF, details: { requestId: 'r', attempt: 1, deliver: 'queue', executionId: 'exec-1' } },
  'request settled': { producer: HOST_REF, details: { requestId: 'r', attempt: 1, outcome: 'success' } },
  'request cancelled': { producer: HOST_REF, details: { requestId: 'r', reason: 'operator' } },
  'request abandoned': { producer: HOST_REF, details: { requestId: 'r', attempts: 3 } },
  'request halted': { producer: HOST_REF, details: { action: 'cancel', seq: 5, reason: 'operator' } },
  'request write failed': { producer: HOST_REF, details: { requestId: 'r', op: 'settled', code: 'STORE_UNAVAILABLE', error: 'down' } },
  'steer taken': { producer: TURN, details: { requestId: 'r' } },
  'request settled while it ran': { producer: TURN, details: { requestId: 'r', seq: 1 } },
  'request cancelled before it ran': { producer: TURN, details: { requestId: 'r', seq: 1, reason: 'operator' } },
  'request answered earlier': { producer: TURN, details: { requestId: 'r', attempt: 1 } },
};

const OWED: RequestStatus = { kind: 'owed', seq: 3, attempts: 1, deliver: 'queue' };
const RUNNING: RequestStatus = { kind: 'running', seq: 3, attempt: 1, executionId: 'exec-1', deliver: 'queue' };

describe('foldRequestView: every notice', () => {
  test.each(Object.keys(SAMPLES) as (keyof RequestNoticeDetails)[])('%s from its owner is handled without a throw or a reseed, on an empty and an owed view', (message) => {
    const sample: Sample<keyof RequestNoticeDetails> = SAMPLES[message];

    for (const view of [viewOf([]), viewOf([['r', OWED]])]) {
      const change = foldRequestView(view, fromProducer(sample.producer, message, sample.details));

      expect(['kept', 'changed']).toContain(change.kind);
    }
  });
});

describe('seedRequestView', () => {
  test('a pending request is owed with its seq, attempts and halt, and queue when the record has no deliver', () => {
    const halt = { action: 'cancel' as const, seq: 9, reason: 'operator' };
    const inbox: RequestInbox = { pending: [pending('a', 3, { attempts: 2 }), pending('b', 4, { deliver: 'steer', halt })], settled: new Map() };

    expect([...seedRequestView(inbox)]).toEqual([
      ['a', { kind: 'owed', seq: 3, attempts: 2, deliver: 'queue' }],
      ['b', { kind: 'owed', seq: 4, attempts: 1, deliver: 'steer', halt }],
    ]);
  });

  test('a settled request carries its attempt and outcome; a ledger-only one is bare settled', () => {
    const settled = new Map<string, SettledRequest>([
      ['done', { requestId: 'done', seq: 1, attempt: 2, result: result('failure') }],
      ['old', { requestId: 'old' }],
    ]);

    expect([...seedRequestView({ pending: [], settled })]).toEqual([
      ['done', { kind: 'settled', attempt: 2, outcome: 'failure' }],
      ['old', { kind: 'settled' }],
    ]);
  });

  test('pending requests come first, in admission order, then settled ones', () => {
    const inbox: RequestInbox = { pending: [pending('p1', 5), pending('p2', 7)], settled: new Map([['s1', { requestId: 's1', attempt: 1, result: result('success') }]]) };

    expect([...seedRequestView(inbox).keys()]).toEqual(['p1', 'p2', 's1']);
  });
});

describe('foldRequestView: reseed', () => {
  test.each(['ring reset', 'events dropped', 'slot released', 'slot fenced'])('%s from the host asks for a reseed and leaves the view as it was', (message) => {
    const view = viewOf([['r', OWED]]);

    expect(foldRequestView(view, fromHost(message, {}))).toEqual({ kind: 'reseed' });
    expect([...view]).toEqual([['r', OWED]]);
  });

  test.each([
    ['maxResident', 'kept'],
    ['idle', 'kept'],
    ['recovery failed', 'kept'],
    ['refused', 'kept'],
    ['stopped', 'kept'],
    ['released', 'kept'],
    ['fenced', 'reseed'],
    ['busy', 'reseed'],
  ] as const)('actor evicted with reason %s answers %s', (reason, kind) => {
    expect(foldRequestView(viewOf([]), fromHost('actor evicted', { reason })).kind).toBe(kind);
  });

  test.each([TOOL, MODEL, TURN])('a reseed message from a $kind producer is not a trigger', (producer) => {
    for (const message of ['ring reset', 'events dropped', 'slot released', 'slot fenced']) {
      expect(foldRequestView(viewOf([]), fromProducer(producer, message, {}))).toEqual({ kind: 'kept' });
    }

    expect(foldRequestView(viewOf([]), fromProducer(producer, 'actor evicted', { reason: 'fenced' }))).toEqual({ kind: 'kept' });
  });

  test('a model\'s progress named like a notice is kept and leaves the view as it was', () => {
    const view = viewOf([['r', RUNNING]]);

    expect(foldRequestView(view, fromProducer(MODEL, 'request settled', { requestId: 'r', attempt: 1, outcome: 'success' }))).toEqual({ kind: 'kept' });
    expect(view.get('r')).toEqual(RUNNING);
  });

  test('a non-notice event is kept', () => {
    expect(foldRequestView(viewOf([]), onChannel(eventsFor('exec-1', TURN).progress('session committed', { fromSeq: 1, toSeq: 2 })))).toEqual({ kind: 'kept' });
  });
});

describe('foldRequestView: rules', () => {
  test('request admitted makes an absent request owed at its first attempt', () => {
    const view = viewOf([]);

    expect(foldRequestView(view, fromHost('request admitted', { requestId: 'r', seq: 3, deliver: 'steer' }))).toEqual({ kind: 'changed', requestIds: ['r'] });
    expect(view.get('r')).toEqual({ kind: 'owed', seq: 3, attempts: 1, deliver: 'steer' });
  });

  test('request admitted for a request the view already holds is kept', () => {
    const settled: RequestStatus = { kind: 'settled', attempt: 1, outcome: 'success' };
    const view = viewOf([['r', settled]]);

    expect(foldRequestView(view, fromHost('request admitted', { requestId: 'r', seq: 3, deliver: 'queue' }))).toEqual({ kind: 'kept' });
    expect(view.get('r')).toEqual(settled);
  });

  test('request started makes an owed request running and keeps its seq and halt', () => {
    const halt = { action: 'cancel' as const, seq: 9, reason: 'operator' };
    const view = viewOf([['r', { ...OWED, attempts: 2, halt }]]);

    expect(foldRequestView(view, fromHost('request started', { requestId: 'r', attempt: 3, deliver: 'queue', executionId: 'exec-2' }))).toEqual({ kind: 'changed', requestIds: ['r'] });
    expect(view.get('r')).toEqual({ kind: 'running', seq: 3, attempt: 3, executionId: 'exec-2', deliver: 'queue', halt });
  });

  test('request started for an absent request is running with no seq', () => {
    const view = viewOf([]);
    foldRequestView(view, fromHost('request started', { requestId: 'r', attempt: 2, deliver: 'queue', executionId: 'exec-2' }));

    expect(view.get('r')).toEqual({ kind: 'running', attempt: 2, executionId: 'exec-2', deliver: 'queue' });
  });

  test('request started for a settled request is kept', () => {
    const view = viewOf([['r', { kind: 'settled', attempt: 1, outcome: 'success' }]]);

    expect(foldRequestView(view, fromHost('request started', { requestId: 'r', attempt: 1, deliver: 'queue', executionId: 'exec-1' }))).toEqual({ kind: 'kept' });
  });

  test('request settled sets the attempt and outcome over whatever was there, from the host or the turn', () => {
    const view = viewOf([['a', RUNNING], ['b', { kind: 'settled' }]]);
    foldRequestView(view, fromHost('request settled', { requestId: 'a', attempt: 1, outcome: 'failure', trimmed: ['structured'] }));

    expect(foldRequestView(view, fromTurn('request settled', { requestId: 'b', attempt: 2, outcome: 'success' }))).toEqual({ kind: 'changed', requestIds: ['b'] });
    expect([...view]).toEqual([['a', { kind: 'settled', attempt: 1, outcome: 'failure' }], ['b', { kind: 'settled', attempt: 2, outcome: 'success' }]]);
  });

  test.each(['request cancelled', 'request abandoned'])('%s on an owed request is kept: the log still owes it after a failed settlement write', (message) => {
    const view = viewOf([['r', OWED]]);

    expect(foldRequestView(view, fromHost(message, { requestId: 'r', reason: 'operator', attempts: 3 }))).toEqual({ kind: 'kept' });
    expect(view.get('r')).toEqual(OWED);
  });

  test('request halted covers every live request admitted below its seq, and none at or above it nor settled', () => {
    const view = viewOf([
      ['owed', { ...OWED, seq: 2 }],
      ['running', { ...RUNNING, seq: 3 }],
      ['taken', { kind: 'taken', seq: 4, executionId: 'exec-1' }],
      ['unknown', { kind: 'running', attempt: 1, executionId: 'exec-1', deliver: 'queue' }],
      ['later', { ...OWED, seq: 6 }],
      ['done', { kind: 'settled', attempt: 1, outcome: 'success' }],
    ]);
    const halt = { action: 'cancel' as const, seq: 6, reason: 'operator' };

    expect(foldRequestView(view, fromHost('request halted', halt))).toEqual({ kind: 'changed', requestIds: ['owed', 'running', 'taken', 'unknown'] });
    expect(view.get('taken')).toEqual({ kind: 'taken', seq: 4, executionId: 'exec-1', halt });
    expect(view.get('later')).toEqual({ ...OWED, seq: 6 });
    expect(view.get('done')).toEqual({ kind: 'settled', attempt: 1, outcome: 'success' });
  });

  test('an older halt does not replace a newer one', () => {
    const newer = { action: 'cancel' as const, seq: 9, reason: 'newer' };
    const view = viewOf([['r', { ...OWED, halt: newer }]]);

    expect(foldRequestView(view, fromHost('request halted', { action: 'cancel', seq: 7, reason: 'older' }))).toEqual({ kind: 'kept' });
    expect(view.get('r')).toEqual({ ...OWED, halt: newer });
  });

  test.each(['settled', 'attempt'])('request write failed for a running request\'s %s returns it to owed at the attempt it ran, keeping seq and halt', (op) => {
    const halt = { action: 'cancel' as const, seq: 9, reason: 'operator' };
    const view = viewOf([['r', { ...RUNNING, attempt: 2, halt }]]);

    expect(foldRequestView(view, fromHost('request write failed', { requestId: 'r', op, code: 'STORE_UNAVAILABLE', error: 'down' }))).toEqual({ kind: 'changed', requestIds: ['r'] });
    expect(view.get('r')).toEqual({ kind: 'owed', seq: 3, attempts: 2, deliver: 'queue', halt });
  });

  test('request write failed for a running request the view saw no admission of is owed with no seq', () => {
    const view = viewOf([['r', { kind: 'running', attempt: 2, executionId: 'exec-1', deliver: 'steer' }]]);
    foldRequestView(view, fromHost('request write failed', { requestId: 'r', op: 'settled', code: 'STORE_UNAVAILABLE', error: 'down' }));

    expect(view.get('r')).toEqual({ kind: 'owed', attempts: 2, deliver: 'steer' });
  });

  test('request write failed is kept for an owed request, a halt with no request id, and an absent request', () => {
    const view = viewOf([['r', OWED]]);

    expect(foldRequestView(view, fromHost('request write failed', { requestId: 'r', op: 'attempt', code: 'SESSION_BUSY', error: 'busy' }))).toEqual({ kind: 'kept' });
    expect(foldRequestView(view, fromHost('request write failed', { op: 'halt', code: 'STORE_UNAVAILABLE', error: 'down' }))).toEqual({ kind: 'kept' });
    expect(foldRequestView(view, fromHost('request write failed', { requestId: 'gone', op: 'settled', code: 'STORE_UNAVAILABLE', error: 'down' }))).toEqual({ kind: 'kept' });
    expect([...view]).toEqual([['r', OWED]]);
  });

  test('steer taken makes an owed steer taken by the carrying turn, keeping seq and halt', () => {
    const halt = { action: 'cancel' as const, seq: 9, reason: 'operator' };
    const view = viewOf([['s', { kind: 'owed', seq: 4, attempts: 1, deliver: 'steer', halt }]]);

    expect(foldRequestView(view, fromTurn('steer taken', { requestId: 's' }, 'exec-run'))).toEqual({ kind: 'changed', requestIds: ['s'] });
    expect(view.get('s')).toEqual({ kind: 'taken', seq: 4, executionId: 'exec-run', halt });
  });

  test('steer taken for an absent request is taken with no seq, and for a settled one is kept', () => {
    const view = viewOf([['done', { kind: 'settled', attempt: 1, outcome: 'success' }]]);
    foldRequestView(view, fromTurn('steer taken', { requestId: 's' }, 'exec-run'));

    expect(view.get('s')).toEqual({ kind: 'taken', executionId: 'exec-run' });
    expect(foldRequestView(view, fromTurn('steer taken', { requestId: 'done' }, 'exec-run'))).toEqual({ kind: 'kept' });
  });

  test('request settled while it ran makes a running request bare settled, and keeps a settled one', () => {
    const settled: RequestStatus = { kind: 'settled', attempt: 1, outcome: 'failure' };
    const view = viewOf([['r', RUNNING], ['done', settled]]);

    expect(foldRequestView(view, fromTurn('request settled while it ran', { requestId: 'r', seq: 6 }))).toEqual({ kind: 'changed', requestIds: ['r'] });
    expect(view.get('r')).toEqual({ kind: 'settled' });
    expect(foldRequestView(view, fromTurn('request settled while it ran', { requestId: 'done' }))).toEqual({ kind: 'kept' });
    expect(view.get('done')).toEqual(settled);
  });

  test.each([
    ['request cancelled before it ran', { requestId: 'r', seq: 6, reason: 'operator' }],
    ['request answered earlier', { requestId: 'r', attempt: 1 }],
  ] as const)('%s is kept: the turn\'s own request settled follows', (message, details) => {
    const view = viewOf([['r', RUNNING]]);

    expect(foldRequestView(view, fromTurn(message, details))).toEqual({ kind: 'kept' });
    expect(view.get('r')).toEqual(RUNNING);
  });
});
