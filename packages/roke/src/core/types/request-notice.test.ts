import { describe, expect, test } from 'bun:test';
import { eventsFor } from './execution.js';
import type { ProducerRef, RuntimeEvent } from './execution.js';
import { isRequestNotice } from './request-notice.js';
import type { RequestNotice } from './request-notice.js';

const HOST: ProducerRef = { id: 'host', kind: 'host', name: 'host' };
const TURN: ProducerRef = { id: 'turn:orchestrator', kind: 'turn', name: 'orchestrator' };
const MODEL: ProducerRef = { id: 'model:m', kind: 'model', name: 'm' };
const TOOL: ProducerRef = { id: 'action:t', kind: 'action', name: 't' };

const host = eventsFor('h', HOST);
const turn = eventsFor('x', TURN);

// Every notice shape the type admits; each publish site is checked against the same type with `satisfies`.
const published = [
  { ...host.progress('request admitted'), message: 'request admitted', details: { requestId: 'r', seq: 3, deliver: 'steer' } },
  { ...host.progress('request started'), message: 'request started', details: { requestId: 'r', attempt: 1, deliver: 'queue', executionId: 'x' } },
  { ...host.progress('request started'), message: 'request started', details: { requestId: 'r', attempt: 2, deliver: 'queue', executionId: 'x', replay: { metadata: 'none', ephemeral: ['metadata'] } } },
  { ...host.progress('request settled'), message: 'request settled', details: { requestId: 'r', attempt: 1, outcome: 'failure', trimmed: ['structured'] } },
  { ...host.progress('request cancelled'), message: 'request cancelled', details: { requestId: 'r', reason: 'operator' } },
  { ...host.progress('request abandoned'), message: 'request abandoned', details: { requestId: 'r', attempts: 3 } },
  { ...host.progress('request halted'), message: 'request halted', details: { action: 'cancel', seq: 6, reason: 'operator' } },
  { ...host.progress('request write failed'), message: 'request write failed', details: { op: 'halt', code: 'STORE_UNAVAILABLE', error: 'down' } },
  { ...turn.progress('steer taken'), message: 'steer taken', details: { requestId: 's' } },
  { ...turn.progress('request settled'), message: 'request settled', details: { requestId: 's', attempt: 1, outcome: 'success' } },
  { ...turn.progress('request settled while it ran'), message: 'request settled while it ran', details: { requestId: 'r', seq: 6 } },
  { ...turn.progress('request cancelled before it ran'), message: 'request cancelled before it ran', details: { requestId: 'r', seq: 6, reason: 'operator' } },
  { ...turn.progress('request answered earlier'), message: 'request answered earlier', details: { requestId: 'r', attempt: 2 } },
] as const satisfies readonly RequestNotice[];

describe('isRequestNotice', () => {
  test('accepts each notice from the producer that owns it', () => {
    expect(published.map((event) => isRequestNotice(event))).toEqual(published.map(() => true));
  });

  test('rejects the channel\'s other progress and every non-progress event', () => {
    const others: RuntimeEvent[] = [
      turn.progress('session committed', { fromSeq: 1, toSeq: 2 }),
      host.progress('events dropped', { dropped: 3 }),
      host.progress('ring reset', { from: 9, after: 2 }),
      host.progress('request settled earlier', { requestId: 'r' }),
      turn.started(),
      turn.completed({ text: 'done' }),
    ];

    expect(others.filter(isRequestNotice)).toEqual([]);
  });

  test('rejects a notice\'s message from a producer that does not own it', () => {
    const borrowed: RuntimeEvent[] = [
      eventsFor('m', MODEL).progress('request settled', { requestId: 'r', attempt: 1, outcome: 'success' }),
      eventsFor('t', TOOL).progress('request started', { requestId: 'r' }),
      host.progress('steer taken', { requestId: 's' }),
      turn.progress('request admitted', { requestId: 'r' }),
    ];

    expect(borrowed.filter(isRequestNotice)).toEqual([]);
  });
});
