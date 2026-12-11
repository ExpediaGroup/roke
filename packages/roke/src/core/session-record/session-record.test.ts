import { describe, expect, test } from 'bun:test';
import { z } from 'zod';
import { isRokeError } from '../errors.js';
import {
  REMEMBERED_SETTLEMENTS,
  SESSION_RECORD_VERSION,
  creatingSeqOf,
  entryId,
  insertedEntryId,
  isEntryId,
  jsonObjectSchema,
  parseSessionRecord,
  sessionRecordBodySchema,
} from './session-record.js';
import { prepareRecord, prepareRecordBody } from './boundary.js';
import type { PauseMetadata } from '../types/index.js';
import type { JsonObject, JsonValue, SessionRecord, SessionRecordBody } from './session-record.js';

const envelope = { v: SESSION_RECORD_VERSION, seq: 1, epoch: 1, at: 1_700_000_000_000 } as const;

/**
 * The read boundary is `parseSessionRecord`, not the union behind it — the union is no longer
 * exported, so a test cannot accidentally pin an internal that no read path actually uses.
 */
function accepts(record: unknown): boolean {
  try {
    parseSessionRecord(record);
    return true;
  }
  catch {
    return false;
  }
}

function codeOf(run: () => unknown): string {
  try {
    run();
  }
  catch (error) {
    return isRokeError(error) ? error.code : `not-an-RokeError: ${String(error)}`;
  }

  return 'no-throw';
}

function words(text: string): [{ type: 'text'; text: string }] {
  return [{ type: 'text', text }];
}

function opening(input: JsonValue): { kind: 'entry'; entry: 'opening'; input: JsonValue } {
  return { kind: 'entry', entry: 'opening', input };
}

function inserted(summary: Record<string, unknown>): Record<string, unknown> {
  return { kind: 'compaction', reason: 'compaction', insert: [{ before: 'end', summaries: [summary] }] };
}

// The chat block an act once held, kept only to show the record refuses it.
const call = { type: 'tool_use', name: 't', toolUseId: 't1', input: {} };
const action = { id: 't1', name: 't', input: {} };
const toolResult = { type: 'tool_result', toolUseId: 't1', status: 'success', content: [{ type: 'text', text: 'ok' }] } as const;
const answer = { kind: 'entry', entry: 'answer', actionId: 't1', status: 'success', output: 'ok' } as const;

describe('derived entry identity', () => {
  test('an entry record at seq 412 creates entry "412"', () => {
    expect(entryId(412)).toBe('412');
  });

  test('a compaction at seq 517 inserting two summaries creates "517.0" and "517.1"', () => {
    expect(insertedEntryId(517, 0)).toBe('517.0');
    expect(insertedEntryId(517, 1)).toBe('517.1');
  });

  test('the creating seq is recoverable from either id form', () => {
    expect(creatingSeqOf('412')).toBe(412);
    expect(creatingSeqOf('517.1')).toBe(517);
  });

  test('a malformed id is an RokeError, consistent with the rest of the module', () => {
    expect(codeOf(() => creatingSeqOf('not-an-id'))).toBe('VALIDATION_FAILED');
  });

  // The batch formula the producer needs: `seq` is `expectedHead + 1 + i`, but the id a record
  // *creates* depends on its kind — a `compaction` creates no `"<seq>"` entry at all, it creates one
  // `"<seq>.<i>"` per inserted summary.
  test('ids in a batch are computable before the append commits', () => {
    const expectedHead = 40;
    const batch = [
      { kind: 'entry' as const },
      { kind: 'entry' as const },
      { kind: 'compaction' as const, insert: 2 },
      { kind: 'state' as const },
    ];

    const created = batch.flatMap((body, i) => {
      const seq = expectedHead + 1 + i;
      if (body.kind === 'compaction') {
        return Array.from({ length: body.insert }, (_, n) => insertedEntryId(seq, n));
      }
      if (body.kind === 'state') {
        return [];
      }
      return [entryId(seq)];
    });

    expect(created).toEqual(['41', '42', '43.0', '43.1']);
    // Every id is derivable from `expectedHead` alone — no allocator, no store round trip.
    expect(created.every((id) => creatingSeqOf(id) > expectedHead)).toBe(true);
  });

  test('only "<seq>" and "<seq>.<i>" are entry ids', () => {
    expect(isEntryId('412')).toBe(true);
    expect(isEntryId('517.0')).toBe(true);
    expect(isEntryId('0')).toBe(false);
    expect(isEntryId('')).toBe(false);
    expect(isEntryId('412.')).toBe(false);
    expect(isEntryId('412.1.2')).toBe(false);
    expect(isEntryId('-1')).toBe(false);
    expect(isEntryId('end')).toBe(false);
  });

  // A leading zero in the insertion index is not the same id as its unpadded form — allowing both
  // would let two distinct-looking references collide.
  test('a fractional index with a leading zero is not an entry id', () => {
    expect(isEntryId('5.01')).toBe(false);
    expect(isEntryId('5.0')).toBe(true);

    expect(codeOf(() => creatingSeqOf('5.01'))).toBe('VALIDATION_FAILED');
  });

  // "No allocator, no collision" is only true if the constructors refuse what the grammar refuses:
  // `entryId(1.5)` would spell the same string as `insertedEntryId(1, 5)`, and a seq past
  // `Number.MAX_SAFE_INTEGER` would round on the way in and read back as a different entry.
  test('the constructors refuse a seq or index that is not a safe integer in range', () => {
    expect(codeOf(() => entryId(1.5))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => entryId(0))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => entryId(2 ** 53))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => insertedEntryId(1.5, 0))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => insertedEntryId(1, -1))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => insertedEntryId(1, 1.5))).toBe('VALIDATION_FAILED');
    expect(insertedEntryId(1, 5)).toBe('1.5');
  });

  test('an id whose seq or index is not a safe integer is not an entry id, on either boundary', () => {
    const huge = '9'.repeat(400);

    expect(isEntryId(huge)).toBe(false);
    expect(isEntryId(`1.${huge}`)).toBe(false);
    expect(codeOf(() => creatingSeqOf(huge))).toBe('VALIDATION_FAILED');
    expect(accepts({ ...envelope, kind: 'compaction', reason: 'compaction', drop: [huge] })).toBe(false);
    expect(codeOf(() => prepareRecordBody({ kind: 'compaction', reason: 'compaction', drop: [huge] }))).toBe('VALIDATION_FAILED');
  });
});

describe('record union', () => {
  test('accepts every kind', () => {
    const records: unknown[] = [
      { ...envelope, ...opening('hi') },
      { ...envelope, kind: 'entry', entry: 'decision', op: 'act', actions: [action] },
      { ...envelope, ...answer },
      { ...envelope, kind: 'compaction', reason: 'compaction', drop: ['1'] },
      { ...envelope, kind: 'state', state: { sessionState: {}, retainedFromSeq: 1 }, pin: 'none' },
      { ...envelope, kind: 'action-intent', anchor: '1', actionIds: ['t1'] },
      { ...envelope, kind: 'request', op: 'attempt', requestId: 'r', attempt: 2 },
    ];

    for (const record of records) {
      expect(accepts(record)).toBe(true);
    }
  });

  test('rejects an unknown kind, and the kinds an entry replaced', () => {
    for (const kind of ['snapshot', 'message', 'tool-result', 'spine-op', 'tool-intent']) {
      expect([kind, accepts({ ...envelope, kind })]).toEqual([kind, false]);
    }
  });

  test('rejects unknown keys on the envelope and on every body', () => {
    expect(accepts({ ...envelope, kind: 'compaction', reason: 'r', branch: 'x' })).toBe(false);
    expect(accepts({ ...envelope, kind: 'compaction', reason: 'r', extra: 1 })).toBe(false);
    expect(accepts({
      ...envelope,
      kind: 'state',
      state: { sessionState: {}, retainedFromSeq: 1, watermark: 3 },
      pin: 'none',
    })).toBe(false);
  });

  test('rejects a non-contiguous-capable seq and a non-integer envelope', () => {
    const base = opening('hi');

    expect(accepts({ ...envelope, ...base, seq: 0 })).toBe(false);
    expect(accepts({ ...envelope, ...base, seq: 1.5 })).toBe(false);
    expect(accepts({ ...envelope, ...base, epoch: 0 })).toBe(false);
    expect(accepts({ ...envelope, ...base, at: Number.NaN })).toBe(false);
  });

  test('rejects NaN and Infinity anywhere in a payload', () => {
    for (const bad of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      expect(accepts({
        ...envelope,
        kind: 'state',
        state: { sessionState: { score: bad }, retainedFromSeq: 1 },
        pin: 'none',
      })).toBe(false);
    }
  });

  test('rejects malformed bodies in every kind', () => {
    const malformed: unknown[] = [
      { ...envelope, kind: 'entry' },
      { ...envelope, kind: 'entry', entry: 'opening' },
      { ...envelope, kind: 'entry', entry: 'opening', content: [{ type: 'text', text: 'x' }] },
      { ...envelope, kind: 'entry', entry: 'system', content: [] },
      { ...envelope, kind: 'entry', entry: 'answer' },
      { ...envelope, kind: 'entry', entry: 'answer', content: [{ type: 'text', text: 'x' }] },
      { ...envelope, kind: 'compaction' },
      { ...envelope, kind: 'compaction', reason: 'compaction', drop: ['not-an-id'] },
      { ...envelope, kind: 'compaction', reason: 'compaction', drop: ['5.01'] },
      { ...envelope, kind: 'compaction', reason: 'compaction', insert: [{ before: 'nope', summaries: [] }] },
      { ...envelope, kind: 'compaction', reason: 'compaction', insert: [{ before: 'end', summaries: [] }] },
      { ...envelope, kind: 'state' },
      { ...envelope, kind: 'state', state: { sessionState: {} }, pin: 'none' },
      { ...envelope, kind: 'action-intent', anchor: '1' },
      { ...envelope, kind: 'action-intent', anchor: 'x', actionIds: ['t'] },
    ];

    for (const record of malformed) {
      expect(accepts(record)).toBe(false);
    }
  });

  test('a compaction accepts drop and insert together, and "end" as an insert anchor', () => {
    const record = {
      ...envelope,
      seq: 9,
      kind: 'compaction',
      reason: 'compaction',
      drop: ['1', '2'],
      insert: [{ before: 'end', summaries: [{ body: 'summary' }] }],
    };

    expect(accepts(record)).toBe(true);
  });

  test('reason is open so a strategy can name itself', () => {
    const record = { ...envelope, kind: 'compaction', reason: 'SlidingWindowCompaction', drop: ['1'] };

    expect(accepts(record)).toBe(true);
  });
});

describe('the schema holds the facts the fold reads', () => {
  const act = { kind: 'entry', entry: 'decision', op: 'act', actions: [action] };
  const finish = { kind: 'entry', entry: 'decision', op: 'finish', text: 'done' };

  function refusedOnBothPaths(body: Record<string, unknown>): [string, boolean] {
    return [codeOf(() => prepareRecord(body)), accepts({ ...envelope, ...body })];
  }

  test('an act holds one or more actions and no words, a finish no action, and either is refused otherwise on write and on read', () => {
    const bare = { kind: 'entry', entry: 'decision', op: 'act' };

    expect(refusedOnBothPaths(act)).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths(finish)).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths(bare)).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...act, actions: [] })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...act, text: 'and words' })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...act, structured: { ok: true } })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...finish, actions: [action] })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...finish, actions: [] })).toEqual(['VALIDATION_FAILED', false]);
  });

  test('an action with no id, and a finish whose text is empty, are refused on write and on read', () => {
    expect(refusedOnBothPaths({ ...act, actions: [{ name: 't', input: {} }] })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...finish, text: '' })).toEqual(['VALIDATION_FAILED', false]);
  });

  test('a decision in the block shape is refused as corrupt on write and on read', () => {
    expect(refusedOnBothPaths({ kind: 'entry', entry: 'decision', op: 'act', content: [call] })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...act, content: [call] })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...finish, content: words('done') })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...finish, metadata: { model: 'm' } })).toEqual(['VALIDATION_FAILED', false]);
  });

  test('a decision round-trips as its actions or its words, and a textless finish as its structured value', () => {
    const textless = { kind: 'entry', entry: 'decision', op: 'finish', structured: { ok: true } };

    for (const body of [act, finish, textless]) {
      expect(parseSessionRecord({ ...envelope, ...prepareRecordBody(body) })).toEqual({ ...envelope, ...body } as SessionRecord);
    }
  });

  test('a state with no pin is refused on write and on read, and a pin is "none" or an id with a version', () => {
    const state = { kind: 'state', state: { sessionState: {}, retainedFromSeq: 1 } };

    expect(refusedOnBothPaths(state)).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...state, pin: 'none' })).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths({ ...state, pin: { id: 'roke.chat', version: 1 } })).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths({ ...state, pin: { id: 'roke.chat' } })).toEqual(['VALIDATION_FAILED', false]);
  });

  test('a compaction with replace is refused on write and on read', () => {
    const replace = [{ id: '3', message: { role: 'user', content: words('rewritten') } }];

    expect(refusedOnBothPaths({ kind: 'compaction', reason: 'truncation', replace })).toEqual(['VALIDATION_FAILED', false]);
  });

  test('an action-intent names its anchor, and one with assistantId is refused on write and on read', () => {
    expect(refusedOnBothPaths({ kind: 'action-intent', assistantId: '2', actionIds: ['t1'] })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ kind: 'action-intent', anchor: '2', actionIds: ['t1'] })).toEqual(['no-throw', true]);
  });

  test('an action-intent, a pause and a claim decision name the action by actionId, and each keyed by toolUseId is refused on write and on read', () => {
    const state = (fields: Record<string, unknown>): Record<string, unknown> => ({ kind: 'state', state: { sessionState: {}, retainedFromSeq: 1, ...fields }, pin: 'none' });
    const reenter = { reason: 'reenter', timestamp: 1, actionName: 'ask', actionInput: {}, terminationMessage: 'x' };
    const immediate = { reason: 'immediate', timestamp: 1, terminationMessage: 'x' };

    expect(refusedOnBothPaths({ kind: 'action-intent', anchor: '2', toolUseIds: ['t1'] })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths(state({ pause: { ...reenter, actionId: 't1' } }))).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths(state({ pause: { ...reenter, toolUseId: 't1' } }))).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths(state({ pause: { ...immediate, calls: [{ actionId: 't1', actionName: 'ask', actionInput: {} }] } }))).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths(state({ pause: { ...immediate, calls: [{ toolUseId: 't1', actionName: 'ask', actionInput: {} }] } }))).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths(state({ resume: { requestId: 'r', decisions: [{ actionId: 't1', kind: 'allow' }] } }))).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths(state({ resume: { requestId: 'r', decisions: [{ toolUseId: 't1', kind: 'allow' }] } }))).toEqual(['VALIDATION_FAILED', false]);
  });

  test('a pause names the action by actionName and actionInput, and one keyed by toolName or toolInput is refused on write and on read', () => {
    const state = (pause: Record<string, unknown>): Record<string, unknown> => ({ kind: 'state', state: { sessionState: {}, retainedFromSeq: 1, pause }, pin: 'none' });
    const reenter = { reason: 'reenter', timestamp: 1, actionId: 't1', terminationMessage: 'x' };
    const immediate = { reason: 'immediate', timestamp: 1, terminationMessage: 'x' };

    expect(refusedOnBothPaths(state({ ...reenter, actionName: 'ask', actionInput: {} }))).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths(state({ ...reenter, toolName: 'ask', actionInput: {} }))).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths(state({ ...reenter, actionName: 'ask', toolInput: {} }))).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths(state({ ...immediate, calls: [{ actionId: 't1', toolName: 'ask', toolInput: {} }] }))).toEqual(['VALIDATION_FAILED', false]);
  });

  test('an answer holds its action id and status, and optionally an output and a cut', () => {
    const cut = { kind: 'clipped', cap: 'result', bytes: 9, limit: 2 };

    expect(refusedOnBothPaths({ kind: 'entry', entry: 'answer', actionId: 't1', status: 'success' })).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths({ ...answer, output: { rows: [1, null, { ok: true }] } })).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths({ ...answer, cut })).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths({ kind: 'entry', entry: 'answer', actionId: 't1', status: 'error', cut: { ...cut, kind: 'dropped' } })).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths({ kind: 'entry', entry: 'answer', status: 'success', output: 'ok' })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...answer, status: 'partial' })).toEqual(['VALIDATION_FAILED', false]);
  });

  test('an answer in the block shape is refused on write and on read', () => {
    expect(refusedOnBothPaths({ kind: 'entry', entry: 'answer', content: [toolResult] })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...answer, content: [toolResult] })).toEqual(['VALIDATION_FAILED', false]);
  });

  test('a cut that disagrees with the output is refused on write and on read', () => {
    const cut = { cap: 'record', bytes: 9, limit: 2 };

    expect(refusedOnBothPaths({ ...answer, cut: { ...cut, kind: 'dropped' } })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...answer, output: { rows: [] }, cut: { ...cut, kind: 'clipped' } })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ kind: 'entry', entry: 'answer', actionId: 't1', status: 'success', cut: { ...cut, kind: 'clipped' } })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...answer, cut: { ...cut, kind: 'clipped', note: 'x' } })).toEqual(['VALIDATION_FAILED', false]);
  });

  test('an opening carries requestId and steer, and steer is only ever true', () => {
    expect(refusedOnBothPaths({ ...opening('more'), requestId: 'r1', steer: true })).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths({ ...opening('more'), steer: false })).toEqual(['VALIDATION_FAILED', false]);
  });

  test('an opening carries resume, only ever true, and never beside steer', () => {
    expect(refusedOnBothPaths({ ...opening('more'), requestId: 'r1', resume: true })).toEqual(['no-throw', true]);
    expect(refusedOnBothPaths({ ...opening('more'), resume: false })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...opening('more'), steer: true, resume: true })).toEqual(['VALIDATION_FAILED', false]);
  });

  test('an opening\'s input is any JSON value and reads back whole: a model field is not read', () => {
    const tagged: JsonValue = { kind: 'chat.content', blocks: [{ type: 'thinking', text: 'hmm' }, { type: 'tool_use', name: 't', toolUseId: 't1', input: {} }], extra: [1, { deep: true }] };
    const inputs: JsonValue[] = ['hi', '', { sensor: 'boiler', celsius: 95 }, [1, 'two', { three: 3 }], null, 0, 95.5, false, tagged];

    for (const input of inputs) {
      const prepared = prepareRecordBody(opening(input));

      expect(prepared).toEqual(opening(input) as SessionRecordBody);
      expect(parseSessionRecord({ ...envelope, ...prepared })).toEqual({ ...envelope, ...opening(input) } as SessionRecord);
    }
  });

  test('an opening in the block shape, or with no input, is refused on write and on read', () => {
    const blocks = { kind: 'entry', entry: 'opening', content: words('hi') };
    const bare = { kind: 'entry', entry: 'opening', requestId: 'r1' };

    expect(refusedOnBothPaths(blocks)).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths({ ...blocks, input: 'hi' })).toEqual(['VALIDATION_FAILED', false]);
    expect(refusedOnBothPaths(bare)).toEqual(['VALIDATION_FAILED', false]);
  });

  test('a summary with no body, or with a key beside it, is refused on write and on read, as an entry and inside a compaction', () => {
    const shaped = { side: 'user', content: words('s') };

    for (const summary of [shaped, { body: 's', ...shaped }, { body: 's', metadata: { k: 1 } }, {}]) {
      expect(refusedOnBothPaths({ kind: 'entry', entry: 'summary', ...summary })).toEqual(['VALIDATION_FAILED', false]);
      expect(refusedOnBothPaths(inserted(summary))).toEqual(['VALIDATION_FAILED', false]);
    }
  });
});

describe('persisted entry content', () => {
  test('a decision persists its structured value, and rejects one that is not JSON', () => {
    const decision = (structured: unknown): unknown => ({ ...envelope, kind: 'entry', entry: 'decision', op: 'finish', structured });

    expect(parseSessionRecord(decision({ n: 1 }))).toMatchObject({ structured: { n: 1 } });
    expect(accepts(decision({ at: Number.NaN }))).toBe(false);
  });

  test('a decision\'s body is any JSON value and reads back whole: a model field is not walked', () => {
    const bodies: JsonValue[] = ['layout', 0, null, [1, { two: 2 }], { kind: 'chat.layout', blocks: [{ type: 'thinking', text: 'hmm', provider: { signature: 's' } }], extra: [1, { deep: true }] }];

    for (const body of bodies) {
      const record = { kind: 'entry', entry: 'decision', op: 'act', actions: [action], body } as SessionRecordBody;

      expect(parseSessionRecord({ ...envelope, ...prepareRecordBody(record) })).toEqual({ ...envelope, ...record } as SessionRecord);
    }
  });

  test('a summary\'s body is any JSON value and reads back whole, as an entry and inside a compaction', () => {
    const bodies: JsonValue[] = ['earlier', null, [1, { two: 2 }], { kind: 'chat.summary', side: 'assistant', blocks: [{ type: 'text', text: 'hi', provider: { id: 'b1' }, cache_control: { type: 'ephemeral' } }], extra: [1, { deep: true }] }];

    for (const body of bodies) {
      const entry = { kind: 'entry', entry: 'summary', body } as SessionRecordBody;
      const compaction = inserted({ body }) as SessionRecordBody;

      expect(parseSessionRecord({ ...envelope, ...prepareRecordBody(entry) })).toEqual({ ...envelope, ...entry } as SessionRecord);
      expect(parseSessionRecord({ ...envelope, ...prepareRecordBody(compaction) })).toEqual({ ...envelope, ...compaction } as SessionRecord);
    }
  });
});

describe('the runtime pause type', () => {
  test('a paused call\'s actionInput, value and state are no wider than what the record holds', () => {
    // AssertNarrowing proves the persisted pause fits the runtime one; this is the other direction.
    type PausedCall = Extract<PauseMetadata, { reason: 'defer' | 'reenter' }>;
    const actionInput: PausedCall['actionInput'] extends JsonObject ? true : false = true;
    const value: PausedCall['value'] extends JsonValue | undefined ? true : false = true;
    const state: PausedCall['state'] extends JsonValue | undefined ? true : false = true;

    expect([actionInput, value, state]).toEqual([true, true, true]);
  });
});

describe('one record version on read', () => {
  test('parses a current-version record', () => {
    const record = { ...envelope, ...opening('hi') };

    expect(parseSessionRecord(record)).toEqual(record as SessionRecord);
  });

  test('a record at any version other than SESSION_RECORD_VERSION is RECORD_VERSION_UNSUPPORTED, a newer one and one from before the reset to 1 alike', () => {
    const record = { ...envelope, ...opening('hi') };

    expect(codeOf(() => parseSessionRecord({ ...record, v: 3 }))).toBe('RECORD_VERSION_UNSUPPORTED');
    expect(codeOf(() => parseSessionRecord({ ...record, v: SESSION_RECORD_VERSION + 1 }))).toBe('RECORD_VERSION_UNSUPPORTED');
  });

  // A garbage, null or truncated row is a broken record, and the operator action for one ("fix or
  // drop the record") is not the action for a newer writer ("do not touch the session").
  test('a missing, null, zero or non-numeric version is a broken record, not an unsupported one', () => {
    const body = opening('hi');

    expect(codeOf(() => parseSessionRecord(body))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => parseSessionRecord({ ...envelope, ...body, v: null }))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => parseSessionRecord({ ...envelope, ...body, v: 0 }))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => parseSessionRecord({ ...envelope, ...body, v: 1.5 }))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => parseSessionRecord({ ...envelope, ...body, v: 'one' }))).toBe('VALIDATION_FAILED');
  });

  test('fails with VALIDATION_FAILED on a structurally invalid record at a known version', () => {
    expect(codeOf(() => parseSessionRecord({ ...envelope, kind: 'entry', entry: 'opening' }))).toBe('VALIDATION_FAILED');
  });
});

// --- Tolerant on read, strict on append ---
//
// The tolerant axis is *descriptive payload* vs *interpreted control*, not read vs write. A dropped
// payload key is a fidelity loss; a dropped `compaction` clause applies a subset of the writer's
// transaction and reports success, and a dropped `state` key is erased permanently by the reader's
// next append. So only the entry payload tolerates unknown keys, and only on read.

function readBack(record: unknown): SessionRecord {
  return parseSessionRecord(record);
}

describe('read tolerance — entry payload only', () => {
  test('a summary\'s body reads back whole: a model field is not stripped', () => {
    const body: JsonValue = { kind: 'chat.summary', side: 'user', blocks: [{ type: 'text', text: 'hi', citations: [{ n: 1 }] }, { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'AA', width: 8 } }] };
    const parsed = readBack({ ...envelope, kind: 'entry', entry: 'summary', body });

    if (parsed.kind !== 'entry' || parsed.entry !== 'summary') {
      throw new Error('fixture drift');
    }

    expect(parsed.body).toEqual(body);
  });

  test('an unknown key on an entry record or its envelope is refused on read, as on write', () => {
    expect(accepts({ ...envelope, ...opening('hi') })).toBe(true);
    expect(accepts({ ...envelope, ...opening('hi'), priority: 'high' })).toBe(false);
    expect(accepts({ ...envelope, ...opening('hi'), shard: 3 })).toBe(false);
    expect(accepts({ ...envelope, ...answer, priority: 'high' })).toBe(false);
  });

  test('an unknown key on an action is dropped', () => {
    const parsed = readBack({ ...envelope, kind: 'entry', entry: 'decision', op: 'act', actions: [{ ...action, provider: { id: 'fc_1' } }] });

    if (parsed.kind !== 'entry' || parsed.entry !== 'decision') {
      throw new Error('fixture drift');
    }

    expect(parsed.actions).toEqual([action]);
  });

  test('an answer\'s output reads back whole: a model field is not stripped', () => {
    const output = { kind: 'chat.content', blocks: [{ type: 'image', source: { type: 'base64', media_type: 'image/avif', data: 'AA', width: 8 } }], extra: [1, { deep: true }] };
    const parsed = readBack({ ...envelope, ...answer, output });

    if (parsed.kind !== 'entry' || parsed.entry !== 'answer') {
      throw new Error('fixture drift');
    }

    expect(parsed.output).toEqual(output);
  });

  test('an own __proto__ key in control state is stripped on read', () => {
    const parsed = readBack(JSON.parse(
      `{"v":${SESSION_RECORD_VERSION},"seq":1,"epoch":1,"at":0,"kind":"state","pin":"none","state":{"sessionState":{"__proto__":{"x":1},"k":1},"retainedFromSeq":1}}`,
    ));

    if (parsed.kind !== 'state') {
      throw new Error('fixture drift');
    }

    expect(Object.hasOwn(parsed.state.sessionState, '__proto__')).toBe(false);
    expect(parsed.state.sessionState).toEqual({ k: 1 });
  });
});

describe('reenter pause persistence', () => {
  test('a reenter pause round-trips its JSON state', () => {
    const record = {
      ...envelope,
      kind: 'state',
      pin: 'none',
      state: {
        sessionState: {},
        retainedFromSeq: 1,
        pause: {
          reason: 'reenter', timestamp: 1, actionId: 't1', actionName: 'ask', actionInput: {},
          value: 'Which city?', state: { step: 1, requestState: 'opaque' }, terminationMessage: 'x',
        },
      },
    };

    expect(parseSessionRecord(record)).toMatchObject({ state: { pause: { reason: 'reenter', state: { step: 1, requestState: 'opaque' } } } });
  });
});

describe('read closure — interpreted objects stay loud', () => {
  test('an unknown key on the envelope is refused', () => {
    expect(codeOf(() => parseSessionRecord({ ...envelope, branch: 'x', kind: 'action-intent', anchor: '1', actionIds: ['t'] })))
      .toBe('VALIDATION_FAILED');
  });

  // The most-repeated fatal across all four candidate designs: ignoring an unknown operation key
  // applies a proper subset of the writer's transaction and reports success.
  test('an unknown compaction operation is refused rather than partially applied', () => {
    expect(codeOf(() => parseSessionRecord({ ...envelope, kind: 'compaction', reason: 'rollback', dropFrom: '2' })))
      .toBe('VALIDATION_FAILED');
  });

  test('an unknown key on a compaction insert wrapper is refused', () => {
    const base = { ...envelope, kind: 'compaction', reason: 'compaction' };

    expect(codeOf(() => parseSessionRecord({ ...base, insert: [{ before: 'end', summaries: [{ body: 's' }], position: 'after' }] })))
      .toBe('VALIDATION_FAILED');
  });

  test('an unknown control-state, pause or tokenUsage key is refused', () => {
    const state = (extra: Record<string, unknown>): unknown => ({
      ...envelope,
      kind: 'state',
      pin: 'none',
      state: { sessionState: {}, retainedFromSeq: 1, ...extra },
    });

    expect(codeOf(() => parseSessionRecord(state({ watermark: 3 })))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => parseSessionRecord(state({
      pause: { reason: 'budget_exhausted', timestamp: 1, terminationMessage: 'x', gatedToolUseIds: [] },
    })))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => parseSessionRecord(state({
      tokenUsage: {
        inputTokens: 1, outputTokens: 1, totalTokens: 2, cacheReadInputTokens: 0, cacheWriteInputTokens: 0,
        reasoningTokens: 5,
      },
    })))).toBe('VALIDATION_FAILED');
  });

  test('an unknown action-intent key is refused', () => {
    expect(codeOf(() => parseSessionRecord({ ...envelope, kind: 'action-intent', anchor: '1', actionIds: ['t'], safe: true })))
      .toBe('VALIDATION_FAILED');
  });
});

describe('branch closure — a new branch is refused, not read', () => {
  test('every branch axis is closed', () => {
    const cases: Array<[string, unknown]> = [
      ['record kind', { ...envelope, kind: 'checkpoint' }],
      ['entry kind', { ...envelope, kind: 'entry', entry: 'system', content: [] }],
      ['decision op', { ...envelope, kind: 'entry', entry: 'decision', op: 'think' }],
      ['pause reason', { ...envelope, kind: 'state', pin: 'none', state: { sessionState: {}, retainedFromSeq: 1, pause: { reason: 'quota', timestamp: 1, terminationMessage: 'x' } } }],
      ['answer status', { ...envelope, ...answer, status: 'partial' }],
      ['cut kind', { ...envelope, ...answer, cut: { kind: 'summarized', cap: 'result', bytes: 9, limit: 2 } }],
      ['cut cap', { ...envelope, ...answer, cut: { kind: 'clipped', cap: 'turn', bytes: 9, limit: 2 } }],
    ];

    for (const [axis, record] of cases) {
      // A new branch is not additive: a reader that does not know it refuses the record.
      expect([axis, codeOf(() => parseSessionRecord(record))]).toEqual([axis, 'VALIDATION_FAILED']);
    }
  });
});

describe('append stays strict', () => {
  test('every object node reachable from the write union refuses unknown keys', () => {
    let strict = 0;
    let open = 0;
    const seen = new Set<unknown>();

    const walk = (node: unknown): void => {
      if (node === null || typeof node !== 'object' || seen.has(node)) {
        return;
      }
      seen.add(node);

      const def = (node as { _zod?: { def?: Record<string, unknown> } })._zod?.def;

      if (def?.type === 'object') {
        const catchall = def.catchall as { _zod?: { def?: { type?: string } } } | undefined;
        if (catchall?._zod?.def?.type === 'never') {
          strict += 1;
        }
        else {
          open += 1;
        }
      }

      // A schema node's children hang off its `def`; a `shape` is a plain container, so descend
      // into the node itself when it has no `def`. Without this the walk stops at the first shape.
      for (const value of Object.values(def ?? node)) {
        if (Array.isArray(value)) {
          value.forEach(walk);
        }
        else {
          walk(value);
        }
      }
    };

    walk(sessionRecordBodySchema);

    expect(open).toBe(0);
    expect(strict).toBeGreaterThan(20);
  });
});

describe('request records', () => {
  const result = {
    text: 'paid',
    stopReason: 'finished',
    outcome: 'success',
    metadata: { iterations: 1, elapsedMs: 12 },
  } as const;
  const admitted = { kind: 'request', op: 'admitted', requestId: 'req-1', sessionId: 's1', input: { kind: 'input', input: 'pay' }, delegation: { scopes: ['pay'] }, ephemeral: ['metadata'] };
  const attempt = { kind: 'request', op: 'attempt', requestId: 'req-1', attempt: 2 };
  const settled = { kind: 'request', op: 'settled', requestId: 'req-1', attempt: 2, result };

  test('a request record parses in each of its three operations', () => {
    for (const body of [admitted, attempt, settled]) {
      expect(parseSessionRecord({ ...envelope, ...body })).toEqual({ ...envelope, ...body } as SessionRecord);
    }
  });

  test('state.settledRequests above REMEMBERED_SETTLEMENTS is refused at the write boundary', () => {
    const ids = (count: number): string[] => Array.from({ length: count }, (_, i) => `req-${i}`);
    const state = (settledRequests: string[]): unknown => ({ kind: 'state', state: { sessionState: {}, retainedFromSeq: 1, settledRequests }, pin: 'none' });

    expect(prepareRecordBody(state(ids(REMEMBERED_SETTLEMENTS)))).toEqual(state(ids(REMEMBERED_SETTLEMENTS)) as SessionRecordBody);
    expect(codeOf(() => prepareRecordBody(state(ids(REMEMBERED_SETTLEMENTS + 1))))).toBe('VALIDATION_FAILED');
  });

  test('state.resume parses its request id and decisions, and a request id over 256 characters or an unknown decision is refused on both paths', () => {
    const state = (resume: Record<string, unknown>): Record<string, unknown> => ({ kind: 'state', state: { sessionState: {}, retainedFromSeq: 1, resume }, pin: 'none' });
    const decided = { requestId: 'req-r', decisions: [{ actionId: 't1', kind: 'edit', input: { to: 'alice' } }, { actionId: 't2', kind: 'respond', text: 'by hand' }] };

    expect(prepareRecordBody(state(decided))).toEqual(state(decided) as SessionRecordBody);
    expect(parseSessionRecord({ ...envelope, ...state(decided) })).toEqual({ ...envelope, ...state(decided) } as SessionRecord);
    expect(prepareRecordBody(state({}))).toEqual(state({}) as SessionRecordBody);

    for (const refused of [{ requestId: 'x'.repeat(257) }, { decisions: [{ actionId: 't1', kind: 'maybe' }] }, { decisions: [{ actionId: 't1', kind: 'allow', input: {} }] }]) {
      expect(codeOf(() => prepareRecordBody(state(refused)))).toBe('VALIDATION_FAILED');
      expect(codeOf(() => parseSessionRecord({ ...envelope, ...state(refused) }))).toBe('VALIDATION_FAILED');
    }
  });

  test('a settled record whose structured is not JSON is refused at the write boundary, and a JSON one round-trips', () => {
    const withStructured = (structured: unknown): unknown => ({ ...settled, result: { ...result, structured } });

    expect(codeOf(() => prepareRecordBody(withStructured(new Map([['a', 1]]))))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => prepareRecordBody(withStructured(Number.NaN)))).toBe('VALIDATION_FAILED');
    expect(parseSessionRecord({ ...envelope, ...prepareRecordBody(withStructured({ total: 3, items: ['a'] })) })).toEqual({ ...envelope, ...withStructured({ total: 3, items: ['a'] }) as SessionRecordBody });
  });

  test('a settled result carries the kernel\'s stopReason and the final call\'s detail, and has neither when no call decided', () => {
    const settledWith = (patch: Record<string, unknown>): Record<string, unknown> => ({ ...settled, result: { ...result, ...patch } });
    const { stopReason: _omitted, ...undecided } = result;

    for (const stopReason of ['actions', 'finished', 'partial']) {
      expect(parseSessionRecord({ ...envelope, ...settledWith({ stopReason, detail: { ruleId: 'r1' } }) })).toMatchObject({ result: { stopReason, detail: { ruleId: 'r1' } } });
    }

    expect(parseSessionRecord({ ...envelope, ...settled, result: undecided })).toMatchObject({ result: { outcome: 'success' } });
    expect(codeOf(() => prepareRecordBody(settledWith({ stopReason: 'end_turn' })))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => prepareRecordBody(settledWith({ detail: { fn: 'ok', nested: { n: Number.NaN } } })))).toBe('VALIDATION_FAILED');
  });

  test('a request id over 256 characters is refused on both paths', () => {
    const long = { ...attempt, requestId: 'x'.repeat(257) };

    expect(codeOf(() => prepareRecordBody(long))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => parseSessionRecord({ ...envelope, ...long }))).toBe('VALIDATION_FAILED');
  });

  test('an admitted input is any JSON value and round-trips, and the message shape is refused on both paths', () => {
    const reading = { ...admitted, input: { kind: 'input', input: { a: 1, readings: [95, null] } } };
    const message = { ...admitted, input: { kind: 'message', content: [{ type: 'text', text: 'pay this' }] } };
    const missing = { ...admitted, input: { kind: 'input' } };

    expect(prepareRecordBody(reading)).toEqual(reading as SessionRecordBody);
    expect(parseSessionRecord({ ...envelope, ...reading })).toEqual({ ...envelope, ...reading } as SessionRecord);

    for (const refused of [message, missing]) {
      expect(codeOf(() => prepareRecordBody(refused))).toBe('VALIDATION_FAILED');
      expect(codeOf(() => parseSessionRecord({ ...envelope, ...refused }))).toBe('VALIDATION_FAILED');
    }
  });

  test('a steer admission parses with an input and is refused with a resume, on both paths', () => {
    const steer = { ...admitted, deliver: 'steer' };
    const resumed = { ...steer, input: { kind: 'resume', payload: 'yes' } };

    expect(parseSessionRecord({ ...envelope, ...steer })).toEqual({ ...envelope, ...steer } as SessionRecord);
    expect(codeOf(() => prepareRecordBody(resumed))).toBe('VALIDATION_FAILED');
    expect(codeOf(() => parseSessionRecord({ ...envelope, ...resumed }))).toBe('VALIDATION_FAILED');
  });
});

describe('round trip across a drifted read', () => {
  test('an action an older reader stripped is writable through the append boundary', () => {
    const parsed = readBack({ ...envelope, kind: 'entry', entry: 'decision', op: 'act', actions: [{ ...action, provider: { id: 'fc_1' } }] });

    if (parsed.kind !== 'entry' || parsed.entry !== 'decision') {
      throw new Error('fixture drift');
    }

    // The round-trip asymmetry preserve would create: a tolerated field would be refused here.
    expect(codeOf(() => prepareRecordBody({ kind: 'entry', entry: 'decision', op: 'act', actions: parsed.actions }))).toBe('no-throw');
  });
});

describe('json validation copy-on-write and rejections', () => {
  test('returns clean plain objects and arrays untouched without cloning', () => {
    const nested = { tags: ['a', 'b'], count: 2 };
    const sessionState = { nested, flag: true, empty: null };
    const parsed = parseSessionRecord({
      ...envelope,
      kind: 'state',
      pin: 'none',
      state: { sessionState, retainedFromSeq: 1 },
    });

    if (parsed.kind !== 'state') {
      throw new Error('fixture drift');
    }

    expect(parsed.state.sessionState).toBe(sessionState);
    expect(parsed.state.sessionState.nested).toBe(nested);
    expect((parsed.state.sessionState.nested as typeof nested).tags).toBe(nested.tags);
  });

  test('copies on write when stripping nested __proto__ or normalizing null-prototype objects', () => {
    const cleanSibling = { keep: 1 };
    const dirty = JSON.parse('{"__proto__":{"polluted":true},"ok":2}') as Record<string, unknown>;
    const nullProto = Object.create(null) as Record<string, unknown>;
    nullProto.x = 3;
    const sessionState = { cleanSibling, dirty, arr: [cleanSibling, dirty], nullProto };

    const parsed = parseSessionRecord({
      ...envelope,
      kind: 'state',
      pin: 'none',
      state: { sessionState, retainedFromSeq: 1 },
    });

    if (parsed.kind !== 'state') {
      throw new Error('fixture drift');
    }

    expect(parsed.state.sessionState).not.toBe(sessionState);
    expect(parsed.state.sessionState.cleanSibling).toBe(cleanSibling);
    expect(Object.hasOwn(parsed.state.sessionState.dirty as object, '__proto__')).toBe(false);
    expect(parsed.state.sessionState.dirty).toEqual({ ok: 2 });
    expect(parsed.state.sessionState.arr).toEqual([{ keep: 1 }, { ok: 2 }]);
    expect(Object.getPrototypeOf(parsed.state.sessionState.nullProto)).toBe(Object.prototype);
    expect(parsed.state.sessionState.nullProto).toEqual({ x: 3 });
  });

  test('rejects non-JSON values, non-plain objects, symbol keys, sparse arrays, and cycles', () => {
    const sym = Symbol('k');
    const cycle: Record<string, unknown> = { a: 1 };
    cycle.self = cycle;
    const deepCycle: Record<string, unknown> = {};
    let cur = deepCycle;
    for (let i = 0; i < 40; ++i) {
      const next: Record<string, unknown> = {};
      cur.next = next;
      cur = next;
    }
    cur.loop = deepCycle;

    // eslint-disable-next-line no-sparse-arrays -- sparse array is the fixture under test
    const sparse = [1, , 3];

    const rejected: unknown[] = [
      { fn: () => 1 },
      { d: new Date() },
      { m: new Map() },
      { tagged: { [Symbol.toStringTag]: 'Custom' } },
      { [sym]: 'hidden' },
      { arr: sparse },
      { cycle },
      { deepCycle },
    ];

    for (const sessionState of rejected) {
      expect(accepts({
        ...envelope,
        kind: 'state',
        pin: 'none',
        state: { sessionState, retainedFromSeq: 1 },
      })).toBe(false);
    }
  });

  test('rejects leading zeros on entry id seq segments', () => {
    expect(isEntryId('01')).toBe(false);
    expect(isEntryId('01.0')).toBe(false);
    expect(isEntryId('5.01')).toBe(false);
    expect(codeOf(() => creatingSeqOf('01'))).toBe('VALIDATION_FAILED');
  });

  test('the record validator and the exported jsonObjectSchema agree on every value JSON text can produce', () => {
    const deep = `${'{"a":'.repeat(40)}1${'}'.repeat(40)}`;
    const texts = [
      '{}',
      '{"s":"x","n":-1.5e3,"b":false,"z":null}',
      '{"arr":[1,"two",[3,[4]],{"k":null}],"empty":[]}',
      '{"__proto__":{"polluted":true},"ok":2}',
      '{"constructor":{"prototype":{}}}',
      deep,
      '[1,2]',
      '"text"',
      'null',
      '7',
    ];

    for (const text of texts) {
      const value: unknown = JSON.parse(text);
      const byRecord = accepts({ ...envelope, kind: 'state', pin: 'none', state: { sessionState: value, retainedFromSeq: 1 } });

      expect({ text, accepted: byRecord }).toEqual({ text, accepted: jsonObjectSchema.safeParse(value).success });
    }
  });

  test('exported jsonObjectSchema converts to JSON Schema for executables and structured output', () => {
    const wrapped = z.object({ data: jsonObjectSchema });
    const schema = z.toJSONSchema(wrapped);

    expect(schema).toMatchObject({ type: 'object', properties: { data: { type: 'object' } } });
    expect(wrapped.safeParse({ data: { a: 1, b: ['x', null, true] } }).success).toBe(true);
    expect(wrapped.safeParse({ data: { bad: Number.NaN } }).success).toBe(false);
  });
});
