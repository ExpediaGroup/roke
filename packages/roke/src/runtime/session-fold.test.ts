import { describe, expect, test } from 'bun:test';
import { isRokeError, parseSessionRecord, prepareRecordBody, SESSION_RECORD_VERSION } from '../core/index.js';
import type { JsonObject, JsonValue, ModelPin, ReducedState, SessionRecord, SessionRecordBody, SpineEntry } from '../core/index.js';
import type { Message } from '../chat/index.js';
import { inputBlocks } from '../chat/index.js';
import { messageOf, roleOf } from '../chat/transcript.js';
import { applyRecord, foldSession, foldSessionRecords, intentKey, liveSpine, nextRetentionFloor, pinnedOf, actionExecutionOf } from './session-fold.js';
import type { EntryBody, FoldResult, SessionFold, SessionLogCorruptReason, ActionExecutionState } from './session-fold.js';
import {
  admitted,
  assistantText,
  assistantToolUse,
  attempt,
  halt,
  log,
  logAt,
  messagesBuiltDuring,
  msg,
  result,
  resumeWords,
  settled,
  state,
  steer,
  summary,
  userText,
} from './session-fold.fixtures.js';
import { createSpine } from './spine.js';

type PersistedPause = NonNullable<ReducedState['pause']>;

interface FoldOverrides {
  head?: number;
  retainedFromSeq?: number;
  sessionId?: string;
}

function sessionOf(records: readonly SessionRecord[], overrides: FoldOverrides = {}): SessionFold {
  const head = overrides.head ?? records.reduce((max, r) => Math.max(max, r.seq), 0);

  return foldSession({ records, head, retainedFromSeq: overrides.retainedFromSeq ?? 1, sessionId: overrides.sessionId ?? 's1' });
}

function fold(records: readonly SessionRecord[], overrides: FoldOverrides = {}): FoldResult {
  const head = overrides.head ?? records.reduce((max, r) => Math.max(max, r.seq), 0);
  const folded = foldSessionRecords({ records, head, retainedFromSeq: overrides.retainedFromSeq ?? 1, sessionId: overrides.sessionId ?? 's1' });
  const live = sessionOf(records, overrides);

  // Every spine the fold accepts is a case for classifying its open calls again from the live spine.
  expect(actionExecutionOf(live.spine.final(), live.spine.open, live.intents, live.state?.pause)).toEqual(folded.actionExecution);

  return folded;
}

/**
 * The code and the discriminating `details.reason` together: every corrupt path asserts it, never
 * the message.
 */
function failureOf(run: () => unknown): string {
  try {
    run();
  }
  catch (error) {
    if (!isRokeError(error)) {
      return `not-an-RokeError: ${String(error)}`;
    }
    return `${error.code}/${String(error.details.reason)}`;
  }

  return 'no-throw';
}

function ids(folded: FoldResult): string[] {
  return folded.entries.map((e) => e.id);
}

function kinds(folded: FoldResult): string[] {
  return folded.entries.map((e) => e.kind);
}

// A fixture's answers hold string outputs: each reads as the one-text result a chat model is sent.
function messages(folded: FoldResult): Message[] {
  return folded.entries.map((e) => (e.kind === 'answer'
    ? { role: 'user', content: [{ type: 'tool_result', toolUseId: e.actionId!, status: e.status!, content: [{ type: 'text', text: e.output as string }] }] }
    : { role: roleOf(e), content: e.kind === 'opening' ? [...inputBlocks(e.input!)] : [...messageOf(e)!.content] }));
}

/** A `state` record with the control fields a test sets; the pin is the model's, `'none'` unless given. */
function stateWith(fields: Partial<ReducedState>, pin: ModelPin = 'none'): SessionRecordBody {
  return { kind: 'state', state: { sessionState: {}, retainedFromSeq: 1, ...fields }, pin };
}

type Summary = ReturnType<typeof summary> & { metadata?: JsonObject };

function compact(op: { drop?: string[]; insert?: Array<{ before: string; summaries: Summary[] }> }, reason = 'compaction'): SessionRecordBody {
  return { kind: 'compaction', reason, ...op };
}

function entryBody(body: SessionRecordBody): EntryBody {
  if (body.kind !== 'entry') {
    throw new Error(`a spine stages entries, not ${body.kind}`);
  }

  return body;
}

/** The same records staged through a bare spine, which holds each to the rules a fold reads them by. */
function stage(bodies: readonly SessionRecordBody[]): void {
  const spine = createSpine();

  for (const body of bodies) {
    if (body.kind === 'compaction') {
      spine.compaction(body, 'compaction (test)');
      continue;
    }

    spine.append(entryBody(body));
  }
}

describe('SessionLogCorruptReason', () => {
  test('names all eighteen corruption reasons the fold discriminates on', () => {
    const reasons: readonly SessionLogCorruptReason[] = [
      'records-out-of-order',
      'range-incomplete',
      'record-out-of-range',
      'unknown-entry-id',
      'intent-anchor-invalid',
      'unanswered-mid-spine',
      'duplicate-action-id',
      'orphan-answer',
      'compaction-names-pinned',
      'compaction-splits-exchange',
      'pin-changed',
      'pause-call-mismatch',
      'paused-call-has-intent',
      'pause-without-gated-call',
      'request-admitted-twice',
      'request-attempt-without-admission',
      'request-attempt-out-of-order',
      'request-settled-twice',
    ];

    expect(new Set(reasons).size).toBe(18);
  });
});

describe('spine: entry records', () => {
  test('each entry record appends an entry identified by its seq', () => {
    const folded = fold(log(msg(userText('hi')), msg(assistantText('hello'))));

    expect(ids(folded)).toEqual(['1', '2']);
    expect(kinds(folded)).toEqual(['opening', 'decision']);
    expect(messages(folded)).toEqual([userText('hi'), assistantText('hello')]);
  });

  test('an appended entry\'s seq is its record\'s seq', () => {
    const folded = fold(logAt([[7, msg(userText('hi'))], [8, msg(assistantText('hello'))]]), { retainedFromSeq: 7 });

    expect(folded.entries.map((entry) => entry.seq)).toEqual([7, 8]);
  });

  test('does not mutate the input records', () => {
    const records = log(msg(userText('hi')), msg(assistantToolUse(['t1', 'search'])), result('t1', 'ok'));
    const before = structuredClone(records);

    fold(records);

    expect(records).toEqual(before);
  });

  // The fold never edits a record's fields: a decision holds the record's own actions array, and an
  // answer its record's own output, so nothing is merged into a copy.
  test('a decision holds its record\'s actions as they are, an answer its output and an opening its input', () => {
    const output = { rows: [1, 2] };
    const records = log(msg(userText('go')), msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])), result('t1', 'r1'), { kind: 'entry', entry: 'answer', actionId: 't2', status: 'success', output });
    const folded = fold(records);

    for (const [i, entry] of folded.entries.entries()) {
      const record = records[i]!;

      if (record.kind !== 'entry') {
        throw new Error('fixture drift');
      }

      if (record.entry === 'answer') {
        expect(entry.output).toBe(record.output);
      }
      else if (record.entry === 'opening') {
        expect(entry.input).toBe(record.input);
      }
      else if (record.entry === 'decision') {
        expect(entry.actions).toBe(record.actions!);
      }
    }
    expect(folded.entries[3]!.output).toBe(output);
  });

  test('is synchronous — no model call, no tool call, no I/O', () => {
    expect(fold(log(msg(userText('hi'))))).not.toBeInstanceOf(Promise);
  });
});

describe('spine: one answer per result', () => {
  test('three results are three answer entries, each identified by its own seq', () => {
    const folded = fold(log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'], ['t2', 'b'], ['t3', 'c'])),
      result('t1', 'r1'),
      result('t2', 'r2'),
      result('t3', 'r3'),
    ));

    expect(ids(folded)).toEqual(['1', '2', '3', '4', '5']);
    expect(kinds(folded)).toEqual(['opening', 'decision', 'answer', 'answer', 'answer']);
    expect(folded.entries.slice(2).map((entry) => [entry.actionId, entry.output])).toEqual([
      ['t1', 'r1'],
      ['t2', 'r2'],
      ['t3', 'r3'],
    ]);
  });

  test('results answer in any order, and the final decision is the latest', () => {
    const folded = fold(log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])),
      result('t2', 'r2'),
      result('t1', 'r1'),
      msg(assistantText('done')),
    ));

    expect(folded.entries.slice(2, 4).map((entry) => entry.actionId)).toEqual(['t2', 't1']);
    expect(folded.finalDecision?.id).toBe('5');
    expect(folded.actionExecution).toEqual({ kind: 'idle' });
  });
});

describe('spine: the facts an entry carries', () => {
  const failedOutput = { code: 'UNHANDLED', message: 'boom' };
  const cut = { kind: 'dropped' as const, cap: 'record' as const, bytes: 9, limit: 4 };
  const failed: SessionRecordBody = { kind: 'entry', entry: 'answer', actionId: 't1', status: 'error', output: failedOutput };
  const dropped: SessionRecordBody = { kind: 'entry', entry: 'answer', actionId: 't2', status: 'success', cut };
  const action = { id: 't1', name: 'a', input: { q: 1 } };
  const action2 = { id: 't2', name: 'a', input: { q: 2 } };
  const reading = { sensor: 'boiler', readings: [95, 96] };
  const summarized = { note: 'earlier', k: 1 };
  const records = log(
    msg(userText('go'), 'r1'),
    steer('also this', 'r2'),
    { kind: 'entry', entry: 'decision', op: 'act', actions: [action, action2], body: { model: 'm' } },
    failed,
    dropped,
    { kind: 'entry', entry: 'decision', op: 'finish', structured: { ok: true } },
    resumeWords('keep going', 'r3'),
    compact({ insert: [{ before: '1', summaries: [summary(summarized)] }] }),
    { kind: 'entry', entry: 'opening', requestId: 'r4', input: reading },
  );
  const entries = fold(records).entries;
  // Every field present: the ones another kind owns are undefined.
  const blank = { op: undefined, actions: undefined, text: undefined, structured: undefined, body: undefined, actionId: undefined, status: undefined, output: undefined, cut: undefined, input: undefined, requestId: undefined, steer: undefined, resume: undefined };

  test('an opening carries its requestId and its input; a steer is an opening that says so', () => {
    expect(entries[1]).toEqual({ ...blank, id: '1', seq: 1, kind: 'opening', input: 'go', requestId: 'r1' });
    expect(entries[2]).toEqual({ ...blank, id: '2', seq: 2, kind: 'opening', input: 'also this', requestId: 'r2', steer: true });
    expect(entries[8]).toEqual({ ...blank, id: '9', seq: 9, kind: 'opening', input: reading, requestId: 'r4' });
  });

  test('a decision carries its op, actions and body', () => {
    expect(entries[3]).toEqual({ ...blank, id: '3', seq: 3, kind: 'decision', op: 'act', actions: [action, action2], body: { model: 'm' } });
  });

  test('an answer carries its action id, status, output and cut', () => {
    expect(entries[4]).toEqual({ ...blank, id: '4', seq: 4, kind: 'answer', actionId: 't1', status: 'error', output: failedOutput });
    expect(entries[5]).toEqual({ ...blank, id: '5', seq: 5, kind: 'answer', actionId: 't2', status: 'success', cut });
    expect(Object.isFrozen(entries[5]!.cut)).toBe(true);
  });

  test('a textless finish is a decision with no actions and its structured value', () => {
    expect(entries[6]).toEqual({ ...blank, id: '6', seq: 6, kind: 'decision', op: 'finish', actions: [], structured: { ok: true } });
  });

  test('a finish\'s actions are empty and frozen, the same array for every finish', () => {
    const finishes = fold(log(msg(userText('go')), msg(assistantText('one')), msg(userText('again')), msg(assistantText('two')))).entries.filter((entry) => entry.kind === 'decision');

    expect(finishes[0]!.actions).toEqual([]);
    expect(Object.isFrozen(finishes[0]!.actions)).toBe(true);
    expect(finishes[1]!.actions).toBe(finishes[0]!.actions!);
  });

  test('a resume\'s words are an opening that says so', () => {
    expect(entries[7]).toEqual({ ...blank, id: '7', seq: 7, kind: 'opening', input: 'keep going', requestId: 'r3', resume: true });
  });

  test('a summary carries what its compaction inserted in its body, and its seq is the compaction\'s and its id "<seq>.<i>"', () => {
    expect(entries[0]).toEqual({ ...blank, id: '8.0', seq: 8, kind: 'summary', body: summarized });
    expect(entries[0]!.body).toBe(summarized);
  });

  test('every kind of entry has the same fields, in one order, those another kind owns undefined', () => {
    const FIELDS = ['id', 'seq', 'kind', 'op', 'actions', 'text', 'structured', 'body', 'actionId', 'status', 'output', 'cut', 'input', 'requestId', 'steer', 'resume'] as const satisfies readonly (keyof SpineEntry)[];
    const complete: Exclude<keyof SpineEntry, typeof FIELDS[number]> extends never ? true : false = true;
    const shapes = new Set(entries.map((entry) => Object.keys(entry).join()));

    expect(complete).toBe(true);
    expect([...shapes]).toEqual([FIELDS.join()]);
  });

  test('every kind of entry is frozen as it is folded, with each of its actions, but not an action\'s input, an output or an input', () => {
    const frozen = entries.map((entry) => [entry, ...(entry.actions ?? [])].every(Object.isFrozen));

    expect(frozen).toEqual([true, true, true, true, true, true, true, true, true]);
    expect(Object.isFrozen(action.input)).toBe(false);
    expect(Object.isFrozen(failedOutput)).toBe(false);
    expect(Object.isFrozen(entries[8]!.input)).toBe(false);
    expect(Object.isFrozen(entries[0]!.body)).toBe(false);
  });

  test('folding a log of every kind of entry builds no chat message', async () => {
    expect(await messagesBuiltDuring(() => fold(records))).toBe(0);
  });
});

describe('spine: a summary\'s body is the model\'s', () => {
  test('the fold never reads a summary\'s body', () => {
    let traps = 0;
    // Every trap is looked up on the handler first, so this counts each one the body is put through.
    const handler = new Proxy({}, {
      get(_target, trap: keyof typeof Reflect) {
        ++traps;
        return Reflect[trap];
      },
    });
    const body = new Proxy({}, handler) as JsonValue;

    const folded = fold(log(compact({ insert: [{ before: 'end', summaries: [{ body }] }] })));

    expect(traps).toBe(0);
    expect(folded.entries[0]!.body).toBe(body);
  });

  test('a null body folds as null, on a summary and on a decision', () => {
    const folded = fold(log(
      { kind: 'entry', entry: 'decision', op: 'finish', text: 'ok', body: null },
      compact({ insert: [{ before: '1', summaries: [summary(null)] }] }),
    ));

    expect(folded.entries.map((entry) => [entry.kind, entry.body])).toEqual([['summary', null], ['decision', null]]);
  });

  test('an entry\'s body is a JSON value or nothing', () => {
    const entry = fold(log(msg(userText('go')))).entries[0]!;
    const body: JsonValue | undefined = entry.body;
    const back: SpineEntry['body'] = body;

    expect(back).toBeUndefined();
  });
});

describe('spine: the pinned set', () => {
  const records = (rest: SessionRecordBody[]): SessionRecord[] => log(msg(userText('earlier')), admitted('r'), msg(userText('go'), 'r'), msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])), result('t1', 'r1'), ...rest);

  test('a mid-turn spine pins the open calls\' decision, the final decision, its answers and the opening of a pending request', () => {
    const folded = sessionOf(records([]));

    expect(pinnedOf(folded)).toEqual(new Set(['3', '4', '5']));
    expect(folded.spine.open.get('t2')).toBe('4');
    expect(folded.spine.openings.get('r')).toBe('3');
  });

  test('a finished spine pins only the final decision while its request is settled, and the opening too while it is pending', () => {
    const finished = [result('t2', 'r2'), msg(assistantText('done'))];

    expect(pinnedOf(sessionOf(records(finished)))).toEqual(new Set(['3', '7']));
    expect(pinnedOf(sessionOf(records([...finished, settled('r')])))).toEqual(new Set(['7']));
  });

  test('a live spine pins the pending requests it is given', () => {
    const live = liveSpine();
    live.entry(1, entryBody(msg(userText('go'), 'r')));
    live.entry(2, entryBody(msg(assistantText('ok'))));

    expect(live.pinned(['r'])).toEqual(new Set(['1', '2']));
    expect(live.pinned([])).toEqual(new Set(['2']));
  });
});

describe('spine: compaction', () => {
  test('drop removes entries by id', () => {
    const folded = fold(log(
      msg(userText('a')),
      msg(userText('b')),
      compact({ drop: ['1'] }),
    ));

    expect(ids(folded)).toEqual(['2']);
  });

  test('insert creates summary entries "<seq>.<i>" before the named anchor, each at the compaction\'s seq', () => {
    const folded = fold(log(
      msg(userText('survivor')),
      compact({ insert: [{ before: '1', summaries: [summary('s0'), summary('s1')] }] }),
    ));

    expect(ids(folded)).toEqual(['2.0', '2.1', '1']);
    expect(folded.entries.map((entry) => [entry.kind, entry.body ?? entry.input, entry.seq])).toEqual([['summary', 's0', 2], ['summary', 's1', 2], ['opening', 'survivor', 1]]);
  });

  test('insert before "end" is legal only once nothing is left: dropping everything first', () => {
    const folded = fold(log(
      msg(userText('a')),
      msg(userText('b')),
      compact({ drop: ['1', '2'], insert: [{ before: 'end', summaries: [summary('z')] }] }),
    ));

    expect(ids(folded)).toEqual(['3.0']);
  });

  test('insert before "end" on a spine that holds entries is refused, read and staged', () => {
    const bodies = [msg(userText('a')), compact({ insert: [{ before: 'end', summaries: [summary('z')] }] })];

    expect(failureOf(() => fold(log(...bodies)))).toBe('SESSION_LOG_CORRUPT/unknown-entry-id');
    expect(failureOf(() => stage(bodies))).toBe('SESSION_LOG_CORRUPT/unknown-entry-id');
  });

  test('applies drop, then insert within one record', () => {
    const folded = fold(log(
      msg(userText('a')),
      msg(userText('b')),
      msg(userText('c')),
      compact({ drop: ['2'], insert: [{ before: '3', summaries: [summary('summary')] }] }),
    ));

    expect(ids(folded)).toEqual(['1', '4.0', '3']);
  });

  test('an insert anchored on an id the same record drops is refused', () => {
    const records = log(msg(userText('a')), compact({ drop: ['1'], insert: [{ before: '1', summaries: [summary('s')] }] }));

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/unknown-entry-id');
  });
});

// A closed exchange, then a finished turn whose decision is final.
const exchanged: SessionRecordBody[] = [msg(userText('go')), msg(assistantToolUse(['t1', 'a'])), result('t1', 'r'), msg(assistantText('ok'))];

describe('spine: the compaction record\'s per-record rules', () => {
  // The same refusal, the same reason, whether a fold reads the record or a spine stages it.
  const refusals: Array<[string, SessionLogCorruptReason, SessionRecordBody[]]> = [
    ['a decision after an open call', 'unanswered-mid-spine', [msg(userText('go')), msg(assistantToolUse(['t1', 'a'])), msg(assistantText('too soon'))]],
    ['an opening after an open call', 'unanswered-mid-spine', [msg(userText('go')), msg(assistantToolUse(['t1', 'a'])), msg(userText('hello?'))]],
    ['a steer after an open call', 'unanswered-mid-spine', [msg(userText('go')), msg(assistantToolUse(['t1', 'a'])), steer('hello?', 'r')]],
    ['an opening between two results', 'unanswered-mid-spine', [msg(userText('go')), msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])), result('t1', 'r'), msg(userText('steer'))]],
    ['an id already live', 'duplicate-action-id', [msg(userText('go')), msg(assistantToolUse(['t1', 'a'])), result('t1', 'r'), msg(assistantToolUse(['t1', 'a']))]],
    ['an id twice in one decision', 'duplicate-action-id', [msg(userText('go')), msg(assistantToolUse(['t1', 'a'], ['t1', 'b']))]],
    ['an answer with no open call', 'orphan-answer', [msg(userText('go')), result('t1', 'r')]],
    ['a second answer to the same call', 'orphan-answer', [msg(userText('go')), msg(assistantToolUse(['t1', 'a'])), result('t1', 'r'), result('t1', 'again')]],
    ['an answer to a call of an earlier decision', 'orphan-answer', [msg(userText('go')), msg(assistantToolUse(['t1', 'a'])), result('t1', 'r'), msg(assistantToolUse(['t2', 'b'])), result('t1', 'again')]],
    ['dropping the final decision', 'compaction-names-pinned', [msg(userText('go')), msg(assistantText('ok')), compact({ drop: ['2'] })]],
    ['dropping an answer of the final decision', 'compaction-names-pinned', [msg(userText('go')), msg(assistantToolUse(['t1', 'a'])), result('t1', 'r'), compact({ drop: ['3'] })]],
    ['dropping the decision of an open call', 'compaction-names-pinned', [msg(userText('go')), msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])), result('t1', 'r'), compact({ drop: ['2'] })]],
    ['dropping a decision and keeping its answer', 'compaction-splits-exchange', [...exchanged, compact({ drop: ['2'] })]],
    ['dropping an answer and keeping its decision', 'compaction-splits-exchange', [...exchanged, compact({ drop: ['3'] })]],
    ['dropping one answer of two', 'compaction-splits-exchange', [msg(userText('go')), msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])), result('t1', 'r'), result('t2', 'r'), msg(assistantText('ok')), compact({ drop: ['2', '3'] })]],
  ];

  for (const [name, reason, bodies] of refusals) {
    test(`${name} is ${reason}, read and staged`, () => {
      expect(failureOf(() => fold(log(...bodies)))).toBe(`SESSION_LOG_CORRUPT/${reason}`);
      expect(failureOf(() => stage(bodies))).toBe(`SESSION_LOG_CORRUPT/${reason}`);
    });
  }

  test('a refusal names the entry or the calls it refused', () => {
    try {
      fold(log(msg(userText('go')), msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])), msg(assistantText('too soon'))));
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.details).toMatchObject({ reason: 'unanswered-mid-spine', id: '3', unanswered: ['t1', 't2'] });
    }
  });

  test('dropping a closed exchange whole, its decision and its answer, is legal, read and staged', () => {
    const bodies = [...exchanged, compact({ drop: ['1', '2', '3'] })];

    expect(ids(fold(log(...bodies)))).toEqual(['4']);
    expect(failureOf(() => stage(bodies))).toBe('no-throw');
  });

  test('an id a compaction dropped may be reused, read and staged', () => {
    const bodies = [msg(userText('go')), msg(assistantToolUse(['t1', 'a'])), result('t1', 'r'), msg(assistantText('ok')), compact({ drop: ['2', '3'] }), msg(assistantToolUse(['t1', 'a']))];

    expect(ids(fold(log(...bodies)))).toEqual(['1', '4', '6']);
    expect(failureOf(() => stage(bodies))).toBe('no-throw');
  });

  test('the opening of a pending request is pinned, and that of a settled request may be dropped', () => {
    const opened = [admitted('r'), msg(userText('go'), 'r'), msg(assistantText('ok'))];

    expect(failureOf(() => fold(log(...opened, compact({ drop: ['2'] }))))).toBe('SESSION_LOG_CORRUPT/compaction-names-pinned');
    expect(ids(fold(log(...opened, settled('r'), compact({ drop: ['2'] }))))).toEqual(['3']);
  });

  test('a live spine refuses to drop the opening of a request it is told is pending', () => {
    const live = liveSpine();
    live.entry(1, entryBody(msg(userText('go'), 'r')));
    live.entry(2, entryBody(msg(assistantText('ok'))));

    expect(failureOf(() => live.compaction([{ drop: ['1'] }], 3, 1, live.pinned(['r'])))).toBe('SESSION_LOG_CORRUPT/compaction-names-pinned');
    expect(live.entries.map((entry) => entry.id)).toEqual(['1', '2']);

    live.compaction([{ drop: ['1'] }], 3, 1, live.pinned([]));

    expect(live.entries.map((entry) => entry.id)).toEqual(['2']);
    expect(live.openings.size).toBe(0);
  });
});

describe('compaction: multi-group insert', () => {
  test('two groups in one record mint ids in list order, each anchored on a different live entry', () => {
    const folded = fold(log(
      msg(userText('a')),
      msg(userText('b')),
      compact({
        insert: [
          { before: '1', summaries: [summary('x')] },
          { before: '2', summaries: [summary('y'), summary('z')] },
        ],
      }),
    ));

    expect(ids(folded)).toEqual(['3.0', '1', '3.1', '3.2', '2']);
  });

  test('a later group anchored on an id the first group just minted resolves against the current spine', () => {
    const folded = fold(log(
      msg(userText('a')),
      compact({
        insert: [
          { before: '1', summaries: [summary('x')] },
          { before: '2.0', summaries: [summary('y')] },
        ],
      }),
    ));

    expect(ids(folded)).toEqual(['2.1', '2.0', '1']);
  });

  test('a later group anchored on "end" is refused: the first group left the spine holding entries', () => {
    const records = log(
      msg(userText('a')),
      compact({
        insert: [
          { before: '1', summaries: [summary('x')] },
          { before: 'end', summaries: [summary('y')] },
        ],
      }),
    );

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/unknown-entry-id');
  });
});

describe('spine: the known-pruned-reference rule', () => {
  test('a drop naming an id below the floor is ignored', () => {
    const records = logAt([
      [40, msg(userText('live'))],
      [41, compact({ drop: ['12'] })],
    ]);

    expect(ids(fold(records, { retainedFromSeq: 40 }))).toEqual(['40']);
  });

  test('a drop naming a live-but-unknown id is a structural error', () => {
    const records = logAt([
      [40, msg(userText('live'))],
      [41, compact({ drop: ['44'] })],
    ]);

    expect(failureOf(() => fold(records, { retainedFromSeq: 40 }))).toBe('SESSION_LOG_CORRUPT/unknown-entry-id');
  });

  // The anchor stood before every entry the read holds, which were all created after it.
  test('an insert anchored below the floor puts its summaries at the head of the spine', () => {
    const records = logAt([
      [40, msg(userText('live'))],
      [41, compact({ insert: [{ before: '12', summaries: [summary('summary')] }] })],
    ]);

    expect(ids(fold(records, { retainedFromSeq: 40 }))).toEqual(['41.0', '40']);
  });

  test('summaries placed at the head keep their anchors\' order: by the anchor\'s seq, then as written', () => {
    const records = logAt([
      [40, msg(userText('live'))],
      [41, compact({ insert: [{ before: '12', summaries: [summary('first')] }] })],
      [42, compact({ insert: [{ before: '20', summaries: [summary('second')] }] })],
      [43, compact({ insert: [{ before: '41.0', summaries: [summary('before first')] }] })],
      [44, compact({ insert: [{ before: '12', summaries: [summary('third')] }] })],
    ]);

    expect(ids(fold(records, { retainedFromSeq: 40, head: 44 }))).toEqual(['43.0', '41.0', '44.0', '42.0', '40']);
  });

  test('an insert naming a live-but-unknown id is a structural error', () => {
    const records = logAt([
      [40, msg(userText('live'))],
      [41, compact({ insert: [{ before: '44', summaries: [summary('s')] }] })],
    ]);

    expect(failureOf(() => fold(records, { retainedFromSeq: 40 }))).toBe('SESSION_LOG_CORRUPT/unknown-entry-id');
  });
});

describe('input validation', () => {
  test('rejects records out of seq order', () => {
    // A descent after a valid contiguous prefix — the only shape where ordering fails without
    // contiguity failing first, now that the range must be complete.
    const records = logAt([[1, msg(userText('a'))], [2, msg(userText('b'))], [1, msg(userText('dup'))]]);

    expect(failureOf(() => fold(records, { retainedFromSeq: 1, head: 2 }))).toBe('SESSION_LOG_CORRUPT/records-out-of-order');
  });

  test('rejects a record above head', () => {
    expect(failureOf(() => fold(log(msg(userText('a'))), { head: 0 }))).toBe('SESSION_LOG_CORRUPT/record-out-of-range');
  });

  // Ordering is not contiguity. The input is records over [retainedFromSeq, head] and `seq` is
  // contiguous, so a gap means the read lost records — and folding it anyway returns a partial
  // spine that is silently wrong in a different way per missing kind: a lost `state` loses control
  // state, a lost `compaction` resurrects dropped content, a lost answer reclassifies an
  // already-run tool as safe to run again.
  test('rejects an internal gap rather than folding a partial spine', () => {
    const records = logAt([[1, msg(userText('a'))], [3, msg(userText('c'))]]);

    expect(failureOf(() => fold(records, { retainedFromSeq: 1, head: 3 }))).toBe('SESSION_LOG_CORRUPT/range-incomplete');
  });

  test('rejects a trailing gap — the range must reach head', () => {
    const records = logAt([[1, msg(userText('a'))], [2, msg(userText('b'))]]);

    expect(failureOf(() => fold(records, { retainedFromSeq: 1, head: 5 }))).toBe('SESSION_LOG_CORRUPT/range-incomplete');
  });

  test('rejects a leading gap — the range must start at the floor', () => {
    const records = logAt([[2, msg(userText('b'))], [3, msg(userText('c'))]]);

    expect(failureOf(() => fold(records, { retainedFromSeq: 1, head: 3 }))).toBe('SESSION_LOG_CORRUPT/range-incomplete');
  });

  test('accepts a complete contiguous range', () => {
    const records = logAt([[7, msg(userText('a'))], [8, msg(userText('b'))], [9, msg(userText('c'))]]);

    expect(ids(fold(records, { retainedFromSeq: 7, head: 9 }))).toEqual(['7', '8', '9']);
  });

  test('an empty range is complete when head is below the floor', () => {
    expect(fold([], { head: 900, retainedFromSeq: 901 }).retainedFromSeq).toBe(901);
    expect(fold([], { head: 0, retainedFromSeq: 1 }).retainedFromSeq).toBe(1);
  });

  // §5.4 permits an empty range only at head === retainedFromSeq - 1 — nothing new since the last
  // fold. A head further below the floor is a degenerate range that lost records too, and must
  // not move the floor backwards.
  test('rejects a degenerate empty range that does not start at the floor', () => {
    expect(failureOf(() => fold([], { head: 3, retainedFromSeq: 10 }))).toBe('SESSION_LOG_CORRUPT/range-incomplete');
  });

  // The generic message ("records X..head are missing") describes an impossible range when head
  // is below the floor (X > head), sending a reader hunting for records that were never lost — the
  // actual fault is a caller passing a head under retainedFromSeq. Same reason code, distinct text.
  test('names the retention floor, not a bogus missing-records range, when head is below it', () => {
    try {
      fold([], { head: 3, retainedFromSeq: 10 });
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.message).toContain('head 3 is below the retention floor 10');
    }
  });

  test('rejects a record below the floor the read claimed to start from', () => {
    expect(failureOf(() => fold(log(msg(userText('a'))), { retainedFromSeq: 5, head: 5 }))).toBe('SESSION_LOG_CORRUPT/record-out-of-range');
  });
});

describe('retention floor', () => {
  test('is the minimum seq over live entries', () => {
    const records = logAt([
      [10, msg(userText('a'))],
      [11, msg(userText('b'))],
      [12, compact({ drop: ['10'] })],
    ]);

    expect(fold(records, { retainedFromSeq: 10 }).retainedFromSeq).toBe(11);
  });

  test('is head + 1 when the spine is empty', () => {
    expect(fold([], { head: 900, retainedFromSeq: 901 }).retainedFromSeq).toBe(901);
    expect(fold([], { head: 0, retainedFromSeq: 1 }).retainedFromSeq).toBe(1);
  });

  // An entry's seq, not its id, is the floor's: an inserted summary's id is "<seq>.<i>", and the
  // floor must read the seq the compaction was written at.
  test('after a compaction the floor is the oldest survivor\'s seq, below the compaction\'s own', () => {
    const records = logAt([
      [10, msg(userText('old'))],
      [11, msg(userText('survivor'))],
      [12, compact({ drop: ['10'], insert: [{ before: '11', summaries: [summary('sum')] }] })],
    ]);

    const folded = fold(records, { retainedFromSeq: 10 });

    expect(folded.retainedFromSeq).toBe(11);
    expect(folded.retainedFromSeq).toBeLessThan(12);
  });

  test('a summary alone puts the floor at its compaction\'s seq', () => {
    const records = logAt([
      [10, msg(userText('old'))],
      [11, compact({ drop: ['10'], insert: [{ before: 'end', summaries: [summary('sum')] }] })],
    ]);

    expect(fold(records, { retainedFromSeq: 10 }).retainedFromSeq).toBe(11);
  });

  // The resident cursor folds on from where it loaded; a store that kept the records below a floor must fold to what one that pruned them does.
  test('a state that raises the floor folds to what a fold from that floor gives: no result, intent, resume claim or foreign admission below it', () => {
    const compacted = logAt([
      [10, msg(userText('again'))],
      [11, msg(assistantText('ok again'))],
      [12, compact({ drop: ['2', '3', '5', '6'], insert: [{ before: '10', summaries: [summary('summary'), summary('noted')] }] })],
      [13, state({ retainedFromSeq: 10, settledRequests: ['a'] })],
    ]);
    const records = [
      ...log(
        admitted('a'),
        msg(userText('go')),
        msg(assistantToolUse(['tu-1', 'a'])),
        { kind: 'action-intent', anchor: '3', actionIds: ['tu-1'] },
        result('tu-1', 'r'),
        msg(assistantText('ok')),
        settled('a'),
        stateWith({ resume: { requestId: 'a' } }),
        admitted('x', 'x', 'parent'),
      ),
      ...compacted,
    ];
    const kept = fold(records, { retainedFromSeq: 1 });
    const pruned = fold(compacted, { retainedFromSeq: 10 });

    expect(kept.requests.settled.get('a')).toEqual({ requestId: 'a' });
    expect(kept.intents).toEqual(new Set());
    expect(kept.resumed).toBeUndefined();
    expect(foldSession({ records, head: 13, retainedFromSeq: 1, sessionId: 's1' }).requests.foreign).toEqual(new Map());
    expect(ids(kept)).toEqual(['12.0', '12.1', '10', '11']);
    expect([kept.entries, kept.requests, kept.intents, kept.resumed, kept.retainedFromSeq]).toEqual([pruned.entries, pruned.requests, pruned.intents, pruned.resumed, pruned.retainedFromSeq]);
  });

  test('an intent anchored at the entry the floor rises to is kept, as a fold from that floor has it', () => {
    const records = logAt([
      [1, msg(userText('go'))],
      [2, msg(assistantToolUse(['tu-1', 'echo']))],
      [3, { kind: 'action-intent', anchor: '2', actionIds: ['tu-1'] }],
      [4, compact({ drop: ['1'] })],
      [5, state({ retainedFromSeq: 2 })],
    ]);
    const kept = fold(records, { retainedFromSeq: 1 });
    const pruned = fold(records.filter((record) => record.seq >= 2), { retainedFromSeq: 2 });

    expect(pruned.intents).toEqual(new Set([intentKey('2', 'tu-1')]));
    expect(kept.intents).toEqual(pruned.intents);
  });

  test('pruning below the floor and re-folding yields the identical spine', () => {
    const records = logAt([
      [10, msg(userText('old'))],
      [11, msg(userText('survivor'))],
      [12, compact({ drop: ['10'], insert: [{ before: '11', summaries: [summary('sum')] }] })],
    ]);

    const first = fold(records, { retainedFromSeq: 10, head: 12 });
    const pruned = records.filter((r) => r.seq >= first.retainedFromSeq);
    const second = foldSessionRecords({ records: pruned, head: 12, retainedFromSeq: first.retainedFromSeq, sessionId: 's1' });

    expect(second.entries).toEqual(first.entries);
    expect(second.retainedFromSeq).toBe(first.retainedFromSeq);
  });

  // The load-bearing property: prune at the floor, re-fold, get the same spine. Run over random
  // sequences it also measures how reachable the D1 hole is.
  test('prune-and-refold is stable over random operation sequences', () => {
    // xorshift32, not an LCG: `seed * 1103515245` exceeds 2^53, so float rounding destroyed the
    // low bits and `seed % 4` only ever returned 0 or 1. The distribution assertion below is what
    // stops a generator that cannot emit every operation going unnoticed.
    let seed = 0x9e3779b9;
    const rand = (n: number): number => {
      seed ^= seed << 13;
      seed ^= seed >>> 17;
      seed ^= seed << 5;
      seed |= 0;
      return Math.abs(seed) % n;
    };
    const drawn = [0, 0, 0, 0, 0];
    const record = (seq: number, body: SessionRecordBody): SessionRecord => ({ v: SESSION_RECORD_VERSION, seq, epoch: 1, at: seq, ...body });

    let prunedAnchors = 0;
    let stable = 0;
    let reordered = 0;
    const byId = (a: { id: string }, b: { id: string }) => a.id.localeCompare(b.id);

    for (let trial = 0; trial < 1000; trial += 1) {
      const records: SessionRecord[] = [];
      const liveIds: string[] = [];

      let seq = 1;

      while (seq <= 12) {
        // A tool exchange costs 3 seqs (one call, two answers), so it is only offered with room
        // left to answer both calls within the trial's fixed 12-seq budget.
        const canExchange = 12 - seq + 1 >= 3;
        const choice = liveIds.length > 0 ? rand(canExchange ? 5 : 4) : 0;
        drawn[choice] = (drawn[choice] ?? 0) + 1;

        if (choice === 0) {
          records.push(record(seq, msg(userText(`m${seq}`))));
          liveIds.push(String(seq));
          seq += 1;
          continue;
        }

        if (choice === 4) {
          // A two-call exchange answered back to back, one answer entry per result. Kept out of
          // `liveIds`: the final decision and its answers are pinned, so a compaction may not name them.
          const callA = `t${seq}a`;
          const callB = `t${seq}b`;
          records.push(record(seq, msg(assistantToolUse([callA, 'tool'], [callB, 'tool']))));
          records.push(record(seq + 1, result(callA, `r${seq}a`)));
          records.push(record(seq + 2, result(callB, `r${seq}b`)));
          seq += 3;
          continue;
        }

        const target = liveIds[rand(liveIds.length)]!;

        if (choice === 1) {
          records.push(record(seq, compact({ drop: [target] })));
          liveIds.splice(liveIds.indexOf(target), 1);
          seq += 1;
          continue;
        }

        const others = liveIds.filter((id) => id !== target);

        // Replaces one entry with a summary placed before another: a drop and an insert in one record.
        if (choice === 3 && others.length > 0) {
          const anchor = others[rand(others.length)]!;
          records.push(record(seq, compact({ drop: [target], insert: [{ before: anchor, summaries: [summary(`i${seq}`)] }] })));
          liveIds.splice(liveIds.indexOf(target), 1);
          liveIds.splice(liveIds.indexOf(anchor), 0, `${seq}.0`);
          seq += 1;
          continue;
        }

        records.push(record(seq, compact({ insert: [{ before: target, summaries: [summary(`i${seq}`)] }] })));
        liveIds.splice(liveIds.indexOf(target), 0, `${seq}.0`);
        seq += 1;
      }

      const first = foldSessionRecords({ records, head: 12, retainedFromSeq: 1, sessionId: 's1' });
      const minSeq = first.entries.reduce((min, entry) => Math.min(min, entry.seq), Number.POSITIVE_INFINITY);

      expect(first.retainedFromSeq).toBe(first.entries.length === 0 ? 13 : minSeq);

      const pruned = records.filter((r) => r.seq >= first.retainedFromSeq);
      const prunedAnchorsOf = pruned.flatMap((r) => (r.kind === 'compaction' ? (r.insert ?? []).flatMap((group) => (group.before !== 'end' && Number(group.before.split('.')[0]) < first.retainedFromSeq ? [group.before] : [])) : []));
      const second = foldSessionRecords({ records: pruned, head: 12, retainedFromSeq: first.retainedFromSeq, sessionId: 's1' });

      prunedAnchors += prunedAnchorsOf.length > 0 ? 1 : 0;

      // A summary used as an anchor and pruned is ordered by its compaction's seq, the one place a
      // re-fold may order summaries at the head differently; the entries are the same either way.
      if (prunedAnchorsOf.some((id) => id.includes('.'))) {
        expect([...second.entries].sort(byId)).toEqual([...first.entries].sort(byId));
        reordered += JSON.stringify(second.entries) === JSON.stringify(first.entries) ? 0 : 1;
        continue;
      }

      expect(second.entries).toEqual(first.entries);
      stable += 1;
    }

    expect(stable + reordered).toBeGreaterThan(900);
    // Non-degenerate: every operation kind actually occurred. Without this the property can go
    // green while exercising none of the operations the round trip is about.
    expect(drawn.every((n) => n > 100)).toBe(true);
    // And a re-fold from the floor meets an insert whose anchor the prune removed, by construction.
    expect(prunedAnchors).toBeGreaterThan(0);
  });

  // Compaction A anchors its summary on entry "11"; a later compaction drops "11". The summary
  // stays live, so the floor rises to the summary's own seq, past the anchor, and a re-fold from
  // that floor meets an insert whose anchor is known-pruned.
  test('an insert anchor pruned while its summary is live re-folds to the same spine', () => {
    const records = logAt([
      [10, msg(userText('turn 1'))],
      [11, msg(userText('anchor'))],
      [12, compact({ drop: ['10'], insert: [{ before: '11', summaries: [summary('summaryA')] }] })],
      [13, msg(userText('later'))],
      [14, compact({ drop: ['11'] })],
    ]);

    const first = fold(records, { retainedFromSeq: 10, head: 14 });

    expect(ids(first)).toEqual(['12.0', '13']);
    expect(first.retainedFromSeq).toBe(12);

    const pruned = records.filter((r) => r.seq >= first.retainedFromSeq);

    expect(ids(foldSessionRecords({ records: pruned, head: 14, retainedFromSeq: 12, sessionId: 's1' }))).toEqual(['12.0', '13']);
  });
});

describe('metadata policy (R22)', () => {
  test('a summary\'s body survives verbatim on the entry', () => {
    const folded = fold(log(compact({ insert: [{ before: 'end', summaries: [summary({ text: 'synopsis', compactionSummary: true })] }] })));

    expect(folded.entries[0]!.body).toEqual({ text: 'synopsis', compactionSummary: true });
  });

  test('a decision\'s body survives verbatim on the entry', () => {
    const tagged: SessionRecordBody = { kind: 'entry', entry: 'decision', op: 'finish', text: 'hi', body: { tenant: 'acme', attempt: 2 } };
    const folded = fold(log(tagged));

    expect(folded.entries[0]!.body).toEqual({ tenant: 'acme', attempt: 2 });
  });
});

describe('control state', () => {
  test('is the latest state record — no fold, no watermark', () => {
    const folded = fold(log(
      stateWith({ sessionState: { step: 1 } }),
      msg(userText('hi')),
      stateWith({ sessionState: { step: 2 } }),
    ));

    expect(folded.state?.sessionState).toEqual({ step: 2 });
  });

  test('is undefined when no state record was retained, leaving defaults to the loop', () => {
    expect(fold(log(msg(userText('hi')))).state).toBeUndefined();
  });

  test('carries pause and tokenUsage through unchanged', () => {
    const pause: PersistedPause = {
      reason: 'immediate',
      timestamp: 5,
      calls: [{ actionId: 't1', actionName: 'refund', actionInput: { amount: 1 } }],
      terminationMessage: 'approval required',
    };
    const folded = fold(log(
      msg(userText('refund me')),
      msg({ role: 'assistant', content: [{ type: 'tool_use', name: 'refund', toolUseId: 't1', input: { amount: 1 } }] }),
      stateWith({ pause }),
    ));

    expect(folded.state?.pause).toEqual(pause);
  });

  describe('the resume claim', () => {
    const pause: PersistedPause = { reason: 'immediate', timestamp: 5, calls: [{ actionId: 't1', actionName: 'refund', actionInput: {} }], terminationMessage: 'approval required' };

    test('a state with resume folds to the claim with the record\'s own seq', () => {
      const folded = fold(log(
        msg(userText('hi')),
        stateWith({ resume: { requestId: 'req-r' } }),
      ));

      expect(folded.resumed).toEqual({ requestId: 'req-r', seq: 2, decisions: [] });
    });

    test('no claim is undefined', () => {
      expect(fold(log(msg(userText('hi')), state())).resumed).toBeUndefined();
    });

    test('a later state without it, a pause included, leaves the claim as it was', () => {
      const folded = fold(log(
        msg(userText('hi')),
        msg({ role: 'assistant', content: [{ type: 'tool_use', name: 'refund', toolUseId: 't1', input: {} }] }),
        stateWith({ resume: { requestId: 'req-r' } }),
        stateWith({}),
        stateWith({ pause }),
      ));

      expect(folded.resumed).toEqual({ requestId: 'req-r', seq: 3, decisions: [] });
    });

    test('an untagged claim is a claim: it folds with no request id and replaces an older tagged one', () => {
      const folded = fold(log(
        msg(userText('hi')),
        stateWith({ resume: { requestId: 'req-r' } }),
        stateWith({ resume: {} }),
      ));

      expect(folded.resumed).toEqual({ seq: 3, decisions: [] });
      expect(folded.resumed?.requestId).toBeUndefined();
    });

    test('a claim\'s decisions fold with it, for calls the final decision holds open', () => {
      const decisions = [{ actionId: 't1', kind: 'edit' as const, input: { to: 'alice' } }, { actionId: 't2', kind: 'allow' as const }];
      const folded = fold(log(
        msg(userText('hi')),
        msg(assistantToolUse(['t1', 'send'], ['t2', 'send'])),
        stateWith({ resume: { requestId: 'req-r', decisions } }),
      ));

      expect(folded.resumed).toEqual({ requestId: 'req-r', seq: 3, decisions });
    });

    test('a decision for a call the final decision does not hold open, or one decided twice, is resume-decision-unowned', () => {
      const claim = (...decisions: Array<{ actionId: string; kind: 'allow' }>): SessionRecordBody => stateWith({ resume: { decisions } });
      const spine = [msg(userText('hi')), msg(assistantToolUse(['t1', 'send'])), result('t1', 'r'), msg(assistantToolUse(['t2', 'send']))];

      expect(failureOf(() => fold(log(...spine, claim({ actionId: 'nope', kind: 'allow' }))))).toBe('SESSION_LOG_CORRUPT/resume-decision-unowned');
      expect(failureOf(() => fold(log(...spine, claim({ actionId: 't1', kind: 'allow' }))))).toBe('SESSION_LOG_CORRUPT/resume-decision-unowned');
      expect(failureOf(() => fold(log(...spine, claim({ actionId: 't2', kind: 'allow' }, { actionId: 't2', kind: 'allow' }))))).toBe('SESSION_LOG_CORRUPT/resume-decision-unowned');
      expect(failureOf(() => fold(log(msg(userText('hi')), claim({ actionId: 't2', kind: 'allow' }))))).toBe('SESSION_LOG_CORRUPT/resume-decision-unowned');
    });

    test('a later claim replaces it', () => {
      const folded = fold(log(
        msg(userText('hi')),
        stateWith({ resume: { requestId: 'req-r' } }),
        stateWith({ resume: { requestId: 'req-r2' } }),
      ));

      expect(folded.resumed).toEqual({ requestId: 'req-r2', seq: 3, decisions: [] });
    });
  });
});

describe('the model pin', () => {
  const modelA: ModelPin = { id: 'roke.chat', version: 1 };

  test('is the latest state record\'s, undefined with none', () => {
    expect(fold(log(msg(userText('hi')))).pin).toBeUndefined();
    expect(fold(log(state({}, modelA), state({}, modelA))).pin).toEqual(modelA);
    expect(fold(log(state(), state())).pin).toBe('none');
  });

  test('two state records with different pins are pin-changed, whichever way they differ', () => {
    const pins: Array<[ModelPin, ModelPin]> = [['none', modelA], [modelA, 'none'], [modelA, { id: 'roke.chat', version: 2 }], [modelA, { id: 'other', version: 1 }]];

    for (const [first, second] of pins) {
      expect([first, second, failureOf(() => fold(log(state({}, first), msg(userText('hi')), state({}, second))))]).toEqual([first, second, 'SESSION_LOG_CORRUPT/pin-changed']);
    }
  });
});

describe('tool execution state (§5.3)', () => {
  const gatedPause: PersistedPause = {
    reason: 'immediate',
    timestamp: 5,
    calls: [{ actionId: 't2', actionName: 'refund', actionInput: {} }],
    terminationMessage: 'approval required',
  };
  const deferPause: PersistedPause = { reason: 'defer', timestamp: 5, actionId: 't2', actionName: 'refund', actionInput: {}, terminationMessage: 'approval required' };

  test('nothing outstanding when every tool_use has a result', () => {
    const folded = fold(log(msg(userText('go')), msg(assistantToolUse(['t1', 'a'])), result('t1', 'r'), state()));

    expect(folded.actionExecution).toEqual({ kind: 'idle' });
  });

  test('nothing outstanding when the final decision has no tool_use', () => {
    const folded = fold(log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'])),
      result('t1', 'r'),
      msg(assistantText('done')),
      state(),
    ));

    expect(folded.actionExecution).toEqual({ kind: 'idle' });
  });

  test('no intent covering an unsatisfied call means it never started — run once', () => {
    const folded = fold(log(msg(userText('go')), msg(assistantToolUse(['t1', 'a'])), state()));

    expect(folded.actionExecution).toEqual({ kind: 'outstanding', neverStarted: ['t1'], outcomeUnknown: [] });
  });

  test('an intent covering an unsatisfied call means the outcome is unknown', () => {
    const folded = fold(log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'])),
      { kind: 'action-intent', anchor: '2', actionIds: ['t1'] },
      state(),
    ));

    expect(folded.actionExecution).toEqual({ kind: 'outstanding', neverStarted: [], outcomeUnknown: ['t1'] });
  });

  test('actionExecutionOf classifies the final decision, its open calls and the intents the fold reported exactly as the fold did', () => {
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])),
      { kind: 'action-intent', anchor: '2', actionIds: ['t1'] },
      state(),
    );
    const folded = fold(records);
    const live = sessionOf(records);

    expect(folded.intents).toEqual(new Set([intentKey('2', 't1')]));
    expect(actionExecutionOf(live.spine.final(), live.spine.open, live.intents, live.state?.pause)).toEqual(folded.actionExecution);
    expect(actionExecutionOf(live.spine.final(), live.spine.open, new Set(), live.state?.pause)).toEqual({ kind: 'outstanding', neverStarted: ['t1', 't2'], outcomeUnknown: [] });
    expect(actionExecutionOf(live.spine.final(), new Map(), live.intents, undefined)).toEqual({ kind: 'idle' });
    expect(actionExecutionOf(undefined, new Map(), new Set(), undefined)).toEqual({ kind: 'idle' });
  });

  describe('actionExecutionOf reads the final decision and the open calls, and agrees with the fold', () => {
    function verdicts(records: readonly SessionRecord[]): ActionExecutionState[] {
      const live = sessionOf(records);

      return [actionExecutionOf(live.spine.final(), live.spine.open, live.intents, live.state?.pause), fold(records).actionExecution];
    }

    test('with no decision', () => {
      expect(verdicts(log(msg(userText('a')), msg(userText('b')), state()))).toEqual([{ kind: 'idle' }, { kind: 'idle' }]);
    });

    test('with a final decision that calls nothing, after an answered call', () => {
      expect(verdicts(log(msg(userText('go')), msg(assistantToolUse(['t1', 'a'])), result('t1', 'r'), msg(assistantText('done')), state()))).toEqual([{ kind: 'idle' }, { kind: 'idle' }]);
    });

    test('with part of the final decision\'s calls answered and one covered by an intent', () => {
      const expected: ActionExecutionState = { kind: 'outstanding', neverStarted: ['t3'], outcomeUnknown: ['t2'] };

      expect(verdicts(log(
        msg(userText('go')),
        msg(assistantToolUse(['t1', 'a'], ['t2', 'b'], ['t3', 'c'])),
        { kind: 'action-intent', anchor: '2', actionIds: ['t1', 't2'] },
        result('t1', 'r'),
        state(),
      ))).toEqual([expected, expected]);
    });

    test('with the final decision\'s calls answered one entry each', () => {
      const records = log(msg(userText('go')), msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])), result('t1', 'r'), result('t2', 'r'), state());

      expect(kinds(fold(records))).toEqual(['opening', 'decision', 'answer', 'answer']);
      expect(verdicts(records)).toEqual([{ kind: 'idle' }, { kind: 'idle' }]);
    });

    // The fold refuses a result before its call: only an open call can be answered.
    test('a result before the decision that makes its call answers nothing', () => {
      expect(failureOf(() => fold(log(result('t1', 'r'), msg(assistantToolUse(['t1', 'a'])))))).toBe('SESSION_LOG_CORRUPT/orphan-answer');
    });
  });

  // The cursor drops a key when its anchor's creating seq is below the floor; the fold must agree at the boundary.
  test('an intent folds iff its anchor was created at or above the floor', () => {
    const intended = logAt([[2, msg(userText('go'))], [3, msg(assistantToolUse(['tu-1', 'a']))], [4, { kind: 'action-intent', anchor: '3', actionIds: ['tu-1'] }]]);
    const compacted = [...intended.slice(1), ...logAt([[5, compact({ drop: ['2'], insert: [{ before: '3', summaries: [summary('summary')] }] })]])];
    const atFloor = fold(compacted, { retainedFromSeq: 3 });

    expect(fold(intended.slice(2), { retainedFromSeq: 4 }).intents).toEqual(new Set());
    expect(fold(intended, { retainedFromSeq: 2 }).intents).toEqual(new Set([intentKey('3', 'tu-1')]));
    expect(atFloor.intents).toEqual(new Set([intentKey('3', 'tu-1')]));
    expect(ids(atFloor)).toEqual(['5.0', '3']);
  });

  test('partially satisfied batch reports only the unsatisfied calls', () => {
    const folded = fold(log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])),
      result('t1', 'r'),
      state(),
    ));

    expect(folded.actionExecution).toEqual({ kind: 'outstanding', neverStarted: ['t2'], outcomeUnknown: [] });
  });

  // A `action-intent` means "these calls, from *this* decision, are about to run". Binding to
  // (anchor, action id) is what makes the recorded anchor load-bearing rather than decorative, and
  // only the final decision's calls can run.
  test('an intent anchored on a live entry that is not the final decision is intent-anchor-invalid', () => {
    // A marker naming the opening while the decision owns the call.
    const namesOpening = log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'])),
      { kind: 'action-intent', anchor: '1', actionIds: ['t1'] },
      state(),
    );
    const namesEarlierDecision = log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'])),
      result('t1', 'r'),
      msg(assistantToolUse(['t2', 'b'])),
      { kind: 'action-intent', anchor: '2', actionIds: ['t2'] },
      state(),
    );

    expect(failureOf(() => fold(namesOpening))).toBe('SESSION_LOG_CORRUPT/intent-anchor-invalid');
    expect(failureOf(() => fold(namesEarlierDecision))).toBe('SESSION_LOG_CORRUPT/intent-anchor-invalid');
  });

  test('an intent anchored on the final decision that does not own a call it names is intent-anchor-invalid', () => {
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'])),
      { kind: 'action-intent', anchor: '2', actionIds: ['t1', 't9'] },
      state(),
    );

    try {
      fold(records);
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.code).toBe('SESSION_LOG_CORRUPT');
      expect(isRokeError(error) && error.details).toMatchObject({ reason: 'intent-anchor-invalid', anchor: '2', disowned: ['t9'] });
    }
  });

  test('an intent naming a live-but-unknown entry is refused', () => {
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'])),
      { kind: 'action-intent', anchor: '9', actionIds: ['t1'] },
      state(),
    );

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/unknown-entry-id');
  });

  // The known-pruned check is shared with `compaction`'s drop (§5.1), but the message must
  // say which record kind raised it — a `action-intent` failure reported as a "compaction" would send
  // an operator to the wrong site.
  test('the unknown-entry error for an intent names the record kind, not "compaction"', () => {
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'])),
      { kind: 'action-intent', anchor: '9', actionIds: ['t1'] },
      state(),
    );

    try {
      fold(records);
      expect.unreachable();
    }
    catch (error) {
      expect((error as Error).message.startsWith('action-intent at seq')).toBe(true);
    }
  });

  test('a marker does not leak across entries — it covers only the decision it names', () => {
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'])),
      { kind: 'action-intent', anchor: '2', actionIds: ['t1'] },
      result('t1', 'r'),
      msg(assistantToolUse(['t2', 'b'])),
      state(),
    );

    // The earlier marker is bound to entry "2"; entry "5"'s call is uncovered and so may re-run.
    expect(fold(records).actionExecution).toEqual({ kind: 'outstanding', neverStarted: ['t2'], outcomeUnknown: [] });
  });

  // §5.3 defines an unsatisfied call by id, globally over the spine, which is only sound if ids are
  // unique within the retained window. No SDK or provider-neutral contract guarantees that — a
  // custom `Model` may reuse ids — so uniqueness is enforced rather than assumed.
  test('an action id that recurs across live entries is refused — uniqueness is enforced, not assumed', () => {
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'])),
      result('t1', 'r'),
      msg(assistantToolUse(['t1', 'a'])),
      state(),
    );

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/duplicate-action-id');
  });

  test('an action id repeated within one entry is refused too', () => {
    const records = log(msg(userText('go')), msg(assistantToolUse(['t1', 'a'], ['t1', 'b'])), state());

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/duplicate-action-id');

    try {
      fold(records);
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.details).toMatchObject({ reason: 'duplicate-action-id', actionId: 't1', id: '2' });
    }
  });

  // An anchor below the floor was garbage-collected, so the entry is not live — which means it
  // cannot be the final decision either, so ignoring the marker cannot flip a live
  // unsatisfied call to "safe to run once". That is what makes the known-pruned rule safe here.
  test('an intent whose anchor is below the floor is ignored, and cannot unmark a live call', () => {
    const records = logAt([
      [40, msg(userText('go'))],
      [41, msg(assistantToolUse(['t9', 'later']))],
      [42, { kind: 'action-intent', anchor: '12', actionIds: ['t9'] }],
      [43, stateWith({ retainedFromSeq: 40 })],
    ]);

    const folded = fold(records, { retainedFromSeq: 40, head: 43 });

    expect(folded.actionExecution).toEqual({ kind: 'outstanding', neverStarted: ['t9'], outcomeUnknown: [] });
  });

  test('a mixed batch classifies each call separately — one intent does not cover its siblings', () => {
    const folded = fold(log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])),
      { kind: 'action-intent', anchor: '2', actionIds: ['t1'] },
      state(),
    ));

    expect(folded.actionExecution).toEqual({ kind: 'outstanding', neverStarted: ['t2'], outcomeUnknown: ['t1'] });
  });

  test('a paused spine ending on its unsatisfied gated call is normal — the resume flow owns it', () => {
    const folded = fold(log(
      msg(userText('refund me')),
      msg(assistantToolUse(['t1', 'a'], ['t2', 'refund'])),
      result('t1', 'r'),
      stateWith({ pause: gatedPause }),
    ));

    expect(folded.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['t2'] });
  });

  // §5.3 as amended: an immediate pause's body has not run, so a marker saying it may have
  // contradicts the pause, and trusting the pause anyway could re-run a side effect.
  test('a covering intent on an immediate pause is a structural error, not outranked by the pause', () => {
    const records = log(
      msg(userText('refund me')),
      msg(assistantToolUse(['t1', 'a'], ['t2', 'refund'])),
      result('t1', 'r'),
      { kind: 'action-intent', anchor: '2', actionIds: ['t2'] },
      stateWith({ pause: gatedPause }),
    );

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/paused-call-has-intent');
  });

  // Hydration executes the tool the pause *names* with the input the pause *carries*
  // (`session-hydration.ts`), so a pause is bound to the model's call by all three fields, not
  // by id alone — otherwise a record could steer resume onto a different tool or input.
  test('a pause whose actionName differs from the model\'s call is a structural error', () => {
    const records = log(
      msg(userText('refund me')),
      msg(assistantToolUse(['t2', 'refund'])),
      stateWith({ pause: { ...gatedPause, calls: [{ ...gatedPause.calls[0]!, actionName: 'transfer' }] } }),
    );

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/pause-call-mismatch');
  });

  test('a pause whose actionInput differs from the model\'s call is a structural error', () => {
    const records = log(
      msg(userText('refund me')),
      msg(assistantToolUse(['t2', 'refund'])),
      stateWith({ pause: { ...gatedPause, calls: [{ ...gatedPause.calls[0]!, actionInput: { amount: 999 } }] } }),
    );

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/pause-call-mismatch');
  });

  test('a paused spine whose unsatisfied call is a different one is a structural error', () => {
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t9', 'other'])),
      stateWith({ pause: gatedPause }),
    );

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/pause-call-mismatch');
  });

  test('a defer pause ending on its unsatisfied gated call is normal — the resume flow owns it', () => {
    const folded = fold(log(
      msg(userText('refund me')),
      msg(assistantToolUse(['t1', 'a'], ['t2', 'refund'])),
      result('t1', 'r'),
      stateWith({ pause: deferPause }),
    ));

    expect(folded.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['t2'] });
  });

  // A defer body runs before the pause lands, so it is covered like any other side effect.
  test('a defer pause on a call covered by an action-intent is awaiting resume, not corrupt', () => {
    const folded = fold(log(
      msg(userText('refund me')),
      msg(assistantToolUse(['t2', 'refund'])),
      { kind: 'action-intent', anchor: '2', actionIds: ['t2'] },
      stateWith({ pause: deferPause }),
    ));

    expect(folded.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['t2'] });
  });

  // A re-entering call's body did start before it asked for input, so a covering intent is expected.
  test('a reenter pause on a call covered by an action-intent is awaiting resume, not corrupt', () => {
    const folded = fold(log(
      msg(userText('refund me')),
      msg(assistantToolUse(['t2', 'refund'])),
      { kind: 'action-intent', anchor: '2', actionIds: ['t2'] },
      stateWith({ pause: { ...deferPause, reason: 'reenter', state: { step: 1 } } }),
    ));

    expect(folded.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['t2'] });
  });

  describe('a pause that holds several calls', () => {
    const call = (actionId: string, actionInput: JsonObject = {}) => ({ actionId, actionName: 'refund', actionInput });
    const batch = [msg(userText('refund us')), msg(assistantToolUse(['t1', 'refund'], ['t2', 'refund'], ['t3', 'lookup'])), result('t3', 'found')];
    const pausedOn = (...calls: Array<ReturnType<typeof call>>): SessionRecordBody => stateWith({ pause: { ...gatedPause, calls } });

    test('is awaiting resume on exactly its calls, in the pause\'s order, while an answered sibling stays answered', () => {
      const folded = fold(log(...batch, pausedOn(call('t1'), call('t2'))));

      expect(folded.actionExecution).toEqual({ kind: 'awaiting-resume', actionIds: ['t1', 't2'] });
    });

    test.each([
      ['a call the spine has already answered', [call('t1'), call('t2'), call('t3')]],
      ['a call missing from the pause', [call('t1')]],
      ['a call the final decision never made', [call('t1'), call('t2'), call('t9')]],
      ['a call whose input differs from the model\'s', [call('t1'), call('t2', { amount: 5 })]],
      ['the same call twice', [call('t1'), call('t1')]],
    ])('refuses %s', (_name, calls) => {
      expect(failureOf(() => fold(log(...batch, pausedOn(...calls))))).toBe('SESSION_LOG_CORRUPT/pause-call-mismatch');
    });

    test('a defer pause still refuses a second unanswered call', () => {
      expect(failureOf(() => fold(log(...batch, stateWith({ pause: { ...deferPause, actionId: 't1' } }))))).toBe('SESSION_LOG_CORRUPT/pause-call-mismatch');
    });

    test('a call covered by an intent is refused: no immediate body has started', () => {
      const records = log(...batch, { kind: 'action-intent', anchor: '2', actionIds: ['t2'] }, pausedOn(call('t1'), call('t2')));

      expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/paused-call-has-intent');
    });
  });

  test('a defer pause whose unsatisfied call is a different one is a structural error', () => {
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t9', 'other'])),
      stateWith({ pause: deferPause }),
    );

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/pause-call-mismatch');
  });

  test('a paused spine with more than one unsatisfied call is a structural error', () => {
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t2', 'refund'], ['t3', 'other'])),
      stateWith({ pause: gatedPause }),
    );

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/pause-call-mismatch');
  });

  test('a paused spine with no unsatisfied call at all is a structural error', () => {
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t2', 'refund'])),
      result('t2', 'approved'),
      stateWith({ pause: gatedPause }),
    );

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/pause-call-mismatch');
  });

  // SPEC DEFECT (design §5.3): the table keys on "pause present", but a `budget_exhausted` pause
  // carries no action id (core/types/session.ts) so neither "it is the paused call" nor "a
  // different call" is true — there is no row. The state is reachable and ordinary: guards
  // terminate at the stream level (with-policies.ts:112) and can close the loop after the
  // decision's tool_use is on the spine but before action-phase.ts pushes the batch. Routing it
  // to the `pause: absent` rows would make it `never-started`. The fold refuses pending a rule;
  // this test pins the gap, not a decision.
  test('a budget_exhausted pause over an unsatisfied call has no row in §5.3 and is refused', () => {
    const budgetPause: PersistedPause = {
      reason: 'budget_exhausted',
      timestamp: 5,
      terminationMessage: 'Exceeded 25 iterations',
      code: 'ITERATION_LIMIT',
    };
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'])),
      stateWith({ pause: budgetPause }),
    );

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/pause-without-gated-call');
  });

  test('a budget_exhausted pause over a settled spine is ordinary', () => {
    const budgetPause: PersistedPause = { reason: 'budget_exhausted', timestamp: 5, terminationMessage: 'limit' };
    const folded = fold(log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'])),
      result('t1', 'r'),
      stateWith({ pause: budgetPause }),
    ));

    expect(folded.actionExecution).toEqual({ kind: 'idle' });
  });
});

describe('per-record structural rules', () => {
  test('a spine ending on an unsatisfied tool_use folds', () => {
    const folded = fold(log(msg(userText('go')), msg(assistantToolUse(['t1', 'a']))));

    expect(ids(folded)).toEqual(['1', '2']);
  });

  // An unanswered call may be followed only by its own answers: a text turn after it means the
  // recovered result would have to be appended *after* that turn, which no provider accepts.
  test('a call is answered before anything else lands: an opening between its answers is refused', () => {
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])),
      result('t1', 'r'),
      msg(userText('hello?')),
      result('t2', 'r'),
    );

    expect(failureOf(() => fold(records))).toBe('SESSION_LOG_CORRUPT/unanswered-mid-spine');
  });

  test('a partially answered final batch still folds — its answers are the only entries permitted while it is open', () => {
    const folded = fold(log(msg(userText('go')), msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])), result('t1', 'r')));

    expect(folded.actionExecution).toEqual({ kind: 'outstanding', neverStarted: ['t2'], outcomeUnknown: [] });
  });

  test('an unanswered tool_use on the final decision still folds — that is the resume shape', () => {
    const records = log(
      msg(userText('go')),
      msg(assistantToolUse(['t1', 'a'])),
      result('t1', 'r'),
      msg(userText('next')),
      msg(assistantToolUse(['t2', 'b'])),
    );

    expect(ids(fold(records))).toEqual(['1', '2', '3', '4', '5']);
    expect(fold(records).actionExecution).toEqual({ kind: 'outstanding', neverStarted: ['t2'], outcomeUnknown: [] });
  });

  test('an orphaned tool_result fails with a structured error, never a partial spine', () => {
    expect(failureOf(() => fold(log(msg(userText('go')), result('t-missing', 'r'))))).toBe('SESSION_LOG_CORRUPT/orphan-answer');
  });

  test('an orphan answer names its entry and the call it answers', () => {
    try {
      fold(log(msg(userText('go')), result('t-missing', 'r')));
      expect.unreachable();
    }
    catch (error) {
      expect(isRokeError(error) && error.details).toMatchObject({ reason: 'orphan-answer', id: '2', actionId: 't-missing' });
    }
  });

  test('an empty spine is valid', () => {
    expect(fold([], { head: 0, retainedFromSeq: 1 }).entries).toEqual([]);
  });
});

describe('a multi-iteration run', () => {
  // Hand-written to the shape the loop emits. The compaction comes after the decision it must
  // leave alone (the final one is pinned), and drops the earlier exchange whole: its decision and
  // both answers, with the reply that closed it.
  const records = logAt([
    [1, msg(userText('book me a flight'))],
    [2, msg(assistantToolUse(['t1', 'search'], ['t2', 'prices']))],
    [3, result('t1', 'LHR-JFK')],
    [4, result('t2', '$420')],
    [5, stateWith({ sessionState: { notes: ['prefers aisle'], step: 'searched' } })],
    [6, msg(assistantText('Found two options.'))],
    [7, msg(userText('book the cheaper one'))],
    [8, msg(assistantToolUse(['t3', 'book']))],
    [9, { kind: 'action-intent', anchor: '8', actionIds: ['t3'] }],
    [10, result('t3', 'confirmed')],
    [11, msg(assistantText('Booked.'))],
    [12, compact({ drop: ['1', '2', '3', '4', '6'], insert: [{ before: '7', summaries: [summary('<summary/>'), summary('Understood.')] }] })],
    [13, stateWith({ sessionState: { notes: ['prefers aisle'], step: 'booked' }, retainedFromSeq: 7 })],
  ]);

  const folded = (): FoldResult => fold(records, { retainedFromSeq: 1, head: 13 });

  test('folds to the exact spine the live loop would hold', () => {
    const f = folded();

    expect(ids(f)).toEqual(['12.0', '12.1', '7', '8', '10', '11']);
    expect(kinds(f)).toEqual(['summary', 'summary', 'opening', 'decision', 'answer', 'decision']);
    expect(messages(f)).toEqual([
      userText('<summary/>'),
      userText('Understood.'),
      userText('book the cheaper one'),
      {
        role: 'assistant',
        content: [{ type: 'tool_use', name: 'book', toolUseId: 't3', input: {} }],
      },
      { role: 'user', content: [{ type: 'tool_result', toolUseId: 't3', status: 'success', content: [{ type: 'text', text: 'confirmed' }] }] },
      assistantText('Booked.'),
    ]);
  });

  test('each entry\'s seq is its record\'s, a summary\'s the compaction\'s', () => {
    expect(Object.fromEntries(folded().entries.map((e) => [e.id, e.seq]))).toEqual({
      '12.0': 12,
      '12.1': 12,
      '7': 7,
      '8': 8,
      '10': 10,
      '11': 11,
    });
  });

  test('the control state is the latest record, distinguishably', () => {
    // The two `state` records differ, so this separates "latest" from "first".
    expect(folded().state?.sessionState).toEqual({ notes: ['prefers aisle'], step: 'booked' });
    expect(folded().actionExecution).toEqual({ kind: 'idle' });
  });

  test('the floor is the minimum seq, and pruning to it re-folds identically', () => {
    const f = folded();

    expect(f.retainedFromSeq).toBe(7);

    const pruned = records.filter((r) => r.seq >= f.retainedFromSeq);
    const again = foldSessionRecords({ records: pruned, head: 13, retainedFromSeq: f.retainedFromSeq, sessionId: 's1' });

    expect(again.entries).toEqual(f.entries);
    expect(again.retainedFromSeq).toBe(f.retainedFromSeq);
    expect(again.intents).toEqual(f.intents);
  });

  test('is deterministic across repeated folds', () => {
    expect(folded()).toEqual(folded());
  });

  // The criterion the spec states as "serialize -> parse -> fold is identity". It is the only
  // assertion that proves core and runtime agree across the `dist` boundary about what the write
  // boundary emits — stripped keys, dropped `undefined`, a `Date` narrowed in `sessionState`.
  test('serialize -> parse -> fold is identity for a fixture covering every record kind but a request', () => {
    const kinds = new Set(records.map((r) => r.kind));
    const entries = new Set(records.flatMap((r) => (r.kind === 'entry' ? [r.entry] : [])));

    expect(kinds).toEqual(new Set(['entry', 'compaction', 'state', 'action-intent']));
    expect(entries).toEqual(new Set(['opening', 'decision', 'answer']));

    const roundTripped = records.map((r) => {
      const { v, seq, epoch, at, ...body } = r;
      const prepared = prepareRecordBody(body);
      return parseSessionRecord(JSON.parse(JSON.stringify({ v, seq, epoch, at, ...prepared })));
    });

    const direct = folded();
    const viaStore = foldSessionRecords({ records: roundTripped, head: 13, retainedFromSeq: 1, sessionId: 's1' });

    expect(viaStore.entries).toEqual(direct.entries);
    expect(viaStore.state).toEqual(direct.state);
    expect(viaStore.pin).toEqual(direct.pin);
    expect(viaStore.retainedFromSeq).toBe(direct.retainedFromSeq);
  });

  test('a summary\'s body and a decision\'s body survive the round trip by value, not just by key', () => {
    const body = compact({ insert: [{ before: 'end', summaries: [summary({ text: 's', compactionSummary: true })] }] });
    const decided: SessionRecordBody = { kind: 'entry', entry: 'decision', op: 'finish', text: 'ok', structured: { n: 1 }, body: { model: 'm' } };
    const [a, b] = log(body, decided).map((r) => {
      const { v, seq, epoch, at, ...rest } = r;

      return parseSessionRecord({ v, seq, epoch, at, ...prepareRecordBody(rest) });
    });

    if (a?.kind !== 'compaction' || b?.kind !== 'entry' || b.entry !== 'decision') {
      throw new Error('fixture drift');
    }

    expect(a.insert?.[0]?.summaries[0]?.body).toEqual({ text: 's', compactionSummary: true });
    expect([b.structured, b.body]).toEqual([{ n: 1 }, { model: 'm' }]);
  });
});

describe('requests', () => {
  function pendingIds(folded: FoldResult): Array<[string, number]> {
    return folded.requests.pending.map((request) => [request.requestId, request.attempts]);
  }

  test('an admitted request is pending with attempts 1, in admission order', () => {
    const folded = fold(log(admitted('a'), msg(userText('a')), admitted('b')), { sessionId: 's1' });

    expect(pendingIds(folded)).toEqual([['a', 1], ['b', 1]]);
    expect(folded.requests.pending[0]).toEqual({ requestId: 'a', seq: 1, attempts: 1, input: { kind: 'input', input: 'a' }, ephemeral: [] });
    expect(folded.requests.settled.size).toBe(0);
  });

  test('attempt records raise the count; an attempt for a request that is not pending is request-attempt-without-admission; a skipped number is request-attempt-out-of-order', () => {
    expect(pendingIds(fold(log(admitted('a'), attempt('a', 2), attempt('a', 3))))).toEqual([['a', 3]]);
    expect(failureOf(() => fold(log(attempt('a', 2))))).toBe('SESSION_LOG_CORRUPT/request-attempt-without-admission');
    expect(failureOf(() => fold(log(admitted('a'), attempt('a', 3))))).toBe('SESSION_LOG_CORRUPT/request-attempt-out-of-order');
    expect(failureOf(() => fold(log(admitted('a'), admitted('a'))))).toBe('SESSION_LOG_CORRUPT/request-admitted-twice');
    expect(failureOf(() => fold(log(admitted('a'), settled('a'), attempt('a', 2))))).toBe('SESSION_LOG_CORRUPT/request-attempt-without-admission');
  });

  test('an attempt whose admission the floor pruned is accepted when its settlement is in range', () => {
    const settledAfter = logAt([[5, msg(userText('pay'))], [6, attempt('a', 2)], [7, msg(assistantText('paid'))], [8, settled('a', 2)]]);
    const neverSettled = logAt([[5, msg(userText('pay'))], [6, attempt('a', 2)]]);

    expect(fold(settledAfter, { retainedFromSeq: 5 }).requests.settled.get('a')).toMatchObject({ attempt: 2 });
    expect(failureOf(() => fold(neverSettled, { retainedFromSeq: 5 }))).toBe('SESSION_LOG_CORRUPT/request-attempt-without-admission');
  });

  function expectForkFoldFromFloorAgrees(records: readonly SessionRecord[]): FoldResult {
    const full = fold(records, { sessionId: 'fork' });
    const fromFloor = fold(records.filter((record) => record.seq >= full.retainedFromSeq), { sessionId: 'fork', retainedFromSeq: full.retainedFromSeq });

    expect([fromFloor.entries, fromFloor.requests, fromFloor.retainedFromSeq]).toEqual([full.entries, full.requests, full.retainedFromSeq]);
    return full;
  }

  test('a foreign admission holds the floor while an attempt of its request is in range, so a fold from that floor gives the full fold', () => {
    const records = log(admitted('r', 'r', 'parent'), msg(userText('go')), msg(assistantText('ok')), attempt('r', 2));
    const full = expectForkFoldFromFloorAgrees(records);

    expect(full.retainedFromSeq).toBe(1);
  });

  test('a foreign admission is released with its attempt once every live entry is above the attempt', () => {
    const records = log(
      admitted('r', 'r', 'parent'),
      msg(userText('go')),
      msg(assistantText('ok')),
      attempt('r', 2),
      msg(userText('again')),
      msg(assistantText('ok again')),
      compact({ drop: ['2', '3'] }),
    );
    const full = expectForkFoldFromFloorAgrees(records);

    expect(full.retainedFromSeq).toBe(5);
  });

  test('a settled record moves the request to settled with its result and attempt; a second settlement is request-settled-twice', () => {
    const folded = fold(log(admitted('a'), admitted('b'), attempt('a', 2), settled('a', 2, 'paid')));

    expect(pendingIds(folded)).toEqual([['b', 1]]);
    expect(folded.requests.settled.get('a')).toMatchObject({ requestId: 'a', seq: 4, attempt: 2, result: { text: 'paid', outcome: 'success' } });
    expect(failureOf(() => fold(log(admitted('a'), settled('a'), settled('a'))))).toBe('SESSION_LOG_CORRUPT/request-settled-twice');
  });

  test('a suspended settlement keeps the pause its commit\'s state wrote; any other settlement, or a state that does not follow it, keeps none', () => {
    const pause: PersistedPause = { reason: 'defer', timestamp: 1, actionId: 'tu-1', actionName: 'needs_human', actionInput: {}, value: 'Waiting', terminationMessage: 'Waiting' };
    const paused = stateWith({ pause });
    const suspended = { ...settled('a'), result: { text: 'Waiting', stopReason: 'finished', outcome: 'suspended', metadata: { iterations: 1, elapsedMs: 1 } } } as SessionRecordBody;
    const asked = [msg(userText('go')), msg(assistantToolUse(['tu-1', 'needs_human']))];
    const folded = fold(log(admitted('a'), ...asked, suspended, paused, admitted('b'), settled('b'), paused));
    const apart = fold(log(admitted('a'), ...asked, suspended, admitted('c'), paused));

    expect(folded.requests.settled.get('a')?.pause).toEqual(pause);
    expect(folded.requests.settled.get('b')).not.toHaveProperty('pause');
    expect(apart.requests.settled.get('a')).not.toHaveProperty('pause');
  });

  test('a halt flags every request pending before it with its seq and reason, none admitted after it, and settles nothing', () => {
    const folded = fold(log(admitted('a'), admitted('b'), settled('b'), admitted('c'), halt('operator'), admitted('d')));
    const flag = { action: 'cancel' as const, seq: 5, reason: 'operator' };

    expect(folded.requests.pending.map((request) => [request.requestId, request.halt])).toEqual([['a', flag], ['c', flag], ['d', undefined]]);
    expect([...folded.requests.settled.keys()]).toEqual(['b']);
    expect(folded.retainedFromSeq).toBe(1);
  });

  test('a later halt flags with the latest cut, an attempt keeps the flag, and a halt over nothing pending is a no-op', () => {
    const folded = fold(log(halt(), admitted('a'), halt('first'), attempt('a', 2), admitted('b'), halt()));

    expect(folded.requests.pending.map((request) => [request.requestId, request.attempts, request.halt])).toEqual([['a', 2, { action: 'cancel' as const, seq: 6 }], ['b', 1, { action: 'cancel' as const, seq: 6 }]]);
  });

  test('a settled record with no admission is accepted', () => {
    const folded = fold(log(msg(userText('hi')), settled('bare')));

    expect(folded.requests.pending).toEqual([]);
    expect(folded.requests.settled.get('bare')).toMatchObject({ seq: 2, attempt: 1 });
  });

  test('an admission addressed to another session is ignored: not pending, not pinning the floor', () => {
    const records = log(msg(userText('old')), admitted('a', 'a', 'parent'), attempt('a', 2), msg(userText('new')), compact({ drop: ['1'] }));
    const forked = fold(records, { sessionId: 'fork' });

    expect(forked.requests.pending).toEqual([]);
    expect(forked.retainedFromSeq).toBe(4);
    expect(pendingIds(fold(records, { sessionId: 'parent' }))).toEqual([['a', 2]]);
    expect(fold(records, { sessionId: 'parent' }).retainedFromSeq).toBe(2);
  });

  test('ids in state.settledRequests are settled with no result', () => {
    const folded = fold(logAt([[7, state({ retainedFromSeq: 7, settledRequests: ['old-1', 'old-2'] })], [8, admitted('old-1')]]), { retainedFromSeq: 7 });

    expect([...folded.requests.settled.values()]).toEqual([{ requestId: 'old-1' }, { requestId: 'old-2' }]);
    expect(folded.requests.pending).toEqual([]);
  });

  function settledIds(folded: FoldResult): Array<[string, number | undefined, string | undefined]> {
    return [...folded.requests.settled.values()].map((request) => [request.requestId, request.seq, request.result?.text]);
  }

  test('the ledger is the latest state record\'s: an id an earlier record carried and the latest does not is forgotten', () => {
    const folded = fold(logAt([[7, state({ retainedFromSeq: 7, settledRequests: ['a', 'b'] })], [8, state({ retainedFromSeq: 7, settledRequests: ['b', 'c'] })]]), { retainedFromSeq: 7 });

    expect([...folded.requests.settled.values()]).toEqual([{ requestId: 'b' }, { requestId: 'c' }]);
  });

  test('a settlement in range outlives a ledger that stops naming it', () => {
    const folded = fold(logAt([[7, admitted('b')], [8, settled('b')], [9, state({ retainedFromSeq: 7, settledRequests: ['b'] })], [10, state({ retainedFromSeq: 7, settledRequests: [] })]]), { retainedFromSeq: 7 });

    expect(settledIds(folded)).toEqual([['b', 8, 'done']]);
  });

  test('a ledger carried forward leaves its ids and the settlements beside them as they were', () => {
    const folded = fold(logAt([[7, state({ retainedFromSeq: 7, settledRequests: ['a'] })], [8, admitted('b')], [9, settled('b')], [10, state({ retainedFromSeq: 7, settledRequests: ['a'] })]]), { retainedFromSeq: 7 });

    expect(settledIds(folded)).toEqual([['a', undefined, undefined], ['b', 9, 'done']]);
  });

  test('nextRetentionFloor is the oldest pending admission when it is below the oldest seq, and ignores settled requests', () => {
    const records = log(admitted('done'), admitted('owed'), msg(userText('a')), settled('done'), msg(userText('b')), msg(userText('c')), compact({ drop: ['3', '5'] }));
    const folded = fold(records);

    expect(folded.retainedFromSeq).toBe(2);
    expect(nextRetentionFloor(folded.entries, 7, [], new Map())).toBe(6);
    expect(nextRetentionFloor([], 7, [], new Map())).toBe(8);
    expect(nextRetentionFloor([], 7, [{ seq: 3 }], new Map())).toBe(3);
  });

  test('nextRetentionFloor reads each entry\'s seq, not its id: a summary is at its compaction\'s seq', () => {
    const records = logAt([[10, msg(userText('old'))], [11, msg(userText('kept'))], [12, compact({ drop: ['10'], insert: [{ before: '11', summaries: [summary('s')] }] })]]);
    const entries = fold(records, { retainedFromSeq: 10 }).entries;

    expect(entries.map((entry) => [entry.id, entry.seq])).toEqual([['12.0', 12], ['11', 11]]);
    expect(nextRetentionFloor(entries, 12, [], new Map())).toBe(11);
    expect(nextRetentionFloor([{ seq: 12 }, { seq: 9 }, { seq: 11 }], 12, [], new Map())).toBe(9);
    expect(nextRetentionFloor([{ seq: 12 }], 12, [{ seq: 10 }], new Map())).toBe(10);
  });

  test('a request record is not a spine entry', () => {
    const folded = fold(log(admitted('a'), msg(userText('a')), msg(assistantText('ok')), settled('a')));

    expect(ids(folded)).toEqual(['2', '3']);
    expect(messages(folded)).toEqual([userText('a'), assistantText('ok')]);
  });

  test('settle prunes settled orphan attempts from orphanAttempts', () => {
    const stateFold = foldSession({ records: [], head: 4, retainedFromSeq: 5, sessionId: 's' });
    applyRecord(stateFold, 5, { kind: 'request', op: 'attempt', requestId: 'req-orphan', attempt: 1 });
    expect(stateFold.requests.orphanAttempts.has('req-orphan')).toBe(true);

    applyRecord(stateFold, 6, settled('req-orphan'));
    expect(stateFold.requests.orphanAttempts.has('req-orphan')).toBe(false);
  });
});
