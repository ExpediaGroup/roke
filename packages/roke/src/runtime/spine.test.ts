import { describe, expect, test } from 'bun:test';
import { isRokeError } from '../core/index.js';
import type { RecordedAction, SessionRecordBody, SpineEntry } from '../core/index.js';
import { assistantText, assistantToolUse, log, msg, result, summary, toolResult, userText } from './session-fold.fixtures.js';
import { foldSessionRecords } from './session-fold.js';
import type { FoldResult } from './session-fold.js';
import { answerBody, createSpine, repeatedActionId } from './spine.js';
import type { Spine } from './spine.js';

function foldOf(bodies: readonly SessionRecordBody[]): FoldResult {
  const records = log(...bodies);

  return foldSessionRecords({ records, head: records.length, retainedFromSeq: 1, sessionId: 's1' });
}

// The records a spine stages and a fold reads are one shape, so the same bodies drive both.
function stage(bodies: readonly SessionRecordBody[]): Spine {
  const spine = createSpine();

  for (const body of bodies) {
    if (body.kind === 'entry') {
      spine.append(body);
      continue;
    }

    if (body.kind !== 'compaction') {
      throw new Error(`a bare spine stages entries and compactions, not ${body.kind}`);
    }

    spine.compaction(body, 'compaction (test)');
  }

  return spine;
}

function failureOf(run: () => unknown): string {
  try {
    run();
  }
  catch (error) {
    return isRokeError(error) ? `${error.code}/${String(error.details.reason)}` : `not-an-RokeError: ${String(error)}`;
  }

  return 'no-throw';
}

function kinds(entries: readonly SpineEntry[]): string[] {
  return entries.map((entry) => entry.kind);
}

const GO: SessionRecordBody = msg(userText('go'));

describe('createSpine', () => {
  test('append numbers each entry from 1 and returns the entry it folded', () => {
    const spine = createSpine();
    const first = spine.append({ kind: 'entry', entry: 'opening', input: 'go' });
    const second = spine.append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'ok' });

    expect([first.id, first.seq, first.kind]).toEqual(['1', 1, 'opening']);
    expect([second.id, second.seq, second.kind]).toEqual(['2', 2, 'decision']);
    expect(spine.entries[1]).toBe(second);
    expect(spine.final()).toBe(second);
  });

  test('a refused append leaves no gap in the numbering and no entry behind', () => {
    const spine = stage([GO, msg(assistantToolUse(['t1', 'a']))]);

    expect(failureOf(() => spine.append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'too soon' }))).toBe('SESSION_LOG_CORRUPT/unanswered-mid-spine');
    expect(failureOf(() => spine.append(answerBody(toolResult('t9', 'r'))))).toBe('SESSION_LOG_CORRUPT/orphan-answer');
    expect(spine.entries.map((entry) => entry.id)).toEqual(['1', '2']);
    expect(spine.answer(toolResult('t1', 'r')).id).toBe('3');
    expect(spine.append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'done' }).id).toBe('4');
  });

  test('callIds, open and openings track the live entries', () => {
    const spine = stage([msg(userText('go'), 'r1'), msg(assistantToolUse(['t1', 'a']))]);

    expect([...spine.callIds]).toEqual(['t1']);
    expect([...spine.open]).toEqual([['t1', '2']]);
    expect([...spine.openings]).toEqual([['r1', '1']]);

    spine.answer(toolResult('t1', 'r'));
    spine.append({ kind: 'entry', entry: 'decision', op: 'act', actions: [{ id: 't2', name: 'a', input: {} }] });

    expect([...spine.callIds]).toEqual(['t1', 't2']);
    expect([...spine.open]).toEqual([['t2', '4']]);
  });

  test('each result is its own answer entry, identified by its own seq', () => {
    const spine = stage([GO, msg(assistantToolUse(['t1', 'a'], ['t2', 'b']))]);
    const first = spine.answer(toolResult('t1', 'r1'));
    const held = [...spine.entries];
    const second = spine.answer(toolResult('t2', 'r2'));

    expect([first.id, second.id]).toEqual(['3', '4']);
    expect([first.actionId, second.actionId]).toEqual(['t1', 't2']);
    expect(kinds(spine.entries)).toEqual(['opening', 'decision', 'answer', 'answer']);
    expect(spine.entries.slice(0, 3)).toEqual(held);
    expect(spine.open.size).toBe(0);
  });

  test('a compaction rewrites the live arrays in place, mints inserted ids from its seq, and drops a dropped decision\'s calls', () => {
    const spine = stage([GO, msg(assistantToolUse(['t1', 'a'])), result('t1', 'r'), msg(assistantText('done'))]);
    const { entries, callIds } = spine;

    expect(spine.compaction({ drop: ['1', '2', '3'], insert: [{ before: '4', summaries: [summary('summary')] }] }, 'compaction (test)')).toEqual({ kind: 'staged', records: 0 });
    expect(spine.entries).toBe(entries);
    expect(spine.callIds).toBe(callIds);
    expect(spine.entries.map((entry) => [entry.id, entry.seq, entry.kind])).toEqual([['5.0', 5, 'summary'], ['4', 4, 'decision']]);
    expect(spine.callIds.size).toBe(0);
    expect(spine.append({ kind: 'entry', entry: 'opening', input: 'next' }).id).toBe('6');
  });

  test('pinned is the open calls\' decision, the final decision and its answers', () => {
    const spine = stage([GO, msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])), result('t1', 'r')]);

    expect(spine.pinned()).toEqual(new Set(['2', '3']));

    spine.answer(toolResult('t2', 'r'));
    spine.append({ kind: 'entry', entry: 'decision', op: 'finish', text: 'done' });

    expect(spine.pinned()).toEqual(new Set(['5']));
  });
});

describe('a bare spine\'s compaction', () => {
  test('naming a dead entry is VALIDATION_FAILED, the caller\'s mistake, and leaves the spine and its numbering as they were', () => {
    const spine = stage([GO, msg(assistantText('ok'))]);
    const ops = [{ drop: ['9'] }, { drop: ['1'], insert: [{ before: '1', summaries: [summary('x')] }] }, { insert: [{ before: '9', summaries: [summary('x')] }] }];

    for (const op of ops) {
      expect(() => spine.compaction(op, 'compaction (test)')).toThrow(expect.objectContaining({ code: 'VALIDATION_FAILED' }));
    }

    expect(spine.entries.map((entry) => entry.id)).toEqual(['1', '2']);
    expect(spine.append({ kind: 'entry', entry: 'opening', input: 'next' }).id).toBe('3');
  });

  test('a live entry the fold refuses to drop is SESSION_LOG_CORRUPT, and leaves the spine and its numbering as they were', () => {
    const spine = stage([GO, msg(assistantText('ok'))]);

    expect(failureOf(() => spine.compaction({ drop: ['2'] }, 'compaction (test)'))).toBe('SESSION_LOG_CORRUPT/compaction-names-pinned');
    expect(spine.entries.map((entry) => entry.id)).toEqual(['1', '2']);
    expect(spine.append({ kind: 'entry', entry: 'opening', input: 'next' }).id).toBe('3');
  });
});

// The live spine and the fold apply the same rules, so a writer's cursor and a hydrate agree entry for entry.
describe('the live spine agrees with the fold', () => {
  test('appends, one answer per result and a compaction give the entries a fold of the same records gives', () => {
    const bodies: SessionRecordBody[] = [
      msg(userText('go')),
      msg(assistantText('ok')),
      msg(userText('again')),
      msg(assistantToolUse(['t1', 'a'], ['t2', 'b'])),
      result('t1', 'r1'),
      result('t2', 'r2'),
      msg(assistantText('done')),
      { kind: 'compaction', reason: 'compaction', drop: ['1', '2'], insert: [{ before: '3', summaries: [summary('summary'), summary('noted')] }] },
    ];
    const spine = stage(bodies);
    const folded = foldOf(bodies);

    expect([...spine.entries]).toEqual([...folded.entries]);
    expect(spine.entries.map((entry) => entry.id)).toEqual(['8.0', '8.1', '3', '4', '5', '6', '7']);
  });
});

// The actions a reply of these calls records.
function actionsOf(...calls: Array<[string, string]>): RecordedAction[] {
  return calls.map(([id, name]) => ({ id, name, input: {} }));
}

describe('repeatedActionId', () => {
  test('returns the first action id the held set holds', () => {
    const held = stage([GO, msg(assistantToolUse(['t1', 'a'])), result('t1', 'r')]).callIds;

    expect(repeatedActionId(held, actionsOf(['t2', 'a'], ['t1', 'a']))).toBe('t1');
  });

  test('returns an id the decision holds twice, with an empty held set', () => {
    expect(repeatedActionId(new Set(), actionsOf(['t1', 'a'], ['t2', 'a'], ['t1', 'b']))).toBe('t1');
  });

  test('returns nothing for fresh ids, or a decision with no actions', () => {
    const held = new Set(['t1']);

    expect([repeatedActionId(held, actionsOf(['t2', 'a'], ['t3', 'a'])), repeatedActionId(held, undefined), repeatedActionId(held, [])]).toEqual([undefined, undefined, undefined]);
  });

  test('detects duplicates in large batches (> 8 actions) via the Set path', () => {
    const fresh = actionsOf(...Array.from({ length: 10 }, (_, i): [string, string] => [`t${i}`, 'a']));
    const withDup = [...fresh, { id: 't5', name: 'b', input: {} }];

    expect(repeatedActionId(new Set(), fresh)).toBeUndefined();
    expect(repeatedActionId(new Set(), withDup)).toBe('t5');
    expect(repeatedActionId(new Set(['t9']), fresh)).toBe('t9');
  });
});

// The live check and the fold must refuse the same responses, or a live turn writes a log its own
// next hydrate refuses.
describe('the live check agrees with the fold', () => {
  const base: SessionRecordBody[] = [GO, msg(assistantToolUse(['t1', 'a'])), result('t1', 'r'), msg(assistantText('ok'))];
  const dropped: SessionRecordBody[] = [...base, { kind: 'compaction', reason: 'compaction', drop: ['2', '3'] }];

  function foldRefuses(bodies: readonly SessionRecordBody[], response: SessionRecordBody): boolean {
    try {
      foldOf([...bodies, response]);

      return false;
    }
    catch (error) {
      if (isRokeError(error) && error.details.reason === 'duplicate-action-id') {
        return true;
      }

      throw error;
    }
  }

  const cases: Array<[string, readonly SessionRecordBody[], ReturnType<typeof assistantToolUse>, boolean]> = [
    ['an id the spine holds', base, assistantToolUse(['t1', 'a']), true],
    ['a fresh id', base, assistantToolUse(['t2', 'a']), false],
    ['an id the response holds twice', base, assistantToolUse(['t2', 'a'], ['t2', 'b']), true],
    ['an id a drop removed', dropped, assistantToolUse(['t1', 'a']), false],
  ];

  for (const [name, bodies, response, refused] of cases) {
    test(`${name}: both ${refused ? 'refuse' : 'accept'}`, () => {
      const decision = msg(response);
      const live = repeatedActionId(stage(bodies).callIds, decision.kind === 'entry' && decision.entry === 'decision' ? decision.actions : undefined) !== undefined;

      expect([live, foldRefuses(bodies, decision)]).toEqual([refused, refused]);
    });
  }
});
