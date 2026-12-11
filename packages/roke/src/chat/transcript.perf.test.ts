import { describe, expect, test } from 'bun:test';
import type { SpineEntry } from '../core/index.js';
import { createSpine } from '../runtime/index.js';
import type { Spine } from '../runtime/index.js';
import { median } from '../runtime/perf.fixtures.js';
import { messageOf, messagesOf } from './transcript.js';

const EXCHANGES = 16_000;
const ROUNDS = 5;

// Retained bytes per entry of the first projection of fold-made entries: the message each entry
// keeps, its blocks, and anything kept to find it again. Bytes do not move with load. Derived on
// Apple silicon, Bun 1.4.2, six runs of five rounds each, at this size.
//
// A decision records its words and actions, not blocks, so its message's blocks are built by the
// projection, once, and kept in the reading. Over decisions: kept as the entry's reading, 121.7 B per
// entry (worst round 124.7); a `WeakMap` keyed by the entry, the regression this guards, 154.4 (best
// 154.4). The bound, 145, is 1.16x the first's worst round (124.7) and under the second's best.
const BOUND = 145;

// An opening holds a value, so its message's blocks are built by the projection too: a string
// opening costs what a text finish does. Over openings and decisions: kept as the reading, 121.6 B
// per entry (worst round 122.0); the `WeakMap` regression, 154.4 (best 154.4). The same bound.
const OPENINGS_BOUND = 145;

// An act of one action, read alone: its message, the one `tool_use` block a layout-less decision
// is sent and what keeps it. Built as one literal, 128.0 B per act (worst round 134.7, the first);
// a block built by spreading the call, and a blocks array that starts empty and grows, the
// regression this guards, 160.0 (best round 159.8). Six runs of five rounds each, as above. The
// bound, 144, is 1.12x the first's median (128.0), 1.07x its worst round (134.7), and under the
// second's best (159.8).
const ACTS_BOUND = 144;

function heapUsed(): number {
  Bun.gc(true);
  Bun.gc(true);

  return process.memoryUsage().heapUsed;
}

function foldedEntries(openings: boolean): readonly SpineEntry[] {
  const spine = createSpine();

  for (let i = 0; i < EXCHANGES; ++i) {
    spine.append(openings ? { kind: 'entry', entry: 'opening', input: `turn ${i}` } : { kind: 'entry', entry: 'decision', op: 'finish', text: `turn ${i}` });
    spine.append({ kind: 'entry', entry: 'decision', op: 'finish', text: `done ${i}` });
  }

  return spine.entries;
}

function bytesPerEntry(openings: boolean): number {
  const entries = foldedEntries(openings);
  const before = heapUsed();
  const messages = messagesOf(entries);
  const after = heapUsed();

  expect(messages).toHaveLength(entries.length);

  return (after - before) / entries.length;
}

function foldedActs(): Spine {
  const spine = createSpine();

  for (let i = 0; i < EXCHANGES; ++i) {
    spine.append({ kind: 'entry', entry: 'decision', op: 'act', actions: [{ id: `t${i}`, name: 'lookup', input: { q: i } }] });
    spine.append({ kind: 'entry', entry: 'answer', actionId: `t${i}`, status: 'success', output: 'ok' });
  }

  return spine;
}

// Each round's spine is held to the end: one freed inside a later round's count would make it negative.
function bytesPerAct(held: Spine[]): number {
  const spine = foldedActs();
  const entries = spine.entries;

  held.push(spine);

  const before = heapUsed();
  let sent = 0;

  for (let i = 0; i < entries.length; i += 2) {
    sent += messageOf(entries[i]!) === undefined ? 0 : 1;
  }

  const after = heapUsed();

  expect(sent).toBe(EXCHANGES);

  return (after - before) / EXCHANGES;
}

function actsMedian(): number {
  const held: Spine[] = [];
  const samples: number[] = [];

  for (let round = 0; round < ROUNDS; ++round) {
    samples.push(bytesPerAct(held));
  }

  expect(samples).toHaveLength(ROUNDS);
  expect(held).toHaveLength(ROUNDS);

  return median(samples);
}

function medianOf(openings: boolean): number {
  const samples: number[] = [];

  for (let round = 0; round < ROUNDS; ++round) {
    samples.push(bytesPerEntry(openings));
  }

  expect(samples).toHaveLength(ROUNDS);

  return median(samples);
}

describe('the chat projection\'s retained heap', () => {
  test(`the first projection of ${2 * EXCHANGES} folded decisions keeps under ${BOUND} B per entry`, () => {
    expect(medianOf(false)).toBeLessThan(BOUND);
  }, 60_000);

  test(`the first projection of ${EXCHANGES} string openings and as many decisions keeps under ${OPENINGS_BOUND} B per entry`, () => {
    expect(medianOf(true)).toBeLessThan(OPENINGS_BOUND);
  }, 60_000);

  test(`reading ${EXCHANGES} folded acts of one action each keeps under ${ACTS_BOUND} B per act`, () => {
    expect(actsMedian()).toBeLessThan(ACTS_BOUND);
  }, 60_000);
});
