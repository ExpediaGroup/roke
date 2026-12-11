import { describe, expect, test } from 'bun:test';
import { createSpine } from './spine.js';
import { reading } from './entry-reading.js';
import type { SpineEntry } from '../core/index.js';

function folded(): SpineEntry {
  const spine = createSpine();
  spine.append({ kind: 'entry', entry: 'opening', input: 'hi' });

  return spine.entries[0]!;
}

function fresh(): object {
  return {};
}

describe('reading', () => {
  test('a folded entry keeps its first reader\'s reading: made once, the same value after', () => {
    const entry = folded();
    let made = 0;

    function read(): object {
      ++made;

      return {};
    }

    expect(reading(entry, read)).toBe(reading(entry, read));
    expect(made).toBe(1);
  });

  test('a second reader is made on every call and never takes the place', () => {
    const entry = folded();

    function first(): object {
      return { by: 'first' };
    }

    function second(): object {
      return { by: 'second' };
    }

    const kept = reading(entry, first);

    expect(reading(entry, second)).not.toBe(reading(entry, second));
    expect(reading(entry, second)).toEqual({ by: 'second' });
    expect(reading(entry, first)).toBe(kept);
  });

  test('an entry the fold did not make keeps nothing', () => {
    const literal = { ...folded() };

    expect(reading(literal, fresh)).not.toBe(reading(literal, fresh));
  });

  test('the entry stays a frozen plain object with only its own keys', () => {
    const entry = folded();
    const before = JSON.stringify(entry);

    reading(entry, fresh);

    expect(Object.isFrozen(entry)).toBe(true);
    expect(JSON.stringify(entry)).toBe(before);
    expect(Object.getPrototypeOf(entry)).toBe(Object.prototype);
    expect(entry).toStrictEqual({ ...entry });
    expect(structuredClone(entry)).toStrictEqual({ ...entry });
  });
});
