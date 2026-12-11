import { describe, expect, expectTypeOf, test } from 'bun:test';
import type { EntryKind } from '../types/model.js';
import type { SearchableText, SearchHit } from './record-store.js';

describe('a store indexes an entry by its kind', () => {
  test('indexed text and a hit name the entry\'s kind, and no chat role', () => {
    const noRole: 'role' extends keyof SearchableText | keyof SearchHit ? never : true = true;

    expect(noRole).toBe(true);
    expectTypeOf<SearchableText['kind']>().toEqualTypeOf<EntryKind>();
    expectTypeOf<SearchHit['kind']>().toEqualTypeOf<EntryKind>();
  });
});
