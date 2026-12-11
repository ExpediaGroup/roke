import { describe, it, expect } from 'bun:test';
import { clip, clipBytes } from './clip.js';

describe('clip', () => {
  it('takes the first chars code units', () => {
    expect(clip('abcdef', 3)).toBe('abc');
  });

  it('returns the whole text when it is shorter than chars', () => {
    expect(clip('abc', 10)).toBe('abc');
  });

  it('drops a high surrogate it would otherwise end on', () => {
    expect(clip('a😀b', 2)).toBe('a');
  });

  it('keeps a complete surrogate pair', () => {
    expect(clip('a😀b', 3)).toBe('a😀');
  });
});

describe('clipBytes', () => {
  it('returns the same string when its UTF-8 fits', () => {
    const text = 'héllo';

    expect(clipBytes(text, 6)).toBe(text);
  });

  it('cuts on a code point for two-, three- and four-byte characters', () => {
    expect(clipBytes('aéb', 2)).toBe('a');
    expect(clipBytes('aéb', 3)).toBe('aé');
    expect(clipBytes('a€b', 3)).toBe('a');
    expect(clipBytes('a€b', 4)).toBe('a€');
    expect(clipBytes('a😀b', 4)).toBe('a');
    expect(clipBytes('a😀b', 5)).toBe('a😀');
  });

  it('counts bytes, not code units', () => {
    expect(clipBytes('ééé', 4)).toBe('éé');
  });

  it('returns empty string for non-positive byte limits', () => {
    expect(clipBytes('abc', 0)).toBe('');
    expect(clipBytes('abc', -5)).toBe('');
    expect(clipBytes('abc', Number.NaN)).toBe('');
  });

  it('matches TextEncoder.encodeInto across ASCII, multi-byte, surrogate pairs, and lone surrogates', () => {
    const encoder = new TextEncoder();
    const samples = [
      'a😀bé€😀c',
      '😀😀😀',
      `a\uD800b`,
      `a\uDC00b`,
      `a\uD800`,
      '€€€€',
    ];

    for (const sample of samples) {
      const totalBytes = encoder.encode(sample).byteLength;
      for (let limit = 0; limit <= totalBytes + 2; ++limit) {
        const expected = sample.slice(0, encoder.encodeInto(sample, new Uint8Array(limit)).read);
        expect(clipBytes(sample, limit)).toBe(expected);
      }
    }
  });
});
