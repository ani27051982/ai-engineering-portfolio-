// Tests for span helpers: UTF-8 byte offset mapping and splitting text around
// findings.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import type { Finding } from '../api/types';
import { byteToIndex, segment } from './spans';

const f = (start: number, end: number, kind = 'email'): Finding => ({
  kind,
  rule: kind,
  action: 'redact',
  start,
  end,
  text_index: 0,
});

describe('byteToIndex', () => {
  it('is the identity for ASCII', () => {
    expect(byteToIndex('hello', 3)).toBe(3);
  });

  it('maps UTF-8 byte offsets past multi-byte characters', () => {
    // "é" is 2 bytes, "€" 3 bytes, the emoji 4 bytes and two UTF-16 units
    const text = 'é€\u{1F600}a';
    expect(byteToIndex(text, 2)).toBe(1);
    expect(byteToIndex(text, 5)).toBe(2);
    expect(byteToIndex(text, 9)).toBe(4);
    expect(text.slice(byteToIndex(text, 9))).toBe('a');
  });
});

describe('segment', () => {
  it('splits text around findings reported in bytes', () => {
    const text = 'Grüße an ana@example.com bitte';
    const start = new TextEncoder().encode('Grüße an ').length;
    const end = start + 'ana@example.com'.length;
    const parts = segment(text, [f(start, end)]);
    expect(parts.map((p) => p.text)).toEqual(['Grüße an ', 'ana@example.com', ' bitte']);
    expect(parts[1]?.finding?.kind).toBe('email');
  });

  it('keeps the first of overlapping findings and ignores empty ones', () => {
    const parts = segment('0123456789', [f(2, 6, 'phone'), f(4, 8, 'card'), f(9, 9)]);
    expect(parts.map((p) => [p.text, p.finding?.kind])).toEqual([
      ['01', undefined],
      ['2345', 'phone'],
      ['6789', undefined],
    ]);
  });
});
