// Tests for format helpers: citation markers in answers, stand-in labels,
// percentages and upload types.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import { acceptedFile, formatDate, isStandIn, percent, splitAnswer } from './format';

describe('splitAnswer', () => {
  it('turns known citation numbers into markers', () => {
    expect(splitAnswer('Leave is 27 days [1]. Carry over 5 [2][3].', [1, 2, 3])).toEqual([
      { kind: 'text', text: 'Leave is 27 days ' },
      { kind: 'cite', n: 1 },
      { kind: 'text', text: '. Carry over 5 ' },
      { kind: 'cite', n: 2 },
      { kind: 'cite', n: 3 },
      { kind: 'text', text: '.' },
    ]);
  });

  it('leaves unknown numbers as text', () => {
    expect(splitAnswer('See clause [7] and [1]', [1])).toEqual([
      { kind: 'text', text: 'See clause [7] and ' },
      { kind: 'cite', n: 1 },
    ]);
  });

  it('returns plain text when nothing is cited', () => {
    expect(splitAnswer('Not found in the documents.', [])).toEqual([
      { kind: 'text', text: 'Not found in the documents.' },
    ]);
  });
});

describe('helpers', () => {
  it('labels stand-ins', () => {
    expect(isStandIn('extractive-stand-in')).toBe(true);
    expect(isStandIn('hashing-stand-in-1024')).toBe(true);
    expect(isStandIn('openai:gpt-4o-mini')).toBe(false);
    expect(isStandIn(undefined)).toBe(false);
  });

  it('formats percentages and dates', () => {
    expect(percent(0.456)).toBe('46%');
    expect(percent(1, 1)).toBe('100.0%');
    expect(formatDate('2026-12-16T10:29:23+00:00')).toBe('2026-12-16 10:29 UTC');
    expect(formatDate('not a date')).toBe('not a date');
  });

  it('accepts only the upload types the API ingests', () => {
    expect(acceptedFile('Handbook.PDF')).toBe(true);
    expect(acceptedFile('notes.md')).toBe(true);
    expect(acceptedFile('a.txt')).toBe(true);
    expect(acceptedFile('sheet.xlsx')).toBe(false);
  });
});
