// Tests for format helpers: document ids from file names, stand-in detection
// and time formatting.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import { formatMicros, ID_PATTERN, idFromFileName, isStandIn, totalMicros } from './format';

describe('format helpers', () => {
  it('derives valid document ids from file names', () => {
    expect(idFromFileName('Q3 Plan (final).md')).toBe('q3-plan-final');
    expect(idFromFileName('__notes.txt')).toBe('notes');
    expect(ID_PATTERN.test(idFromFileName('Ünïcode name.md'))).toBe(true);
  });

  it('recognises the offline stand-ins', () => {
    expect(isStandIn('extractive-stand-in')).toBe(true);
    expect(isStandIn('hashing-stand-in-384')).toBe(true);
    expect(isStandIn('openai:gpt-4o-mini')).toBe(false);
    expect(isStandIn(undefined)).toBe(false);
  });

  it('formats microseconds and totals', () => {
    expect(formatMicros(1153)).toBe('1.15 ms');
    expect(formatMicros(25_400)).toBe('25 ms');
    expect(formatMicros(undefined)).toBe('-');
    expect(totalMicros({ total: 9, embed: 3 })).toBe(9);
    expect(totalMicros({ a: 1, b: 2 })).toBe(3);
    expect(totalMicros(null)).toBeUndefined();
  });
});
