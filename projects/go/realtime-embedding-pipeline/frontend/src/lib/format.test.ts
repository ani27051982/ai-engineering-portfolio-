// Tests for the formatting helpers: durations, rates, percentages, times,
// operations, dates and citations.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import {
  dateToRFC3339,
  formatMs,
  formatPercent,
  formatRate,
  formatTime,
  opLabel,
  splitCitations,
} from './format';

describe('format', () => {
  it('formats milliseconds with sensible units', () => {
    expect(formatMs(0)).toBe('0 ms');
    expect(formatMs(0.4)).toBe('0.4 ms');
    expect(formatMs(13.32)).toBe('13.3 ms');
    expect(formatMs(666.75)).toBe('667 ms');
    expect(formatMs(1773.57)).toBe('1.77 s');
  });

  it('formats rates and percentages', () => {
    expect(formatRate(19.2)).toBe('19.2/s');
    expect(formatRate(6993.4)).toBe('6,993/s');
    expect(formatPercent(0.1582)).toBe('15.8%');
  });

  it('treats a zero Go time as empty', () => {
    expect(formatTime('0001-01-01T00:00:00Z')).toBe('');
    expect(formatTime(undefined)).toBe('');
    expect(formatTime('2026-11-05T19:59:53Z')).not.toBe('');
  });

  it('names change operations', () => {
    expect(opLabel('c')).toBe('create');
    expect(opLabel('d')).toBe('delete');
    expect(opLabel('x')).toBe('x');
  });

  it('turns a date input into RFC 3339', () => {
    expect(dateToRFC3339('2026-11-03')).toBe('2026-11-03T00:00:00Z');
    expect(dateToRFC3339('')).toBeUndefined();
  });

  it('splits citation markers out of an answer', () => {
    expect(splitCitations('Wait for it [1]. Then refund [2]')).toEqual([
      { text: 'Wait for it ' },
      { n: 1 },
      { text: '. Then refund ' },
      { n: 2 },
    ]);
    expect(splitCitations('no markers')).toEqual([{ text: 'no markers' }]);
  });
});
