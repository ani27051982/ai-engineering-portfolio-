// Tests for the formatting helpers: missing values, unparseable dates, numbers,
// snake case values and shortened hashes.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';
import { formatDateTime, formatNumber, formatTime, humanize, shortHash } from './format';

describe('format helpers', () => {
  it('shows a dash for missing dates and the raw value for unparseable ones', () => {
    expect(formatDateTime(null)).toBe('-');
    expect(formatDateTime(undefined)).toBe('-');
    expect(formatDateTime('')).toBe('-');
    expect(formatDateTime('not a date')).toBe('not a date');
    expect(formatDateTime('2026-03-01T10:20:30Z')).toMatch(/2026/);
    expect(formatTime('not a date')).toBe('not a date');
    expect(formatTime(Date.UTC(2026, 2, 1, 10, 20, 30))).toMatch(/\d{2}.\d{2}.\d{2}/);
  });

  it('formats numbers with at most the given digits', () => {
    expect(formatNumber(null)).toBe('-');
    expect(formatNumber(undefined)).toBe('-');
    expect(formatNumber(3.14159, 2)).toBe((3.14).toLocaleString());
    expect(formatNumber(2.6)).toBe((3).toLocaleString());
  });

  it('humanizes snake and kebab case and shortens long hashes only', () => {
    expect(humanize('rate_limited-by_tool')).toBe('rate limited by tool');
    expect(humanize('')).toBe('-');
    expect(humanize(null)).toBe('-');
    expect(shortHash('0123456789abcdef')).toBe('0123456789ab...');
    expect(shortHash('abc')).toBe('abc');
    expect(shortHash('0123456789', 4)).toBe('0123...');
  });
});
