// Tests for the formatters: compact counts, dollar amounts, ratios, latencies
// and reason labels.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import {
  formatCount,
  formatMs,
  formatPercent,
  formatUsd,
  isStandIn,
  reasonLabel,
  totalOf,
} from './format';

describe('format', () => {
  it('counts in full under 10,000 and compact above', () => {
    expect(formatCount(9999)).toBe('9,999');
    expect(formatCount(12_900)).toBe('12.9K');
    expect(formatCount(40_000_000)).toBe('40M');
  });

  it('keeps small dollar amounts non-zero', () => {
    expect(formatUsd(0)).toBe('$0');
    expect(formatUsd(0.000152)).toBe('$0.00015');
    expect(formatUsd(0.25)).toBe('$0.2500');
    expect(formatUsd(12.5)).toBe('$12.50');
  });

  it('formats ratios, latencies and totals', () => {
    expect(formatPercent(0.4)).toBe('40.0%');
    expect(formatPercent(0.00001)).toBe('<0.1%');
    expect(formatMs(75)).toBe('75 ms');
    expect(formatMs(1500)).toBe('1.50 s');
    expect(formatMs(null)).toBe('-');
    expect(totalOf({ allowed: 1, redacted: 2, blocked: 2, error: 0 })).toBe(5);
  });

  it('recognises the stand-in and labels reason codes', () => {
    expect(isStandIn('stand-in')).toBe(true);
    expect(isStandIn('standin')).toBe(true);
    expect(isStandIn('openai')).toBe(false);
    expect(reasonLabel('pii_blocked')).toBe('Personal data or secret in prompt');
    expect(reasonLabel('something_new')).toBe('something new');
  });
});
