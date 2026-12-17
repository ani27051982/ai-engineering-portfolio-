// Tests for the display helpers: latency, cost, rate and time formatting and
// the overall evaluator pass rate.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import {
  formatCount,
  formatMs,
  formatRate,
  formatTime,
  formatUsd,
  overallPassRate,
  rateTone,
} from './format';

describe('format', () => {
  it('shows milliseconds below a second and seconds above', () => {
    expect(formatMs(434.4)).toBe('434 ms');
    expect(formatMs(3776)).toBe('3.78 s');
    expect(formatMs(null)).toBe('-');
  });

  it('keeps sub-cent costs readable and shows unpriced as a dash', () => {
    expect(formatUsd(0.000535)).toBe('$0.000535');
    expect(formatUsd(0.2813525)).toBe('$0.2814');
    expect(formatUsd(0)).toBe('$0');
    expect(formatUsd(null)).toBe('-');
  });

  it('formats rates, counts and UTC times', () => {
    expect(formatRate(0.9375)).toBe('93.8%');
    expect(formatRate(null)).toBe('-');
    expect(formatCount(25693)).toBe('25,693');
    expect(formatTime('2026-12-01T13:11:00.000Z')).toBe('2026-12-01 13:11:00 UTC');
    expect(formatTime(null)).toBe('-');
  });

  it('pools evaluator tallies into one pass rate', () => {
    expect(
      overallPassRate({
        json_schema: { total: 30, passed: 30, pass_rate: 1 },
        llm_judge: { total: 10, passed: 6, pass_rate: 0.6 },
      }),
    ).toBe(0.9);
    expect(overallPassRate({})).toBeNull();
  });

  it('colours rates by threshold', () => {
    expect(rateTone(0.97)).toBe('green');
    expect(rateTone(0.85)).toBe('amber');
    expect(rateTone(0.5)).toBe('red');
    expect(rateTone(null)).toBe('neutral');
  });
});
