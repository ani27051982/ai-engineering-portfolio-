// Tests for the format helpers: simulated clock, short hashes, names, risk
// tones and the stand-in check.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import { humanize, isStandIn, riskTone, shortHash, simTime } from './format';

describe('format helpers', () => {
  it('formats the simulated clock, hashes and names', () => {
    expect(simTime('2026-03-14T10:12:00Z')).toBe('10:12');
    expect(shortHash('4e33bd908efd0123456789')).toBe('4e33bd908efd');
    expect(humanize('awaiting_approval')).toBe('awaiting approval');
    expect(riskTone('low')).toBe('green');
    expect(riskTone('critical')).toBe('red');
    expect(isStandIn('standin')).toBe(true);
    expect(isStandIn('gpt-4o-mini')).toBe(false);
  });
});
