// Tests for the formatting helpers: sizes, durations, stand-in detection and
// collection names.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import { formatBytes, formatMicros, isStandIn, NAME_PATTERN, tombstoneRatio } from './format';

describe('format helpers', () => {
  it('formats sizes and durations', () => {
    expect(formatBytes(244)).toBe('244 B');
    expect(formatBytes(190888)).toBe('186.4 KiB');
    expect(formatBytes(5 * 1024 * 1024)).toBe('5.0 MiB');
    expect(formatMicros(67)).toBe('67 µs');
    expect(formatMicros(1500)).toBe('1.50 ms');
  });

  it('recognises the offline stand-ins and collection names', () => {
    expect(isStandIn('hashing-stand-in-384')).toBe(true);
    expect(isStandIn('extractive-stand-in')).toBe(true);
    expect(isStandIn('text-embedding-3-small')).toBe(false);
    expect(tombstoneRatio({ vectors: 3, tombstones: 1 })).toBe(0.25);
    expect(tombstoneRatio({ vectors: 0, tombstones: 0 })).toBe(0);
    expect(NAME_PATTERN.test('larkspur_2')).toBe(true);
    expect(NAME_PATTERN.test('Bad Name')).toBe(false);
  });
});
