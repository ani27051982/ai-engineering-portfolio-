// Tests for the chart scale helpers: axis ticks and bar paths rounded at the
// data end.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import { niceTicks, roundedRight, roundedTop } from './scale';

describe('niceTicks', () => {
  it('rounds the axis up to clean steps from zero', () => {
    expect(niceTicks(5)).toEqual([0, 2, 4, 6]);
    expect(niceTicks(97)).toEqual([0, 25, 50, 75, 100]);
    expect(niceTicks(1)).toEqual([0, 0.25, 0.5, 0.75, 1]);
  });

  it('has an axis even with no data', () => {
    expect(niceTicks(0)).toEqual([0, 1]);
  });
});

describe('bar paths', () => {
  it('rounds the data end only, capped by the bar size', () => {
    expect(roundedTop(0, 0, 10, 20)).toBe('M0,20V4Q0,0 4,0H6Q10,0 10,4V20Z');
    // a 2px tall segment cannot take a 4px radius
    expect(roundedTop(0, 0, 10, 2)).toContain('V2Q0,0 2,0');
    expect(roundedRight(0, 0, 30, 16)).toBe('M0,0H26Q30,0 30,4V12Q30,16 26,16H0Z');
  });
});
