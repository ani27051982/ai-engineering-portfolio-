// Tests for the money, amount parsing and label helpers.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import { label, money, parseMajor, shortId } from './format';

describe('money', () => {
  it('formats minor units with two decimals', () => {
    expect(money(123456, 'EUR')).toBe('€1,234.56');
    expect(money(5, 'USD')).toBe('US$0.05');
    expect(money(100, 'GBP')).toBe('£1.00');
  });

  it('falls back for an unknown currency code', () => {
    expect(money(250, 'X')).toBe('2.50 X');
  });
});

describe('parseMajor', () => {
  it('turns major units into integer minor units without floating point', () => {
    expect(parseMajor('12.5')).toBe(1250);
    expect(parseMajor('0.29')).toBe(29);
    expect(parseMajor(' 40 ')).toBe(4000);
    expect(parseMajor('1234567.89')).toBe(123456789);
  });

  it('rejects zero, negatives, three decimals and text', () => {
    for (const bad of ['0', '0.00', '-1', '1.234', 'ten', '', '1e3']) {
      expect(parseMajor(bad)).toBeNull();
    }
  });
});

describe('labels', () => {
  it('lower-cases snake case', () => {
    expect(label('PARTIALLY_REFUNDED')).toBe('partially refunded');
    expect(label('missing_in_file')).toBe('missing in file');
  });

  it('shortens long ids', () => {
    expect(shortId('pay_649d2ed7eab0658b00a7ac67')).toBe('pay_649d2ed7…');
    expect(shortId('rec_1')).toBe('rec_1');
  });
});
