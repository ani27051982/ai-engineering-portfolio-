// Tests for the filter builder: value typing, AND clauses, range bound checks
// and raw JSON parsing.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import { buildFilter, parseFilterJson, parseValue, parseVector, resolveFilter } from './filter';

describe('filter builder', () => {
  it('types values like JSON and keeps the rest as strings', () => {
    expect(parseValue('42')).toBe(42);
    expect(parseValue('-1.5e3')).toBe(-1500);
    expect(parseValue('true')).toBe(true);
    expect(parseValue('null')).toBeNull();
    expect(parseValue(' volume-snapshots ')).toBe('volume-snapshots');
  });

  it('builds one clause, or an AND of several, skipping rows without a key', () => {
    expect(buildFilter([{ key: '', op: 'eq', value: 'x' }])).toBeUndefined();
    expect(buildFilter([{ key: 'topic', op: 'eq', value: 'billing' }])).toEqual({
      eq: { key: 'topic', value: 'billing' },
    });
    expect(
      buildFilter([
        { key: 'topic', op: 'in', value: 'billing, dns' },
        { key: 'year', op: 'gte', value: '2024' },
        { key: 'draft', op: 'ne', value: 'true' },
        { key: 'owner', op: 'exists', value: '' },
        { key: '', op: 'eq', value: '' },
      ]),
    ).toEqual({
      and: [
        { in: { key: 'topic', values: ['billing', 'dns'] } },
        { range: { key: 'year', gte: 2024 } },
        { not: { eq: { key: 'draft', value: true } } },
        { exists: { key: 'owner' } },
      ],
    });
  });

  it('rejects a range bound that is not a number', () => {
    expect(() => buildFilter([{ key: 'year', op: 'lte', value: 'soon' }])).toThrow(
      '"year" needs a number',
    );
  });

  it('parses raw JSON filters and vectors', () => {
    expect(parseFilterJson('  ')).toBeUndefined();
    expect(parseFilterJson('{"exists":{"key":"a"}}')).toEqual({ exists: { key: 'a' } });
    expect(() => parseFilterJson('[1]')).toThrow('a filter is a JSON object');
    expect(parseVector('[0.1, 0.2 0.3]')).toEqual([0.1, 0.2, 0.3]);
    expect(() => parseVector('1, x')).toThrow('numbers only');
    expect(
      resolveFilter({
        rows: [{ key: 'a', op: 'eq', value: '1' }],
        raw: '{"exists":{"key":"b"}}',
        useRaw: true,
      }),
    ).toEqual({ exists: { key: 'b' } });
  });
});
