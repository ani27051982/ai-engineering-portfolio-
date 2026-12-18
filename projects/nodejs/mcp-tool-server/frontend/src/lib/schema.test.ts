// Tests for the JSON Schema helpers that build example arguments and describe
// tool fields.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';
import { statusTool, summaryTool, ticketTool } from '../test/fixtures';
import { describeFields, exampleArgs, exampleValue } from './schema';

describe('schema helpers', () => {
  it('builds arguments that fill required fields and show defaults', () => {
    expect(exampleArgs(statusTool.input_schema)).toEqual({ service: 'shipment-api' });
    expect(exampleArgs(summaryTool.input_schema)).toEqual({ incident_id: 'INC-2042' });
    expect(exampleArgs(ticketTool.input_schema)).toEqual({
      service: 'shipment-api',
      severity: 'sev1',
      title: 'Invoice queue backlog',
      description: '',
      reporter_email: 'oncall@example.com',
      dry_run: true,
    });
  });

  it('falls back on the type and limits for fields it has no example for', () => {
    expect(
      exampleArgs({
        type: 'object',
        properties: {
          code: { type: 'string', minLength: 3 },
          count: { type: 'integer', minimum: 5 },
          flag: { type: 'boolean' },
          optional: { type: 'string' },
        },
        required: ['code', 'count', 'flag'],
      }),
    ).toEqual({ code: 'xxx', count: 5, flag: false });
  });

  it('describes each field with its constraints', () => {
    const rows = describeFields(ticketTool.input_schema);
    expect(rows.map((r) => [r.name, r.required])).toEqual([
      ['service', true],
      ['severity', true],
      ['title', true],
      ['description', false],
      ['reporter_email', true],
      ['dry_run', false],
    ]);
    expect(rows.find((r) => r.name === 'title')?.constraints).toEqual([
      'min length 5',
      'max length 120',
    ]);
    expect(rows.find((r) => r.name === 'dry_run')?.constraints).toEqual(['default true']);
  });
});

describe('exampleValue', () => {
  it('uses the first enum value, emails, empty arrays, nested objects and null', () => {
    expect(exampleValue('level', { type: 'string', enum: ['low', 'high'] })).toBe('low');
    expect(exampleValue('contact', { type: 'string', format: 'email' })).toBe(
      'someone@example.com',
    );
    expect(exampleValue('tags', { type: 'array' })).toEqual([]);
    expect(exampleValue('ratio', { type: ['null', 'number'] })).toBe(0);
    expect(
      exampleValue('meta', {
        type: 'object',
        properties: { name: { type: 'string' } },
        required: ['name'],
      }),
    ).toEqual({ name: 'x' });
    expect(exampleValue('anything', {})).toBeNull();
  });
});
