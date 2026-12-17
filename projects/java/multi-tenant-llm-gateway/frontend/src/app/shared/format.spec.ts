// Tests for the number, dollar, percent and time formatters, stand-in detection
// and CSV export.
//
// Author: Animesh Kumar Dubey

import { toCsv } from '../features/usage/usage-csv';
import { formatInt, formatPercent, formatTime, formatUsd, isStandIn } from './format';

describe('format helpers', () => {
  it('formats integers, dollars and percentages', () => {
    expect(formatInt(1234567)).toBe('1,234,567');
    expect(formatInt(null)).toBe('–');
    expect(formatUsd(0)).toBe('$0.00');
    expect(formatUsd(12.5)).toBe('$12.50');
    expect(formatUsd(0.0002145)).toBe('$0.000215');
    expect(formatPercent(1, 4)).toBe('25.0 %');
    expect(formatPercent(1, 0)).toBeNull();
  });

  it('formats instants and keeps unparseable values', () => {
    expect(formatTime(undefined)).toBe('–');
    expect(formatTime('not a date')).toBe('not a date');
    expect(formatTime('2026-12-16T10:05:31Z')).toMatch(/Dec 2026/);
  });

  it('marks the offline providers as stand-ins', () => {
    expect(isStandIn('echo')).toBe(true);
    expect(isStandIn('failing')).toBe(true);
    expect(isStandIn('openai')).toBe(false);
    expect(isStandIn(null)).toBe(false);
  });
});

describe('toCsv', () => {
  it('writes a header and quotes fields, neutralising spreadsheet formulas', () => {
    const csv = toCsv([
      {
        requestId: 'req-1',
        occurredAt: '2026-12-16T10:00:00Z',
        model: '=HYPERLINK("x")',
        provider: null,
        providerModel: 'a,b',
        cacheHit: true,
        promptTokens: 1,
        completionTokens: 2,
        totalTokens: 3,
        costUsd: 0.5,
      },
    ]);
    const [header, row] = csv.trimEnd().split('\n');
    expect(header).toBe(
      'requestId,occurredAt,model,provider,providerModel,cacheHit,promptTokens,completionTokens,totalTokens,costUsd',
    );
    expect(row).toBe('req-1,2026-12-16T10:00:00Z,"\'=HYPERLINK(""x"")",,"a,b",true,1,2,3,0.5');
  });
});
