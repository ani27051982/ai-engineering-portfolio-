/**
 * Unit tests for the marker parser, the marker-to-chunk lookup and the number formats.
 *
 * @author Animesh Kumar Dubey
 */
import { describe, expect, it } from 'vitest';

import { answer } from '../test/fixtures';
import { chunkForMarker, fixed, ms, parseMarker, percent, refusalLabel } from './format';

describe('format', () => {
  it('parses citation markers', () => {
    expect(parseMarker('[kyc-cdd-policy §3.2]')).toEqual({
      docId: 'kyc-cdd-policy',
      section: '3.2',
    });
    expect(parseMarker('[aml-transaction-monitoring §4]')).toEqual({
      docId: 'aml-transaction-monitoring',
      section: '4',
    });
    expect(parseMarker('[S1]')).toBeNull();
    expect(parseMarker('kyc-cdd-policy 3.2')).toBeNull();
  });

  it('maps a marker to the cited chunk, then to a retrieved chunk', () => {
    expect(chunkForMarker('[kyc-cdd-policy §3.2]', answer.citations, answer.retrieval)).toBe(
      'kyc-cdd-policy:3.1:3.2:1',
    );
    expect(chunkForMarker('[kyc-cdd-policy §4.1]', [], answer.retrieval)).toBe(
      'kyc-cdd-policy:3.1:4.1:1',
    );
    expect(chunkForMarker('[kyc-cdd-policy §9.9]', answer.citations, answer.retrieval)).toBeNull();
  });

  it('formats numbers and labels', () => {
    expect(fixed(0.94351)).toBe('0.9435');
    expect(fixed(undefined)).toBe('-');
    expect(percent(0.0968)).toBe('9.7%');
    expect(ms(1.25)).toBe('1.3 ms');
    expect(ms(250.4)).toBe('250 ms');
    expect(refusalLabel('NO_EVIDENCE')).toBe('No supporting evidence');
    expect(refusalLabel(null)).toBe('Refused');
  });
});
