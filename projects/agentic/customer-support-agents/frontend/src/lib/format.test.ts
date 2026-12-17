// Tests for the format helpers: money, percentages, agent and tool labels, and
// status tones.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import {
  agentLabel,
  humanize,
  money,
  percent,
  policyTone,
  statusTone,
  toolActivity,
} from './format';

describe('format helpers', () => {
  it('formats cents as dollars', () => {
    expect(money(129_900)).toBe('$1,299.00');
    expect(money(undefined)).toBe('n/a');
  });
  it('formats ratios as percentages', () => {
    expect(percent(1)).toBe('100%');
    expect(percent(0.8571)).toBe('85.7%');
    expect(percent(null)).toBe('n/a');
  });
  it('labels agents and tools in plain words', () => {
    expect(agentLabel('returns')).toBe('Returns and refunds agent');
    expect(agentLabel('unknown_agent')).toBe('unknown_agent');
    expect(toolActivity('track_shipment')).toBe('Tracking your shipment');
    expect(humanize('policy.decision')).toBe('Policy decision');
  });
  it('maps statuses and policy outcomes to tones', () => {
    expect(statusTone('resolved')).toBe('positive');
    expect(statusTone('awaiting_approval')).toBe('warning');
    expect(statusTone('something_else')).toBe('neutral');
    expect(policyTone('deny')).toBe('negative');
    expect(policyTone('require_approval')).toBe('warning');
  });
});
