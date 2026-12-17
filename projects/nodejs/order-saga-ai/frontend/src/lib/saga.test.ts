// Tests for the saga helpers: compensation and failure marks, status tones and
// guardrail reasons.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';
import { cancelledOrder } from '../test/fixtures';
import { formatCents } from './money';
import {
  GUARDRAIL_REASONS,
  isCompensation,
  isFailure,
  isStandIn,
  sagaTone,
  statusTone,
} from './saga';

describe('saga helpers', () => {
  it('marks compensation commands and replies, and failed steps', () => {
    const types = cancelledOrder.timeline.filter(isCompensation).map((e) => e.type);
    expect(types).toEqual([
      'VoidPayment',
      'PaymentVoided',
      'ReleaseInventory',
      'InventoryReleased',
    ]);
    expect(cancelledOrder.timeline.filter(isFailure).map((e) => e.type)).toEqual([
      'StepDeadLettered',
    ]);
  });

  it('maps statuses and saga states to tones', () => {
    expect(statusTone('completed')).toBe('green');
    expect(statusTone('cancelled')).toBe('red');
    expect(statusTone('on_hold')).toBe('amber');
    expect(statusTone('processing')).toBe('blue');
    expect(sagaTone('COMPENSATING')).toBe('violet');
    expect(sagaTone('AWAITING_HUMAN')).toBe('amber');
    expect(sagaTone(null)).toBe('blue');
  });

  it('explains every guardrail reason the backend can record', () => {
    const backend = [
      'agent_error',
      'malformed_output',
      'unknown_category',
      'category_not_allowed',
      'unknown_action',
      'action_not_allowed',
      'retry_limit_reached',
      'refund_over_limit',
      'nothing_to_ship',
      'substitute_missing',
      'substitute_not_offered',
      'substitute_out_of_stock',
      'substitution_over_limit',
      'low_confidence',
      'agent_escalated',
    ];
    for (const r of backend) expect(GUARDRAIL_REASONS[r]).toBeTruthy();
  });

  it('labels the offline provider as a stand-in and formats cents', () => {
    expect(isStandIn('stub')).toBe(true);
    expect(isStandIn('anthropic')).toBe(false);
    expect(formatCents(9800)).toBe('$98.00');
    expect(formatCents(null)).toBe('-');
  });
});
