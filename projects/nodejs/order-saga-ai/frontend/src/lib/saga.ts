// Saga display helpers: status and state tones, compensation and failure
// checks, guardrail reason texts.
//
// Author: Animesh Kumar Dubey

import type { Tone } from '../components/ui';
import type { SagaState, TimelineEntry } from '../api/types';

export const FINAL_STATES: ReadonlySet<SagaState> = new Set(['COMPLETED', 'CANCELLED']);

export function statusTone(status: string): Tone {
  switch (status) {
    case 'completed':
      return 'green';
    case 'cancelled':
      return 'red';
    case 'on_hold':
      return 'amber';
    default:
      return 'blue';
  }
}

export function sagaTone(state: string | null): Tone {
  if (state === 'COMPLETED') return 'green';
  if (state === 'CANCELLED') return 'red';
  if (state === 'COMPENSATING') return 'violet';
  if (state === 'AWAITING_HUMAN' || state === 'AWAITING_CUSTOMER' || state === 'RESOLVING_ISSUE')
    return 'amber';
  return 'blue';
}

/** Commands that undo a completed step, and the replies that confirm the undo. */
const COMPENSATION_TYPES = new Set([
  'CancelShipment',
  'ShipmentCancelled',
  'VoidPayment',
  'PaymentVoided',
  'ReleaseInventory',
  'InventoryReleased',
]);

export function isCompensation(entry: TimelineEntry): boolean {
  return COMPENSATION_TYPES.has(entry.type) || entry.state === 'COMPENSATING';
}

const FAILURE_TYPES = new Set([
  'PaymentDeclined',
  'StockShortage',
  'AddressRejected',
  'StepDeadLettered',
]);

export function isFailure(entry: TimelineEntry): boolean {
  return FAILURE_TYPES.has(entry.type);
}

/** Plain-language meaning of each guardrail reason (from src/agent/policy.ts). */
export const GUARDRAIL_REASONS: Record<string, string> = {
  agent_error: 'The model call failed, timed out or refused',
  malformed_output: 'The model output did not match the JSON schema',
  unknown_category: 'The category is not one the agent knows',
  category_not_allowed: 'The category does not fit what triggered the issue',
  unknown_action: 'The action is not one the agent knows',
  action_not_allowed: "The action is not on the category's allowlist",
  retry_limit_reached: 'The payment was already retried the allowed number of times',
  refund_over_limit: 'The refund is above the automatic refund limit',
  nothing_to_ship: 'A partial shipment would ship nothing',
  substitute_missing: 'A substitution was proposed without a substitute SKU',
  substitute_not_offered: 'The substitute was not one of the offered SKUs',
  substitute_out_of_stock: 'The substitute is out of stock',
  substitution_over_limit: 'The substitute costs the shop more than the substitution limit',
  low_confidence: 'The confidence is below the threshold',
  agent_escalated: 'The agent itself chose to escalate',
};

/** The model provider label: the offline default is a deterministic stand-in, not a model. */
export function isStandIn(provider: string): boolean {
  return provider === 'stub';
}
