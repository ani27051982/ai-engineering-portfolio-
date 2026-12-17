// Badges for payment states and reconciliation outcomes, and an amount with its currency.
//
// Author: Animesh Kumar Dubey

import type { Outcome, PaymentState } from '../api/types';
import { label, money, OUTCOME_TONE, STATE_TONE } from '../lib/format';
import { Badge } from './ui';

export function StateBadge({ state }: { state: PaymentState }) {
  return <Badge tone={STATE_TONE[state]}>{label(state)}</Badge>;
}

export function OutcomeBadge({ outcome }: { outcome: Outcome }) {
  return <Badge tone={OUTCOME_TONE[outcome]}>{label(outcome)}</Badge>;
}

export function Money({ minor, currency }: { minor: number; currency: string }) {
  return <span className="font-mono tabular-nums">{money(minor, currency)}</span>;
}
