// Badge components for order status, saga state and the guardrail outcome of a
// decision.
//
// Author: Animesh Kumar Dubey

import { humanize } from '../lib/format';
import { sagaTone, statusTone } from '../lib/saga';
import { Badge } from './ui';

export function OrderStatusBadge({ status }: { status: string }) {
  return <Badge tone={statusTone(status)}>{humanize(status)}</Badge>;
}

export function SagaStateBadge({ state }: { state: string | null }) {
  return <Badge tone={sagaTone(state)}>{state ?? 'unknown'}</Badge>;
}

export function OutcomeBadge({ outcome }: { outcome: 'accepted' | 'escalated' }) {
  return (
    <Badge tone={outcome === 'accepted' ? 'green' : 'amber'}>
      {outcome === 'accepted' ? 'accepted by guardrails' : 'escalated by guardrails'}
    </Badge>
  );
}
