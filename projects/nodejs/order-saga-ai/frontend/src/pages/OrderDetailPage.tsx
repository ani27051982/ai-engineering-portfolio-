// Order detail page with lines, saga timeline and agent decisions, polling
// until the saga is final.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { Link, useParams } from 'react-router';
import { api, keys } from '../api/orders';
import { ApiError } from '../api/http';
import type { GuardedDecision } from '../api/types';
import { OrderStatusBadge, SagaStateBadge } from '../components/badges';
import { DecisionCard } from '../components/DecisionCard';
import { SagaTimeline } from '../components/SagaTimeline';
import {
  Badge,
  Card,
  EmptyState,
  ErrorState,
  LoadingState,
  PageHeader,
  Table,
  Td,
  Th,
} from '../components/ui';
import { formatCents } from '../lib/money';
import { FINAL_STATES, isCompensation } from '../lib/saga';

export function OrderDetailPage() {
  const { id = '' } = useParams();
  const order = useQuery({
    queryKey: keys.order(id),
    queryFn: () => api.order(id),
    // Poll while the saga is still running; stop once it is final.
    refetchInterval: (q) =>
      q.state.data && FINAL_STATES.has(q.state.data.saga.state) ? false : 2_000,
  });
  // The full guarded decisions (with the model's proposal) for this order's issues.
  const filter = { orderId: id, limit: 200 };
  const decisions = useQuery({
    queryKey: keys.decisions(filter),
    queryFn: () => api.decisions(filter),
    refetchInterval: 5_000,
  });

  if (order.isPending) return <LoadingState label="Loading order" />;
  if (order.isError) {
    if (order.error instanceof ApiError && order.error.status === 404) {
      return (
        <EmptyState title={`Order ${id} was not found`}>
          <Link className="text-blue-700 hover:underline" to="/orders">
            Back to orders
          </Link>
        </EmptyState>
      );
    }
    return <ErrorState error={order.error} onRetry={() => void order.refetch()} />;
  }

  const o = order.data;
  const compensations = o.timeline
    .filter((e) => isCompensation(e) && e.direction === 'out')
    .map((e) => e.type);
  const orderDecisions: GuardedDecision[] = (decisions.data ?? []).map((d) => d.decision).reverse();

  return (
    <>
      <PageHeader
        title={`Order ${o.id}`}
        description={
          <span className="flex flex-wrap items-center gap-2">
            <OrderStatusBadge status={o.status} />
            <SagaStateBadge state={o.saga.state} />
            {!FINAL_STATES.has(o.saga.state) && (
              <Badge tone="blue">live, refreshing every 2 s</Badge>
            )}
          </span>
        }
        actions={
          <Link className="text-sm text-blue-700 hover:underline" to="/orders">
            All orders
          </Link>
        }
      />
      <div className="grid gap-6 lg:grid-cols-3">
        <div className="space-y-6 lg:col-span-1">
          <Card title="Summary">
            <dl className="space-y-2 text-sm">
              <Row label="Customer" value={<span className="font-mono">{o.customerId}</span>} />
              {o.placedBy && <Row label="Placed by" value={o.placedBy} />}
              <Row label="Total" value={formatCents(o.totalCents)} />
              <Row
                label="Completed steps"
                value={o.saga.completedSteps.length ? o.saga.completedSteps.join(', ') : 'none'}
              />
              <Row
                label="Payment attempts"
                value={`${o.saga.paymentAttempts} (retries ${o.saga.paymentRetries})`}
              />
              <Row label="Tracking number" value={o.saga.trackingNumber ?? '-'} />
              {o.saga.pendingIssueId && (
                <Row
                  label="Open issue"
                  value={<span className="font-mono">{o.saga.pendingIssueId}</span>}
                />
              )}
              {o.saga.cancelReason && (
                <Row
                  label="Cancel reason"
                  value={<span className="text-red-700">{o.saga.cancelReason}</span>}
                />
              )}
              {o.note && <Row label="Customer note" value={o.note} />}
              <Row
                label="Trace id"
                value={<span className="font-mono text-xs break-all">{o.traceId ?? '-'}</span>}
              />
            </dl>
            {o.status === 'on_hold' && o.saga.state === 'COMPENSATING' && (
              <p className="mt-4 rounded-lg bg-amber-50 px-3 py-2 text-sm text-amber-800">
                The cancellation is stuck: the command that undoes a step was dead-lettered.{' '}
                <Link className="underline" to="/dead-letters">
                  Replay it
                </Link>
              </p>
            )}
            {compensations.length > 0 && (
              <p className="mt-4 rounded-lg bg-violet-50 px-3 py-2 text-sm text-violet-800">
                Compensated in reverse order: {compensations.join(', then ')}.
              </p>
            )}
          </Card>
          <Card title="Lines">
            <Table label="Order lines">
              <thead>
                <tr>
                  <Th>SKU</Th>
                  <Th className="text-right">Qty</Th>
                  <Th className="text-right">Unit</Th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {o.lines.map((l, i) => (
                  <tr key={i}>
                    <Td className="font-mono text-xs">{l.sku}</Td>
                    <Td className="text-right tabular-nums">{l.quantity}</Td>
                    <Td className="text-right tabular-nums">{formatCents(l.unitPriceCents)}</Td>
                  </tr>
                ))}
              </tbody>
            </Table>
          </Card>
        </div>
        <div className="space-y-6 lg:col-span-2">
          {orderDecisions.length > 0 && (
            <Card title="Issue agent">
              <div className="space-y-3">
                {orderDecisions.map((d) => (
                  <DecisionCard key={d.issueId} decision={d} showOrder={false} />
                ))}
              </div>
              {o.saga.state === 'AWAITING_HUMAN' && (
                <p className="mt-3 text-sm">
                  This order waits for a reviewer.{' '}
                  <Link className="text-blue-700 hover:underline" to="/reviews">
                    Open the review queue
                  </Link>
                </p>
              )}
            </Card>
          )}
          <Card title={`Saga timeline (${o.timeline.length} messages)`}>
            {o.timeline.length === 0 ? (
              <EmptyState title="No messages yet" />
            ) : (
              <SagaTimeline entries={o.timeline} />
            )}
          </Card>
        </div>
      </div>
    </>
  );
}

function Row({ label, value }: { label: string; value: React.ReactNode }) {
  return (
    <div className="flex justify-between gap-4">
      <dt className="text-slate-500">{label}</dt>
      <dd className="text-right text-slate-900">{value}</dd>
    </div>
  );
}
