// Overview page with health counters, order counts by status and the latest
// agent decisions.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router';
import { api, keys } from '../api/orders';
import type { OrderStatus } from '../api/types';
import { OrderStatusBadge, OutcomeBadge, SagaStateBadge } from '../components/badges';
import {
  Card,
  EmptyState,
  ErrorState,
  LoadingState,
  PageHeader,
  Stat,
  Table,
  Td,
  Th,
} from '../components/ui';
import { formatDateTime, humanize } from '../lib/format';
import { formatCents } from '../lib/money';
import { isStandIn } from '../lib/saga';

const STATUSES: OrderStatus[] = ['processing', 'on_hold', 'completed', 'cancelled'];
const SAMPLE = 200;
const LATEST = { limit: 5 };

export function OverviewPage() {
  const health = useQuery({ queryKey: keys.health, queryFn: api.health, refetchInterval: 10_000 });
  const orders = useQuery({
    queryKey: [...keys.orders(), SAMPLE],
    queryFn: () => api.orders({ limit: SAMPLE }),
    refetchInterval: 5_000,
  });
  const decisions = useQuery({
    queryKey: keys.decisions(LATEST),
    queryFn: () => api.decisions(LATEST),
    refetchInterval: 5_000,
  });

  if (health.isError)
    return <ErrorState error={health.error} onRetry={() => void health.refetch()} />;

  const counts = new Map<string, number>();
  for (const o of orders.data ?? []) counts.set(o.status, (counts.get(o.status) ?? 0) + 1);

  return (
    <>
      <PageHeader
        title="Overview"
        description="Orders move through inventory, payment and shipping as a saga. When a step fails, the issue agent proposes an action and code-side guardrails decide whether it runs or goes to a human."
      />
      {health.isPending ? (
        <LoadingState label="Reading the status" />
      ) : (
        <>
          <dl className="grid grid-cols-2 gap-4 md:grid-cols-4">
            <Stat
              label="Open reviews"
              value={health.data.openReviews}
              tone={health.data.openReviews > 0 ? 'amber' : undefined}
              hint="decisions waiting for a human"
            />
            <Stat
              label="Dead letters"
              value={health.data.deadLetters}
              tone={health.data.deadLetters > 0 ? 'red' : undefined}
              hint="not replayed"
            />
            <Stat
              label="Outbox pending"
              value={health.data.outboxPending}
              hint="rows not yet relayed"
            />
            <Stat
              label={health.data.transport === 'kafka' ? 'Consumer lag' : 'Queue depth'}
              value={health.data.queueDepth ?? 'n/a'}
              hint={
                health.data.queueDepth === null
                  ? 'broker not reachable'
                  : 'messages not yet handled'
              }
            />
          </dl>
          <Card title="Platform" className="mt-4">
            <dl className="grid gap-4 text-sm sm:grid-cols-4">
              <div>
                <dt className="text-xs text-slate-500 uppercase">Transport</dt>
                <dd className="font-medium">
                  {health.data.transport === 'kafka' ? 'Kafka' : 'Database queue (offline)'}
                </dd>
              </div>
              <div>
                <dt className="text-xs text-slate-500 uppercase">System of record</dt>
                <dd className="font-medium">
                  {health.data.database === 'postgres' ? 'Postgres' : 'SQLite (offline)'}
                </dd>
              </div>
              <div>
                <dt className="text-xs text-slate-500 uppercase">Redis</dt>
                <dd className="font-medium">{health.data.redis}</dd>
              </div>
              <div>
                <dt className="text-xs text-slate-500 uppercase">Issue agent model</dt>
                <dd className="font-medium">
                  {isStandIn(health.data.agent.provider)
                    ? `Stand-in: ${health.data.agent.model}`
                    : `${health.data.agent.provider} ${health.data.agent.model}`}
                </dd>
              </div>
            </dl>
          </Card>
        </>
      )}

      <div className="mt-6 grid gap-6 xl:grid-cols-2">
        <Card
          title={`Orders by status (latest ${SAMPLE})`}
          actions={
            <Link className="text-sm text-blue-700 hover:underline" to="/orders">
              All orders
            </Link>
          }
        >
          {orders.isPending ? (
            <LoadingState />
          ) : orders.isError ? (
            <ErrorState error={orders.error} />
          ) : orders.data.length === 0 ? (
            <EmptyState title="No orders yet">
              <Link className="text-blue-700 hover:underline" to="/orders/new">
                Place a synthetic order
              </Link>{' '}
              to start a saga.
            </EmptyState>
          ) : (
            <>
              <ul className="mb-4 flex flex-wrap gap-3">
                {STATUSES.map((s) => (
                  <li key={s} className="flex items-center gap-2 text-sm">
                    <OrderStatusBadge status={s} />
                    <span className="font-semibold tabular-nums">{counts.get(s) ?? 0}</span>
                  </li>
                ))}
              </ul>
              <Table label="Recent orders">
                <thead>
                  <tr>
                    <Th>Order</Th>
                    <Th>Saga state</Th>
                    <Th className="text-right">Total</Th>
                    <Th>Created</Th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {orders.data.slice(0, 6).map((o) => (
                    <tr key={o.id}>
                      <Td>
                        <Link
                          className="font-mono text-blue-700 hover:underline"
                          to={`/orders/${o.id}`}
                        >
                          {o.id}
                        </Link>
                      </Td>
                      <Td>
                        <SagaStateBadge state={o.sagaState} />
                      </Td>
                      <Td className="text-right tabular-nums">{formatCents(o.totalCents)}</Td>
                      <Td className="text-xs text-slate-500">{formatDateTime(o.createdAt)}</Td>
                    </tr>
                  ))}
                </tbody>
              </Table>
            </>
          )}
        </Card>

        <Card
          title="Latest agent decisions"
          actions={
            <Link className="text-sm text-blue-700 hover:underline" to="/agent">
              All decisions
            </Link>
          }
        >
          {decisions.isPending ? (
            <LoadingState />
          ) : decisions.isError ? (
            <ErrorState error={decisions.error} />
          ) : decisions.data.length === 0 ? (
            <EmptyState title="No issues yet">
              The agent is called only when a step fails or an order carries a note.
            </EmptyState>
          ) : (
            <ul className="divide-y divide-slate-100">
              {decisions.data.map((d) => (
                <li key={d.issueId} className="flex flex-wrap items-center gap-2 py-2 text-sm">
                  <Link
                    className="font-mono text-blue-700 hover:underline"
                    to={`/orders/${d.orderId}`}
                  >
                    {d.issueId}
                  </Link>
                  <span className="text-slate-600">{humanize(d.decision.trigger)}</span>
                  <span className="text-slate-400" aria-hidden>
                    &rarr;
                  </span>
                  <span className="font-medium">{humanize(d.decision.action)}</span>
                  <span className="ml-auto">
                    <OutcomeBadge outcome={d.decision.outcome} />
                  </span>
                </li>
              ))}
            </ul>
          )}
        </Card>
      </div>
    </>
  );
}
