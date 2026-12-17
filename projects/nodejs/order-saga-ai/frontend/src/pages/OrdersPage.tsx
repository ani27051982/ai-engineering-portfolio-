// Page listing the newest orders with status, saga state and total, filterable
// by status.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { Link, useSearchParams } from 'react-router';
import { api, keys } from '../api/orders';
import type { OrderStatus } from '../api/types';
import { OrderStatusBadge, SagaStateBadge } from '../components/badges';
import {
  Button,
  Card,
  EmptyState,
  ErrorState,
  LoadingState,
  PageHeader,
  Table,
  Td,
  Th,
} from '../components/ui';
import { formatDateTime, humanize } from '../lib/format';
import { formatCents } from '../lib/money';

const FILTERS: (OrderStatus | 'all')[] = ['all', 'processing', 'on_hold', 'completed', 'cancelled'];

export function OrdersPage() {
  const [params, setParams] = useSearchParams();
  const raw = params.get('status');
  const status =
    FILTERS.includes(raw as OrderStatus) && raw !== 'all' ? (raw as OrderStatus) : undefined;
  const orders = useQuery({
    queryKey: keys.orders(status),
    queryFn: () => api.orders({ status, limit: 100 }),
    refetchInterval: 5_000,
  });

  return (
    <>
      <PageHeader
        title="Orders"
        description="The newest 100 orders, refreshed every 5 seconds. Open one to see its saga timeline."
        actions={
          <Link to="/orders/new">
            <Button>Place order</Button>
          </Link>
        }
      />
      <div role="tablist" aria-label="Filter by status" className="mb-4 flex flex-wrap gap-2">
        {FILTERS.map((f) => {
          const active = (status ?? 'all') === f;
          return (
            <button
              key={f}
              role="tab"
              aria-selected={active}
              onClick={() => {
                setParams(f === 'all' ? {} : { status: f });
              }}
              className={`rounded-full px-3 py-1 text-sm font-medium ${active ? 'bg-blue-600 text-white' : 'bg-white text-slate-600 ring-1 ring-slate-300 hover:bg-slate-50'}`}
            >
              {humanize(f)}
            </button>
          );
        })}
      </div>
      <Card>
        {orders.isPending ? (
          <LoadingState />
        ) : orders.isError ? (
          <ErrorState error={orders.error} onRetry={() => void orders.refetch()} />
        ) : orders.data.length === 0 ? (
          <EmptyState title={status ? `No ${humanize(status)} orders` : 'No orders yet'}>
            <Link className="text-blue-700 hover:underline" to="/orders/new">
              Place a synthetic order
            </Link>
          </EmptyState>
        ) : (
          <Table label="Orders">
            <thead>
              <tr>
                <Th>Order</Th>
                <Th>Customer</Th>
                <Th>Status</Th>
                <Th>Saga state</Th>
                <Th className="text-right">Total</Th>
                <Th>Created</Th>
                <Th>Updated</Th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {orders.data.map((o) => (
                <tr key={o.id} className="hover:bg-slate-50">
                  <Td>
                    <Link
                      className="font-mono text-blue-700 hover:underline"
                      to={`/orders/${o.id}`}
                    >
                      {o.id}
                    </Link>
                  </Td>
                  <Td className="font-mono text-xs">{o.customerId}</Td>
                  <Td>
                    <OrderStatusBadge status={o.status} />
                  </Td>
                  <Td>
                    <SagaStateBadge state={o.sagaState} />
                  </Td>
                  <Td className="text-right tabular-nums">{formatCents(o.totalCents)}</Td>
                  <Td className="text-xs text-slate-500">{formatDateTime(o.createdAt)}</Td>
                  <Td className="text-xs text-slate-500">{formatDateTime(o.updatedAt)}</Td>
                </tr>
              ))}
            </tbody>
          </Table>
        )}
      </Card>
    </>
  );
}
