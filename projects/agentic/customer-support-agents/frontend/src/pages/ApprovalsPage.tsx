// React page listing pending, approved and rejected refund approvals in tabs.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useState } from 'react';

import { api } from '../api/client';
import type { ApprovalStatus } from '../api/types';
import { ApprovalCard } from '../components/ApprovalCard';
import { EmptyState, ErrorState, Loading, PageHeader } from '../components/ui';

const TABS: { label: string; value: ApprovalStatus }[] = [
  { label: 'Pending', value: 'pending' },
  { label: 'Approved', value: 'approved' },
  { label: 'Rejected', value: 'rejected' },
];

export function ApprovalsPage() {
  const [status, setStatus] = useState<ApprovalStatus>('pending');
  const list = useQuery({
    queryKey: ['approvals', status],
    queryFn: () => api.approvals(status),
    refetchInterval: 10_000,
  });
  return (
    <>
      <PageHeader
        title="Approval queue"
        subtitle="Refunds above the customer's tier cap wait here. Approving re-checks every other policy rule before the refund runs, once."
      />
      <div role="tablist" aria-label="Approval status" className="mb-4 flex gap-2">
        {TABS.map((t) => (
          <button
            key={t.value}
            role="tab"
            type="button"
            aria-selected={status === t.value}
            onClick={() => setStatus(t.value)}
            className={`rounded-full px-3 py-1 text-sm ${
              status === t.value
                ? 'bg-brand-600 text-white'
                : 'bg-white text-slate-700 ring-1 ring-slate-300 hover:bg-slate-50'
            }`}
          >
            {t.label}
          </button>
        ))}
      </div>
      {list.isPending && <Loading />}
      {list.isError && <ErrorState error={list.error} onRetry={() => void list.refetch()} />}
      {list.data?.length === 0 && (
        <EmptyState
          title={status === 'pending' ? 'Nothing waiting for approval' : `No ${status} approvals`}
        >
          {status === 'pending' &&
            'Ask in the customer chat for a refund above the cap to see one here.'}
        </EmptyState>
      )}
      <div className="grid gap-4 lg:grid-cols-2">
        {list.data?.map((a) => (
          <ApprovalCard key={a.id} approval={a} />
        ))}
      </div>
    </>
  );
}
