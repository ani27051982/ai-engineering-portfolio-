// React page listing conversations newest first, with filters by conversation
// status.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useState } from 'react';
import { Link } from 'react-router';

import { api } from '../api/client';
import type { ConversationStatus } from '../api/types';
import { Badge, EmptyState, ErrorState, Loading, PageHeader } from '../components/ui';
import { agentLabel, dateTime, statusTone } from '../lib/format';

const FILTERS: { label: string; value?: ConversationStatus }[] = [
  { label: 'All' },
  { label: 'Open', value: 'open' },
  { label: 'Awaiting customer', value: 'awaiting_customer' },
  { label: 'Awaiting approval', value: 'awaiting_approval' },
  { label: 'Handed off', value: 'handed_off' },
  { label: 'Resolved', value: 'resolved' },
];

export function ConversationsPage() {
  const [status, setStatus] = useState<ConversationStatus | undefined>(undefined);
  const list = useQuery({
    queryKey: ['conversations', status ?? 'all'],
    queryFn: () => api.conversations(status),
    refetchInterval: 10_000,
  });
  return (
    <>
      <PageHeader
        title="Conversations"
        subtitle="Every conversation, newest activity first. Refreshes every 10 seconds."
      />
      <div role="tablist" aria-label="Filter by status" className="mb-4 flex flex-wrap gap-2">
        {FILTERS.map((f) => (
          <button
            key={f.label}
            role="tab"
            type="button"
            aria-selected={status === f.value}
            onClick={() => setStatus(f.value)}
            className={`rounded-full px-3 py-1 text-sm ${
              status === f.value
                ? 'bg-brand-600 text-white'
                : 'bg-white text-slate-700 ring-1 ring-slate-300 hover:bg-slate-50'
            }`}
          >
            {f.label}
          </button>
        ))}
      </div>
      {list.isPending && <Loading />}
      {list.isError && <ErrorState error={list.error} onRetry={() => void list.refetch()} />}
      {list.data?.length === 0 && (
        <EmptyState title="No conversations here">
          Start one in the{' '}
          <Link to="/chat" className="text-brand-700 underline">
            customer chat
          </Link>
          .
        </EmptyState>
      )}
      {list.data && list.data.length > 0 && (
        <div className="overflow-x-auto rounded-xl border border-slate-200 bg-white shadow-sm">
          <table className="min-w-full divide-y divide-slate-200 text-sm">
            <thead className="bg-slate-50 text-left text-xs font-semibold uppercase tracking-wide text-slate-500">
              <tr>
                <th className="px-4 py-2">Conversation</th>
                <th className="px-4 py-2">Customer</th>
                <th className="px-4 py-2">Intent</th>
                <th className="px-4 py-2">Agent</th>
                <th className="px-4 py-2">Status</th>
                <th className="px-4 py-2">Updated (UTC)</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {list.data.map((c) => (
                <tr key={c.id} className="hover:bg-slate-50">
                  <td className="px-4 py-2">
                    <Link
                      to={`/conversations/${c.id}`}
                      className="font-mono text-brand-700 hover:underline"
                    >
                      {c.id}
                    </Link>
                  </td>
                  <td className="px-4 py-2">
                    {c.state.customer.name ?? <span className="text-slate-400">unverified</span>}
                    {c.state.customer.tier && (
                      <span className="ml-2 text-xs text-slate-500">{c.state.customer.tier}</span>
                    )}
                  </td>
                  <td className="px-4 py-2 text-slate-600">{c.state.intent ?? ''}</td>
                  <td className="px-4 py-2 text-slate-600">
                    {c.state.activeAgent ? agentLabel(c.state.activeAgent) : ''}
                  </td>
                  <td className="px-4 py-2">
                    <Badge tone={statusTone(c.status)}>{c.status.replace(/_/g, ' ')}</Badge>
                    {c.state.injectionSuspected && (
                      <span className="ml-1">
                        <Badge tone="negative">injection</Badge>
                      </span>
                    )}
                  </td>
                  <td className="px-4 py-2 text-slate-500">{dateTime(c.updatedAt)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}
