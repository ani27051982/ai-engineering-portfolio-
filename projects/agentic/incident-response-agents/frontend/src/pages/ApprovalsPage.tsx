// React page listing incidents that await approval, with each pending action,
// its risk and a review link.
//
// Author: Animesh Kumar Dubey

import { useQueries, useQuery } from '@tanstack/react-query';
import { Link } from 'react-router';

import { getIncident, listIncidents } from '../api/agents';
import { describeError } from '../api/client';
import { RiskBadge, SeverityBadge } from '../components/badges';
import { EmptyState, ErrorState, PageHeader, Spinner } from '../components/ui';
import { formatDate } from '../lib/format';

export function ApprovalsPage() {
  const waiting = useQuery({
    queryKey: ['incidents', 'awaiting_approval'],
    queryFn: ({ signal }) => listIncidents('awaiting_approval', signal),
    refetchInterval: 5_000,
  });
  const details = useQueries({
    queries: (waiting.data?.incidents ?? []).map((i) => ({
      queryKey: ['incident', i.id],
      queryFn: ({ signal }: { signal: AbortSignal }) => getIncident(i.id, signal),
    })),
  });

  return (
    <>
      <PageHeader
        title="Approvals"
        description="Actions the policy engine rated above AUTO_APPROVE_MAX_RISK wait here, one per incident, until a human approves or rejects them."
      />
      {waiting.isPending ? (
        <Spinner />
      ) : waiting.isError ? (
        <ErrorState message={describeError(waiting.error)} onRetry={() => void waiting.refetch()} />
      ) : waiting.data.incidents.length === 0 ? (
        <EmptyState title="Nothing waits for approval" />
      ) : (
        <ul className="space-y-3">
          {waiting.data.incidents.map((i, n) => {
            const pending = details[n]?.data?.pending_approval;
            return (
              <li key={i.id} className="rounded-lg border border-slate-200 bg-white p-4 shadow-xs">
                <div className="flex flex-wrap items-center gap-2">
                  <SeverityBadge severity={i.severity} />
                  <Link
                    to={`/incident/${encodeURIComponent(i.id)}`}
                    className="font-medium text-brand-700 hover:underline"
                  >
                    {i.title}
                  </Link>
                  <span className="font-mono text-xs text-slate-500">{i.id}</span>
                </div>
                {pending ? (
                  <div className="mt-2 flex flex-wrap items-center gap-2 text-sm">
                    <span className="font-mono">
                      {pending.action.action} on {pending.action.target}
                    </span>
                    <RiskBadge risk={pending.risk} />
                    <span className="text-xs text-slate-500">
                      requested {formatDate(pending.requested_at)}
                    </span>
                  </div>
                ) : (
                  <p className="mt-2 text-xs text-slate-500">Loading the pending action</p>
                )}
                <Link
                  to={`/incident/${encodeURIComponent(i.id)}`}
                  className="mt-3 inline-block rounded-md bg-brand-600 px-3 py-1.5 text-sm font-medium text-white hover:bg-brand-700"
                >
                  Review
                </Link>
              </li>
            );
          })}
        </ul>
      )}
    </>
  );
}
