// React table of an incident's audit log entries with the server's hash chain
// verification result.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';

import { getAudit } from '../api/agents';
import { describeError } from '../api/client';
import { formatDate, humanize, shortHash } from '../lib/format';
import { Badge, EmptyState, ErrorState, Spinner } from './ui';

export function AuditView({ incidentId }: { incidentId: string }) {
  const audit = useQuery({
    queryKey: ['audit', incidentId],
    queryFn: ({ signal }) => getAudit(incidentId, signal),
  });
  if (audit.isPending) return <Spinner />;
  if (audit.isError)
    return <ErrorState message={describeError(audit.error)} onRetry={() => void audit.refetch()} />;
  const { entries, chain_ok, chain_message } = audit.data;
  return (
    <div className="space-y-3">
      <div
        role="status"
        className={`rounded-md border px-4 py-3 text-sm ${chain_ok ? 'border-emerald-200 bg-emerald-50 text-emerald-900' : 'border-red-200 bg-red-50 text-red-900'}`}
      >
        <strong className="font-semibold">
          {chain_ok ? 'Hash chain verified.' : 'Hash chain broken.'}
        </strong>{' '}
        {chain_message}. This covers the whole log, not only this incident: the server recomputes
        each entry's SHA-256 over the previous hash once, and the entries below every time.
      </div>
      {entries.length === 0 ? (
        <EmptyState title="No audit entries for this incident yet" />
      ) : (
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead className="uppercase tracking-wide text-slate-500">
              <tr>
                <th className="py-2 pr-3 font-medium">Seq</th>
                <th className="py-2 pr-3 font-medium">Time</th>
                <th className="py-2 pr-3 font-medium">Actor</th>
                <th className="py-2 pr-3 font-medium">Kind</th>
                <th className="py-2 pr-3 font-medium">Name</th>
                <th className="py-2 pr-3 font-medium">Outcome</th>
                <th className="py-2 pr-3 font-medium">Reason</th>
                <th className="py-2 font-medium">Hash</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100 align-top">
              {entries.map((e) => (
                <tr key={e.seq}>
                  <td className="py-1.5 pr-3 tabular-nums">{e.seq}</td>
                  <td className="py-1.5 pr-3 whitespace-nowrap text-slate-500">
                    {formatDate(e.ts)}
                  </td>
                  <td className="py-1.5 pr-3">{e.actor}</td>
                  <td className="py-1.5 pr-3">
                    <Badge
                      tone={
                        e.kind === 'tool_call' ? 'neutral' : e.kind === 'action' ? 'blue' : 'purple'
                      }
                    >
                      {humanize(e.kind)}
                    </Badge>
                  </td>
                  <td className="py-1.5 pr-3 font-mono">{e.name}</td>
                  <td className="py-1.5 pr-3">{e.outcome}</td>
                  <td className="max-w-xs py-1.5 pr-3 text-slate-600">{e.reason ?? ''}</td>
                  <td
                    className="py-1.5 font-mono text-slate-500"
                    title={`prev ${e.prev_hash}\nhash ${e.hash}`}
                  >
                    {shortHash(e.hash)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
