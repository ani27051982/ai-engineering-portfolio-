// React page listing incidents with a status filter and the service's readiness
// and dependency checks.
//
// Author: Animesh Kumar Dubey

import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { Link, useSearchParams } from 'react-router';

import { describeError } from '../api/client';
import { getReadiness, listIncidents, PAGE_SIZE } from '../api/agents';
import { RUN_STATUSES, type RunStatus } from '../api/types';
import { SeverityBadge, StatusBadge } from '../components/badges';
import { StandInNotice } from '../components/StandInNotice';
import {
  Badge,
  EmptyState,
  ErrorState,
  PageHeader,
  Spinner,
  Stat,
  inputClass,
} from '../components/ui';
import { formatDate, humanize } from '../lib/format';

export function IncidentsPage() {
  const [params, setParams] = useSearchParams();
  const status = params.get('status') ?? '';
  const ready = useQuery({
    queryKey: ['readyz'],
    queryFn: ({ signal }) => getReadiness(signal),
    refetchInterval: 15_000,
  });
  // The API filters and counts: this page may hold only the newest of many incidents.
  const all = useQuery({
    queryKey: ['incidents', status],
    queryFn: ({ signal }) => listIncidents(status, signal),
    refetchInterval: 5_000,
    placeholderData: keepPreviousData, // the counts stay while another filter loads
  });
  const incidents = all.data?.incidents ?? [];
  const count = (s: RunStatus) => all.data?.counts?.[s] ?? 0;
  const open = count('running') + count('awaiting_approval');

  return (
    <>
      <PageHeader
        title="Incidents"
        description="Every alert opens or joins an incident; the agents triage, investigate, propose and verify, and high-risk actions wait for a human."
        actions={
          <Link
            to="/trigger"
            className="rounded-md bg-brand-600 px-3 py-2 text-sm font-medium text-white hover:bg-brand-700"
          >
            Trigger a simulated alert
          </Link>
        }
      />
      <div className="space-y-6">
        {ready.data && <StandInNotice model={ready.data.backends.model} />}
        <section aria-label="Service" className="flex flex-wrap items-center gap-2 text-xs">
          {ready.isPending ? (
            <Spinner label="Checking the API" />
          ) : ready.isError ? (
            <ErrorState
              message={`The API is not reachable: ${describeError(ready.error)}`}
              onRetry={() => void ready.refetch()}
            />
          ) : (
            <>
              <Badge tone={ready.data.ready ? 'green' : 'red'}>
                {ready.data.ready ? 'ready' : 'not ready'}
              </Badge>
              {Object.entries(ready.data.checks).map(([name, ok]) => (
                <Badge key={name} tone={ok ? 'green' : 'red'}>
                  {name} {ok ? 'ok' : 'down'}
                </Badge>
              ))}
              <Badge>store {ready.data.backends.store}</Badge>
              <Badge>model {ready.data.backends.model}</Badge>
            </>
          )}
        </section>

        {all.data && (
          <dl className="grid grid-cols-2 gap-4 lg:grid-cols-4">
            <Stat label="Open" value={open} hint="running or awaiting approval" />
            <Stat label="Awaiting approval" value={count('awaiting_approval')} />
            <Stat label="Mitigated or resolved" value={count('mitigated') + count('resolved')} />
            <Stat label="Escalated" value={count('escalated')} hint="handed to a human on call" />
          </dl>
        )}

        <div className="flex items-end justify-between gap-4">
          <div>
            <label htmlFor="status" className="block text-xs font-medium text-slate-700">
              Status
            </label>
            <select
              id="status"
              className={`${inputClass} mt-1 w-56`}
              value={status}
              onChange={(e) => setParams(e.target.value ? { status: e.target.value } : {})}
            >
              <option value="">all</option>
              {RUN_STATUSES.map((s) => (
                <option key={s} value={s}>
                  {humanize(s)}
                </option>
              ))}
            </select>
          </div>
          <p className="text-xs text-slate-500">
            {incidents.length === PAGE_SIZE && `The newest ${PAGE_SIZE} are shown. `}
            Refreshes every 5 seconds.
          </p>
        </div>

        {all.isPending || all.isPlaceholderData ? (
          <Spinner />
        ) : all.isError ? (
          <ErrorState message={describeError(all.error)} onRetry={() => void all.refetch()} />
        ) : incidents.length === 0 ? (
          <EmptyState title={status ? `No ${humanize(status)} incidents` : 'No incidents yet'}>
            <Link to="/trigger" className="text-brand-700 hover:underline">
              Fire a simulated alert
            </Link>{' '}
            to watch the agents work.
          </EmptyState>
        ) : (
          <div className="overflow-x-auto rounded-lg border border-slate-200 bg-white shadow-xs">
            <table className="w-full text-left text-sm">
              <thead className="bg-slate-50 text-xs uppercase tracking-wide text-slate-500">
                <tr>
                  <th className="px-4 py-2 font-medium">Incident</th>
                  <th className="px-4 py-2 font-medium">Severity</th>
                  <th className="px-4 py-2 font-medium">Status</th>
                  <th className="px-4 py-2 font-medium">Hypothesis</th>
                  <th className="px-4 py-2 font-medium">Opened</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {incidents.map((i) => (
                  <tr key={i.id} className="align-top">
                    <td className="px-4 py-3">
                      <Link
                        to={`/incident/${encodeURIComponent(i.id)}`}
                        className="font-medium text-brand-700 hover:underline"
                      >
                        {i.title}
                      </Link>
                      <p className="mt-0.5 font-mono text-xs text-slate-500">
                        {i.id} · {i.service} · {i.signal}
                      </p>
                    </td>
                    <td className="px-4 py-3">
                      <SeverityBadge severity={i.severity} />
                    </td>
                    <td className="px-4 py-3">
                      <StatusBadge status={i.status} />
                      {i.duplicate_of && (
                        <p className="mt-1 text-xs text-slate-500">of {i.duplicate_of}</p>
                      )}
                    </td>
                    <td className="max-w-md px-4 py-3 text-xs text-slate-600">
                      {i.hypothesis ? (
                        <>
                          <span className="font-medium text-slate-800">
                            {humanize(i.hypothesis.fault_type)} on {i.hypothesis.service}
                          </span>{' '}
                          ({i.hypothesis.confidence.toFixed(2)})
                        </>
                      ) : (
                        '-'
                      )}
                    </td>
                    <td className="whitespace-nowrap px-4 py-3 text-xs text-slate-500">
                      {formatDate(i.created_at)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </>
  );
}
