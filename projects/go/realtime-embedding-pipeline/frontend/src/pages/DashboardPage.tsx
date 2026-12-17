// React dashboard that polls pipeline stats for throughput, lag percentiles,
// failures and stage latency.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router';

import { describeError } from '../api/client';
import { api } from '../api/embedpipe';
import type { LatencySummary, StatsResponse } from '../api/types';
import { Sparkline } from '../components/Sparkline';
import { StandInNotice } from '../components/StandInNotice';
import { Card, EmptyState, ErrorState, PageHeader, Spinner, Stat } from '../components/ui';
import { formatInt, formatMs, formatPercent, formatRate, formatTime } from '../lib/format';

/** How often the dashboard polls /v1/stats. The pipeline publishes every 2 s. */
export const POLL_MS = 2_000;

const STAGES: [string, string][] = [
  ['enrich', 'Enrichment (per record)'],
  ['embed', 'Embedding (per batch call)'],
  ['write', 'Index write (per record)'],
  ['total', 'Fetch to done (per record)'],
];

const COUNTERS: [string, string][] = [
  ['received', 'Received'],
  ['upserted', 'Upserted'],
  ['deleted', 'Deleted'],
  ['skipped_duplicate', 'Skipped: duplicate'],
  ['skipped_stale', 'Skipped: stale version'],
  ['dead_lettered', 'Dead-lettered'],
  ['retries', 'Retries'],
  ['embed_calls', 'Embedding calls'],
  ['commits', 'Offset commits'],
];

function LatencyRow({ label, s }: { label: string; s: LatencySummary | undefined }) {
  return (
    <tr>
      <th scope="row" className="py-1.5 pr-4 text-left font-normal text-slate-700">
        {label}
      </th>
      <td className="py-1.5 text-right font-mono">{s ? formatInt(s.count) : '-'}</td>
      <td className="py-1.5 text-right font-mono">{s ? formatMs(s.p50_ms) : '-'}</td>
      <td className="py-1.5 text-right font-mono">{s ? formatMs(s.p95_ms) : '-'}</td>
      <td className="py-1.5 text-right font-mono">{s ? formatMs(s.p99_ms) : '-'}</td>
    </tr>
  );
}

function Body({ data }: { data: StatsResponse }) {
  const p = data.pipeline;
  const reporting = p.instances > 0;
  return (
    <>
      <StandInNotice info={data.info} />
      {!reporting && (
        <div className="mb-6">
          <EmptyState title="No pipeline instance has reported in the last 30 seconds.">
            {data.info.stats_source === 'none'
              ? 'This API has no Redis and no in-process pipeline, so it has no live stats.'
              : 'Start `embedpipe pipeline` (or `embedpipe serve --demo`) and produce some events.'}
          </EmptyState>
        </div>
      )}
      <dl className="grid grid-cols-2 gap-4 lg:grid-cols-4">
        <Stat
          label="Throughput"
          value={formatRate(p.throughput.last_10s)}
          hint={`last 10 s; ${formatRate(p.throughput.last_60s)} over 60 s`}
        />
        <Stat label="Lag p50" value={formatMs(p.lag.p50_ms)} hint="source commit to searchable" />
        <Stat
          label="Lag p95"
          value={formatMs(p.lag.p95_ms)}
          hint={`${formatInt(p.lag.count)} records`}
        />
        <Stat
          label="Lag p99"
          value={formatMs(p.lag.p99_ms)}
          hint={`max ${formatMs(p.lag.max_ms)}`}
        />
        <Stat
          label="Dead letters"
          value={formatInt(data.index.dead_letters)}
          hint="stored for this tenant"
        />
        <Stat label="In flight" value={formatInt(p.in_flight)} hint="fetched, not yet committed" />
        <Stat
          label="Enrichment failures"
          value={formatPercent(p.enrichment_failure_rate)}
          hint="fell back to the stand-in"
        />
        <Stat
          label="Embedding cache hits"
          value={formatPercent(p.embed_cache_hit_rate)}
          hint="chunks not re-embedded"
        />
      </dl>

      <div className="mt-6 grid gap-6 lg:grid-cols-3">
        <Card title="Events per second" className="lg:col-span-2">
          {p.series.length > 0 ? (
            <Sparkline series={p.series} />
          ) : (
            <p className="text-sm text-slate-500">No events yet.</p>
          )}
        </Card>
        <Card title="Index (this tenant)">
          <dl className="grid grid-cols-2 gap-y-2 text-sm">
            <dt className="text-slate-500">Tickets</dt>
            <dd className="text-right font-mono">{formatInt(data.index.tickets)}</dd>
            <dt className="text-slate-500">Articles</dt>
            <dd className="text-right font-mono">{formatInt(data.index.articles)}</dd>
            <dt className="text-slate-500">Deleted</dt>
            <dd className="text-right font-mono">{formatInt(data.index.deleted)}</dd>
            <dt className="text-slate-500">Chunks</dt>
            <dd className="text-right font-mono">{formatInt(data.index.chunks)}</dd>
            <dt className="text-slate-500">Versions applied</dt>
            <dd className="text-right font-mono">{formatInt(data.index.versions)}</dd>
          </dl>
        </Card>
      </div>

      <div className="mt-6 grid gap-6 lg:grid-cols-2">
        <Card title="Stage latency">
          <table className="w-full text-sm">
            <thead>
              <tr className="text-xs uppercase tracking-wide text-slate-500">
                <th className="pb-2 text-left font-medium">Stage</th>
                <th className="pb-2 text-right font-medium">Count</th>
                <th className="pb-2 text-right font-medium">p50</th>
                <th className="pb-2 text-right font-medium">p95</th>
                <th className="pb-2 text-right font-medium">p99</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {STAGES.map(([key, label]) => (
                <LatencyRow key={key} label={label} s={p.stages[key]} />
              ))}
            </tbody>
          </table>
        </Card>
        <Card
          title="Counters"
          actions={
            <Link to="/dlq" className="text-xs font-medium text-brand-700 hover:underline">
              Browse dead letters
            </Link>
          }
        >
          <dl className="grid grid-cols-2 gap-y-1.5 text-sm">
            {COUNTERS.map(([key, label]) => (
              <div key={key} className="contents">
                <dt className="text-slate-600">{label}</dt>
                <dd className="text-right font-mono">{formatInt(p.counters[key] ?? 0)}</dd>
              </div>
            ))}
          </dl>
        </Card>
      </div>

      <p className="mt-6 text-xs text-slate-500">
        {p.instances} pipeline instance{p.instances === 1 ? '' : 's'} reporting (stats source:{' '}
        {data.info.stats_source}); store {data.info.store}, embedder {data.info.embedder}, server{' '}
        {data.info.version}. Updated {formatTime(p.at)}.
      </p>
    </>
  );
}

export function DashboardPage() {
  const q = useQuery({
    queryKey: ['stats'],
    queryFn: ({ signal }) => api.stats(signal),
    refetchInterval: POLL_MS,
    staleTime: 0,
  });
  return (
    <>
      <PageHeader
        title="Pipeline dashboard"
        description={`Live throughput, event-to-searchable lag and failures of the embedding pipeline, refreshed every ${POLL_MS / 1000} seconds.`}
      />
      {q.isPending && <Spinner label="Loading stats" />}
      {q.isError && (
        <ErrorState message={describeError(q.error)} onRetry={() => void q.refetch()} />
      )}
      {q.data && <Body data={q.data} />}
    </>
  );
}
