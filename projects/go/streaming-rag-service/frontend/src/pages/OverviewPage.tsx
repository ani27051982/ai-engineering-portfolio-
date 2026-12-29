// Overview page showing service readiness, its dependency checks and the
// tenant's document stats.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router';

import { describeError } from '../api/client';
import { getReadiness, getStats } from '../api/rag';
import { StandInNotice } from '../components/StandInNotice';
import { Badge, Card, ErrorState, PageHeader, Spinner, Stat } from '../components/ui';
import { useApiKey } from '../lib/apiKey';

const STATUS_TONE = { ready: 'green', degraded: 'amber', 'not ready': 'red' } as const;

const INFO_LABELS: [key: string, label: string][] = [
  ['store', 'Store'],
  ['retrieval', 'Default retrieval'],
  ['embedder', 'Embedder'],
  ['generator', 'Generator'],
  ['rewriter', 'Query rewriter'],
  ['cache', 'Answer cache'],
  ['limiter', 'Rate limiter'],
  ['ingest_mode', 'Ingestion'],
];

export function OverviewPage() {
  const apiKey = useApiKey();
  const ready = useQuery({
    queryKey: ['readyz'],
    queryFn: ({ signal }) => getReadiness(signal),
    refetchInterval: 15_000,
  });
  const stats = useQuery({
    queryKey: ['stats'],
    queryFn: ({ signal }) => getStats(signal),
    enabled: !!apiKey,
  });

  return (
    <>
      <PageHeader
        title="Overview"
        description="Service wiring as reported by /readyz, and the size of this tenant's knowledge base."
        actions={
          <Link
            to="/chat"
            className="rounded-md bg-brand-600 px-3 py-2 text-sm font-medium text-white hover:bg-brand-700"
          >
            Ask a question
          </Link>
        }
      />
      <div className="space-y-6">
        {ready.data && (
          <StandInNotice
            generator={ready.data.info.generator}
            embedder={ready.data.info.embedder}
          />
        )}

        <section aria-label="Knowledge base">
          {!apiKey ? (
            <div className="rounded-md border border-slate-200 bg-white px-4 py-3 text-sm text-slate-600">
              Set an API key in{' '}
              <Link to="/settings" className="font-medium text-brand-700 hover:underline">
                Settings
              </Link>{' '}
              to see this tenant&apos;s documents.
            </div>
          ) : stats.isPending ? (
            <Spinner />
          ) : stats.isError ? (
            <ErrorState message={describeError(stats.error)} onRetry={() => void stats.refetch()} />
          ) : (
            <dl className="grid grid-cols-2 gap-4 lg:grid-cols-4">
              <Stat label="Documents" value={stats.data.documents} />
              <Stat label="Chunks" value={stats.data.chunks} />
              <Stat
                label="Corpus revision"
                value={stats.data.revision}
                hint="bumped by every index or delete"
              />
              <Stat
                label="Indexing"
                value={stats.data.by_status.queued ?? 0}
                hint={`queued; ${stats.data.by_status.failed ?? 0} failed`}
              />
            </dl>
          )}
        </section>

        <Card
          title="Service"
          actions={
            ready.data && <Badge tone={STATUS_TONE[ready.data.status]}>{ready.data.status}</Badge>
          }
        >
          {ready.isPending ? (
            <Spinner />
          ) : ready.isError ? (
            <ErrorState
              message={`The API is not reachable: ${describeError(ready.error)}`}
              onRetry={() => void ready.refetch()}
            />
          ) : (
            <div className="grid gap-6 md:grid-cols-2">
              <dl className="divide-y divide-slate-100 text-sm">
                {INFO_LABELS.filter(
                  ([k]) => ready.data.info[k as keyof typeof ready.data.info],
                ).map(([k, label]) => (
                  <div key={k} className="flex justify-between gap-4 py-2">
                    <dt className="text-slate-500">{label}</dt>
                    <dd className="font-mono text-xs text-slate-900">
                      {ready.data.info[k as keyof typeof ready.data.info]}
                    </dd>
                  </div>
                ))}
              </dl>
              <div>
                <h3 className="text-xs font-medium uppercase tracking-wide text-slate-500">
                  Dependency checks
                </h3>
                <ul className="mt-2 space-y-2 text-sm">
                  {Object.entries(ready.data.checks).map(([name, result]) => (
                    <li key={name} className="flex items-center justify-between gap-4">
                      <span className="text-slate-700">{name}</span>
                      <Badge tone={result === 'ok' ? 'green' : 'red'} title={result}>
                        {result === 'ok' ? 'ok' : 'error'}
                      </Badge>
                    </li>
                  ))}
                </ul>
                {ready.data.status === 'degraded' && (
                  <p className="mt-2 text-xs text-amber-800">
                    Questions are still answered. Without Redis there is no answer cache or rate
                    limit; without Kafka documents cannot be submitted.
                  </p>
                )}
              </div>
            </div>
          )}
        </Card>
      </div>
    </>
  );
}
