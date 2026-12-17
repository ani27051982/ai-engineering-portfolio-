// React overview page showing service readiness and the HNSW indexes held by
// this replica.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router';

import { describeError } from '../api/client';
import { getReadiness, listCollections } from '../api/vse';
import { StandInNotice } from '../components/StandInNotice';
import { Badge, Card, EmptyState, ErrorState, PageHeader, Spinner, Stat } from '../components/ui';
import { formatBytes } from '../lib/format';

export function OverviewPage() {
  const ready = useQuery({
    queryKey: ['readyz'],
    queryFn: ({ signal }) => getReadiness(signal),
    refetchInterval: 15_000,
  });
  const cols = useQuery({
    queryKey: ['collections'],
    queryFn: ({ signal }) => listCollections(signal),
  });

  const totals = (cols.data ?? []).reduce(
    (t, c) => ({
      vectors: t.vectors + c.vectors,
      docs: t.docs + c.documents,
      bytes: t.bytes + c.memory_bytes,
      tomb: t.tomb + c.tombstones,
    }),
    { vectors: 0, docs: 0, bytes: 0, tomb: 0 },
  );
  const embedder = cols.data?.find((c) => c.embedder)?.embedder;

  return (
    <>
      <PageHeader
        title="Overview"
        description="Readiness of this replica and the HNSW indexes it holds in memory."
        actions={
          <Link
            to="/search"
            className="rounded-md bg-brand-600 px-3 py-2 text-sm font-medium text-white hover:bg-brand-700"
          >
            Open the search playground
          </Link>
        }
      />
      <div className="space-y-6">
        {embedder && <StandInNotice embedder={embedder} />}
        <Card
          title="Service"
          actions={
            ready.data && (
              <Badge tone={ready.data.status === 'ready' ? 'green' : 'red'}>
                {ready.data.status}
              </Badge>
            )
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
            <dl className="grid gap-4 text-sm sm:grid-cols-2 lg:grid-cols-4">
              <div>
                <dt className="text-slate-500">Store</dt>
                <dd className="mt-1 flex items-center gap-2 font-mono text-xs">
                  {ready.data.store.kind}
                  <Badge
                    tone={ready.data.store.ok ? 'green' : 'red'}
                    title={ready.data.store.error ?? undefined}
                  >
                    {ready.data.store.ok ? 'ok' : 'error'}
                  </Badge>
                </dd>
              </div>
              <div>
                <dt className="text-slate-500">Redis (cache, rate limit)</dt>
                <dd className="mt-1 flex items-center gap-2 font-mono text-xs">
                  {ready.data.redis ? (
                    <Badge
                      tone={ready.data.redis.ok ? 'green' : 'amber'}
                      title={ready.data.redis.error ?? undefined}
                    >
                      {ready.data.redis.ok ? 'ok' : 'unreachable (local bucket)'}
                    </Badge>
                  ) : (
                    'not configured'
                  )}
                </dd>
              </div>
              <div>
                <dt className="text-slate-500">Change events</dt>
                <dd className="mt-1 font-mono text-xs">{ready.data.events}</dd>
              </div>
              <div>
                <dt className="text-slate-500">Collections loaded</dt>
                <dd className="mt-1 font-mono text-xs">{ready.data.collections}</dd>
              </div>
            </dl>
          )}
        </Card>

        {cols.isPending ? (
          <Spinner />
        ) : cols.isError ? (
          <ErrorState message={describeError(cols.error)} onRetry={() => void cols.refetch()} />
        ) : cols.data.length === 0 ? (
          <EmptyState title="No collections yet">
            <Link to="/collections" className="text-brand-700 hover:underline">
              Create one
            </Link>
          </EmptyState>
        ) : (
          <dl className="grid grid-cols-2 gap-4 lg:grid-cols-4">
            <Stat label="Collections" value={cols.data.length} />
            <Stat
              label="Vectors"
              value={totals.vectors.toLocaleString()}
              hint={`${totals.docs} documents`}
            />
            <Stat
              label="Index memory"
              value={formatBytes(totals.bytes)}
              hint="graph and vectors, all collections"
            />
            <Stat label="Tombstones" value={totals.tomb} hint="deleted, awaiting rebuild" />
          </dl>
        )}
      </div>
    </>
  );
}
