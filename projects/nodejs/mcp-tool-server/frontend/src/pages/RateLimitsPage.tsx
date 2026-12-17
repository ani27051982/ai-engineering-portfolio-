// React page showing the tokens left in each client's and tool's rate limit
// bucket.
//
// Author: Animesh Kumar Dubey

import { api, keys } from '../api/admin';
import { AdminError, AdminKeyMissing, BucketGauge } from '../components/admin';
import { Badge, Card, EmptyState, LoadingState, PageHeader } from '../components/ui';
import { formatNumber } from '../lib/format';
import { useAdminQuery } from '../lib/useAdmin';

export function RateLimitsPage() {
  const limits = useAdminQuery(keys.rateLimits, api.rateLimits, { refetchInterval: 2_000 });
  return (
    <>
      <PageHeader
        title="Rate limits"
        description="Tokens left in each client's buckets, refreshed every 2 seconds. A call takes one token from the client bucket and one from its tool bucket, and only when both have one. Reading the levels takes no token."
      />
      {!limits.hasKey && <AdminKeyMissing />}
      {limits.isLoading && <LoadingState label="Reading bucket levels" />}
      {limits.isError && (
        <AdminError
          error={limits.error}
          onRetry={() => {
            void limits.refetch();
          }}
        />
      )}
      {limits.data && (
        <>
          <p className="mb-4 text-sm text-slate-600">
            Store:{' '}
            {limits.data.backend === 'redis'
              ? 'Redis, shared by every server replica.'
              : 'in memory, so these are the levels of the replica that answered.'}{' '}
            Server default for clients without their own limit: {limits.data.defaults.capacity}{' '}
            burst, {formatNumber(limits.data.defaults.refill_per_sec, 2)} per second.
          </p>
          {limits.data.clients.length === 0 ? (
            <EmptyState title="No clients are registered" />
          ) : (
            <div className="grid gap-6 lg:grid-cols-2">
              {limits.data.clients.map((c) => (
                <Card
                  key={c.client_id}
                  title={
                    <span className="flex items-center gap-2">
                      <span className="font-mono">{c.client_id}</span>
                      {c.disabled && <Badge tone="red">revoked</Badge>}
                    </span>
                  }
                >
                  <div className="space-y-4">
                    {c.buckets.map((b) => (
                      <BucketGauge key={`${b.scope}:${b.tool ?? ''}`} bucket={b} />
                    ))}
                  </div>
                </Card>
              ))}
            </div>
          )}
        </>
      )}
    </>
  );
}
