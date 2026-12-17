// Page showing each tenant's daily and monthly token budget usage and rate
// limits.
//
// Author: Animesh Kumar Dubey

import { describeError } from '../api/client';
import { useBudgets } from '../api/guard';
import { Badge, Card, EmptyState, ErrorState, Meter, PageHeader, Spinner } from '../components/ui';
import { formatDate, formatPercent } from '../lib/format';

const full = (n: number) => n.toLocaleString('en-US');

export function BudgetsPage() {
  const budgets = useBudgets();
  const b = budgets.data;

  return (
    <>
      <PageHeader
        title="Budgets"
        description="Token budgets per tenant for today and this month (UTC), and their rate limits. A request reserves its estimated tokens up front and settles to the provider's reported usage afterwards; a request that would exceed either budget is refused with 429."
        actions={
          b && (
            <span className="flex items-center gap-2 text-xs text-slate-500">
              <Badge tone={b.backend === 'redis' ? 'blue' : 'amber'}>backend: {b.backend}</Badge>
              as of {formatDate(b.as_of)}
            </span>
          )
        }
      />
      {b?.backend === 'memory' && (
        <p className="mb-4 rounded-md border border-amber-200 bg-amber-50 px-4 py-3 text-sm text-amber-900">
          Limits are kept in this proxy instance only (no REDIS_URL, or Redis is unreachable). With
          several replicas each would allow the full budget; set REDIS_URL to share them.
        </p>
      )}
      {budgets.isLoading && <Spinner />}
      {budgets.isError && (
        <ErrorState
          message={describeError(budgets.error)}
          onRetry={() => {
            void budgets.refetch();
          }}
        />
      )}
      {b && b.items.length === 0 && <EmptyState title="No tenants are configured" />}
      {b && b.items.length > 0 && (
        <div className="grid gap-6 md:grid-cols-2 xl:grid-cols-3">
          {b.items.map((t) => (
            <Card
              key={t.tenant}
              title={t.tenant}
              actions={<span className="font-mono text-xs text-slate-500">{t.policy}</span>}
            >
              <div className="space-y-4">
                <Meter
                  label={`Today (${t.usage.day})`}
                  used={t.usage.day_used}
                  limit={t.usage.day_limit}
                  detail={`${full(t.usage.day_used)} of ${full(t.usage.day_limit)} tokens (${formatPercent(t.day_ratio)})`}
                />
                <Meter
                  label={`This month (${t.usage.month})`}
                  used={t.usage.month_used}
                  limit={t.usage.month_limit}
                  detail={`${full(t.usage.month_used)} of ${full(t.usage.month_limit)} tokens (${formatPercent(t.month_ratio)})`}
                />
                <p className="text-xs text-slate-500">
                  Rate limit {t.rate_limit.rps} requests/s, burst {t.rate_limit.burst}
                </p>
              </div>
            </Card>
          ))}
        </div>
      )}
    </>
  );
}
