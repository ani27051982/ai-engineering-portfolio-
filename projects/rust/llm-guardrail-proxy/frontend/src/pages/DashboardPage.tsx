// Dashboard with decision totals, latency, cost, outcomes over time, tenants
// and block reasons.
//
// Author: Animesh Kumar Dubey

import { useState } from 'react';
import { Link } from 'react-router';

import { describeError } from '../api/client';
import { usePolicies, useStats, useUpstreams } from '../api/guard';
import { OUTCOMES, type Stats } from '../api/types';
import { ChartCard, DataTable } from '../components/ChartCard';
import { HBars } from '../components/charts/HBars';
import { OutcomeColumns } from '../components/charts/OutcomeColumns';
import { Legend } from '../components/charts/parts';
import { outcomeColor } from '../components/charts/scale';
import { StandInNotice } from '../components/StandInNotice';
import {
  Badge,
  Card,
  EmptyState,
  ErrorState,
  Field,
  PageHeader,
  selectClass,
  Spinner,
  Stat,
} from '../components/ui';
import {
  formatCount,
  formatDate,
  formatMs,
  formatPercent,
  formatUsd,
  isStandIn,
  outcomeLabel,
  reasonLabel,
  toLocalInput,
  totalOf,
} from '../lib/format';

const RANGES = [
  { hours: 1, label: 'Last hour' },
  { hours: 6, label: 'Last 6 hours' },
  { hours: 24, label: 'Last 24 hours' },
  { hours: 168, label: 'Last 7 days' },
  { hours: 720, label: 'Last 30 days' },
];

export function DashboardPage() {
  const [hours, setHours] = useState(24);
  const [tenant, setTenant] = useState('');
  const policies = usePolicies();
  const stats = useStats(hours, tenant || undefined);
  const upstreams = useUpstreams();

  const tenants = policies.data?.tenants.map((t) => t.id) ?? [];
  const realAvailable = upstreams.data?.items.some((u) => u.available && !isStandIn(u.kind));

  return (
    <>
      <PageHeader
        title="Dashboard"
        description="Every request the proxy decided on: what was allowed, redacted or blocked, by which policy, and what it cost at the example rates in the policy file."
        actions={
          stats.data && (
            <Badge tone={stats.data.source === 'postgres' ? 'blue' : 'neutral'}>
              source: {stats.data.source}
            </Badge>
          )
        }
      />

      {/* Filters: one row above everything they scope. */}
      <div className="mb-6 flex flex-wrap items-end gap-4">
        <div className="w-44">
          <Field label="Time range" htmlFor="range">
            <select
              id="range"
              className={selectClass}
              value={hours}
              onChange={(e) => {
                setHours(Number(e.target.value));
              }}
            >
              {RANGES.map((r) => (
                <option key={r.hours} value={r.hours}>
                  {r.label}
                </option>
              ))}
            </select>
          </Field>
        </div>
        <div className="w-52">
          <Field label="Tenant" htmlFor="tenant">
            <select
              id="tenant"
              className={selectClass}
              value={tenant}
              onChange={(e) => {
                setTenant(e.target.value);
              }}
            >
              <option value="">All tenants</option>
              {tenants.map((t) => (
                <option key={t} value={t}>
                  {t}
                </option>
              ))}
            </select>
          </Field>
        </div>
        {stats.isFetching && !stats.isLoading && <Spinner label="Refreshing" />}
      </div>

      {upstreams.data && !realAvailable && (
        <div className="mb-6">
          <StandInNotice />
        </div>
      )}

      {stats.isLoading && <Spinner />}
      {stats.isError && (
        <ErrorState
          message={describeError(stats.error)}
          onRetry={() => {
            void stats.refetch();
          }}
        />
      )}
      {stats.data && <StatsView stats={stats.data} tenant={tenant} dim={stats.isPlaceholderData} />}

      <div className="mt-6">
        <Card title="Upstreams">
          {upstreams.isError && <ErrorState message={describeError(upstreams.error)} />}
          {upstreams.data && (
            <ul className="divide-y divide-slate-100 text-sm">
              {upstreams.data.items.map((u) => (
                <li key={u.id} className="flex flex-wrap items-center gap-3 py-2">
                  <span className="w-28 font-medium text-slate-900">{u.id}</span>
                  <Badge tone={isStandIn(u.kind) ? 'amber' : 'neutral'}>{u.kind}</Badge>
                  <Badge tone={u.available ? 'green' : 'neutral'}>
                    {u.available ? 'available' : 'no key configured'}
                  </Badge>
                  <Badge tone={u.breaker === 'closed' ? 'neutral' : 'red'}>
                    breaker {u.breaker.replace('_', '-')}
                  </Badge>
                  {u.failures > 0 && (
                    <span className="text-xs text-slate-500">{u.failures} recent failures</span>
                  )}
                </li>
              ))}
            </ul>
          )}
        </Card>
      </div>
    </>
  );
}

function StatsView({ stats, tenant, dim }: { stats: Stats; tenant: string; dim: boolean }) {
  const total = totalOf(stats.totals);
  const cost = stats.cost_by_tenant.reduce((s, t) => s + t.cost_usd, 0);
  const reasons = Object.entries(stats.reasons).sort((a, b) => b[1] - a[1]);
  // The log with the same tenant and time range as the counts here.
  const logQuery = (reason: string) =>
    new URLSearchParams({
      reason,
      since: toLocalInput(stats.since),
      ...(tenant && { tenant }),
    }).toString();

  if (total === 0) {
    return (
      <EmptyState title="No decisions in this time range">
        Send a request through the proxy (examples/requests.sh), or try a{' '}
        <Link to="/playground" className="font-medium text-brand-700 hover:underline">
          dry run
        </Link>
        .
      </EmptyState>
    );
  }

  const legend = (
    <Legend
      items={OUTCOMES.map((o) => ({
        key: o,
        label: outcomeLabel[o],
        color: outcomeColor[o],
        value: formatCount(stats.totals[o]),
      }))}
    />
  );

  return (
    <div className="space-y-6">
      <dl className="grid grid-cols-2 gap-4 lg:grid-cols-5">
        <Stat label="Decisions" value={formatCount(total)} hint={`${formatDate(stats.since)} on`} />
        <Stat
          label="Blocked"
          value={formatPercent(stats.totals.blocked / total)}
          hint={`${formatCount(stats.totals.blocked)} requests`}
        />
        <Stat
          label="Redacted"
          value={formatPercent(stats.totals.redacted / total)}
          hint={`${formatCount(stats.totals.redacted)} requests`}
        />
        <Stat
          label="Latency p50 / p99"
          value={`${formatMs(stats.latency_p50_ms)} / ${formatMs(stats.latency_p99_ms)}`}
          hint="end to end, upstream included"
        />
        <Stat label="Cost" value={formatUsd(cost)} hint="at the policy file's example rates" />
      </dl>

      <ChartCard
        title="Decisions over time"
        dim={dim}
        legend={legend}
        chart={<OutcomeColumns buckets={stats.buckets} bucketSecs={stats.bucket_secs} />}
        table={
          <DataTable
            caption="Decisions per interval by outcome"
            headers={['Interval start', ...OUTCOMES.map((o) => outcomeLabel[o])]}
            rows={stats.buckets
              .filter((b) => totalOf(b) > 0)
              .map((b) => [formatDate(b.start), ...OUTCOMES.map((o) => b[o])])}
          />
        }
      />

      <div className="grid gap-6 lg:grid-cols-2">
        <ChartCard
          title="Decisions by policy"
          dim={dim}
          legend={legend}
          chart={
            <HBars
              ariaLabel="Decisions by policy"
              rows={stats.by_policy.map((p) => ({
                key: p.policy_id,
                label: p.policy_id,
                total: formatCount(totalOf(p)),
                segments: OUTCOMES.map((o) => ({
                  key: o,
                  label: outcomeLabel[o],
                  value: p[o],
                  color: outcomeColor[o],
                  display: formatCount(p[o]),
                })),
              }))}
            />
          }
          table={
            <DataTable
              caption="Decisions by policy and outcome"
              headers={['Policy', ...OUTCOMES.map((o) => outcomeLabel[o])]}
              rows={stats.by_policy.map((p) => [p.policy_id, ...OUTCOMES.map((o) => p[o])])}
            />
          }
        />
        <ChartCard
          title="Cost by tenant"
          dim={dim}
          chart={
            <HBars
              ariaLabel="Cost by tenant"
              rows={stats.cost_by_tenant.map((t) => ({
                key: t.tenant,
                label: t.tenant,
                total: formatUsd(t.cost_usd),
                segments: [
                  {
                    key: 'cost',
                    label: 'Cost',
                    value: t.cost_usd,
                    color: 'var(--color-series-1)',
                    display: formatUsd(t.cost_usd),
                  },
                ],
              }))}
            />
          }
          table={
            <DataTable
              caption="Usage and cost by tenant"
              headers={['Tenant', 'Requests', 'Input tokens', 'Output tokens', 'Cost (USD)']}
              rows={stats.cost_by_tenant.map((t) => [
                t.tenant,
                t.requests,
                t.input_tokens,
                t.output_tokens,
                formatUsd(t.cost_usd),
              ])}
            />
          }
        />
      </div>

      <Card title="Why requests were blocked or failed">
        {reasons.length === 0 ? (
          <p className="text-sm text-slate-500">Nothing was blocked in this time range.</p>
        ) : (
          <ul className="divide-y divide-slate-100 text-sm">
            {reasons.map(([code, n]) => (
              <li key={code} className="flex items-center justify-between gap-4 py-2">
                <Link
                  to={`/decisions?${logQuery(code)}`}
                  className="text-slate-700 hover:text-brand-700 hover:underline"
                >
                  {reasonLabel(code)}{' '}
                  <span className="font-mono text-xs text-slate-400">{code}</span>
                </Link>
                <span className="font-medium tabular-nums text-slate-900">{formatCount(n)}</span>
              </li>
            ))}
          </ul>
        )}
      </Card>
    </div>
  );
}
