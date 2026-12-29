// Overview page: requests, error rate, latency percentiles, tokens, cost and
// evaluator pass rates per model or route over a 5m, 1h or 1d window.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useState } from 'react';

import { getReadiness, getSummary } from '../api/client';
import type { GroupBy, MetricsGroup, Window } from '../api/types';
import { Badge, Card, EmptyState, ErrorState, PageHeader, Spinner, Stat } from '../components/ui';
import {
  formatCount,
  formatMs,
  formatRate,
  formatTime,
  formatUsd,
  overallPassRate,
  rateTone,
} from '../lib/format';

const windows: Window[] = ['5m', '1h', '1d'];
const groupings: GroupBy[] = ['model', 'route'];

function Toggle<T extends string>({
  label,
  options,
  value,
  onChange,
}: {
  label: string;
  options: T[];
  value: T;
  onChange: (v: T) => void;
}) {
  return (
    <div role="group" aria-label={label} className="inline-flex rounded-md shadow-xs">
      {options.map((option, i) => (
        <button
          key={option}
          type="button"
          aria-pressed={option === value}
          onClick={() => onChange(option)}
          className={`px-3 py-1.5 text-sm font-medium ring-1 ring-inset ring-slate-300 ${
            i === 0 ? 'rounded-l-md' : ''
          } ${i === options.length - 1 ? 'rounded-r-md' : '-mr-px'} ${
            option === value
              ? 'bg-brand-600 text-white'
              : 'bg-white text-slate-700 hover:bg-slate-50'
          }`}
        >
          {option}
        </button>
      ))}
    </div>
  );
}

/**
 * Totals across groups; the worst group p95 stands in for "p95" since percentiles do not add up. The cost is
 * null when no group has a price: "$0" would say the calls were free.
 */
function totals(groups: MetricsGroup[]) {
  let requests = 0;
  let errors = 0;
  let cost: number | null = null;
  let unpriced = 0;
  let worstP95: number | null = null;
  const evals: Record<string, { total: number; passed: number; pass_rate: number | null }> = {};
  for (const g of groups) {
    requests += g.requests;
    errors += g.errors;
    if (g.cost_usd !== null) cost = (cost ?? 0) + g.cost_usd;
    unpriced += g.unpriced_requests;
    const p95 = g.latency_ms.p95;
    if (p95 !== null && (worstP95 === null || p95 > worstP95)) worstP95 = p95;
    for (const [name, t] of Object.entries(g.evals)) {
      const acc = (evals[name] ??= { total: 0, passed: 0, pass_rate: null });
      acc.total += t.total;
      acc.passed += t.passed;
    }
  }
  return {
    requests,
    errorRate: requests ? errors / requests : null,
    cost,
    unpriced,
    worstP95,
    passRate: overallPassRate(evals),
  };
}

export function OverviewPage() {
  const [window, setWindow] = useState<Window>('1d');
  const [groupBy, setGroupBy] = useState<GroupBy>('model');
  const ready = useQuery({ queryKey: ['readyz'], queryFn: getReadiness });
  const summary = useQuery({
    queryKey: ['summary', window, groupBy],
    queryFn: () => getSummary(window, groupBy),
  });

  const data = summary.data;
  const sum = data ? totals(data.groups) : null;

  return (
    <>
      <PageHeader
        title="Overview"
        description="Live traffic per model or route: request count, error rate, latency percentiles, tokens, cost and the pass rate of the online evaluators. The window ends at the newest stored span."
        actions={
          <div className="flex flex-wrap items-center gap-3">
            {ready.isSuccess && <Badge tone="green">{ready.data.status}</Badge>}
            {ready.isError && <Badge tone="red">not ready</Badge>}
            <Toggle label="Window" options={windows} value={window} onChange={setWindow} />
            <Toggle label="Group by" options={groupings} value={groupBy} onChange={setGroupBy} />
          </div>
        }
      />
      {summary.isPending && <Spinner />}
      {summary.isError && (
        <ErrorState message={summary.error.message} onRetry={() => void summary.refetch()} />
      )}
      {data && sum && (
        <div className="space-y-6">
          <p className="text-xs text-slate-500">
            {formatTime(data.start)} to {formatTime(data.end)}
          </p>
          <dl className="grid grid-cols-2 gap-4 lg:grid-cols-5">
            <Stat label="Requests" value={formatCount(sum.requests)} />
            <Stat label="Error rate" value={formatRate(sum.errorRate)} />
            <Stat label="Worst p95" value={formatMs(sum.worstP95)} hint="highest group p95" />
            <Stat
              label="Cost"
              value={formatUsd(sum.cost)}
              hint={sum.unpriced > 0 ? `${formatCount(sum.unpriced)} requests unpriced` : undefined}
            />
            <Stat label="Eval pass rate" value={formatRate(sum.passRate)} />
          </dl>
          <Card title={`Per ${groupBy}`}>
            {data.groups.length === 0 ? (
              <EmptyState title="No requests in this window">
                Start the service with <code>make run-demo</code>, or send spans to{' '}
                <code>POST /v1/traces</code>.
              </EmptyState>
            ) : (
              <div className="overflow-x-auto">
                <table className="min-w-full text-left text-sm">
                  <thead className="text-xs uppercase tracking-wide text-slate-500">
                    <tr>
                      <th className="py-2 pr-4">{groupBy}</th>
                      <th className="py-2 pr-4 text-right">Requests</th>
                      <th className="py-2 pr-4 text-right">Errors</th>
                      <th className="py-2 pr-4 text-right">p50</th>
                      <th className="py-2 pr-4 text-right">p95</th>
                      <th className="py-2 pr-4 text-right">p99</th>
                      <th className="py-2 pr-4 text-right">Tokens in / out</th>
                      <th className="py-2 pr-4 text-right">Cost</th>
                      <th className="py-2">Evaluators</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-slate-100">
                    {data.groups.map((g) => (
                      <tr key={g.key} data-testid={`group-${g.key}`}>
                        <td className="py-2 pr-4 font-medium text-slate-900">{g.key}</td>
                        <td className="py-2 pr-4 text-right">{formatCount(g.requests)}</td>
                        <td className="py-2 pr-4 text-right">
                          <Badge tone={g.errors ? 'red' : 'neutral'}>
                            {formatRate(g.error_rate)}
                          </Badge>
                        </td>
                        <td className="py-2 pr-4 text-right">{formatMs(g.latency_ms.p50)}</td>
                        <td className="py-2 pr-4 text-right">{formatMs(g.latency_ms.p95)}</td>
                        <td className="py-2 pr-4 text-right">{formatMs(g.latency_ms.p99)}</td>
                        <td className="py-2 pr-4 text-right">
                          {formatCount(g.input_tokens)} / {formatCount(g.output_tokens)}
                        </td>
                        <td className="py-2 pr-4 text-right">
                          {formatUsd(g.cost_usd)}
                          {g.unpriced_requests > 0 && (
                            <span className="ml-1 text-xs text-amber-700">
                              ({g.unpriced_requests} unpriced)
                            </span>
                          )}
                        </td>
                        <td className="py-2">
                          <div className="flex flex-wrap gap-1">
                            {Object.entries(g.evals).map(([name, t]) => (
                              <Badge
                                key={name}
                                tone={rateTone(t.pass_rate)}
                                title={`${String(t.passed)} of ${String(t.total)} passed`}
                              >
                                {name} {formatRate(t.pass_rate)}
                              </Badge>
                            ))}
                          </div>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </Card>
        </div>
      )}
    </>
  );
}
