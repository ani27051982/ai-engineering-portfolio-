// Offline runs: stored dataset runs side by side and the regression gate
// verdict between a baseline and a candidate run.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useState } from 'react';

import { compareRuns, listRuns } from '../api/client';
import type { GateCheck, OfflineRun } from '../api/types';
import {
  Badge,
  Card,
  EmptyState,
  ErrorState,
  Field,
  inputClass,
  PageHeader,
  Spinner,
} from '../components/ui';
import { formatMs, formatRate, formatUsd, rateTone } from '../lib/format';

/** Rates and costs are fractions; latency is in milliseconds. */
function formatCheck(name: string, value: number | null): string {
  if (value === null) return '-';
  if (name === 'cost_usd') return formatUsd(value);
  if (name === 'latency_p95_ms') return formatMs(value);
  return formatRate(value);
}

function formatChange(check: GateCheck): string {
  if (check.change === null) return '-';
  // cost and latency changes are relative; quality changes are absolute rate points.
  if (check.name === 'cost_usd' || check.name === 'latency_p95_ms')
    return `${check.change >= 0 ? '+' : ''}${(check.change * 100).toFixed(1)}%`;
  return `${check.change >= 0 ? '+' : ''}${(check.change * 100).toFixed(1)} pts`;
}

function RunsTable({ runs }: { runs: OfflineRun[] }) {
  return (
    <div className="overflow-x-auto">
      <table className="min-w-full text-left text-sm">
        <thead className="text-xs uppercase tracking-wide text-slate-500">
          <tr>
            <th className="py-2 pr-4">Run</th>
            <th className="py-2 pr-4">Model</th>
            <th className="py-2 pr-4 text-right">Items</th>
            <th className="py-2 pr-4 text-right">Pass rate</th>
            <th className="py-2 pr-4 text-right">Judge mean</th>
            <th className="py-2 pr-4 text-right">Cost</th>
            <th className="py-2 text-right">p95</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-slate-100">
          {runs.map((r) => (
            <tr key={r.run_id}>
              <td className="py-2 pr-4">
                <p className="font-medium text-slate-900">{r.run_id}</p>
                <p className="text-xs text-slate-500">{r.dataset}</p>
              </td>
              <td className="py-2 pr-4">{r.model}</td>
              <td className="py-2 pr-4 text-right">
                {r.summary.items_passed} / {r.summary.items}
              </td>
              <td className="py-2 pr-4 text-right">
                <Badge tone={rateTone(r.summary.pass_rate)}>
                  {formatRate(r.summary.pass_rate)}
                </Badge>
              </td>
              <td className="py-2 pr-4 text-right">{r.summary.judge_mean_score ?? '-'}</td>
              <td className="py-2 pr-4 text-right">{formatUsd(r.summary.cost_usd)}</td>
              <td className="py-2 text-right">{formatMs(r.summary.latency_ms.p95)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Comparison({ baseline, candidate }: { baseline: string; candidate: string }) {
  const verdict = useQuery({
    queryKey: ['compare', baseline, candidate],
    queryFn: () => compareRuns(baseline, candidate),
  });
  if (verdict.isPending) return <Spinner label="Comparing" />;
  if (verdict.isError) return <ErrorState message={verdict.error.message} />;
  const v = verdict.data;
  return (
    <>
      <p className="mb-4 text-sm">
        {v.passed ? (
          <Badge tone="green">gate passed</Badge>
        ) : (
          <Badge tone="red">gate failed: {v.failures.join(', ')}</Badge>
        )}
      </p>
      <table className="min-w-full text-left text-sm">
        <thead className="text-xs uppercase tracking-wide text-slate-500">
          <tr>
            <th className="py-2 pr-4">Check</th>
            <th className="py-2 pr-4 text-right">Baseline</th>
            <th className="py-2 pr-4 text-right">Candidate</th>
            <th className="py-2 pr-4 text-right">Change</th>
            <th className="py-2">Result</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-slate-100">
          {v.checks.map((c) => (
            <tr key={c.name}>
              <td className="py-2 pr-4 font-medium text-slate-900">{c.name}</td>
              <td className="py-2 pr-4 text-right">{formatCheck(c.name, c.baseline)}</td>
              <td className="py-2 pr-4 text-right">{formatCheck(c.name, c.candidate)}</td>
              <td className="py-2 pr-4 text-right">{formatChange(c)}</td>
              <td className="py-2">
                <Badge tone={c.passed ? 'green' : 'red'}>{c.passed ? 'ok' : 'regressed'}</Badge>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </>
  );
}

export function OfflinePage() {
  const runs = useQuery({ queryKey: ['runs'], queryFn: listRuns });
  const [baseline, setBaseline] = useState('');
  const [candidate, setCandidate] = useState('');

  const ids = runs.data?.map((r) => r.run_id).sort() ?? [];
  // Default to the pro baseline against the first other run, as the CI gate does.
  const base = baseline || (ids.includes('offline-pro') ? 'offline-pro' : (ids[0] ?? ''));
  const cand = candidate || (ids.find((id) => id !== base) ?? '');

  return (
    <>
      <PageHeader
        title="Offline runs"
        description="The synthetic dataset run against model variants through the same SDK, so every item is also a trace. The gate fails a candidate that regresses beyond config/gate.yaml."
      />
      {runs.isPending && <Spinner />}
      {runs.isError && (
        <ErrorState message={runs.error.message} onRetry={() => void runs.refetch()} />
      )}
      {runs.data && runs.data.length === 0 && (
        <EmptyState title="No offline runs stored">
          Run <code>evals run --variant pro --collector URL</code> or start the service with{' '}
          <code>make run-demo</code>.
        </EmptyState>
      )}
      {runs.data && runs.data.length > 0 && (
        <div className="space-y-6">
          <Card title="Runs">
            <RunsTable runs={runs.data} />
          </Card>
          <Card title="Gate">
            <div className="mb-4 grid grid-cols-1 gap-4 sm:grid-cols-2">
              <Field label="Baseline" htmlFor="baseline">
                <select
                  id="baseline"
                  className={inputClass}
                  value={base}
                  onChange={(e) => setBaseline(e.target.value)}
                >
                  {ids.map((id) => (
                    <option key={id} value={id}>
                      {id}
                    </option>
                  ))}
                </select>
              </Field>
              <Field label="Candidate" htmlFor="candidate">
                <select
                  id="candidate"
                  className={inputClass}
                  value={cand}
                  onChange={(e) => setCandidate(e.target.value)}
                >
                  {ids.map((id) => (
                    <option key={id} value={id}>
                      {id}
                    </option>
                  ))}
                </select>
              </Field>
            </div>
            {base && cand ? (
              <Comparison baseline={base} candidate={cand} />
            ) : (
              <EmptyState title="Store two runs to compare them" />
            )}
          </Card>
        </div>
      )}
    </>
  );
}
