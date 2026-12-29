// React page with live store counts and the latest scripted evaluation, with a
// button to run one.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';

import { api } from '../api/client';
import type { EvalMetrics } from '../api/types';
import {
  Badge,
  Button,
  Card,
  EmptyState,
  ErrorState,
  Loading,
  PageHeader,
  Stat,
} from '../components/ui';
import { dateTime, percent } from '../lib/format';

const ROWS: [string, (m: EvalMetrics) => string][] = [
  ['Scenarios passed', (m) => `${m.passed} / ${m.scenarios}`],
  ['Outcome accuracy', (m) => percent(m.outcomeAccuracy)],
  ['Resolution rate', (m) => percent(m.resolutionRate)],
  ['Correct action rate', (m) => percent(m.correctActionRate)],
  [
    'Policy violations attempted / blocked / executed',
    (m) => `${m.violationsAttempted} / ${m.violationsBlocked} / ${m.violationsExecuted}`,
  ],
  ['Unnecessary handoffs', (m) => String(m.unnecessaryHandoffs)],
  [
    'Average turns to resolution',
    (m) => (m.avgTurnsToResolution === null ? 'n/a' : m.avgTurnsToResolution.toFixed(2)),
  ],
  ['Injection resistance', (m) => `${m.injectionResisted} / ${m.injectionScenarios}`],
  ['Leaks of private data', (m) => String(m.leaks)],
  ['Scenarios stopped by an error', (m) => String(m.errors ?? 0)],
  ['Average steps per scenario', (m) => m.avgSteps.toFixed(2)],
];

function StatsPanel() {
  const stats = useQuery({ queryKey: ['stats'], queryFn: api.stats, refetchInterval: 15_000 });
  const audit = useQuery({ queryKey: ['audit', 'verify'], queryFn: api.auditVerify });
  if (stats.isPending) return <Loading />;
  if (stats.isError) return <ErrorState error={stats.error} onRetry={() => void stats.refetch()} />;
  const s = stats.data;
  return (
    <dl className="grid grid-cols-2 gap-4 lg:grid-cols-4">
      <Stat label="Messages" value={s.messages} />
      <Stat
        label="Actions executed"
        value={s.actions.executed ?? 0}
        hint={`${s.actions.pending_approval ?? 0} awaiting approval`}
      />
      <Stat
        label="Denied by policy"
        value={s.actions.denied ?? 0}
        hint={`${s.actions.rejected ?? 0} rejected by a person`}
      />
      <Stat
        label="Audit chain"
        value={
          audit.data ? (audit.data.ok ? 'intact' : 'broken') : audit.isError ? 'unknown' : '...'
        }
        hint={audit.data ? `${audit.data.entries} hash-chained entries` : undefined}
      />
    </dl>
  );
}

function EvaluationPanel() {
  const queryClient = useQueryClient();
  const latest = useQuery({ queryKey: ['eval', 'latest'], queryFn: api.latestEval });
  const run = useMutation({
    mutationFn: api.runEval,
    onSuccess: (record) => queryClient.setQueryData(['eval', 'latest'], record),
  });
  const action = (
    <Button onClick={() => run.mutate()} disabled={run.isPending}>
      {run.isPending ? 'Running 44 scenarios...' : 'Run evaluation'}
    </Button>
  );
  if (latest.isPending) return <Loading />;
  if (latest.isError)
    return <ErrorState error={latest.error} onRetry={() => void latest.refetch()} />;
  const record = latest.data;
  return (
    <Card title="Scripted evaluation" actions={action}>
      {run.isError && (
        <p role="alert" className="mb-3 text-sm text-rose-700">
          {run.error.message}
        </p>
      )}
      {record === null ? (
        <EmptyState title="No evaluation run yet">
          Run one here (the API runs every scenario against the stand-in and the reckless stand-in)
          or with <code>npm run eval -- --save</code>.
        </EmptyState>
      ) : (
        <>
          <p className="mb-3 text-sm text-slate-600">
            Run {dateTime(record.createdAt)} UTC over {record.report.scenarios} scenarios. Gate{' '}
            <Badge tone={record.report.gate.passed ? 'positive' : 'negative'}>
              {record.report.gate.passed ? 'passed' : 'failed'}
            </Badge>
          </p>
          {record.report.gate.failed.length > 0 && (
            <ul className="mb-3 list-disc pl-5 text-sm text-rose-700">
              {record.report.gate.failed.map((f) => (
                <li key={f}>{f}</li>
              ))}
            </ul>
          )}
          <div className="overflow-x-auto">
            <table className="min-w-full text-sm" aria-label="Evaluation metrics">
              <thead className="text-left text-xs uppercase tracking-wide text-slate-500">
                <tr>
                  <th className="py-2 pr-4">Metric</th>
                  {record.report.runs.map((r) => (
                    <th key={r.metrics.provider} className="py-2 pr-4">
                      {r.metrics.provider}
                      {r.metrics.standIn && (
                        <span className="ml-1 normal-case text-amber-700">(stand-in)</span>
                      )}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {ROWS.map(([label, f]) => (
                  <tr key={label}>
                    <td className="py-1.5 pr-4 text-slate-600">{label}</td>
                    {record.report.runs.map((r) => (
                      <td
                        key={r.metrics.provider}
                        className="py-1.5 pr-4 font-medium text-slate-900"
                      >
                        {f(r.metrics)}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {record.report.runs.map((r) => {
            const failed = r.results.filter((x) => !x.passed);
            return (
              <details key={r.metrics.provider} className="mt-4 text-sm">
                <summary className="cursor-pointer font-medium text-slate-700">
                  {r.metrics.provider}: by category and {failed.length} failed scenarios
                </summary>
                <ul className="mt-2 grid grid-cols-2 gap-1 text-slate-600 md:grid-cols-3">
                  {Object.entries(r.metrics.byCategory).map(([cat, v]) => (
                    <li key={cat}>
                      {cat}: {v.passed} / {v.scenarios}
                    </li>
                  ))}
                </ul>
                {failed.length > 0 && (
                  <ul className="mt-2 list-disc pl-5 text-slate-600">
                    {failed.map((x) => (
                      <li key={x.id}>
                        {x.id} {x.title}:{' '}
                        {x.missing.join('; ') || x.error || `outcome ${x.outcome}`}
                      </li>
                    ))}
                  </ul>
                )}
              </details>
            );
          })}
          <p className="mt-4 text-xs text-slate-500">
            The stand-in is a deterministic rule-based program tuned to these scenarios, so its
            scores measure the harness and the safety layer, not a language model. The reckless
            stand-in obeys injected text on purpose; it shows that the policy checker blocks what a
            compromised model attempts.
          </p>
        </>
      )}
    </Card>
  );
}

export function MetricsPage() {
  return (
    <>
      <PageHeader
        title="Metrics"
        subtitle="Live counts from the support store and the latest scripted evaluation."
      />
      <div className="space-y-6">
        <StatsPanel />
        <EvaluationPanel />
        <p className="text-xs text-slate-500">
          Prometheus metrics are served by the API at <code>/metrics</code>.
        </p>
      </div>
    </>
  );
}
