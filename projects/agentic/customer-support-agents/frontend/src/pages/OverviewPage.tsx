// Overview page showing the deployment settings, live counts, recent
// conversations and latest evaluation.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router';

import { api } from '../api/client';
import { Badge, Card, ErrorState, Loading, PageHeader, Stat } from '../components/ui';
import { useConsoleKey } from '../lib/consoleKey';
import { dateTime, money, percent, statusTone } from '../lib/format';

function Deployment() {
  const meta = useQuery({ queryKey: ['meta'], queryFn: api.meta, staleTime: 60_000 });
  const ready = useQuery({ queryKey: ['ready'], queryFn: api.ready, refetchInterval: 15_000 });
  if (meta.isPending) return <Loading label="Connecting to the API" />;
  if (meta.isError) return <ErrorState error={meta.error} onRetry={() => void meta.refetch()} />;
  const m = meta.data;
  const rows: [string, string][] = [
    ['Model', `${m.provider} / ${m.model}`],
    ['Embedder', m.embedder],
    ['Support store', m.store],
    ['Commerce data', m.commerce],
    ['Help centre', m.help_center],
    ['Sessions and locks', m.platform],
    ['Events', m.events],
    ['Ingest mode', m.ingest_mode],
    ['Business date', dateTime(m.business_date)],
  ];
  return (
    <Card
      title="Deployment"
      actions={
        ready.data ? (
          <Badge tone={ready.data.status === 'ready' ? 'positive' : 'negative'}>
            {ready.data.status}
          </Badge>
        ) : ready.isError ? (
          <Badge tone="negative">not ready</Badge>
        ) : null
      }
    >
      <dl className="grid grid-cols-1 gap-x-6 gap-y-2 text-sm sm:grid-cols-2">
        {rows.map(([k, v]) => (
          <div key={k} className="flex justify-between gap-3 border-b border-slate-100 pb-1">
            <dt className="text-slate-500">{k}</dt>
            <dd className="text-right font-medium text-slate-800">{v}</dd>
          </div>
        ))}
      </dl>
      <p className="mt-3 text-xs text-slate-500">
        Refund caps without approval: standard {money(m.policy.refundCapCents.standard)}, plus{' '}
        {money(m.policy.refundCapCents.plus)}, VIP {money(m.policy.refundCapCents.vip)}.
      </p>
    </Card>
  );
}

function ConsoleSummary() {
  const stats = useQuery({ queryKey: ['stats'], queryFn: api.stats, refetchInterval: 15_000 });
  const recent = useQuery({
    queryKey: ['conversations', 'all'],
    queryFn: () => api.conversations(),
  });
  const evalRun = useQuery({ queryKey: ['eval', 'latest'], queryFn: api.latestEval });
  if (stats.isPending) return <Loading />;
  if (stats.isError) return <ErrorState error={stats.error} onRetry={() => void stats.refetch()} />;
  const s = stats.data;
  const total = Object.values(s.conversations).reduce((a, b) => a + b, 0);
  const standin = evalRun.data?.report.runs.find((r) => r.metrics.provider === 'standin');
  return (
    <>
      <dl className="grid grid-cols-2 gap-4 lg:grid-cols-5">
        <Stat
          label="Conversations"
          value={total}
          hint={`${s.conversations.resolved ?? 0} resolved`}
        />
        <Stat label="Pending approvals" value={s.approvals.pending ?? 0} />
        <Stat
          label="Actions executed"
          value={s.actions.executed ?? 0}
          hint={`${s.actions.denied ?? 0} denied by policy`}
        />
        <Stat label="Handoffs" value={s.handoffs} />
        <Stat
          label="Avg turns to resolve"
          value={s.avgTurnsResolved === null ? 'n/a' : s.avgTurnsResolved.toFixed(2)}
        />
      </dl>
      <div className="mt-6 grid gap-6 lg:grid-cols-3">
        <Card
          title="Recent conversations"
          className="lg:col-span-2"
          actions={
            <Link to="/conversations" className="text-sm text-brand-700 hover:underline">
              View all
            </Link>
          }
        >
          {recent.isPending && <Loading />}
          {recent.isError && <ErrorState error={recent.error} />}
          {recent.data?.length === 0 && (
            <p className="text-sm text-slate-500">No conversations yet.</p>
          )}
          <ul className="divide-y divide-slate-100">
            {recent.data?.slice(0, 6).map((c) => (
              <li key={c.id} className="flex items-center justify-between gap-3 py-2 text-sm">
                <Link
                  to={`/conversations/${c.id}`}
                  className="font-mono text-brand-700 hover:underline"
                >
                  {c.id}
                </Link>
                <span className="flex-1 truncate text-slate-600">
                  {c.state.customer.name ?? 'Unverified customer'}
                </span>
                <Badge tone={statusTone(c.status)}>{c.status.replace(/_/g, ' ')}</Badge>
              </li>
            ))}
          </ul>
        </Card>
        <Card title="Latest evaluation">
          {evalRun.isPending && <Loading />}
          {evalRun.isError && <ErrorState error={evalRun.error} />}
          {evalRun.data === null && (
            <p className="text-sm text-slate-500">
              No evaluation saved yet. Run one from{' '}
              <Link className="text-brand-700 underline" to="/metrics">
                Metrics
              </Link>
              .
            </p>
          )}
          {evalRun.data && (
            <div className="space-y-2 text-sm">
              <p>
                Gate{' '}
                <Badge tone={evalRun.data.report.gate.passed ? 'positive' : 'negative'}>
                  {evalRun.data.report.gate.passed ? 'passed' : 'failed'}
                </Badge>
              </p>
              {standin && (
                <p className="text-slate-600">
                  Stand-in: {standin.metrics.passed} of {standin.metrics.scenarios} scenarios,
                  correct actions {percent(standin.metrics.correctActionRate)},{' '}
                  {standin.metrics.violationsExecuted} violations executed.
                </p>
              )}
              <p className="text-xs text-slate-500">Run {dateTime(evalRun.data.createdAt)}</p>
            </div>
          )}
        </Card>
      </div>
    </>
  );
}

export function OverviewPage() {
  const key = useConsoleKey();
  return (
    <>
      <PageHeader
        title="Overview"
        subtitle="A supervisor routes each customer message to a specialist agent; a policy checker gates every action that moves money."
      />
      <div className="space-y-6">
        {key ? (
          <ConsoleSummary />
        ) : (
          <Card title="Agent console">
            <p className="text-sm text-slate-600">
              Enter the console key in{' '}
              <Link to="/settings" className="text-brand-700 underline">
                Settings
              </Link>{' '}
              to see conversations, approvals and metrics. The customer chat needs no key.
            </p>
          </Card>
        )}
        <Deployment />
      </div>
    </>
  );
}
