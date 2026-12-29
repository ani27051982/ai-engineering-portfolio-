// React incident page: summary, approval panel and tabs for trace, evidence,
// audit, postmortem and alerts.
//
// Author: Animesh Kumar Dubey

import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useState, type ReactNode } from 'react';
import { Link, useParams } from 'react-router';

import { getIncident } from '../api/agents';
import { describeError } from '../api/client';
import { isFinished, type IncidentDetail } from '../api/types';
import { ApprovalPanel } from '../components/ApprovalPanel';
import { AuditView } from '../components/AuditView';
import { RiskBadge, SeverityBadge, StatusBadge } from '../components/badges';
import { Markdown } from '../components/Markdown';
import { StandInNotice } from '../components/StandInNotice';
import { Trace } from '../components/Trace';
import { Badge, Card, EmptyState, ErrorState, PageHeader, Spinner } from '../components/ui';
import { formatDate, humanize, simTime } from '../lib/format';
import { useTrace } from '../lib/useTrace';

const TABS = ['Live trace', 'Evidence', 'Audit log', 'Postmortem', 'Alerts'] as const;
type Tab = (typeof TABS)[number];

function Summary({ d }: { d: IncidentDetail }) {
  const st = d.state;
  const h = st?.hypothesis ?? d.incident.hypothesis;
  return (
    <div className="grid gap-4 lg:grid-cols-3">
      <Card title="Hypothesis">
        {h ? (
          <div className="space-y-2 text-sm">
            <p className="font-medium text-slate-900">
              {humanize(h.fault_type)} on <span className="font-mono">{h.service}</span>
            </p>
            <p className="text-slate-700">{h.summary}</p>
            <div className="flex flex-wrap gap-1">
              <Badge tone="purple">confidence {h.confidence.toFixed(2)}</Badge>
              {h.evidence_ids.map((e) => (
                <Badge key={e}>{e}</Badge>
              ))}
            </div>
          </div>
        ) : (
          <p className="text-sm text-slate-500">None yet.</p>
        )}
      </Card>
      <Card title="Action and policy">
        {st?.proposal ? (
          <div className="space-y-2 text-sm">
            <p>
              <span className="font-mono font-semibold">{st.proposal.action}</span> on{' '}
              <span className="font-mono font-semibold">{st.proposal.target}</span>
            </p>
            {st.policy && (
              <>
                <div className="flex flex-wrap gap-1">
                  <Badge
                    tone={
                      st.policy.verdict === 'allow'
                        ? 'green'
                        : st.policy.verdict === 'deny'
                          ? 'red'
                          : 'amber'
                    }
                  >
                    {humanize(st.policy.verdict)}
                  </Badge>
                  <RiskBadge risk={st.policy.risk} />
                  <Badge>blast radius {st.policy.blast_radius}</Badge>
                  {st.policy.dry_run && <Badge tone="amber">dry run</Badge>}
                </div>
                <ul className="list-disc pl-5 text-xs text-slate-600">
                  {st.policy.reasons.map((r) => (
                    <li key={r}>{r}</li>
                  ))}
                </ul>
              </>
            )}
            {st.approval && st.approval.status !== 'pending' && (
              <p className="text-xs text-slate-600">
                {humanize(st.approval.status)} by {st.approval.approver}: {st.approval.reason}
              </p>
            )}
          </div>
        ) : (
          <p className="text-sm text-slate-500">No action proposed.</p>
        )}
      </Card>
      <Card title="Outcome">
        <div className="space-y-2 text-sm">
          {(st?.actions ?? []).map((a) => (
            <div key={a.idempotency_key}>
              <Badge tone={a.outcome === 'executed' ? 'green' : 'red'}>{humanize(a.outcome)}</Badge>{' '}
              <span className="font-mono text-xs">
                {a.action} {a.target}
              </span>
              <p className="text-xs text-slate-600">{a.message}</p>
            </div>
          ))}
          {st?.escalation_reason && (
            <p className="text-red-700">Escalated: {st.escalation_reason}</p>
          )}
          {st?.status_update && <p className="text-slate-700">{st.status_update}</p>}
          {st && (
            <p className="text-xs text-slate-500">
              {st.budget.steps} steps, {st.budget.tool_calls} tool calls, {st.budget.model_calls}{' '}
              model calls, {(st.budget.tokens_in + st.budget.tokens_out).toLocaleString()} tokens
              {st.budget.tokens_estimated ? ' (estimated)' : ''}
            </p>
          )}
          {!st && <p className="text-slate-500">The run has not started.</p>}
        </div>
      </Card>
    </div>
  );
}

function TabPanel({ tab, d, trace }: { tab: Tab; d: IncidentDetail; trace: ReactNode }) {
  switch (tab) {
    case 'Live trace':
      return <>{trace}</>;
    case 'Evidence':
      return d.evidence?.length ? (
        <ul className="divide-y divide-slate-100">
          {d.evidence.map((e) => (
            <li key={e.id} className="py-2">
              <div className="flex flex-wrap items-center gap-2 text-sm">
                <span className="font-mono text-xs text-slate-500">{e.id}</span>
                <span className="font-mono font-medium">{e.tool}</span>
                <span className="text-xs text-slate-500">by {e.agent}</span>
                {e.flagged_injection && (
                  <Badge
                    tone="red"
                    title="The tool output contained instructions; it was treated as data"
                  >
                    injection flagged
                  </Badge>
                )}
              </div>
              <p className="text-sm text-slate-700">{e.summary}</p>
              <p className="font-mono text-xs text-slate-500">{JSON.stringify(e.args)}</p>
            </li>
          ))}
        </ul>
      ) : (
        <EmptyState title="No evidence collected yet" />
      );
    case 'Audit log':
      return <AuditView incidentId={d.incident.id} />;
    case 'Postmortem':
      return d.state?.postmortem ? (
        <Markdown text={d.state.postmortem} />
      ) : (
        <EmptyState title="No postmortem yet">
          The communicator writes it once the incident is mitigated or escalated.
        </EmptyState>
      );
    case 'Alerts':
      return (
        <ul className="divide-y divide-slate-100 text-sm">
          {d.alerts.map((a) => (
            <li key={a.alert_id} className="py-2">
              <span className="font-mono text-xs text-slate-500">{a.alert_id}</span> {a.summary}
              <span className="text-xs text-slate-500">
                {' '}
                ({a.service} {a.signal}
                {a.value !== null ? ` = ${a.value}` : ''}, fired {formatDate(a.fired_at)})
              </span>
            </li>
          ))}
        </ul>
      );
  }
}

export function IncidentPage() {
  const { id = '' } = useParams();
  const qc = useQueryClient();
  const [tab, setTab] = useState<Tab>('Live trace');
  const [generation, setGeneration] = useState(0);
  const detail = useQuery({
    queryKey: ['incident', id],
    queryFn: ({ signal }) => getIncident(id, signal),
    refetchInterval: (q) => (q.state.data && isFinished(q.state.data) ? false : 5_000),
  });
  const { steps, stream } = useTrace(id, generation);
  // The stream ended because the run waits. When newer data says that it goes on (somebody else
  // decided, or this decision was picked up a little later), follow it again.
  const run = detail.data?.run;
  if (
    stream.status === 'awaiting_approval' &&
    detail.dataUpdatedAt > (stream.endedAt ?? Infinity) &&
    run &&
    run.status !== 'awaiting_approval'
  )
    setGeneration(generation + 1);

  if (detail.isPending) return <Spinner />;
  if (detail.isError)
    return (
      <>
        <PageHeader title="Incident" />
        <ErrorState message={describeError(detail.error)} onRetry={() => void detail.refetch()} />
      </>
    );
  const d = detail.data;
  const i = d.incident;

  return (
    <>
      <PageHeader
        title={i.title}
        description={
          <span className="flex flex-wrap items-center gap-2">
            <SeverityBadge severity={i.severity} />
            <StatusBadge status={i.status} />
            {d.state?.category && <Badge>{d.state.category}</Badge>}
            <span className="font-mono text-xs">
              {i.id} · {i.service} · {i.signal} · scenario {i.scenario}
            </span>
          </span>
        }
        actions={
          <Link to="/" className="text-sm text-brand-700 hover:underline">
            All incidents
          </Link>
        }
      />
      <div className="space-y-6">
        <StandInNotice model={d.run?.model} />
        {i.duplicate_of && (
          <p className="text-sm text-slate-700">
            Duplicate of{' '}
            <Link
              to={`/incident/${encodeURIComponent(i.duplicate_of)}`}
              className="text-brand-700 hover:underline"
            >
              {i.duplicate_of}
            </Link>
            .
          </p>
        )}
        {d.pending_approval && (
          <ApprovalPanel
            key={d.pending_approval.id}
            approval={d.pending_approval}
            onDecided={() => {
              void qc.invalidateQueries({ queryKey: ['incident', id] });
              void qc.invalidateQueries({ queryKey: ['incidents'] });
              setGeneration((g) => g + 1);
              setTab('Live trace');
            }}
          />
        )}
        <Summary d={d} />
        <section className="rounded-lg border border-slate-200 bg-white shadow-xs">
          <div
            role="tablist"
            aria-label="Incident views"
            className="flex gap-1 overflow-x-auto border-b border-slate-100 px-3 pt-2"
          >
            {TABS.map((t) => (
              <button
                key={t}
                type="button"
                role="tab"
                aria-selected={tab === t}
                onClick={() => setTab(t)}
                className={`rounded-t-md px-3 py-2 text-sm font-medium ${tab === t ? 'border-b-2 border-brand-600 text-brand-700' : 'text-slate-600 hover:text-slate-900'}`}
              >
                {t}
                {t === 'Evidence' && d.evidence ? ` (${d.evidence.length})` : ''}
              </button>
            ))}
          </div>
          <div role="tabpanel" aria-label={tab} className="p-4">
            <TabPanel tab={tab} d={d} trace={<Trace steps={steps} stream={stream} />} />
          </div>
        </section>
        {d.state && d.state.timeline.length > 0 && tab === 'Live trace' && (
          <Card title="Timeline (simulated clock, UTC)">
            <ol className="space-y-1 text-sm">
              {d.state.timeline.map((t, n) => (
                <li key={n} className="flex gap-3">
                  <span className="w-12 shrink-0 font-mono text-xs text-slate-500">
                    {simTime(t.sim_time)}
                  </span>
                  <span className="w-32 shrink-0 font-mono text-xs text-slate-500">{t.node}</span>
                  <span className="text-slate-700">{t.text}</span>
                </li>
              ))}
            </ol>
          </Card>
        )}
      </div>
    </>
  );
}
