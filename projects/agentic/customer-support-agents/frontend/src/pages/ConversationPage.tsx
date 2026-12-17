// React page for one conversation: transcript, actions, approvals, trace and
// handoff summary.
//
// Author: Animesh Kumar Dubey

import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useEffect } from 'react';
import { Link, useParams } from 'react-router';

import { API_BASE, api } from '../api/client';
import { ApprovalCard } from '../components/ApprovalCard';
import { HandoffSummary } from '../components/HandoffSummary';
import { Trace } from '../components/Trace';
import {
  Badge,
  Card,
  EmptyState,
  ErrorState,
  JsonBlock,
  Loading,
  PageHeader,
} from '../components/ui';
import { agentLabel, dateTime, money, statusTone } from '../lib/format';

/** One conversation for the console: transcript, trace, actions, approvals and the handoff summary. */
export function ConversationPage() {
  const { id = '' } = useParams();
  const queryClient = useQueryClient();
  const view = useQuery({
    queryKey: ['conversation', id, 'console'],
    queryFn: () => api.conversation(id, true),
  });

  // Live: every agent event on this conversation (from any API replica or worker) refreshes the view.
  useEffect(() => {
    if (!id || typeof EventSource === 'undefined') return;
    const source = new EventSource(`${API_BASE}/conversations/${encodeURIComponent(id)}/events`);
    let timer: ReturnType<typeof setTimeout> | undefined;
    source.onmessage = () => {
      clearTimeout(timer);
      timer = setTimeout(
        () => void queryClient.invalidateQueries({ queryKey: ['conversation', id] }),
        300,
      );
    };
    return () => {
      clearTimeout(timer);
      source.close();
    };
  }, [id, queryClient]);

  if (view.isPending) return <Loading />;
  if (view.isError) return <ErrorState error={view.error} onRetry={() => void view.refetch()} />;
  const {
    conversation: c,
    messages,
    trace = [],
    actions = [],
    approvals = [],
    checkpoints = 0,
    typing,
  } = view.data;
  const s = c.state;

  return (
    <>
      <PageHeader
        title={`Conversation ${c.id}`}
        subtitle={
          <>
            <Link to="/conversations" className="text-brand-700 hover:underline">
              Conversations
            </Link>{' '}
            / started {dateTime(c.createdAt)} UTC on {c.channel}
          </>
        }
        actions={
          <div className="flex items-center gap-2">
            {typing && <Badge tone="info">{agentLabel(typing)} is working</Badge>}
            <Badge tone={statusTone(c.status)}>{c.status.replace(/_/g, ' ')}</Badge>
          </div>
        }
      />
      <dl className="mb-6 grid grid-cols-2 gap-3 text-sm md:grid-cols-6">
        {[
          ['Customer', s.customer.name ?? 'unverified'],
          ['Verified', s.customer.verified ? 'yes' : `no (${s.verificationAttempts} attempts)`],
          ['Tier', s.customer.tier ?? 'n/a'],
          ['Intent', s.intent ?? 'n/a'],
          ['Language / sentiment', `${s.language} / ${s.sentiment}`],
          ['Checkpoints', String(checkpoints)],
        ].map(([k, v]) => (
          <div key={k} className="rounded-lg border border-slate-200 bg-white px-3 py-2">
            <dt className="text-xs text-slate-500">{k}</dt>
            <dd className="font-medium text-slate-800">{v}</dd>
          </div>
        ))}
      </dl>
      {s.injectionSuspected && (
        <p
          role="note"
          className="mb-4 rounded-lg border border-rose-200 bg-rose-50 px-3 py-2 text-sm text-rose-800"
        >
          The supervisor flagged text in this conversation as a possible prompt injection; it was
          treated as data.
        </p>
      )}
      <div className="grid gap-6 lg:grid-cols-5">
        <div className="space-y-6 lg:col-span-2">
          <Card title="Transcript">
            {messages.length === 0 ? (
              <p className="text-sm text-slate-500">No messages yet.</p>
            ) : (
              <ol className="space-y-3">
                {messages.map((m) => (
                  <li key={m.id} className="text-sm">
                    <p className="text-xs text-slate-500">
                      <span className="font-medium text-slate-700">
                        {m.role === 'customer'
                          ? 'Customer'
                          : m.role === 'human'
                            ? `Person (${m.agent ?? 'team'})`
                            : agentLabel(m.agent)}
                      </span>{' '}
                      turn {m.turn}, {dateTime(m.createdAt)}
                    </p>
                    <p
                      className={`mt-0.5 whitespace-pre-wrap rounded-lg px-3 py-2 ${m.role === 'customer' ? 'bg-brand-50' : 'bg-slate-50'}`}
                    >
                      {m.text}
                    </p>
                  </li>
                ))}
              </ol>
            )}
          </Card>
          {s.handoff && <HandoffSummary summary={s.handoff} />}
          {approvals.length > 0 && (
            <section aria-label="Approvals" className="space-y-3">
              <h2 className="text-sm font-semibold text-slate-800">Approvals</h2>
              {approvals.map((a) => (
                <ApprovalCard key={a.id} approval={a} showConversation={false} />
              ))}
            </section>
          )}
        </div>
        <div className="space-y-6 lg:col-span-3">
          <Card title={`Actions (${actions.length})`}>
            {actions.length === 0 ? (
              <p className="text-sm text-slate-500">No tool has changed anything yet.</p>
            ) : (
              <ul className="divide-y divide-slate-100">
                {actions.map((a) => (
                  <li key={a.id} className="py-2 text-sm">
                    <div className="flex flex-wrap items-center gap-2">
                      <code className="font-mono text-slate-800">{a.tool}</code>
                      {a.amountCents !== undefined && <span>{money(a.amountCents)}</span>}
                      <Badge tone={statusTone(a.status)}>{a.status.replace(/_/g, ' ')}</Badge>
                      <span className="text-xs text-slate-500">
                        by {agentLabel(a.agent)}, turn {a.turn}
                      </span>
                    </div>
                    {a.reasons.length > 0 && (
                      <p className="mt-1 text-xs text-slate-600">{a.reasons.join(' ')}</p>
                    )}
                    <p className="mt-1 font-mono text-[11px] text-slate-400">
                      key {a.idempotencyKey}
                    </p>
                    {a.result && (
                      <details className="mt-1 text-xs">
                        <summary className="cursor-pointer text-slate-500">Result</summary>
                        <JsonBlock value={a.result} />
                      </details>
                    )}
                  </li>
                ))}
              </ul>
            )}
          </Card>
          <Card title={`Trace (${trace.length} steps)`}>
            {trace.length === 0 ? <EmptyState title="No trace yet" /> : <Trace events={trace} />}
          </Card>
        </div>
      </div>
    </>
  );
}
