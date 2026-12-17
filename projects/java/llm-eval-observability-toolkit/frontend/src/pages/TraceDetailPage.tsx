// One trace: summary, span waterfall, and the selected span's attributes and
// evaluator results.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useState } from 'react';
import { Link, useParams } from 'react-router';

import { ApiError, getTrace } from '../api/client';
import type { TraceSpan } from '../api/types';
import { Waterfall } from '../components/Waterfall';
import { Badge, Card, EmptyState, ErrorState, PageHeader, Spinner, Stat } from '../components/ui';
import { formatCount, formatMs, formatTime, formatUsd } from '../lib/format';

/** The span shown first: the first LLM span that has evaluator results, else the root. */
function defaultSpan(spans: TraceSpan[]): string | null {
  const evaluated = spans.find((s) => s.kind === 'llm' && s.evals.length > 0);
  return (evaluated ?? spans[0])?.span_id ?? null;
}

function attributeText(value: unknown): string {
  if (typeof value === 'string') return value;
  return JSON.stringify(value);
}

function SpanDetail({ span }: { span: TraceSpan }) {
  const attributes = Object.entries(span.attributes).sort(([a], [b]) => a.localeCompare(b));
  return (
    <div className="grid gap-6 lg:grid-cols-2">
      <Card title={`Evaluators: ${span.name}`}>
        {span.evals.length === 0 ? (
          <EmptyState title="No evaluator results for this span">
            Only sampled LLM spans with a route are evaluated online.
          </EmptyState>
        ) : (
          <table className="min-w-full text-left text-sm">
            <thead className="text-xs uppercase tracking-wide text-slate-500">
              <tr>
                <th className="py-2 pr-4">Evaluator</th>
                <th className="py-2 pr-4">Verdict</th>
                <th className="py-2 pr-4 text-right">Score</th>
                <th className="py-2">Reason</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {span.evals.map((e) => (
                <tr key={e.evaluator}>
                  <td className="py-2 pr-4 font-medium text-slate-900">{e.evaluator}</td>
                  <td className="py-2 pr-4">
                    <Badge tone={e.passed ? 'green' : 'red'}>{e.passed ? 'pass' : 'fail'}</Badge>
                  </td>
                  <td className="py-2 pr-4 text-right">{e.score ?? '-'}</td>
                  <td className="py-2 text-slate-600">{e.reason}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </Card>
      <Card title="Attributes">
        <dl className="space-y-2 text-sm">
          {span.status_message && (
            <div>
              <dt className="text-xs font-medium text-red-700">status message</dt>
              <dd className="text-red-800">{span.status_message}</dd>
            </div>
          )}
          {attributes.map(([key, value]) => (
            <div key={key}>
              <dt className="font-mono text-xs text-slate-500">{key}</dt>
              <dd className="whitespace-pre-wrap break-words text-slate-800">
                {attributeText(value)}
              </dd>
            </div>
          ))}
        </dl>
      </Card>
    </div>
  );
}

export function TraceDetailPage() {
  const { traceId = '' } = useParams();
  const trace = useQuery({ queryKey: ['trace', traceId], queryFn: () => getTrace(traceId) });
  const [picked, setPicked] = useState<string | null>(null);

  if (trace.isPending) return <Spinner />;
  if (trace.isError) {
    const notFound = trace.error instanceof ApiError && trace.error.status === 404;
    return notFound ? (
      <EmptyState title="Trace not found">
        <Link to="/traces" className="font-medium text-brand-700 hover:underline">
          Back to the traces
        </Link>
      </EmptyState>
    ) : (
      <ErrorState message={trace.error.message} onRetry={() => void trace.refetch()} />
    );
  }

  const t = trace.data;
  const selectedId = picked ?? defaultSpan(t.spans);
  const selected = t.spans.find((s) => s.span_id === selectedId);
  const tokens = t.spans.reduce(
    (acc, s) => acc + (s.input_tokens ?? 0) + (s.output_tokens ?? 0),
    0,
  );

  return (
    <>
      <PageHeader
        title={t.spans[0]?.name ?? 'Trace'}
        description={<span className="font-mono">{t.trace_id}</span>}
        actions={
          <Link to="/traces" className="text-sm font-medium text-brand-700 hover:underline">
            All traces
          </Link>
        }
      />
      <dl className="mb-6 grid grid-cols-2 gap-4 lg:grid-cols-5">
        <Stat
          label="Status"
          value={<Badge tone={t.status === 'ERROR' ? 'red' : 'green'}>{t.status}</Badge>}
        />
        <Stat label="Duration" value={formatMs(t.duration_ms)} />
        <Stat label="Spans" value={t.spans.length} />
        <Stat label="Tokens" value={formatCount(tokens)} />
        <Stat label="Cost" value={formatUsd(t.cost_usd)} hint={formatTime(t.start_time)} />
      </dl>
      <Card title="Waterfall" className="mb-6">
        <Waterfall
          spans={t.spans}
          totalMs={t.duration_ms}
          selected={selectedId}
          onSelect={setPicked}
        />
      </Card>
      {selected && <SpanDetail span={selected} />}
    </>
  );
}
