// Trace explorer: recent traces filtered by route, status and minimum latency,
// each linking to its span waterfall.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useState, type SubmitEvent } from 'react';
import { Link } from 'react-router';

import { listTraces } from '../api/client';
import type { SpanStatus, TraceFilters } from '../api/types';
import {
  Badge,
  Button,
  Card,
  EmptyState,
  ErrorState,
  Field,
  inputClass,
  PageHeader,
  Spinner,
} from '../components/ui';
import { formatMs, formatTime, formatUsd } from '../lib/format';

/** The three routes of config/evaluators.yaml; the API accepts any route string. */
const ROUTES = ['support.answer', 'extract.invoice', 'rag.answer'];

export function TracesPage() {
  const [route, setRoute] = useState('');
  const [status, setStatus] = useState<SpanStatus | ''>('');
  const [minLatency, setMinLatency] = useState('');
  const [filters, setFilters] = useState<TraceFilters>({ limit: 50 });

  const traces = useQuery({
    queryKey: ['traces', filters],
    queryFn: () => listTraces(filters),
  });

  function apply(e: SubmitEvent) {
    e.preventDefault();
    const ms = Number.parseFloat(minLatency);
    setFilters({
      route: route || undefined,
      status,
      minLatencyMs: Number.isFinite(ms) ? ms : null,
      limit: 50,
    });
  }

  return (
    <>
      <PageHeader
        title="Traces"
        description="Newest first. A trace is an agent call with its tool, retrieval and LLM spans; open one to see the waterfall and the evaluator verdicts."
      />
      <Card className="mb-6">
        <form onSubmit={apply} className="grid grid-cols-1 items-end gap-4 sm:grid-cols-4">
          <Field label="Route" htmlFor="route">
            <select
              id="route"
              className={inputClass}
              value={route}
              onChange={(e) => setRoute(e.target.value)}
            >
              <option value="">any</option>
              {ROUTES.map((r) => (
                <option key={r} value={r}>
                  {r}
                </option>
              ))}
            </select>
          </Field>
          <Field label="Status" htmlFor="status">
            <select
              id="status"
              className={inputClass}
              value={status}
              onChange={(e) => setStatus(e.target.value as SpanStatus | '')}
            >
              <option value="">any</option>
              <option value="OK">OK</option>
              <option value="ERROR">ERROR</option>
            </select>
          </Field>
          <Field label="Min latency (ms)" htmlFor="min-latency">
            <input
              id="min-latency"
              type="number"
              min={0}
              className={inputClass}
              value={minLatency}
              onChange={(e) => setMinLatency(e.target.value)}
            />
          </Field>
          <Button type="submit">Apply filters</Button>
        </form>
      </Card>
      {traces.isPending && <Spinner />}
      {traces.isError && (
        <ErrorState message={traces.error.message} onRetry={() => void traces.refetch()} />
      )}
      {traces.data && traces.data.length === 0 && (
        <EmptyState title="No traces match these filters" />
      )}
      {traces.data && traces.data.length > 0 && (
        <Card title={`${String(traces.data.length)} traces`}>
          <div className="overflow-x-auto">
            <table className="min-w-full text-left text-sm">
              <thead className="text-xs uppercase tracking-wide text-slate-500">
                <tr>
                  <th className="py-2 pr-4">Trace</th>
                  <th className="py-2 pr-4">Route</th>
                  <th className="py-2 pr-4">Models</th>
                  <th className="py-2 pr-4">Status</th>
                  <th className="py-2 pr-4">Start</th>
                  <th className="py-2 pr-4 text-right">Duration</th>
                  <th className="py-2 pr-4 text-right">Spans</th>
                  <th className="py-2 text-right">Cost</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {traces.data.map((t) => (
                  <tr key={t.trace_id}>
                    <td className="py-2 pr-4">
                      <Link
                        to={`/traces/${t.trace_id}`}
                        className="font-medium text-brand-700 hover:underline"
                      >
                        {t.name ?? t.trace_id.slice(0, 12)}
                      </Link>
                      <p className="font-mono text-xs text-slate-400">{t.trace_id.slice(0, 16)}</p>
                    </td>
                    <td className="py-2 pr-4">{t.route ?? '-'}</td>
                    <td className="py-2 pr-4">{t.models.join(', ') || '-'}</td>
                    <td className="py-2 pr-4">
                      <Badge tone={t.status === 'ERROR' ? 'red' : 'green'}>{t.status}</Badge>
                    </td>
                    <td className="py-2 pr-4 whitespace-nowrap">{formatTime(t.start_time)}</td>
                    <td className="py-2 pr-4 text-right">{formatMs(t.duration_ms)}</td>
                    <td className="py-2 pr-4 text-right">{t.span_count}</td>
                    <td className="py-2 text-right">{formatUsd(t.cost_usd)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Card>
      )}
    </>
  );
}
