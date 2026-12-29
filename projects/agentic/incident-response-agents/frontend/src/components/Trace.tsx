// React timeline of agent trace steps with stream status, durations, hypotheses
// and interruptions.
//
// Author: Animesh Kumar Dubey

import type { Step } from '../api/types';
import type { StreamState } from '../lib/useTrace';
import { humanize, NODE_AGENT } from '../lib/format';
import { StatusBadge } from './badges';
import { Badge, EmptyState, ErrorState } from './ui';

export function Trace({ steps, stream }: { steps: Step[]; stream: StreamState }) {
  return (
    <div className="space-y-3">
      <p role="status" className="flex items-center gap-2 text-xs text-slate-500">
        {stream.phase === 'ended' ? (
          stream.error ? null : (
            <>
              <Badge>stream closed</Badge> run {humanize(stream.status ?? '')}
            </>
          )
        ) : (
          <>
            <span
              className={`h-2 w-2 animate-pulse rounded-full ${stream.phase === 'reconnecting' ? 'bg-amber-500' : 'bg-emerald-500'}`}
            />
            {stream.phase === 'reconnecting' ? 'connection lost, reconnecting' : stream.phase}
          </>
        )}
      </p>
      {stream.error && <ErrorState message={stream.error} />}
      {steps.length === 0 && stream.phase !== 'connecting' && !stream.error && (
        <EmptyState title="No steps yet">
          The run has not started; with Kafka ingestion the worker picks the alert up first.
        </EmptyState>
      )}
      <ol aria-label="Agent trace" className="relative space-y-3 border-l border-slate-200 pl-5">
        {steps.map((s) => (
          <li key={s.seq} className="relative">
            <span className="absolute top-1.5 -left-[1.6rem] h-2.5 w-2.5 rounded-full border-2 border-white bg-brand-600 ring-1 ring-brand-600" />
            <div className="flex flex-wrap items-center gap-2">
              <span className="font-mono text-xs text-slate-400">#{s.seq}</span>
              <span className="text-sm font-semibold text-slate-900">
                {NODE_AGENT[s.node] ?? s.node}
              </span>
              <span className="font-mono text-xs text-slate-500">{s.node}</span>
              <StatusBadge status={s.status} />
              {s.interrupted && <Badge tone="amber">{s.interrupted}</Badge>}
              <span className="ml-auto text-xs tabular-nums text-slate-500">
                {s.detail.sim_clock !== undefined && <>T+{s.detail.sim_clock} min · </>}
                {s.duration_ms.toFixed(1)} ms
              </span>
            </div>
            {s.detail.timeline && (
              <p className="mt-1 text-sm text-slate-700">{s.detail.timeline}</p>
            )}
            <div className="mt-1 flex flex-wrap gap-1 text-xs">
              {s.detail.hypothesis && <Badge tone="purple">hypothesis {s.detail.hypothesis}</Badge>}
              {s.detail.proposal && <Badge tone="blue">proposal {s.detail.proposal}</Badge>}
              {s.detail.policy && <Badge>policy {humanize(s.detail.policy)}</Badge>}
              {s.detail.tool_calls !== undefined && (
                <Badge>{s.detail.tool_calls} tool calls so far</Badge>
              )}
              {s.detail.tokens !== undefined && (
                <Badge>{s.detail.tokens.toLocaleString()} tokens so far</Badge>
              )}
              {s.next_node && <span className="text-slate-500">next: {s.next_node}</span>}
            </div>
          </li>
        ))}
      </ol>
    </div>
  );
}
