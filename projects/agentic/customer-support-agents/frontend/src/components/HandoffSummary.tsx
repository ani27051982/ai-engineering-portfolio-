// React card showing the handoff summary for a conversation passed to a human,
// with its priority.
//
// Author: Animesh Kumar Dubey

import type { HandoffSummary as Summary } from '../api/types';
import { Badge, Card } from './ui';

export function HandoffSummary({ summary }: { summary: Summary }) {
  const tone =
    summary.priority === 'high'
      ? 'negative'
      : summary.priority === 'normal'
        ? 'warning'
        : 'neutral';
  return (
    <Card title="Handoff summary" actions={<Badge tone={tone}>{summary.priority} priority</Badge>}>
      <p className="text-sm text-slate-800">{summary.summary}</p>
      <dl className="mt-3 grid grid-cols-1 gap-x-4 gap-y-2 text-sm sm:grid-cols-2">
        <div>
          <dt className="text-xs text-slate-500">Customer</dt>
          <dd>
            {summary.customer}{' '}
            {summary.verified ? (
              <Badge tone="positive">verified</Badge>
            ) : (
              <Badge>not verified</Badge>
            )}
          </dd>
        </div>
        <div>
          <dt className="text-xs text-slate-500">Intent</dt>
          <dd>{summary.intent}</dd>
        </div>
        {summary.orders.length > 0 && (
          <div>
            <dt className="text-xs text-slate-500">Orders</dt>
            <dd>{summary.orders.join(', ')}</dd>
          </div>
        )}
      </dl>
      {summary.evidence.length > 0 && (
        <>
          <h3 className="mt-3 text-xs font-semibold uppercase tracking-wide text-slate-500">
            Evidence
          </h3>
          <ul className="mt-1 list-disc pl-5 text-sm text-slate-700">
            {summary.evidence.map((e) => (
              <li key={e}>{e}</li>
            ))}
          </ul>
        </>
      )}
      {summary.attempted.length > 0 && (
        <>
          <h3 className="mt-3 text-xs font-semibold uppercase tracking-wide text-slate-500">
            Already tried
          </h3>
          <ul className="mt-1 list-disc pl-5 text-sm text-slate-700">
            {summary.attempted.map((a) => (
              <li key={a}>{a}</li>
            ))}
          </ul>
        </>
      )}
      <p className="mt-3 rounded-lg bg-brand-50 px-3 py-2 text-sm text-brand-700">
        <strong>Next step:</strong> {summary.recommended_next_step}
      </p>
    </Card>
  );
}
