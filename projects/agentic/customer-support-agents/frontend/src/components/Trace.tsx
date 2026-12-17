// React list that renders a conversation's trace events, such as routing and
// policy decisions.
//
// Author: Animesh Kumar Dubey

import type { TraceEvent } from '../api/types';
import { agentLabel, dateTime, humanize, money, policyTone } from '../lib/format';
import { Badge, JsonBlock } from './ui';

const asStrings = (v: unknown): string[] =>
  Array.isArray(v) ? v.filter((x): x is string => typeof x === 'string') : [];
const asString = (v: unknown): string => (typeof v === 'string' ? v : '');

function Detail({ event }: { event: TraceEvent }) {
  const d = event.data;
  switch (event.type) {
    case 'route':
      return (
        <p className="text-sm text-slate-700">
          Intent <strong>{asString(d.intent)}</strong>, routed to{' '}
          <strong>{agentLabel(asString(d.route) || asString(d.to))}</strong>
          {asString(d.language) && <>, language {asString(d.language)}</>}
          {asString(d.sentiment) && <>, sentiment {asString(d.sentiment)}</>}
          {d.injection_suspected === true && (
            <>
              {' '}
              <Badge tone="negative">injection suspected</Badge>
            </>
          )}
        </p>
      );
    case 'tool.call':
      return (
        <div className="text-sm text-slate-700">
          Called <code className="font-mono text-brand-700">{asString(d.tool)}</code>
          <JsonBlock value={d.args} />
        </div>
      );
    case 'tool.result':
      return (
        <p className="text-sm text-slate-700">
          <code className="font-mono">{asString(d.tool)}</code> returned{' '}
          <Badge tone={asString(d.outcome) === 'ok' ? 'positive' : 'warning'}>
            {asString(d.outcome) || 'result'}
          </Badge>
          {d.flagged === true && (
            <>
              {' '}
              <Badge tone="negative">untrusted text flagged</Badge>
            </>
          )}
        </p>
      );
    case 'policy.decision': {
      const outcome = asString(d.outcome);
      const args = (d.args ?? {}) as Record<string, unknown>;
      const amount = args.amount_cents;
      return (
        <div className="text-sm text-slate-700">
          <p>
            Policy on <code className="font-mono">{asString(d.tool)}</code>:{' '}
            <Badge tone={policyTone(outcome)}>{humanize(outcome || 'decision')}</Badge>
            {typeof amount === 'number' && <> for {money(amount)}</>}
          </p>
          {asStrings(d.rules).length > 0 && (
            <p className="mt-1 text-xs text-slate-500">Rules: {asStrings(d.rules).join(', ')}</p>
          )}
          {asStrings(d.reasons).length > 0 && (
            <ul className="mt-1 list-disc pl-5 text-xs text-slate-600">
              {asStrings(d.reasons).map((r) => (
                <li key={r}>{r}</li>
              ))}
            </ul>
          )}
        </div>
      );
    }
    case 'approval.requested':
      return (
        <p className="text-sm text-slate-700">
          <code className="font-mono">{asString(d.tool)}</code> sent to the approval queue
        </p>
      );
    case 'approval.decided':
      return (
        <p className="text-sm text-slate-700">
          {humanize(asString(d.status) || 'decided')} by {asString(d.reviewer) || 'a reviewer'}
          {asString(d.note) && <>: {asString(d.note)}</>}
        </p>
      );
    case 'handoff': {
      const priority = asString((d.summary as Record<string, unknown> | undefined)?.priority);
      return (
        <p className="text-sm text-slate-700">
          Handed to a person: {asString(d.reason)}{' '}
          {priority && <Badge tone="warning">{priority} priority</Badge>}
        </p>
      );
    }
    case 'model.invalid':
      return (
        <p className="text-sm text-rose-700">
          The model output failed validation: {asString(d.issue) || 'invalid output'}
        </p>
      );
    case 'reply':
      return (
        <p className="text-sm text-slate-700">{asString(d.text) || 'Replied to the customer'}</p>
      );
    default:
      return Object.keys(d).length ? <JsonBlock value={d} /> : null;
  }
}

/** The step-by-step trace of a conversation: routing, tool calls, policy decisions, approvals. */
export function Trace({ events }: { events: TraceEvent[] }) {
  return (
    <ol className="space-y-3" aria-label="Trace">
      {events.map((e) => (
        <li key={`${e.turn}-${e.seq}`} className="border-l-2 border-slate-200 pl-3">
          <div className="flex flex-wrap items-center gap-2 text-xs text-slate-500">
            <span className="font-semibold text-slate-700">{humanize(e.type)}</span>
            {e.agent && <Badge tone="info">{agentLabel(e.agent)}</Badge>}
            <span>turn {e.turn}</span>
            <span>{dateTime(e.at)}</span>
          </div>
          <div className="mt-1">
            <Detail event={e} />
          </div>
        </li>
      ))}
    </ol>
  );
}
