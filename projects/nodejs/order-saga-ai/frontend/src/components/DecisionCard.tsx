// Card showing one guarded agent decision: the proposal, the action taken and
// the escalation reasons.
//
// Author: Animesh Kumar Dubey

import { Link } from 'react-router';
import type { GuardedDecision } from '../api/types';
import { formatDateTime, humanize } from '../lib/format';
import { formatCents } from '../lib/money';
import { GUARDRAIL_REASONS, isStandIn } from '../lib/saga';
import { OutcomeBadge } from './badges';
import { Badge } from './ui';

/**
 * One guarded decision of the issue agent: what the model proposed, what the code-side guardrails
 * decided, and the reasons for an escalation.
 */
export function DecisionCard({
  decision,
  createdAt,
  showOrder = true,
}: {
  decision: GuardedDecision;
  createdAt?: number;
  showOrder?: boolean;
}) {
  const proposed = decision.proposed;
  const overruled = proposed !== null && proposed.action !== decision.action;
  return (
    <article
      aria-label={`Decision ${decision.issueId}`}
      className="rounded-xl border border-slate-200 bg-white p-4 shadow-sm"
    >
      <div className="flex flex-wrap items-center gap-2">
        <h3 className="font-mono text-sm font-semibold text-slate-900">{decision.issueId}</h3>
        <OutcomeBadge outcome={decision.outcome} />
        <Badge>{humanize(decision.trigger)}</Badge>
        {decision.reviewRequired && <Badge tone="amber">human review</Badge>}
        {isStandIn(decision.provider) ? (
          <Badge tone="amber">stand-in, not a model</Badge>
        ) : (
          <Badge tone="violet">{decision.provider}</Badge>
        )}
        <span className="ml-auto text-xs text-slate-500">
          {showOrder && (
            <>
              order{' '}
              <Link
                className="font-mono text-blue-700 hover:underline"
                to={`/orders/${decision.orderId}`}
              >
                {decision.orderId}
              </Link>
            </>
          )}
          {createdAt !== undefined && <span className="ml-2">{formatDateTime(createdAt)}</span>}
        </span>
      </div>

      <dl className="mt-3 grid gap-3 text-sm sm:grid-cols-3">
        <div>
          <dt className="text-xs font-medium text-slate-500 uppercase">Model proposed</dt>
          <dd className="mt-0.5 font-medium text-slate-900">
            {proposed ? (
              humanize(proposed.action)
            ) : (
              <span className="text-red-700">no valid proposal</span>
            )}
          </dd>
          {proposed && (
            <dd className="text-xs text-slate-500">category {humanize(proposed.category)}</dd>
          )}
        </div>
        <div>
          <dt className="text-xs font-medium text-slate-500 uppercase">Action taken</dt>
          <dd className={`mt-0.5 font-medium ${overruled ? 'text-amber-800' : 'text-slate-900'}`}>
            {humanize(decision.action)}
          </dd>
          {decision.substituteSku && (
            <dd className="text-xs text-slate-500">substitute {decision.substituteSku}</dd>
          )}
        </div>
        <div>
          <dt className="text-xs font-medium text-slate-500 uppercase">Confidence</dt>
          <dd className="mt-0.5 font-medium text-slate-900 tabular-nums">
            {decision.confidence === null ? '-' : decision.confidence.toFixed(2)}
          </dd>
          {(decision.refundCents > 0 || decision.substitutionCostCents > 0) && (
            <dd className="text-xs text-slate-500">
              {decision.refundCents > 0 && `refund ${formatCents(decision.refundCents)}`}
              {decision.substitutionCostCents > 0 &&
                ` absorbs ${formatCents(decision.substitutionCostCents)}`}
            </dd>
          )}
        </div>
      </dl>

      {decision.reasons.length > 0 && (
        <div className="mt-3">
          <p className="text-xs font-medium text-slate-500 uppercase">Guardrail reasons</p>
          <ul className="mt-1 flex flex-wrap gap-2">
            {decision.reasons.map((r) => (
              <li key={r}>
                <Badge tone="red" title={GUARDRAIL_REASONS[r] ?? r}>
                  {r}
                </Badge>
                <span className="ml-1 text-xs text-slate-600">{GUARDRAIL_REASONS[r] ?? ''}</span>
              </li>
            ))}
          </ul>
        </div>
      )}

      <div className="mt-3 grid gap-3 text-sm md:grid-cols-2">
        <div>
          <p className="text-xs font-medium text-slate-500 uppercase">Rationale</p>
          <p className="mt-0.5 text-slate-700">{decision.rationale}</p>
        </div>
        <div>
          <p className="text-xs font-medium text-slate-500 uppercase">
            Draft message to the customer (never sent automatically)
          </p>
          <p className="mt-0.5 text-slate-700 italic">{decision.customerMessage}</p>
        </div>
      </div>
    </article>
  );
}
