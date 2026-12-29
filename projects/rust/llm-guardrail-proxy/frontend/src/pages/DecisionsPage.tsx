// Decision log page with filters kept in the URL and paging through older
// decisions.
//
// Author: Animesh Kumar Dubey

import { Link, useSearchParams } from 'react-router';

import { describeError } from '../api/client';
import { useDecisions, usePolicies } from '../api/guard';
import { OUTCOMES, type DecisionFilters, type Outcome } from '../api/types';
import { OutcomeBadge } from '../components/OutcomeBadge';
import {
  Badge,
  Button,
  Card,
  EmptyState,
  ErrorState,
  Field,
  inputClass,
  PageHeader,
  selectClass,
  Spinner,
} from '../components/ui';
import {
  formatCount,
  formatDate,
  formatMs,
  isStandIn,
  outcomeLabel,
  reasonLabel,
} from '../lib/format';

const PAGE = 25;

/** Reads the filters from the URL, so a filtered view can be linked and reloaded. */
function filtersFrom(params: URLSearchParams): DecisionFilters {
  const get = (k: string) => params.get(k) ?? undefined;
  const outcome = get('outcome');
  // datetime-local has no zone: read it as local time and send UTC
  const since = new Date(get('since') ?? '');
  return {
    tenant: get('tenant'),
    policy: get('policy'),
    outcome: OUTCOMES.includes(outcome as Outcome) ? (outcome as Outcome) : undefined,
    reason: get('reason'),
    since: Number.isNaN(since.getTime()) ? undefined : since.toISOString(),
    limit: PAGE,
    offset: Number(get('offset') ?? 0) || 0,
  };
}

export function DecisionsPage() {
  const [params, setParams] = useSearchParams();
  const filters = filtersFrom(params);
  const decisions = useDecisions(filters);
  const policies = usePolicies();

  function set(key: string, value: string) {
    const next = new URLSearchParams(params);
    if (value) next.set(key, value);
    else next.delete(key);
    next.delete('offset');
    setParams(next);
  }

  const offset = filters.offset ?? 0;
  const total = decisions.data?.total ?? 0;
  const active = ['tenant', 'policy', 'outcome', 'reason', 'since'].some((k) => params.has(k));

  return (
    <>
      <PageHeader
        title="Decision log"
        description="One record per request, newest first. Prompts are never stored: each record keeps a SHA-256 of the prompt, the finding counts by kind, the scores and the usage."
        actions={
          decisions.data && (
            <Badge tone={decisions.data.source === 'postgres' ? 'blue' : 'neutral'}>
              source: {decisions.data.source}
            </Badge>
          )
        }
      />

      <div className="mb-4 grid grid-cols-2 gap-4 md:grid-cols-3 xl:grid-cols-6">
        <Field label="Tenant" htmlFor="f-tenant">
          <select
            id="f-tenant"
            className={selectClass}
            value={params.get('tenant') ?? ''}
            onChange={(e) => {
              set('tenant', e.target.value);
            }}
          >
            <option value="">All</option>
            {policies.data?.tenants.map((t) => (
              <option key={t.id} value={t.id}>
                {t.id}
              </option>
            ))}
          </select>
        </Field>
        <Field label="Policy" htmlFor="f-policy">
          <select
            id="f-policy"
            className={selectClass}
            value={params.get('policy') ?? ''}
            onChange={(e) => {
              set('policy', e.target.value);
            }}
          >
            <option value="">All</option>
            {policies.data?.policies.map((p) => (
              <option key={p.id} value={p.id}>
                {p.id}
              </option>
            ))}
          </select>
        </Field>
        <Field label="Outcome" htmlFor="f-outcome">
          <select
            id="f-outcome"
            className={selectClass}
            value={params.get('outcome') ?? ''}
            onChange={(e) => {
              set('outcome', e.target.value);
            }}
          >
            <option value="">All</option>
            {OUTCOMES.map((o) => (
              <option key={o} value={o}>
                {outcomeLabel[o]}
              </option>
            ))}
          </select>
        </Field>
        <Field label="Reason code" htmlFor="f-reason">
          <input
            id="f-reason"
            className={inputClass}
            placeholder="e.g. pii_blocked"
            defaultValue={params.get('reason') ?? ''}
            key={params.get('reason') ?? ''}
            onBlur={(e) => {
              set('reason', e.target.value.trim());
            }}
            onKeyDown={(e) => {
              if (e.key === 'Enter') set('reason', e.currentTarget.value.trim());
            }}
          />
        </Field>
        <Field label="Since" htmlFor="f-since">
          <input
            id="f-since"
            type="datetime-local"
            className={inputClass}
            value={params.get('since') ?? ''}
            onChange={(e) => {
              set('since', e.target.value);
            }}
          />
        </Field>
        <div className="flex items-end">
          <Button
            variant="ghost"
            disabled={!active}
            onClick={() => {
              setParams(new URLSearchParams());
            }}
          >
            Clear filters
          </Button>
        </div>
      </div>

      {decisions.isLoading && <Spinner />}
      {decisions.isError && (
        <ErrorState
          message={describeError(decisions.error)}
          onRetry={() => {
            void decisions.refetch();
          }}
        />
      )}
      {decisions.data && decisions.data.items.length === 0 && (
        <EmptyState title={active ? 'No decisions match these filters' : 'No decisions yet'}>
          {active
            ? 'Clear or widen the filters.'
            : 'Send a request through the proxy to see it here.'}
        </EmptyState>
      )}
      {decisions.data && decisions.data.items.length > 0 && (
        <Card
          title={`${formatCount(total)} decisions`}
          className={decisions.isPlaceholderData ? 'opacity-60' : ''}
        >
          <div className="-mx-4 -my-4 overflow-x-auto">
            <table className="w-full text-left text-sm">
              <caption className="sr-only">Decisions</caption>
              <thead className="bg-slate-50 text-xs text-slate-500">
                <tr>
                  {[
                    'Time',
                    'Tenant',
                    'Policy',
                    'Route',
                    'Outcome',
                    'Reason',
                    'Tokens',
                    'Latency',
                    'Upstream',
                  ].map((h) => (
                    <th key={h} scope="col" className="whitespace-nowrap px-4 py-2 font-medium">
                      {h}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {decisions.data.items.map((d) => (
                  <tr key={d.id} className="hover:bg-slate-50">
                    <td className="whitespace-nowrap px-4 py-2">
                      <Link
                        to={`/decisions/${d.id}`}
                        className="font-medium text-brand-700 hover:underline"
                      >
                        {formatDate(d.ts)}
                      </Link>
                    </td>
                    <td className="px-4 py-2">{d.tenant}</td>
                    <td className="px-4 py-2 font-mono text-xs">{d.policy_id}</td>
                    <td className="whitespace-nowrap px-4 py-2 text-xs text-slate-600">
                      {d.route === 'messages' ? '/v1/messages' : '/v1/chat/completions'}
                      {d.stream && ' (stream)'}
                    </td>
                    <td className="px-4 py-2">
                      <OutcomeBadge outcome={d.outcome} />
                    </td>
                    <td className="px-4 py-2 text-slate-700" title={d.reason ?? undefined}>
                      {d.reason ? reasonLabel(d.reason) : '-'}
                    </td>
                    <td className="px-4 py-2 text-right tabular-nums">
                      {formatCount(d.input_tokens + d.output_tokens)}
                      {d.tokens_estimated && (
                        <span className="text-slate-400" title="estimated">
                          {' '}
                          ~
                        </span>
                      )}
                    </td>
                    <td className="px-4 py-2 text-right tabular-nums">{formatMs(d.latency_ms)}</td>
                    <td className="px-4 py-2">
                      {d.upstream ? (
                        <Badge tone={isStandIn(d.upstream_kind) ? 'amber' : 'neutral'}>
                          {d.upstream}
                          {d.fallback && ' (fallback)'}
                        </Badge>
                      ) : (
                        <span className="text-slate-400">not called</span>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="mt-8 flex items-center justify-between text-sm text-slate-600">
            <span>
              {offset + 1}-{Math.min(offset + PAGE, total)} of {formatCount(total)}
            </span>
            <div className="flex gap-2">
              <Button
                variant="secondary"
                disabled={offset === 0}
                onClick={() => {
                  const next = new URLSearchParams(params);
                  next.set('offset', String(Math.max(0, offset - PAGE)));
                  setParams(next);
                }}
              >
                Newer
              </Button>
              <Button
                variant="secondary"
                disabled={offset + PAGE >= total}
                onClick={() => {
                  const next = new URLSearchParams(params);
                  next.set('offset', String(offset + PAGE));
                  setParams(next);
                }}
              >
                Older
              </Button>
            </div>
          </div>
        </Card>
      )}
    </>
  );
}
