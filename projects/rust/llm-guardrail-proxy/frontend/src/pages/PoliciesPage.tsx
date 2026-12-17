// Page listing the policies with their PII actions, tenants, topics and
// upstreams, with a reload button.
//
// Author: Animesh Kumar Dubey

import { describeError } from '../api/client';
import { usePolicies, useReload } from '../api/guard';
import type { Action, PolicySpec } from '../api/types';
import { Badge, Button, Card, ErrorState, PageHeader, Spinner, type Tone } from '../components/ui';
import { formatCount, formatDate, isStandIn } from '../lib/format';

const actionTone: Record<Action, Tone> = {
  allow: 'neutral',
  redact: 'blue',
  mask: 'purple',
  block: 'red',
};

function Actions({ pii }: { pii: { default_action: Action; actions: Record<string, Action> } }) {
  return (
    <span className="flex flex-wrap items-center gap-1">
      <Badge tone={actionTone[pii.default_action]}>default: {pii.default_action}</Badge>
      {Object.entries(pii.actions).map(([kind, a]) => (
        <Badge key={kind} tone={actionTone[a]}>
          {kind}: {a}
        </Badge>
      ))}
    </span>
  );
}

function PolicyCard({ p }: { p: PolicySpec }) {
  return (
    <Card title={p.id}>
      <p className="mb-3 text-sm text-slate-600">{p.description}</p>
      <dl className="space-y-2 text-sm">
        <div>
          <dt className="text-xs font-medium text-slate-500">Upstreams, in order</dt>
          <dd className="font-mono text-xs">{p.upstreams.join(' -> ')}</dd>
        </div>
        <div>
          <dt className="text-xs font-medium text-slate-500">Prompt: personal data and secrets</dt>
          <dd>
            <Actions pii={p.input.pii} />
          </dd>
        </div>
        <div>
          <dt className="text-xs font-medium text-slate-500">Prompt: other checks</dt>
          <dd className="text-slate-700">
            injection{' '}
            {p.input.injection.enabled
              ? `>= ${p.input.injection.threshold} ${p.input.injection.action}`
              : 'off'}
            ; max {formatCount(p.input.max_input_tokens)} input tokens
            {p.input.deny_topics.length > 0 && `; denied topics: ${p.input.deny_topics.join(', ')}`}
            ;{' '}
            {p.input.restore_in_response
              ? 'placeholders restored in replies'
              : 'placeholders not restored'}
          </dd>
        </div>
        <div>
          <dt className="text-xs font-medium text-slate-500">Reply</dt>
          <dd>
            {p.output.scan ? (
              <Actions pii={p.output.pii} />
            ) : (
              <span className="text-slate-500">not scanned</span>
            )}
            {p.output.schema !== null && p.output.schema !== undefined && (
              <span className="mt-1 block text-slate-700">
                JSON schema enforced{p.output.schema_repair ? ', one repair call' : ''}
              </span>
            )}
          </dd>
        </div>
      </dl>
    </Card>
  );
}

export function PoliciesPage() {
  const policies = usePolicies();
  const reload = useReload();
  const set = policies.data;

  return (
    <>
      <PageHeader
        title="Policies"
        description="The policy file the proxy is running. Edit it on the server; it reloads on SIGHUP or when the file changes, and an invalid file is never applied."
        actions={
          <Button
            variant="secondary"
            disabled={reload.isPending}
            onClick={() => {
              reload.mutate();
            }}
          >
            {reload.isPending ? 'Reloading...' : 'Reload from file'}
          </Button>
        }
      />
      {reload.isError && (
        <div className="mb-4">
          <ErrorState message={describeError(reload.error)} />
        </div>
      )}
      {reload.data && (
        <p role="status" className="mb-4 text-sm text-emerald-700">
          {reload.data.changed
            ? `Loaded version ${reload.data.version}.`
            : `Unchanged (version ${reload.data.version}).`}
        </p>
      )}
      {policies.isLoading && <Spinner />}
      {policies.isError && <ErrorState message={describeError(policies.error)} />}
      {set && (
        <div className="space-y-6">
          <dl className="flex flex-wrap gap-x-8 gap-y-2 text-sm">
            <div>
              <dt className="text-xs text-slate-500">Version</dt>
              <dd className="font-mono">{set.version}</dd>
            </div>
            <div>
              <dt className="text-xs text-slate-500">Source</dt>
              <dd className="font-mono text-xs">{set.source}</dd>
            </div>
            <div>
              <dt className="text-xs text-slate-500">Loaded</dt>
              <dd>{formatDate(set.loaded_at)}</dd>
            </div>
          </dl>
          {set.last_error && (
            <ErrorState
              message={`The last reload failed and the previous version is still in use: ${set.last_error}`}
            />
          )}
          <div className="grid gap-6 lg:grid-cols-3">
            {set.policies.map((p) => (
              <PolicyCard key={p.id} p={p} />
            ))}
          </div>
          <Card title="Tenants">
            <div className="-mx-4 -my-4 overflow-x-auto">
              <table className="w-full text-left text-sm">
                <thead className="bg-slate-50 text-xs text-slate-500">
                  <tr>
                    {[
                      'Tenant',
                      'Policy',
                      'Keys',
                      'Rate limit',
                      'Daily tokens',
                      'Monthly tokens',
                    ].map((h) => (
                      <th key={h} scope="col" className="px-4 py-2 font-medium">
                        {h}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {set.tenants.map((t) => (
                    <tr key={t.id}>
                      <td className="px-4 py-2">
                        <p className="font-medium text-slate-900">{t.id}</p>
                        <p className="text-xs text-slate-500">{t.description}</p>
                      </td>
                      <td className="px-4 py-2 font-mono text-xs">{t.policy}</td>
                      <td className="px-4 py-2 tabular-nums">{t.api_keys}</td>
                      <td className="px-4 py-2 tabular-nums">
                        {t.rate_limit.rps}/s, burst {t.rate_limit.burst}
                      </td>
                      <td className="px-4 py-2 tabular-nums">
                        {formatCount(t.budget.daily_tokens)}
                      </td>
                      <td className="px-4 py-2 tabular-nums">
                        {formatCount(t.budget.monthly_tokens)}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </Card>
          <div className="grid gap-6 lg:grid-cols-2">
            <Card title="Denied topics">
              <ul className="space-y-3 text-sm">
                {set.topics.map((t) => (
                  <li key={t.id}>
                    <p className="font-medium text-slate-900">{t.id}</p>
                    <p className="text-slate-600">{t.description}</p>
                    <p className="text-xs text-slate-500">
                      {t.patterns.length} patterns, {t.keywords.length} keywords (at least{' '}
                      {t.min_keyword_hits})
                    </p>
                  </li>
                ))}
              </ul>
            </Card>
            <Card title="Upstreams">
              <ul className="space-y-2 text-sm">
                {set.upstreams.map((u) => (
                  <li key={u.id} className="flex flex-wrap items-center gap-2">
                    <span className="w-24 font-medium">{u.id}</span>
                    <Badge tone={isStandIn(u.kind) ? 'amber' : 'neutral'}>{u.kind}</Badge>
                    <span className="font-mono text-xs text-slate-500">
                      {u.base_url ?? 'in process'}
                    </span>
                  </li>
                ))}
              </ul>
            </Card>
          </div>
        </div>
      )}
    </>
  );
}
