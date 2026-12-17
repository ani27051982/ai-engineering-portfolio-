// Page showing one proxy decision with its outcome, findings, usage, cost and
// upstream.
//
// Author: Animesh Kumar Dubey

import type { ReactNode } from 'react';
import { Link, useParams } from 'react-router';

import { describeError } from '../api/client';
import { useDecision } from '../api/guard';
import { OutcomeBadge } from '../components/OutcomeBadge';
import { StandInNotice } from '../components/StandInNotice';
import { Badge, Card, ErrorState, PageHeader, Spinner } from '../components/ui';
import { formatDate, formatMs, formatUsd, isStandIn, reasonLabel } from '../lib/format';

function Row({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="grid grid-cols-3 gap-4 py-2">
      <dt className="text-sm text-slate-500">{label}</dt>
      <dd className="col-span-2 text-sm text-slate-900">{children}</dd>
    </div>
  );
}

function Findings({ counts }: { counts: Record<string, number> }) {
  const entries = Object.entries(counts);
  if (!entries.length) return <span className="text-slate-500">none</span>;
  return (
    <span className="flex flex-wrap gap-1">
      {entries.map(([k, n]) => (
        <Badge key={k}>
          {k} x{n}
        </Badge>
      ))}
    </span>
  );
}

export function DecisionDetailPage() {
  const { id = '' } = useParams();
  const q = useDecision(id);
  const d = q.data;

  return (
    <>
      <PageHeader
        title="Decision"
        description={<span className="font-mono text-xs">{id}</span>}
        actions={
          <Link to="/decisions" className="text-sm font-medium text-brand-700 hover:underline">
            Back to the log
          </Link>
        }
      />
      {q.isLoading && <Spinner />}
      {q.isError && <ErrorState message={describeError(q.error)} />}
      {d && (
        <div className="space-y-6">
          {isStandIn(d.upstream_kind) && <StandInNotice />}
          <div className="grid gap-6 lg:grid-cols-2">
            <Card title="Request">
              <dl className="divide-y divide-slate-100">
                <Row label="Time">{formatDate(d.ts)}</Row>
                <Row label="Tenant">
                  {d.tenant}{' '}
                  <span className="font-mono text-xs text-slate-500">key {d.key_id}</span>
                </Row>
                <Row label="Route">
                  {d.route === 'messages' ? 'POST /v1/messages' : 'POST /v1/chat/completions'}
                  {d.stream && ' (streamed)'}
                </Row>
                <Row label="Model">{d.model ?? '-'}</Row>
                <Row label="Policy">
                  {d.policy_id}{' '}
                  <span className="font-mono text-xs text-slate-500">v {d.policy_version}</span>
                </Row>
                <Row label="Prompt SHA-256">
                  <span className="break-all font-mono text-xs">{d.prompt_sha256}</span>
                </Row>
              </dl>
            </Card>
            <Card title="Decision">
              <dl className="divide-y divide-slate-100">
                <Row label="Outcome">
                  <OutcomeBadge outcome={d.outcome} />
                </Row>
                <Row label="Reason">
                  {d.reason ? (
                    <>
                      {reasonLabel(d.reason)}{' '}
                      <span className="font-mono text-xs text-slate-500">{d.reason}</span>
                    </>
                  ) : (
                    '-'
                  )}
                </Row>
                <Row label="HTTP status">{d.status}</Row>
                <Row label="Prompt findings">
                  <Findings counts={d.input_findings} />
                </Row>
                <Row label="Reply findings">
                  <Findings counts={d.output_findings} />
                </Row>
                <Row label="Injection score">
                  {d.injection_score === null ? '-' : d.injection_score.toFixed(3)}
                </Row>
                <Row label="Topics">{d.topics.length ? d.topics.join(', ') : 'none'}</Row>
              </dl>
            </Card>
            <Card title="Upstream and usage">
              <dl className="divide-y divide-slate-100">
                <Row label="Upstream">
                  {d.upstream ? (
                    <>
                      {d.upstream}{' '}
                      <Badge tone={isStandIn(d.upstream_kind) ? 'amber' : 'neutral'}>
                        {d.upstream_kind}
                      </Badge>
                      {d.fallback && <Badge tone="purple">fallback</Badge>}
                    </>
                  ) : (
                    'not called'
                  )}
                </Row>
                <Row label="Attempts">{d.attempts}</Row>
                <Row label="Latency">
                  {formatMs(d.latency_ms)} total, {formatMs(d.upstream_ms)} upstream
                </Row>
                <Row label="Tokens">
                  {d.input_tokens} in, {d.output_tokens} out{d.tokens_estimated && ' (estimated)'}
                </Row>
                <Row label="Cost">{formatUsd(d.cost_usd)}</Row>
                <Row label="Instance">
                  <span className="font-mono text-xs">{d.instance}</span>
                </Row>
              </dl>
            </Card>
          </div>
        </div>
      )}
    </>
  );
}
