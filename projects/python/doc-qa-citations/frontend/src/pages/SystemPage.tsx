// System page showing the API's health: store, models, modes, ingestion, cache,
// rate limit and Kafka.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';

import { getHealth } from '../api/client';
import { Badge, Card, ErrorPanel, Spinner } from '../components/ui';
import { isStandIn } from '../lib/format';

function Row({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <div className="flex justify-between gap-4 border-t border-slate-100 py-2 text-sm first:border-t-0">
      <dt className="text-slate-500">{label}</dt>
      <dd className="text-right font-medium text-slate-900">{children}</dd>
    </div>
  );
}

function Component({ name }: { name: string }) {
  return (
    <span className="inline-flex items-center gap-2">
      <code className="font-mono">{name}</code>
      {isStandIn(name) && <Badge tone="amber">stand-in</Badge>}
    </span>
  );
}

export function SystemPage() {
  const health = useQuery({ queryKey: ['health'], queryFn: getHealth, refetchInterval: 15_000 });
  if (health.isPending) return <Spinner label="Reading /health" />;
  if (health.isError) return <ErrorPanel error={health.error} />;
  const h = health.data;
  return (
    <div className="grid gap-6 md:grid-cols-2">
      <Card title="Service">
        <dl>
          <Row label="Status">
            <Badge tone={h.status === 'ok' ? 'green' : 'red'}>{h.status}</Badge>
          </Row>
          <Row label="Documents">{h.documents}</Row>
          <Row label="Chunks">{h.chunks}</Row>
          <Row label="Store">{h.store}</Row>
          <Row label="Default ask mode">{h.ask_mode}</Row>
          <Row label="Modes accepted">{(h.modes ?? []).join(', ') || 'not reported'}</Row>
          <Row label="Generator">
            <Component name={h.generator} />
          </Row>
          <Row label="Embedder">
            <Component name={h.embedder} />
          </Row>
        </dl>
      </Card>
      <Card title="Ingestion and cache">
        <dl>
          <Row label="Ingest mode">
            {h.ingest_mode === 'kafka' ? 'Kafka (worker)' : 'synchronous'}
          </Row>
          {h.ingest_jobs && (
            <Row label="Ingest jobs">
              {Object.entries(h.ingest_jobs)
                .map(([k, v]) => `${k} ${v}`)
                .join(', ') || 'none'}
            </Row>
          )}
          <Row label="Redis cache">
            {h.cache === null ? 'off' : h.cache.redis ? 'connected' : 'unreachable'}
          </Row>
          {h.cache && <Row label="Upload rate limit">{h.cache.upload_rate_limit}</Row>}
          <Row label="Kafka events">{h.events.kafka ? 'on' : 'off'}</Row>
        </dl>
        <p className="mt-3 text-xs text-slate-500">
          No evaluation page: the API has no evaluation endpoint. Retrieval and answer metrics come
          from <code className="font-mono">make eval</code> (see the project README).
        </p>
      </Card>
    </div>
  );
}
