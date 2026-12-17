// Overview page showing server health, stores, Kafka state and recent tool
// calls.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router';
import { api, keys } from '../api/admin';
import type { AuditEntry } from '../api/types';
import { AdminError, AdminKeyMissing, OutcomeBadge } from '../components/admin';
import {
  Badge,
  Card,
  EmptyState,
  ErrorState,
  JsonBlock,
  LoadingState,
  PageHeader,
  Stat,
  Table,
  Td,
  Th,
} from '../components/ui';
import { formatDateTime, formatNumber, shortHash } from '../lib/format';
import { useAdminQuery } from '../lib/useAdmin';

const RECENT = 100;

function outcomeCounts(entries: AuditEntry[]): [string, number][] {
  const counts = new Map<string, number>();
  for (const e of entries) counts.set(e.outcome, (counts.get(e.outcome) ?? 0) + 1);
  return [...counts.entries()].sort((a, b) => b[1] - a[1]);
}

function RecentCalls() {
  const audit = useAdminQuery(keys.audit(RECENT), (k) => api.audit(k, RECENT), {
    refetchInterval: 5_000,
  });
  if (!audit.hasKey) return <AdminKeyMissing />;
  if (audit.isPending) return <LoadingState label="Loading the audit log" />;
  if (audit.isError)
    return (
      <AdminError
        error={audit.error}
        onRetry={() => {
          void audit.refetch();
        }}
      />
    );
  const { entries } = audit.data;
  if (entries.length === 0)
    return (
      <EmptyState title="No tool calls yet">
        Call a tool from the <Link to="/playground">playground</Link> to see it here.
      </EmptyState>
    );
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center gap-2 text-sm text-slate-600">
        <span>Outcomes of the last {formatNumber(entries.length)} calls:</span>
        {outcomeCounts(entries).map(([outcome, n]) => (
          <span key={outcome} className="inline-flex items-center gap-1">
            <OutcomeBadge outcome={outcome} />
            <span className="tabular-nums">{n}</span>
          </span>
        ))}
      </div>
      <Table label="Recent tool calls">
        <thead>
          <tr>
            <Th>Seq</Th>
            <Th>Time</Th>
            <Th>Client</Th>
            <Th>Tool</Th>
            <Th>Outcome</Th>
            <Th className="text-right">Latency</Th>
          </tr>
        </thead>
        <tbody className="divide-y divide-slate-100">
          {entries.slice(0, 8).map((e) => (
            <tr key={e.seq}>
              <Td className="tabular-nums">{e.seq}</Td>
              <Td>{formatDateTime(e.ts)}</Td>
              <Td>{e.client_id}</Td>
              <Td className="font-mono text-xs">{e.tool}</Td>
              <Td>
                <OutcomeBadge outcome={e.outcome} />
                {e.reason && <span className="ml-2 text-xs text-slate-500">{e.reason}</span>}
              </Td>
              <Td className="text-right tabular-nums">{formatNumber(e.latency_ms, 1)} ms</Td>
            </tr>
          ))}
        </tbody>
      </Table>
    </div>
  );
}

export function OverviewPage() {
  const health = useQuery({ queryKey: keys.health, queryFn: api.health, refetchInterval: 10_000 });
  return (
    <>
      <PageHeader
        title="Overview"
        description="The MCP server's own health report, and the latest audited tool calls. Every number here is read from the running server."
      />
      {health.isPending && <LoadingState label="Reading /health" />}
      {health.isError && (
        <ErrorState
          error={health.error}
          onRetry={() => {
            void health.refetch();
          }}
        />
      )}
      {health.data && (
        <>
          <dl className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
            <Stat
              label="Server"
              value={health.data.server.name}
              hint={`version ${health.data.server.version}, status ${health.data.status}`}
            />
            <Stat label="Registered clients" value={formatNumber(health.data.clients)} />
            <Stat
              label="Audit chain"
              value={formatNumber(health.data.audit.entries)}
              hint={
                <span title={health.data.audit.head_hash} className="font-mono">
                  head {shortHash(health.data.audit.head_hash)}
                </span>
              }
            />
            <Stat
              label="Summariser"
              value={health.data.llm.provider === 'stub' ? 'stand-in' : health.data.llm.provider}
              hint={
                health.data.llm.provider === 'stub'
                  ? `${health.data.llm.model}: fixed rules, not a model`
                  : health.data.llm.model
              }
            />
          </dl>
          <div className="mt-6 grid gap-6 lg:grid-cols-3">
            <Card title="Stores" className="lg:col-span-1">
              <dl className="space-y-2 text-sm">
                {(
                  [
                    ['Clients', health.data.stores?.clients ?? 'file'],
                    ['Audit log', health.data.stores?.audit ?? 'file'],
                    ['Rate limits', health.data.stores?.rate_limit ?? 'memory'],
                    ...(health.data.stores?.postgres
                      ? [['Postgres', health.data.stores.postgres]]
                      : []),
                    ...(health.data.stores?.redis ? [['Redis', health.data.stores.redis]] : []),
                  ] as [string, string][]
                ).map(([label, value]) => (
                  <div key={label} className="flex justify-between gap-3">
                    <dt className="text-slate-500">{label}</dt>
                    <dd>
                      <Badge
                        tone={
                          /^error/.test(value)
                            ? 'red'
                            : value === 'ok' || value === 'ready'
                              ? 'green'
                              : 'neutral'
                        }
                      >
                        {value}
                      </Badge>
                    </dd>
                  </div>
                ))}
              </dl>
              {!health.data.stores && (
                <p className="mt-3 text-xs text-slate-500">
                  No DATABASE_URL or REDIS_URL: the clients file, a JSON Lines audit file and
                  in-memory buckets.
                </p>
              )}
            </Card>
            <Card title="Kafka" className="lg:col-span-2">
              {health.data.kafka ? (
                <JsonBlock label="Kafka health" value={health.data.kafka} />
              ) : (
                <p className="text-sm text-slate-600">
                  KAFKA_ENABLED is off: audit entries are not published and tickets are created
                  synchronously.
                </p>
              )}
            </Card>
          </div>
        </>
      )}
      <Card
        title="Recent tool calls"
        className="mt-6"
        actions={
          <Link className="text-sm text-blue-700 hover:underline" to="/audit">
            Audit log
          </Link>
        }
      >
        <RecentCalls />
      </Card>
    </>
  );
}
