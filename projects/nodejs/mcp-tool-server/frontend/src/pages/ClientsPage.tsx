// React page listing registered clients with their scopes, limits, tools and
// revoked state.
//
// Author: Animesh Kumar Dubey

import { api, keys } from '../api/admin';
import type { AdminClient } from '../api/types';
import { AdminError, AdminKeyMissing, ScopeBadge } from '../components/admin';
import { Badge, Card, EmptyState, LoadingState, PageHeader } from '../components/ui';
import { formatNumber } from '../lib/format';
import { useAdminQuery } from '../lib/useAdmin';

function limitText(cfg: { capacity: number; refill_per_sec: number }): string {
  return `${String(cfg.capacity)} burst, ${formatNumber(cfg.refill_per_sec, 2)} per second`;
}

function ClientCard({ client }: { client: AdminClient }) {
  const toolLimits = Object.entries(client.tool_rate_limits);
  return (
    <Card
      title={
        <span className="flex items-center gap-2">
          <span className="font-mono">{client.id}</span>
          {client.disabled ? <Badge tone="red">revoked</Badge> : <Badge tone="green">active</Badge>}
        </span>
      }
    >
      {client.description && <p className="text-sm text-slate-600">{client.description}</p>}
      <dl className="mt-4 grid gap-4 text-sm sm:grid-cols-2">
        <div>
          <dt className="text-xs font-medium tracking-wide text-slate-500 uppercase">Scopes</dt>
          <dd className="mt-1 flex flex-wrap gap-1">
            {client.scopes.map((s) => (
              <ScopeBadge key={s} scope={s} />
            ))}
          </dd>
        </div>
        <div>
          <dt className="text-xs font-medium tracking-wide text-slate-500 uppercase">
            Tool allowlist
          </dt>
          <dd className="mt-1 text-slate-700">
            {client.allowed_tools ? client.allowed_tools.join(', ') : 'none (scopes decide)'}
            {client.allowed_tools && client.scopes.includes('runbooks:read') && (
              <span className="mt-1 block text-xs text-slate-500">
                It limits tools only: this client can still read every runbook resource.
              </span>
            )}
          </dd>
        </div>
        <div>
          <dt className="text-xs font-medium tracking-wide text-slate-500 uppercase">
            Client rate limit
          </dt>
          <dd className="mt-1 text-slate-700">
            {limitText(client.rate_limit)}
            {client.rate_limit.source === 'default' && (
              <span className="ml-1 text-xs text-slate-500">(server default)</span>
            )}
          </dd>
        </div>
        <div>
          <dt className="text-xs font-medium tracking-wide text-slate-500 uppercase">
            Per-tool limits
          </dt>
          <dd className="mt-1 text-slate-700">
            {toolLimits.length === 0
              ? 'none'
              : toolLimits.map(([tool, cfg]) => (
                  <div key={tool}>
                    <span className="font-mono text-xs">{tool}</span>: {limitText(cfg)}
                  </div>
                ))}
          </dd>
        </div>
        <div className="sm:col-span-2">
          <dt className="text-xs font-medium tracking-wide text-slate-500 uppercase">
            Tools it can see and call
          </dt>
          <dd className="mt-1 flex flex-wrap gap-1">
            {client.tools.length === 0 ? (
              <span className="text-slate-500">
                {client.disabled ? 'none: the key is rejected with 401' : 'none'}
              </span>
            ) : (
              client.tools.map((t) => (
                <Badge key={t}>
                  <span className="font-mono">{t}</span>
                </Badge>
              ))
            )}
          </dd>
        </div>
      </dl>
    </Card>
  );
}

export function ClientsPage() {
  const clients = useAdminQuery(keys.clients, api.clients);
  return (
    <>
      <PageHeader
        title="Clients"
        description="Every registered MCP client with its scopes and limits. Keys are stored only as SHA-256 digests, and the admin API never returns them."
      />
      {!clients.hasKey && <AdminKeyMissing />}
      {clients.isLoading && <LoadingState label="Loading clients" />}
      {clients.isError && (
        <AdminError
          error={clients.error}
          onRetry={() => {
            void clients.refetch();
          }}
        />
      )}
      {clients.data && (
        <>
          <p className="mb-4 text-sm text-slate-500">
            Source:{' '}
            {clients.data.backend === 'postgres'
              ? 'the Postgres clients table'
              : 'config/clients.json'}
          </p>
          {clients.data.clients.length === 0 ? (
            <EmptyState title="No clients are registered" />
          ) : (
            <div className="grid gap-6 xl:grid-cols-2">
              {clients.data.clients.map((c) => (
                <ClientCard key={c.id} client={c} />
              ))}
            </div>
          )}
        </>
      )}
    </>
  );
}
