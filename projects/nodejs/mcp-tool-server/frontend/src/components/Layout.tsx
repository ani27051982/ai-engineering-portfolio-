// Admin UI layout with the navigation links and badges showing API status,
// stores and model.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { NavLink, Outlet } from 'react-router';
import { api, keys } from '../api/admin';
import { useCredentials } from '../lib/credentials';
import { Badge } from './ui';

const NAV = [
  { to: '/', label: 'Overview', end: true },
  { to: '/clients', label: 'Clients', end: false },
  { to: '/tools', label: 'Tool catalog', end: false },
  { to: '/playground', label: 'Playground', end: false },
  { to: '/audit', label: 'Audit log', end: false },
  { to: '/rate-limits', label: 'Rate limits', end: false },
  { to: '/keys', label: 'Keys', end: false },
];

export function ApiStatus() {
  const health = useQuery({ queryKey: keys.health, queryFn: api.health, refetchInterval: 10_000 });
  const { adminKey } = useCredentials();
  if (health.isPending) return <Badge>checking API</Badge>;
  if (health.isError) return <Badge tone="red">API unreachable</Badge>;
  const h = health.data;
  return (
    <div className="flex flex-wrap items-center gap-2">
      <Badge tone="green">API ok</Badge>
      <Badge title="Audit store">audit: {h.stores?.audit ?? 'file'}</Badge>
      <Badge title="Rate limit store">limits: {h.stores?.rate_limit ?? 'memory'}</Badge>
      {h.kafka && <Badge title="Audit events and ticket commands">Kafka</Badge>}
      {h.llm.provider === 'stub' ? (
        <Badge tone="amber" title={`${h.llm.model}: deterministic rules, not a model`}>
          model stand-in
        </Badge>
      ) : (
        <Badge tone="violet" title="Summariser model">
          {h.llm.provider}: {h.llm.model}
        </Badge>
      )}
      <Badge tone={adminKey ? 'blue' : 'neutral'}>
        {adminKey ? 'admin key set' : 'no admin key'}
      </Badge>
    </div>
  );
}

export function Layout() {
  return (
    <div className="min-h-screen lg:flex">
      <aside className="border-b border-slate-200 bg-white lg:fixed lg:inset-y-0 lg:w-60 lg:border-r lg:border-b-0">
        <div className="flex items-center gap-2 px-5 py-4">
          <span
            className="grid h-8 w-8 place-items-center rounded-lg bg-blue-600 text-sm font-bold text-white"
            aria-hidden
          >
            MA
          </span>
          <div>
            <p className="text-sm font-semibold text-slate-900">MCP Admin</p>
            <p className="text-xs text-slate-500">Scoped, rate limited, audited</p>
          </div>
        </div>
        <nav aria-label="Main" className="flex gap-1 overflow-x-auto px-3 pb-3 lg:flex-col lg:pb-0">
          {NAV.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              end={item.end}
              className={({ isActive }) =>
                `rounded-lg px-3 py-2 text-sm font-medium whitespace-nowrap ${
                  isActive
                    ? 'bg-blue-50 text-blue-700'
                    : 'text-slate-600 hover:bg-slate-100 hover:text-slate-900'
                }`
              }
            >
              {item.label}
            </NavLink>
          ))}
        </nav>
      </aside>
      <div className="flex-1 lg:pl-60">
        <header className="sticky top-0 z-10 flex justify-end border-b border-slate-200 bg-white/90 px-6 py-3 backdrop-blur">
          <ApiStatus />
        </header>
        <main className="mx-auto max-w-7xl px-6 py-6">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
