// Page layout with the side navigation, who is signed in, and live badges for
// API health, transport, database and model.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { NavLink, Outlet } from 'react-router';
import { api, keys } from '../api/orders';
import type { Role } from '../api/types';
import { SignOutButton } from './Session';
import { Badge } from './ui';
import { isStandIn } from '../lib/saga';
import { may, useMe } from '../lib/session';

const NAV: { to: string; label: string; end: boolean; role?: Role }[] = [
  { to: '/', label: 'Overview', end: true },
  { to: '/orders', label: 'Orders', end: true },
  { to: '/orders/new', label: 'Place order', end: true, role: 'order-desk' },
  { to: '/agent', label: 'Issue agent', end: false },
  { to: '/reviews', label: 'Review queue', end: false, role: 'reviewer' },
  { to: '/dead-letters', label: 'Dead letters', end: false, role: 'operator' },
  { to: '/messaging', label: 'Messaging', end: false, role: 'operator' },
];

function ApiStatus() {
  const health = useQuery({ queryKey: keys.health, queryFn: api.health, refetchInterval: 10_000 });
  if (health.isPending) return <Badge>checking API</Badge>;
  if (health.isError) return <Badge tone="red">API unreachable</Badge>;
  const h = health.data;
  return (
    <div className="flex flex-wrap items-center gap-2">
      <Badge tone="green">API ok</Badge>
      <Badge title="Message transport">
        {h.transport === 'kafka' ? 'Kafka' : 'database queue'}
      </Badge>
      <Badge title="System of record">{h.database === 'postgres' ? 'Postgres' : 'SQLite'}</Badge>
      {isStandIn(h.agent.provider) ? (
        <Badge tone="amber" title={h.agent.model}>
          model stand-in
        </Badge>
      ) : (
        <Badge tone="violet" title="Model provider">
          {h.agent.provider}: {h.agent.model}
        </Badge>
      )}
    </div>
  );
}

export function Layout() {
  const me = useMe();
  return (
    <div className="min-h-screen lg:flex">
      <aside className="border-b border-slate-200 bg-white lg:fixed lg:inset-y-0 lg:w-60 lg:border-r lg:border-b-0">
        <div className="flex items-center gap-2 px-5 py-4">
          <span
            className="grid h-8 w-8 place-items-center rounded-lg bg-blue-600 text-sm font-bold text-white"
            aria-hidden
          >
            OS
          </span>
          <div>
            <p className="text-sm font-semibold text-slate-900">Order Operations</p>
            <p className="text-xs text-slate-500">Saga with a guarded AI agent</p>
          </div>
        </div>
        <nav aria-label="Main" className="flex gap-1 overflow-x-auto px-3 pb-3 lg:flex-col lg:pb-0">
          {NAV.filter((item) => !item.role || may(me, item.role)).map((item) => (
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
        {!me.signIn && (
          <p className="bg-amber-50 px-6 py-2 text-sm text-amber-900">
            Sign-in is off. This works on this computer only, and whoever uses it has every role.
          </p>
        )}
        <header className="sticky top-0 z-10 flex flex-wrap items-center justify-end gap-4 border-b border-slate-200 bg-white/90 px-6 py-3 backdrop-blur">
          <ApiStatus />
          {me.signIn && (
            <div className="flex items-center gap-3">
              <p className="text-right text-sm">
                <span className="block font-medium text-slate-900">{me.fullName}</span>
                <span className="block text-xs text-slate-500">{me.roles.join(', ')}</span>
              </p>
              <SignOutButton />
            </div>
          )}
        </header>
        <main className="mx-auto max-w-7xl px-6 py-6">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
