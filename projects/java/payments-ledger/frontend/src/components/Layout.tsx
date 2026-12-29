// App shell with navigation, who is signed in, a health badge showing which backends are in use (in memory,
// Postgres, Redis, Kafka) and the page outlet.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useContext } from 'react';
import { NavLink, Outlet } from 'react-router';

import { getStats } from '../api/client';
import { MeContext } from '../lib/session';
import { SignOutButton } from './Session';
import { Badge } from './ui';

const NAV = [
  { to: '/payments', label: 'Payments' },
  { to: '/ledger', label: 'Ledger' },
  { to: '/reconciliation', label: 'Reconciliation' },
];

function HealthPill() {
  const stats = useQuery({ queryKey: ['stats'], queryFn: getStats, refetchInterval: 15_000 });
  if (stats.isPending) return <Badge>checking API</Badge>;
  if (stats.isError) return <Badge tone="red">API offline</Badge>;
  const { postgres, redis, kafka } = stats.data.backends;
  const used = [postgres && 'Postgres', redis && 'Redis', kafka && 'Kafka'].filter(Boolean);
  return (
    <span className="flex items-center gap-2">
      <Badge tone="green">API up: {used.length ? used.join(', ') : 'in memory'}</Badge>
      <Badge tone={stats.data.trial_balance_balanced ? 'green' : 'red'}>
        {stats.data.trial_balance_balanced ? 'ledger balanced' : 'ledger NOT balanced'}
      </Badge>
    </span>
  );
}

export function Layout() {
  const me = useContext(MeContext);
  return (
    <div className="min-h-screen">
      {!me.sign_in && (
        <p className="bg-amber-50 px-4 py-2 text-center text-sm text-amber-900">
          Sign-in is off. This works on this computer only, and whoever uses it has every role.
        </p>
      )}
      <header className="border-b border-slate-200 bg-white">
        <div className="mx-auto flex max-w-6xl flex-wrap items-center gap-x-6 gap-y-2 px-4 py-3">
          <span className="flex items-center gap-2 text-lg font-semibold text-slate-900">
            <span className="rounded bg-brand-600 px-1.5 py-0.5 text-xs font-bold text-white">
              Dr|Cr
            </span>
            Payments Ledger
          </span>
          <nav aria-label="Main" className="flex gap-1">
            {NAV.map((item) => (
              <NavLink
                key={item.to}
                to={item.to}
                className={({ isActive }) =>
                  `rounded-lg px-3 py-1.5 text-sm font-medium ${
                    isActive ? 'bg-brand-50 text-brand-700' : 'text-slate-600 hover:bg-slate-100'
                  }`
                }
              >
                {item.label}
              </NavLink>
            ))}
          </nav>
          <div className="ml-auto">
            <HealthPill />
          </div>
          {me.sign_in && (
            <div className="flex items-center gap-3">
              <p className="text-right text-sm">
                <span className="block font-medium text-slate-900">{me.full_name}</span>
                <span className="block text-xs text-slate-500">{me.roles.join(', ')}</span>
              </p>
              <SignOutButton />
            </div>
          )}
        </div>
      </header>
      <main className="mx-auto max-w-6xl px-4 py-6">
        <Outlet />
      </main>
    </div>
  );
}
