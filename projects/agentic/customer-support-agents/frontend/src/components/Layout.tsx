// Console layout with the navigation links, a pending approvals count and the
// stand-in notice.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { NavLink, Outlet } from 'react-router';

import { api } from '../api/client';
import { useConsoleKey } from '../lib/consoleKey';
import { StandInNotice } from './StandInNotice';

const LINKS = [
  { to: '/', label: 'Overview', end: true },
  { to: '/chat', label: 'Customer chat', end: false },
  { to: '/conversations', label: 'Conversations', end: false },
  { to: '/approvals', label: 'Approvals', end: false },
  { to: '/metrics', label: 'Metrics', end: false },
  { to: '/settings', label: 'Settings', end: false },
];

function PendingCount() {
  const key = useConsoleKey();
  const pending = useQuery({
    queryKey: ['approvals', 'pending', key],
    queryFn: () => api.approvals('pending'),
    enabled: key !== '',
    refetchInterval: 10_000,
  });
  const n = pending.data?.length ?? 0;
  if (n === 0) return null;
  return (
    <span
      aria-label={`${n} pending`}
      className="ml-1.5 rounded-full bg-amber-500 px-1.5 text-xs font-semibold text-white"
    >
      {n}
    </span>
  );
}

export function Layout() {
  return (
    <div className="flex min-h-screen flex-col">
      <StandInNotice />
      <header className="border-b border-slate-200 bg-white">
        <div className="mx-auto flex max-w-7xl flex-wrap items-center gap-x-8 gap-y-2 px-4 py-3">
          <NavLink to="/" className="flex items-center gap-2 font-semibold text-slate-900">
            <span className="grid size-8 place-items-center rounded-lg bg-brand-600 text-white">
              K
            </span>
            Kestrel Support
          </NavLink>
          <nav aria-label="Main" className="flex flex-wrap gap-1">
            {LINKS.map((link) => (
              <NavLink
                key={link.to}
                to={link.to}
                end={link.end}
                className={({ isActive }) =>
                  `flex items-center rounded-lg px-3 py-1.5 text-sm font-medium ${
                    isActive ? 'bg-brand-50 text-brand-700' : 'text-slate-600 hover:bg-slate-100'
                  }`
                }
              >
                {link.label}
                {link.to === '/approvals' && <PendingCount />}
              </NavLink>
            ))}
          </nav>
        </div>
      </header>
      <main className="mx-auto w-full max-w-7xl flex-1 px-4 py-8">
        <Outlet />
      </main>
      <footer className="border-t border-slate-200 bg-white py-4 text-center text-xs text-slate-500">
        Kestrel Electronics is a fictional store; every customer, order and article is synthetic.
      </footer>
    </div>
  );
}
