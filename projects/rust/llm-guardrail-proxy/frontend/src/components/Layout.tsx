// Page layout with the console navigation, proxy readiness and admin key
// status.
//
// Author: Animesh Kumar Dubey

import { NavLink, Outlet } from 'react-router';

import { useReadiness } from '../api/guard';
import { useAdminKey } from '../lib/adminKey';

const nav = [
  { to: '/', label: 'Dashboard', end: true },
  { to: '/playground', label: 'Policy playground' },
  { to: '/decisions', label: 'Decision log' },
  { to: '/budgets', label: 'Budgets' },
  { to: '/policies', label: 'Policies' },
  { to: '/settings', label: 'Settings' },
];

function linkClass(isActive: boolean, compact = false) {
  const base = compact
    ? 'rounded-md px-3 py-1.5 text-sm'
    : 'rounded-md px-3 py-2 text-sm font-medium';
  return `${base} ${isActive ? 'bg-brand-50 text-brand-700' : 'text-slate-600 hover:bg-slate-100'}`;
}

export function Layout() {
  const adminKey = useAdminKey();
  const ready = useReadiness();
  return (
    <div className="flex min-h-screen">
      <aside className="hidden w-60 shrink-0 flex-col border-r border-slate-200 bg-white md:flex">
        <div className="flex items-center gap-2 px-5 py-5">
          <span className="grid h-8 w-8 place-items-center rounded-md bg-brand-600 text-sm font-bold text-white">
            GC
          </span>
          <div>
            <p className="text-sm font-semibold text-slate-900">Guard Console</p>
            <p className="text-xs text-slate-500">LLM guardrail proxy</p>
          </div>
        </div>
        <nav aria-label="Main" className="flex flex-col gap-1 px-3">
          {nav.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              end={item.end ?? false}
              className={({ isActive }) => linkClass(isActive)}
            >
              {item.label}
            </NavLink>
          ))}
        </nav>
        <div className="mt-auto space-y-1 border-t border-slate-100 px-5 py-4 text-xs text-slate-500">
          <p>
            Proxy:{' '}
            {ready.isError ? (
              <span className="font-medium text-red-700">unreachable</span>
            ) : ready.data ? (
              <span className={ready.data.ready ? 'text-emerald-700' : 'font-medium text-red-700'}>
                {ready.data.ready ? 'ready' : 'not ready'}
              </span>
            ) : (
              'checking'
            )}
          </p>
          {adminKey ? (
            <p className="text-emerald-700">Admin key set for this tab</p>
          ) : (
            <NavLink to="/settings" className="font-medium text-amber-700 hover:underline">
              No admin key set
            </NavLink>
          )}
        </div>
      </aside>
      <div className="flex min-w-0 flex-1 flex-col">
        <nav
          aria-label="Main (compact)"
          className="flex gap-1 overflow-x-auto border-b border-slate-200 bg-white px-3 py-2 md:hidden"
        >
          {nav.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              end={item.end ?? false}
              className={({ isActive }) => linkClass(isActive, true)}
            >
              {item.label}
            </NavLink>
          ))}
        </nav>
        <main className="mx-auto w-full max-w-7xl flex-1 px-4 py-6 md:px-8">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
