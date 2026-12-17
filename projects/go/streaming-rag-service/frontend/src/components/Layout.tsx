// App shell with the sidebar and compact navigation, API key status and the
// routed page outlet.
//
// Author: Animesh Kumar Dubey

import { NavLink, Outlet } from 'react-router';

import { useApiKey } from '../lib/apiKey';

const nav = [
  { to: '/', label: 'Overview', end: true },
  { to: '/chat', label: 'Chat' },
  { to: '/documents', label: 'Documents' },
  { to: '/search', label: 'Retrieval' },
  { to: '/settings', label: 'Settings' },
];

export function Layout() {
  const apiKey = useApiKey();
  return (
    <div className="flex min-h-screen">
      <aside className="hidden w-56 shrink-0 flex-col border-r border-slate-200 bg-white md:flex">
        <div className="flex items-center gap-2 px-5 py-5">
          <span className="grid h-8 w-8 place-items-center rounded-md bg-brand-600 text-sm font-bold text-white">
            KC
          </span>
          <div>
            <p className="text-sm font-semibold text-slate-900">Knowledge Chat</p>
            <p className="text-xs text-slate-500">streaming RAG service</p>
          </div>
        </div>
        <nav aria-label="Main" className="flex flex-col gap-1 px-3">
          {nav.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              end={item.end ?? false}
              className={({ isActive }) =>
                `rounded-md px-3 py-2 text-sm font-medium ${
                  isActive ? 'bg-brand-50 text-brand-700' : 'text-slate-600 hover:bg-slate-100'
                }`
              }
            >
              {item.label}
            </NavLink>
          ))}
        </nav>
        <div className="mt-auto border-t border-slate-100 px-5 py-4 text-xs text-slate-500">
          {apiKey ? (
            <span className="text-emerald-700">API key set for this tab</span>
          ) : (
            <NavLink to="/settings" className="font-medium text-amber-700 hover:underline">
              No API key: set one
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
              className={({ isActive }) =>
                `rounded-md px-3 py-1.5 text-sm ${isActive ? 'bg-brand-50 text-brand-700' : 'text-slate-600'}`
              }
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
