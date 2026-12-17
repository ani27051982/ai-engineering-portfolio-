// App shell with navigation, an API health badge, the offline stand-in notice
// and the page outlet.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { NavLink, Outlet } from 'react-router';

import { getHealth } from '../api/client';
import { isStandIn } from '../lib/format';
import { Badge } from './ui';

const NAV = [
  { to: '/', label: 'Ask', end: true },
  { to: '/documents', label: 'Documents', end: false },
  { to: '/search', label: 'Search', end: false },
  { to: '/system', label: 'System', end: false },
];

function HealthPill() {
  const health = useQuery({ queryKey: ['health'], queryFn: getHealth, refetchInterval: 15_000 });
  if (health.isPending) return <Badge>checking API</Badge>;
  if (health.isError) return <Badge tone="red">API offline</Badge>;
  return (
    <Badge tone="green">
      API up: {health.data.documents} docs, {health.data.ingest_mode} ingest
    </Badge>
  );
}

function StandInNotice() {
  const health = useQuery({ queryKey: ['health'], queryFn: getHealth, refetchInterval: 15_000 });
  if (!health.data) return null;
  const { generator, embedder } = health.data;
  if (!isStandIn(generator) && !isStandIn(embedder)) return null;
  return (
    <div className="border-b border-amber-200 bg-amber-50 px-4 py-2 text-center text-xs text-amber-900">
      Offline stand-ins in use (generator <code className="font-mono">{generator}</code>, embedder{' '}
      <code className="font-mono">{embedder}</code>): answers are extracted from the documents, not
      written by a language model.
    </div>
  );
}

export function Layout() {
  return (
    <div className="min-h-screen">
      <header className="border-b border-slate-200 bg-white">
        <div className="mx-auto flex max-w-6xl flex-wrap items-center gap-x-6 gap-y-2 px-4 py-3">
          <span className="flex items-center gap-2 text-lg font-semibold text-slate-900">
            <span className="rounded bg-brand-600 px-1.5 py-0.5 text-xs font-bold text-white">
              [1]
            </span>
            Document Q&amp;A
          </span>
          <nav aria-label="Main" className="flex gap-1">
            {NAV.map((item) => (
              <NavLink
                key={item.to}
                to={item.to}
                end={item.end}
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
        </div>
      </header>
      <StandInNotice />
      <main className="mx-auto max-w-6xl px-4 py-6">
        <Outlet />
      </main>
    </div>
  );
}
