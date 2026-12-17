/**
 * Page frame: header with the three screens (Ask, Search debug, Eval report) and the outlet.
 *
 * @author Animesh Kumar Dubey
 */
import { NavLink, Outlet } from 'react-router';

const LINKS = [
  { to: '/', label: 'Ask' },
  { to: '/search', label: 'Search debug' },
  { to: '/eval', label: 'Eval report' },
];

export function Layout() {
  return (
    <div className="mx-auto max-w-6xl px-4 py-6">
      <header className="mb-6 flex flex-wrap items-baseline justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold">Regulated docs assistant</h1>
          <p className="text-xs text-slate-500">
            Answers from the policies of Northwind Payments Ltd, a fictional firm. Every sentence
            carries a checked citation, or the assistant refuses and says why.
          </p>
        </div>
        <nav aria-label="Main" className="flex gap-1">
          {LINKS.map((l) => (
            <NavLink
              key={l.to}
              to={l.to}
              end
              className={({ isActive }) =>
                `rounded-md px-3 py-1.5 text-sm ${isActive ? 'bg-brand-100 font-medium text-brand-700' : 'text-slate-600 hover:bg-slate-100'}`
              }
            >
              {l.label}
            </NavLink>
          ))}
        </nav>
      </header>
      <main>
        <Outlet />
      </main>
    </div>
  );
}
