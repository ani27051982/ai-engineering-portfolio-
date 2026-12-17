// Card that shows a chart with a toggle to a table of the same numbers, plus a
// data table.
//
// Author: Animesh Kumar Dubey

import { useState, type ReactNode } from 'react';

import { Card } from './ui';

/** A chart with a table view of the same numbers, one toggle away. */
export function ChartCard({
  title,
  legend,
  chart,
  table,
  dim = false,
}: {
  title: string;
  legend?: ReactNode;
  chart: ReactNode;
  table: ReactNode;
  /** True while a newer slice loads: the previous render stays, faded. */
  dim?: boolean;
}) {
  const [view, setView] = useState<'chart' | 'table'>('chart');
  return (
    <Card
      title={title}
      actions={
        <div
          role="group"
          aria-label={`${title} view`}
          className="flex rounded-md bg-slate-100 p-0.5 text-xs"
        >
          {(['chart', 'table'] as const).map((v) => (
            <button
              key={v}
              type="button"
              aria-pressed={view === v}
              onClick={() => {
                setView(v);
              }}
              className={`rounded px-2 py-1 font-medium capitalize ${
                view === v ? 'bg-white text-slate-900 shadow-xs' : 'text-slate-600'
              }`}
            >
              {v}
            </button>
          ))}
        </div>
      }
    >
      <div className={`transition-opacity ${dim ? 'opacity-60' : ''}`}>
        {view === 'chart' ? (
          <div className="space-y-3">
            {legend}
            {chart}
          </div>
        ) : (
          <div className="max-h-80 overflow-auto">{table}</div>
        )}
      </div>
    </Card>
  );
}

/** A compact table; numbers right-aligned in tabular figures. */
export function DataTable({
  caption,
  headers,
  rows,
}: {
  caption: string;
  headers: string[];
  rows: (string | number)[][];
}) {
  return (
    <table className="w-full text-left text-sm">
      <caption className="sr-only">{caption}</caption>
      <thead className="sticky top-0 bg-white text-xs text-slate-500">
        <tr>
          {headers.map((h, i) => (
            <th
              key={h}
              scope="col"
              className={`px-2 py-1.5 font-medium ${i > 0 ? 'text-right' : ''}`}
            >
              {h}
            </th>
          ))}
        </tr>
      </thead>
      <tbody className="divide-y divide-slate-100">
        {rows.map((r) => (
          <tr key={String(r[0])}>
            {r.map((c, i) => (
              <td
                key={`${String(r[0])}-${headers[i] ?? i}`}
                className={`px-2 py-1.5 ${i > 0 ? 'text-right tabular-nums' : 'text-slate-700'}`}
              >
                {c}
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}
