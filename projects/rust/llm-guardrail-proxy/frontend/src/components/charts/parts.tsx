// Shared chart parts: a legend with colour swatches and a tooltip.
//
// Author: Animesh Kumar Dubey

import type { ReactNode } from 'react';

export interface LegendItem {
  key: string;
  label: string;
  color: string;
  value?: ReactNode;
}

/** Swatch (rect, like the bar marks) + label in text ink; identity never by colour alone. */
export function Legend({ items }: { items: LegendItem[] }) {
  return (
    <ul className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-slate-600" aria-label="Legend">
      {items.map((it) => (
        <li key={it.key} className="flex items-center gap-1.5">
          <svg width="10" height="10" aria-hidden="true">
            <rect width="10" height="10" rx="2" fill={it.color} />
          </svg>
          <span>{it.label}</span>
          {it.value !== undefined && (
            <span className="font-medium tabular-nums text-slate-900">{it.value}</span>
          )}
        </li>
      ))}
    </ul>
  );
}

/** Tooltip: values lead (strong), series names follow; each row keyed with a short line. */
export function Tooltip({
  title,
  rows,
  left,
  top,
}: {
  title: string;
  rows: { key: string; label: string; color: string; value: string }[];
  left: number;
  top: number;
}) {
  return (
    <div
      role="tooltip"
      className="pointer-events-none absolute z-10 min-w-36 rounded-md border border-slate-200 bg-white px-3 py-2 text-xs shadow-md"
      style={{ left, top }}
    >
      <p className="mb-1 font-medium text-slate-600">{title}</p>
      <ul className="space-y-0.5">
        {rows.map((r) => (
          <li key={r.key} className="flex items-center gap-2">
            <svg width="12" height="2" aria-hidden="true">
              <line x1="0" y1="1" x2="12" y2="1" stroke={r.color} strokeWidth="2" />
            </svg>
            <span className="font-semibold tabular-nums text-slate-900">{r.value}</span>
            <span className="text-slate-500">{r.label}</span>
          </li>
        ))}
      </ul>
    </div>
  );
}
