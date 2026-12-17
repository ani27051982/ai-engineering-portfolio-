// Horizontal stacked bar chart with hover tooltips and the total at the end of
// each bar.
//
// Author: Animesh Kumar Dubey

import { useState } from 'react';

import { Tooltip } from './parts';

export interface HBarSegment {
  key: string;
  label: string;
  value: number;
  color: string;
  display: string;
}

export interface HBarRow {
  key: string;
  label: string;
  segments: HBarSegment[];
  /** The one number at the bar's end. */
  total: string;
}

/**
 * Horizontal bars from one baseline: 16px thick, 4px rounded data end, 2px surface gap
 * between stacked segments, the value at the tip in text ink. The row is the hit target.
 */
export function HBars({ rows, ariaLabel }: { rows: HBarRow[]; ariaLabel: string }) {
  const [active, setActive] = useState<string | null>(null);
  const max = Math.max(0, ...rows.map((r) => r.segments.reduce((s, x) => s + x.value, 0)));
  const pct = (v: number) => (max > 0 ? (v / max) * 100 : 0);

  return (
    <ul className="space-y-3" aria-label={ariaLabel}>
      {rows.map((r) => {
        const sum = r.segments.reduce((s, x) => s + x.value, 0);
        const shown = r.segments.filter((s) => s.value > 0);
        return (
          <li
            key={r.key}
            className="relative grid grid-cols-[minmax(6rem,9rem)_1fr] items-center gap-3"
            onPointerEnter={() => {
              setActive(r.key);
            }}
            onPointerLeave={() => {
              setActive(null);
            }}
            onFocus={() => {
              setActive(r.key);
            }}
            onBlur={() => {
              setActive(null);
            }}
            tabIndex={0}
            aria-label={`${r.label}: ${r.total}`}
          >
            <span className="truncate text-sm text-slate-700" title={r.label}>
              {r.label}
            </span>
            <div className="pr-20">
              <div className="relative h-4">
                <div className="flex h-full gap-[2px]" style={{ width: `${pct(sum)}%` }}>
                  {shown.map((s, i) => (
                    <div
                      key={s.key}
                      className={`h-full min-w-[2px] ${i === shown.length - 1 ? 'rounded-r' : ''}`}
                      style={{ flexGrow: s.value, flexBasis: 0, backgroundColor: s.color }}
                    />
                  ))}
                </div>
                <span
                  className="absolute top-1/2 ml-2 -translate-y-1/2 whitespace-nowrap text-xs font-medium tabular-nums text-slate-900"
                  style={{ left: `${pct(sum)}%` }}
                >
                  {r.total}
                </span>
              </div>
            </div>
            {active === r.key && r.segments.length > 1 && (
              <Tooltip
                title={r.label}
                left={160}
                top={22}
                rows={r.segments.map((s) => ({
                  key: s.key,
                  label: s.label,
                  color: s.color,
                  value: s.display,
                }))}
              />
            )}
          </li>
        );
      })}
    </ul>
  );
}
