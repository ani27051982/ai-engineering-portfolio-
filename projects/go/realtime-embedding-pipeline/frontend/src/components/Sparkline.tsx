// SVG bar sparkline of events per second over the recent time window.
//
// Author: Animesh Kumar Dubey

import type { SeriesPoint } from '../api/types';

/** Events per second over the last two minutes, as bars. */
export function Sparkline({ series, height = 64 }: { series: SeriesPoint[]; height?: number }) {
  const max = Math.max(1, ...series.map((p) => p.count));
  const width = Math.max(series.length, 1) * 4;
  const total = series.reduce((s, p) => s + p.count, 0);
  return (
    <figure>
      <svg
        role="img"
        aria-label={`Events per second over the last ${series.length} seconds, peak ${max}`}
        viewBox={`0 0 ${width} ${height}`}
        preserveAspectRatio="none"
        className="h-16 w-full"
      >
        {series.map((p, i) => {
          const h = (p.count / max) * (height - 2);
          return (
            <rect
              key={p.t}
              x={i * 4}
              y={height - h}
              width={3}
              height={h}
              className="fill-brand-600"
            />
          );
        })}
      </svg>
      <figcaption className="mt-1 flex justify-between text-xs text-slate-500">
        <span>{series.length} s ago</span>
        <span>
          peak {max}/s, {total} events
        </span>
        <span>now</span>
      </figcaption>
    </figure>
  );
}
