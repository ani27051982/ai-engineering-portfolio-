// Stacked column chart of decisions over time per outcome, with hover and
// keyboard tooltips.
//
// Author: Animesh Kumar Dubey

import { useState, type KeyboardEvent } from 'react';

import { OUTCOMES, type Bucket } from '../../api/types';
import { formatCount, formatDate, formatTick, outcomeLabel, totalOf } from '../../lib/format';
import { Tooltip } from './parts';
import { niceTicks, outcomeColor, roundedTop, useWidth } from './scale';

const HEIGHT = 240;
const M = { top: 12, right: 12, bottom: 28, left: 44 };
const GAP = 2; // surface gap between stacked segments

/**
 * Decisions over time as stacked columns, one segment per outcome. Hover or arrow keys
 * show every outcome of a bucket; the table view carries the same numbers.
 */
export function OutcomeColumns({ buckets, bucketSecs }: { buckets: Bucket[]; bucketSecs: number }) {
  const [ref, width] = useWidth<HTMLDivElement>();
  const [active, setActive] = useState<number | null>(null);

  const plotW = Math.max(width - M.left - M.right, 50);
  const plotH = HEIGHT - M.top - M.bottom;
  const maxTotal = Math.max(0, ...buckets.map(totalOf));
  const ticks = niceTicks(maxTotal);
  const top = ticks[ticks.length - 1] ?? 1;
  const y = (v: number) => M.top + plotH - (v / top) * plotH;
  const band = plotW / Math.max(buckets.length, 1);
  const barW = Math.max(2, Math.min(24, band * 0.7));
  const labelEvery = Math.max(1, Math.ceil(buckets.length / Math.max(2, Math.floor(plotW / 90))));

  function onKey(e: KeyboardEvent) {
    if (!buckets.length) return;
    if (e.key === 'ArrowRight' || e.key === 'ArrowLeft') {
      e.preventDefault();
      const d = e.key === 'ArrowRight' ? 1 : -1;
      setActive((a) =>
        a === null
          ? d > 0
            ? 0
            : buckets.length - 1
          : Math.min(buckets.length - 1, Math.max(0, a + d)),
      );
    } else if (e.key === 'Escape') setActive(null);
  }

  const activeBucket = active === null ? undefined : buckets[active];
  const tipLeft =
    active === null ? 0 : Math.min(M.left + band * active + band / 2 + 12, width - 170);

  return (
    <div
      ref={ref}
      className="relative"
      tabIndex={0}
      onKeyDown={onKey}
      onBlur={() => {
        setActive(null);
      }}
      aria-label="Decisions over time by outcome. Use the arrow keys to read each interval."
    >
      <svg
        width={width}
        height={HEIGHT}
        role="img"
        aria-label={`Stacked columns of decisions per ${bucketSecs / 60}-minute interval`}
        onPointerLeave={() => {
          setActive(null);
        }}
      >
        {ticks.map((t) => (
          <g key={t}>
            <line
              x1={M.left}
              x2={M.left + plotW}
              y1={y(t)}
              y2={y(t)}
              stroke={t === 0 ? 'var(--color-chart-axis)' : 'var(--color-chart-grid)'}
              strokeWidth="1"
            />
            <text
              x={M.left - 8}
              y={y(t)}
              dy="0.32em"
              textAnchor="end"
              fontSize="11"
              fill="var(--color-chart-ink-2)"
              className="tabular-nums"
            >
              {formatCount(t)}
            </text>
          </g>
        ))}
        {buckets.map((b, i) => {
          const x = M.left + band * i + (band - barW) / 2;
          const nonZero = OUTCOMES.filter((o) => b[o] > 0);
          const last = nonZero[nonZero.length - 1];
          let acc = 0;
          return (
            <g key={b.start} opacity={active === null || active === i ? 1 : 0.55}>
              {nonZero.map((o) => {
                const y0 = y(acc);
                acc += b[o];
                const y1 = y(acc);
                // the gap comes off the top of every segment but the last
                const h = Math.max(y0 - y1 - (o === last ? 0 : GAP), 1);
                const top = o === last ? y1 : y1 + GAP;
                return o === last ? (
                  <path key={o} d={roundedTop(x, top, barW, h)} fill={outcomeColor[o]} />
                ) : (
                  <rect key={o} x={x} y={top} width={barW} height={h} fill={outcomeColor[o]} />
                );
              })}
              {i % labelEvery === 0 && (
                <text
                  x={M.left + band * i + band / 2}
                  y={HEIGHT - 8}
                  textAnchor="middle"
                  fontSize="11"
                  fill="var(--color-chart-ink-2)"
                >
                  {formatTick(b.start, bucketSecs)}
                </text>
              )}
              {/* hit target: the whole band, taller and wider than the painted column */}
              <rect
                data-testid="bucket-hit"
                x={M.left + band * i}
                y={M.top}
                width={band}
                height={plotH}
                fill="transparent"
                onPointerEnter={() => {
                  setActive(i);
                }}
              />
            </g>
          );
        })}
      </svg>
      {activeBucket && (
        <Tooltip
          title={formatDate(activeBucket.start)}
          left={tipLeft}
          top={M.top}
          rows={[
            ...OUTCOMES.map((o) => ({
              key: o,
              label: outcomeLabel[o],
              color: outcomeColor[o],
              value: formatCount(activeBucket[o]),
            })),
          ]}
        />
      )}
    </div>
  );
}
