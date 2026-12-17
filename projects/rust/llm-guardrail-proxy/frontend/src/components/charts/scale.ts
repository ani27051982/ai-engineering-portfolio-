// Chart scale helpers: outcome colours, element width tracking, axis ticks and
// rounded bar paths.
//
// Author: Animesh Kumar Dubey

import { useLayoutEffect, useRef, useState } from 'react';

import type { Outcome } from '../../api/types';

/** Outcome colours: categorical slots 1-4 in fixed order (never cycled, never by rank). */
export const outcomeColor: Record<Outcome, string> = {
  allowed: 'var(--color-series-1)',
  redacted: 'var(--color-series-2)',
  blocked: 'var(--color-series-3)',
  error: 'var(--color-series-4)',
};

/** The width of an element, followed with ResizeObserver; `fallback` where there is none (jsdom). */
export function useWidth<T extends HTMLElement>(fallback = 720) {
  const ref = useRef<T>(null);
  const [width, setWidth] = useState(fallback);
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el || typeof ResizeObserver === 'undefined') return;
    const ro = new ResizeObserver((entries) => {
      const w = entries[0]?.contentRect.width;
      if (w && w > 0) setWidth(Math.round(w));
    });
    ro.observe(el);
    return () => {
      ro.disconnect();
    };
  }, []);
  return [ref, width] as const;
}

/** A clean axis maximum and its ticks: 0, step, 2*step, ... (four intervals or fewer). */
export function niceTicks(max: number, count = 4): number[] {
  if (!(max > 0)) return [0, 1];
  const raw = max / count;
  const mag = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * mag).find((s) => s >= raw) ?? 10 * mag;
  const top = Math.ceil(max / step) * step;
  const ticks: number[] = [];
  for (let v = 0; v <= top + step / 2; v += step) ticks.push(Number(v.toPrecision(12)));
  return ticks;
}

/** A bar path with a 4px rounded data end and a square baseline end. */
export function roundedTop(x: number, y: number, w: number, h: number, r = 4): string {
  const rr = Math.max(0, Math.min(r, w / 2, h));
  return `M${x},${y + h}V${y + rr}Q${x},${y} ${x + rr},${y}H${x + w - rr}Q${x + w},${y} ${x + w},${y + rr}V${y + h}Z`;
}

export function roundedRight(x: number, y: number, w: number, h: number, r = 4): string {
  const rr = Math.max(0, Math.min(r, h / 2, w));
  return `M${x},${y}H${x + w - rr}Q${x + w},${y} ${x + w},${y + rr}V${y + h - rr}Q${x + w},${y + h} ${x + w - rr},${y + h}H${x}Z`;
}
