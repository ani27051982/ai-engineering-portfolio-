// Span waterfall of one trace: one row per span, indented by depth, with a bar
// placed at the span's offset and sized by its duration.
//
// Author: Animesh Kumar Dubey

import type { TraceSpan } from '../api/types';
import { formatMs } from '../lib/format';

const kindColour: Record<string, string> = {
  agent: 'bg-violet-500',
  llm: 'bg-brand-600',
  tool: 'bg-amber-500',
  retrieval: 'bg-emerald-500',
};

export function Waterfall({
  spans,
  totalMs,
  selected,
  onSelect,
}: {
  spans: TraceSpan[];
  totalMs: number;
  selected: string | null;
  onSelect: (spanId: string) => void;
}) {
  // A zero-length trace still needs a non-zero scale.
  const scale = totalMs > 0 ? totalMs : 1;
  return (
    <ol aria-label="Span waterfall" className="space-y-1">
      {spans.map((s) => {
        const left = Math.min(100, (s.offset_ms / scale) * 100);
        // Keep instant spans visible as a thin mark.
        const width = Math.max(0.5, Math.min(100 - left, (s.duration_ms / scale) * 100));
        const failed = s.evals.filter((e) => !e.passed).length;
        return (
          <li key={s.span_id}>
            <button
              type="button"
              onClick={() => onSelect(s.span_id)}
              aria-pressed={selected === s.span_id}
              className={`grid w-full grid-cols-[minmax(12rem,18rem)_1fr_5rem] items-center gap-3 rounded-md px-2 py-1.5 text-left text-sm ${
                selected === s.span_id ? 'bg-brand-50 ring-1 ring-brand-100' : 'hover:bg-slate-50'
              }`}
            >
              <span className="truncate" style={{ paddingLeft: `${String(s.depth * 1.25)}rem` }}>
                <span className="font-medium text-slate-900">{s.name}</span>{' '}
                <span className="text-xs text-slate-500">{s.kind}</span>
                {s.status === 'ERROR' && (
                  <span className="ml-1 text-xs font-medium text-red-700">error</span>
                )}
                {failed > 0 && (
                  <span className="ml-1 text-xs font-medium text-amber-700">
                    {failed} eval failed
                  </span>
                )}
              </span>
              <span className="relative h-3 rounded bg-slate-100">
                <span
                  data-testid={`bar-${s.span_id}`}
                  className={`absolute top-0 h-3 rounded ${
                    s.status === 'ERROR' ? 'bg-red-500' : (kindColour[s.kind] ?? 'bg-slate-400')
                  }`}
                  style={{ left: `${left.toFixed(2)}%`, width: `${width.toFixed(2)}%` }}
                />
              </span>
              <span className="text-right text-xs text-slate-600">{formatMs(s.duration_ms)}</span>
            </button>
          </li>
        );
      })}
    </ol>
  );
}
