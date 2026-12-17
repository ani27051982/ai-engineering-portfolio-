// React list of retrieved sources showing each retriever's rank for every
// chunk.
//
// Author: Animesh Kumar Dubey

import { Link } from 'react-router';

import type { SourceView } from '../api/types';
import { Badge } from './ui';

/** Retrieved sources with both retrievers' ranks, so a reader can see why each was chosen. */
export function SourceList({
  sources,
  cited,
  active,
  onSelect,
}: {
  sources: SourceView[];
  cited?: Set<number>;
  active?: number | undefined;
  onSelect?: (n: number) => void;
}) {
  return (
    <ol className="space-y-3">
      {sources.map((s, i) => {
        const n = s.n ?? i + 1;
        const isCited = cited?.has(n) ?? false;
        return (
          <li
            key={s.chunk_id}
            id={`source-${n}`}
            className={`rounded-md border p-3 text-sm transition-colors ${
              active === n ? 'border-brand-600 bg-brand-50/60' : 'border-slate-200 bg-white'
            }`}
          >
            <div className="flex items-start justify-between gap-2">
              <button
                type="button"
                className="text-left font-medium text-slate-900 hover:text-brand-700"
                onClick={() => onSelect?.(n)}
              >
                <span className="mr-1 text-brand-700">[{n}]</span>
                {s.title}
                {s.heading && <span className="font-normal text-slate-500"> &gt; {s.heading}</span>}
              </button>
              <div className="flex shrink-0 gap-1">
                {isCited && <Badge tone="blue">cited</Badge>}
                {s.untrusted && (
                  <Badge
                    tone="red"
                    title="The injection scan flagged instruction-like text in this chunk; it was quoted to the model as untrusted data."
                  >
                    untrusted
                  </Badge>
                )}
              </div>
            </div>
            <p className="mt-1 text-slate-600">{s.snippet}</p>
            <div className="mt-2 flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-slate-500">
              <Link
                to={`/documents/${encodeURIComponent(s.doc_id)}`}
                className="font-mono hover:text-brand-700 hover:underline"
              >
                {s.chunk_id}
              </Link>
              <span>fused {s.score.toFixed(4)}</span>
              {s.keyword && (
                <span>
                  keyword #{s.keyword.rank} ({s.keyword.score.toFixed(2)})
                </span>
              )}
              {s.vector && (
                <span>
                  vector #{s.vector.rank} ({s.vector.score.toFixed(3)})
                </span>
              )}
            </div>
          </li>
        );
      })}
    </ol>
  );
}
