// React list of search hits with links, kind, category and sentiment badges,
// scores and snippets.
//
// Author: Animesh Kumar Dubey

import { Link } from 'react-router';

import type { Hit } from '../api/types';
import { formatScore, formatTime } from '../lib/format';
import { CategoryBadge, KindBadge, SentimentBadge } from './Labels';

/** Search results, similar tickets or suggested articles, each linking to its detail page. */
export function HitList({ hits, numbered = false }: { hits: Hit[]; numbered?: boolean }) {
  return (
    <ol className="divide-y divide-slate-100">
      {hits.map((h, i) => (
        <li key={`${h.entity_id}-${h.chunk_ord}`} className="py-3 first:pt-0 last:pb-0">
          <div className="flex flex-wrap items-center gap-2">
            {numbered && <span className="text-xs font-semibold text-slate-500">[{i + 1}]</span>}
            <Link
              to={`/entities/${h.entity_id}`}
              className="text-sm font-medium text-brand-700 hover:underline"
            >
              {h.title}
            </Link>
            <span className="font-mono text-xs text-slate-500">{h.entity_id}</span>
            <KindBadge kind={h.kind} />
            <CategoryBadge category={h.category} />
            <SentimentBadge sentiment={h.sentiment} />
            {h.status && <span className="text-xs text-slate-500">{h.status}</span>}
            <span
              className="ml-auto font-mono text-xs text-slate-600"
              title="cosine similarity of the best matching chunk"
            >
              score {formatScore(h.score)}
            </span>
          </div>
          <p className="mt-1 text-sm text-slate-700">{h.snippet}</p>
          <p className="mt-1 text-xs text-slate-500">
            version {h.version}, updated {formatTime(h.updated_at)}
          </p>
        </li>
      ))}
    </ol>
  );
}
