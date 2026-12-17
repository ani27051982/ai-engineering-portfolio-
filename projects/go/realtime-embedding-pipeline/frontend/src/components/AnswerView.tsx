// React component that shows a suggested answer with its citation markers
// linked to the cited articles.
//
// Author: Animesh Kumar Dubey

import { Link } from 'react-router';

import type { Answer } from '../api/types';
import { splitCitations } from '../lib/format';
import { Badge } from './ui';

/** The suggested answer with its [n] markers linked to the cited articles. */
export function AnswerView({ answer }: { answer: Answer }) {
  const byN = new Map(answer.citations.map((c) => [c.n, c]));
  return (
    <div>
      <div className="mb-2 flex flex-wrap items-center gap-2">
        <Badge tone={answer.stand_in ? 'amber' : 'blue'}>
          {answer.stand_in ? 'stand-in answer' : 'model answer'}
        </Badge>
        <span className="text-xs text-slate-500">{answer.answerer}</span>
        {answer.fallback && (
          <Badge tone="amber" title={answer.error}>
            fell back to extractive
          </Badge>
        )}
      </div>
      {answer.text ? (
        <p className="text-sm leading-6 text-slate-800">
          {splitCitations(answer.text).map((part, i) => {
            if ('text' in part) return <span key={i}>{part.text}</span>;
            const c = byN.get(part.n);
            if (!c) return <span key={i}>[{part.n}]</span>;
            return (
              <Link
                key={i}
                to={`/entities/${c.entity_id}`}
                title={c.title}
                className="mx-0.5 rounded bg-brand-50 px-1 text-xs font-semibold text-brand-700 hover:underline"
              >
                [{c.n}]
              </Link>
            );
          })}
        </p>
      ) : (
        <p className="text-sm text-slate-500">No article was relevant enough to answer from.</p>
      )}
      {answer.citations.length > 0 && (
        <ul aria-label="Citations" className="mt-3 space-y-1 text-sm">
          {answer.citations.map((c) => (
            <li key={c.n}>
              <span className="mr-1 text-xs font-semibold text-slate-500">[{c.n}]</span>
              <Link to={`/entities/${c.entity_id}`} className="text-brand-700 hover:underline">
                {c.title}
              </Link>{' '}
              <span className="font-mono text-xs text-slate-500">{c.entity_id}</span>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
