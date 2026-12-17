// React components that show an answer or refusal, its clickable citations and
// their details.
//
// Author: Animesh Kumar Dubey

import { useState } from 'react';

import type { Answer, Citation } from '../api/types';
import { percent, splitAnswer } from '../lib/format';
import { Badge } from './ui';

function citationId(n: number): string {
  return `citation-${n}`;
}

/** The answer text with each [n] as a button that highlights and scrolls to citation n. */
export function AnswerText({ answer, onCite }: { answer: Answer; onCite: (n: number) => void }) {
  const parts = splitAnswer(
    answer.answer,
    answer.citations.map((c) => c.n),
  );
  return (
    <p className="text-[15px] leading-7 text-slate-900" data-testid="answer-text">
      {parts.map((part, i) =>
        part.kind === 'text' ? (
          <span key={i}>{part.text}</span>
        ) : (
          <button
            key={i}
            type="button"
            onClick={() => onCite(part.n)}
            aria-label={`Show citation ${part.n}`}
            className="mx-0.5 inline-flex h-5 min-w-5 items-center justify-center rounded bg-brand-600 px-1 align-baseline text-xs font-semibold text-white hover:bg-brand-700"
          >
            {part.n}
          </button>
        ),
      )}
    </p>
  );
}

export function CitationList({
  citations,
  active,
}: {
  citations: Citation[];
  active: number | null;
}) {
  return (
    <ol className="space-y-3" aria-label="Citations">
      {citations.map((c) => (
        <li
          key={c.n}
          id={citationId(c.n)}
          data-active={active === c.n ? 'true' : undefined}
          className={`rounded-lg border p-3 transition-colors ${
            active === c.n ? 'border-brand-600 bg-brand-50' : 'border-slate-200 bg-white'
          }`}
        >
          <div className="flex flex-wrap items-center gap-2 text-sm">
            <span className="inline-flex h-6 min-w-6 items-center justify-center rounded bg-brand-600 px-1 text-xs font-semibold text-white">
              {c.n}
            </span>
            <span className="font-semibold text-slate-900">{c.title}</span>
            <Badge>page {c.page}</Badge>
          </div>
          <blockquote className="mt-2 border-l-2 border-slate-200 pl-3 text-sm text-slate-700">
            {c.snippet}
          </blockquote>
        </li>
      ))}
    </ol>
  );
}

export function Refusal({ answer }: { answer: Answer }) {
  return (
    <div role="status" className="rounded-lg border border-amber-200 bg-amber-50 p-4 text-sm">
      <p className="font-semibold text-amber-900">{answer.answer}</p>
      <p className="mt-1 text-amber-800">
        The service declined to answer rather than guess
        {answer.reason ? `: ${answer.reason}` : '.'}
      </p>
      <p className="mt-1 text-amber-800">
        Try rephrasing, another retrieval mode, or upload a document that covers it.
      </p>
    </div>
  );
}

/** Answer, clickable citations, and the details behind them. */
export function AnswerView({ answer }: { answer: Answer }) {
  const [active, setActive] = useState<number | null>(null);
  const cite = (n: number) => {
    setActive(n);
    document.getElementById(citationId(n))?.scrollIntoView({ behavior: 'smooth', block: 'center' });
  };
  return (
    <div className="space-y-4">
      {answer.refused ? <Refusal answer={answer} /> : <AnswerText answer={answer} onCite={cite} />}
      <div className="flex flex-wrap gap-2 text-xs">
        <Badge tone={answer.refused ? 'amber' : 'green'}>support {percent(answer.support)}</Badge>
        <Badge tone="blue">mode {answer.mode}</Badge>
        <Badge>generator {answer.generator}</Badge>
      </div>
      {answer.citations.length > 0 && (
        <div>
          <h3 className="mb-2 text-sm font-semibold text-slate-700">Citations</h3>
          <CitationList citations={answer.citations} active={active} />
        </div>
      )}
      {answer.dropped_sentences.length > 0 && (
        <details className="rounded-lg border border-slate-200 p-3 text-sm">
          <summary className="cursor-pointer font-medium text-slate-700">
            {answer.dropped_sentences.length} sentence(s) dropped by the citation check
          </summary>
          <ul className="mt-2 list-disc space-y-1 pl-5 text-slate-600">
            {answer.dropped_sentences.map((s, i) => (
              <li key={i}>
                {s.text} {s.issue && <span className="text-slate-500">({s.issue})</span>}
              </li>
            ))}
          </ul>
        </details>
      )}
      {answer.sources.length > 0 && (
        <details className="rounded-lg border border-slate-200 p-3 text-sm">
          <summary className="cursor-pointer font-medium text-slate-700">
            {answer.sources.length} retrieved passages given to the generator
          </summary>
          <table className="mt-2 w-full text-left text-xs">
            <thead className="text-slate-500">
              <tr>
                <th className="py-1 pr-2">#</th>
                <th className="py-1 pr-2">Document</th>
                <th className="py-1 pr-2">Page</th>
                <th className="py-1 pr-2">Score</th>
                <th className="py-1">Ranks</th>
              </tr>
            </thead>
            <tbody>
              {answer.sources.map((s) => (
                <tr key={s.n} className="border-t border-slate-100">
                  <td className="py-1 pr-2">{s.n}</td>
                  <td className="py-1 pr-2">{s.title}</td>
                  <td className="py-1 pr-2">{s.page}</td>
                  <td className="py-1 pr-2 font-mono">{s.score.toFixed(4)}</td>
                  <td className="py-1 font-mono text-slate-600">
                    {[
                      s.bm25 && `bm25 #${s.bm25.rank}`,
                      s.fts && `fts #${s.fts.rank}`,
                      s.vector && `vector #${s.vector.rank}`,
                    ]
                      .filter(Boolean)
                      .join(', ')}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </details>
      )}
    </div>
  );
}
