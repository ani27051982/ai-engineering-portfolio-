// React component that renders answer text with each citation marker as a
// button selecting its source.
//
// Author: Animesh Kumar Dubey

import { Fragment, type ReactNode } from 'react';

const MARKER = /\[(\d+(?:\s*,\s*\d+)*)\]/g;

/** Renders answer text with each [n] (or [n, m]) marker as a button that selects source n. */
export function AnswerText({
  text,
  onCite,
  activeSource,
}: {
  text: string;
  onCite?: (n: number) => void;
  activeSource?: number | undefined;
}) {
  const parts: ReactNode[] = [];
  let last = 0;
  for (const m of text.matchAll(MARKER)) {
    const at = m.index;
    if (at > last) parts.push(text.slice(last, at));
    const ns = (m[1] ?? '').split(',').map((s) => Number(s.trim()));
    parts.push(
      <span key={`c${at}`} className="whitespace-nowrap">
        {ns.map((n) => (
          <button
            key={n}
            type="button"
            onClick={() => onCite?.(n)}
            aria-label={`Show source ${n}`}
            className={`mx-0.5 rounded px-1 align-super text-[0.7rem] font-semibold ${
              activeSource === n
                ? 'bg-brand-600 text-white'
                : 'bg-brand-50 text-brand-700 hover:bg-brand-100'
            }`}
          >
            {n}
          </button>
        ))}
      </span>,
    );
    last = at + m[0].length;
  }
  if (last < text.length) parts.push(text.slice(last));
  return (
    <p className="whitespace-pre-wrap leading-7 text-slate-800">
      {parts.map((p, i) => (
        <Fragment key={i}>{p}</Fragment>
      ))}
    </p>
  );
}
