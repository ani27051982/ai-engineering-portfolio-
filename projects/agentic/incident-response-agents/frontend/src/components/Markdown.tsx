// Renders a small Markdown subset (headings, bullet lists, paragraphs, inline
// code) as React elements.
//
// Author: Animesh Kumar Dubey

import type { ReactNode } from 'react';

/**
 * Renders the postmortem's small Markdown subset (headings, bullet lists, paragraphs,
 * `code`) as React elements. Nothing is injected as HTML, so text from tool output stays text.
 */
export function Markdown({ text }: { text: string }) {
  const blocks: ReactNode[] = [];
  let list: string[] = [];
  let para: string[] = [];
  const flush = () => {
    if (list.length) {
      blocks.push(
        <ul key={blocks.length} className="ml-5 list-disc space-y-1">
          {list.map((item, i) => (
            <li key={i}>{inline(item)}</li>
          ))}
        </ul>,
      );
      list = [];
    }
    if (para.length) {
      blocks.push(<p key={blocks.length}>{inline(para.join(' '))}</p>);
      para = [];
    }
  };
  for (const raw of text.split('\n')) {
    const line = raw.trimEnd();
    const heading = /^(#{1,3})\s+(.*)$/.exec(line);
    if (heading) {
      flush();
      const level = heading[1]?.length ?? 1;
      const content = heading[2] ?? '';
      blocks.push(
        level === 1 ? (
          <h2 key={blocks.length} className="text-base font-semibold text-slate-900">
            {content}
          </h2>
        ) : (
          <h3 key={blocks.length} className="pt-2 text-sm font-semibold text-slate-900">
            {content}
          </h3>
        ),
      );
    } else if (/^[-*]\s+/.test(line)) {
      if (para.length) flush();
      list.push(line.replace(/^[-*]\s+/, ''));
    } else if (!line.trim()) {
      flush();
    } else {
      if (list.length) flush();
      para.push(line.trim());
    }
  }
  flush();
  return <div className="space-y-2 text-sm leading-relaxed text-slate-800">{blocks}</div>;
}

function inline(text: string): ReactNode[] {
  return text.split(/(`[^`]+`)/).map((part, i) =>
    part.startsWith('`') && part.endsWith('`') && part.length > 2 ? (
      <code key={i} className="rounded bg-slate-100 px-1 font-mono text-xs">
        {part.slice(1, -1)}
      </code>
    ) : (
      part
    ),
  );
}
