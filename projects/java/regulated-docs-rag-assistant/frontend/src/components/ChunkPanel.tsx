/**
 * Side panel with the full text of a cited section, opened from a citation chip. The quoted
 * sentence is highlighted when it appears in the text.
 *
 * @author Animesh Kumar Dubey
 */
import { useQuery } from '@tanstack/react-query';

import { getChunk } from '../api/client';
import { Button, ErrorLine, Loading } from './ui';

function highlight(text: string, quote: string | undefined) {
  if (!quote) return text;
  const at = text.indexOf(quote);
  if (at < 0) return text;
  return (
    <>
      {text.slice(0, at)}
      <mark className="bg-amber-100">{quote}</mark>
      {text.slice(at + quote.length)}
    </>
  );
}

export function ChunkPanel({
  chunkId,
  quote,
  onClose,
}: {
  chunkId: string;
  quote?: string | undefined;
  onClose: () => void;
}) {
  const chunk = useQuery({ queryKey: ['chunk', chunkId], queryFn: () => getChunk(chunkId) });
  return (
    <aside
      aria-label="Cited section"
      className="rounded-lg border border-brand-100 bg-brand-50 p-4 text-sm"
    >
      <div className="mb-2 flex items-start justify-between gap-2">
        {chunk.data ? (
          <div>
            <p className="font-semibold">
              {chunk.data.title} §{chunk.data.section} {chunk.data.heading}
            </p>
            <p className="text-xs text-slate-500">
              {chunk.data.doc_id} version {chunk.data.version}, effective{' '}
              {chunk.data.effective_date}
            </p>
          </div>
        ) : (
          <p className="font-semibold">{chunkId}</p>
        )}
        <Button variant="secondary" onClick={onClose} aria-label="Close cited section">
          Close
        </Button>
      </div>
      {chunk.isPending ? <Loading label="Loading the section..." /> : null}
      {chunk.isError ? <ErrorLine error={chunk.error} /> : null}
      {chunk.data ? (
        <p className="leading-relaxed whitespace-pre-line">{highlight(chunk.data.text, quote)}</p>
      ) : null}
    </aside>
  );
}
