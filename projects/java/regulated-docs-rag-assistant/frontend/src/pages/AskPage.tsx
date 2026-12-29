/**
 * Ask screen: a question and an optional as-of date; the answer sentence by sentence with
 * citation chips that open the cited section, or the refusal with its reason.
 *
 * @author Animesh Kumar Dubey
 */
import { useMutation } from '@tanstack/react-query';
import { useState, type SyntheticEvent } from 'react';

import { ask } from '../api/client';
import type { AskResponse } from '../api/types';
import { ChunkPanel } from '../components/ChunkPanel';
import { Badge, Button, Card, ErrorLine, Loading } from '../components/ui';
import { chunkForMarker, ms, refusalLabel } from '../lib/format';

const EXAMPLES = [
  'How often are high risk customers reviewed?',
  'How long are recordings of customer calls kept?',
  'Is it legal for us to refuse service to a customer?',
];

/** What the reader must know about the answer besides its text. */
function Notes({ result }: { result: AskResponse }) {
  const removed = result.removed_sentences;
  return (
    <div className="mt-3 space-y-1 text-xs text-slate-600">
      {removed > 0 ? (
        <p>
          {removed} {removed === 1 ? 'sentence' : 'sentences'} removed by the citation check.
        </p>
      ) : null}
      {result.citation_check ? null : (
        <p>The citation check is switched off: sentences may not be supported by their sources.</p>
      )}
      {result.ranking_note ? <p>Note: {result.ranking_note}.</p> : null}
    </div>
  );
}

function Answer({
  result,
  onOpen,
}: {
  result: AskResponse;
  onOpen: (chunkId: string, quote?: string) => void;
}) {
  if (result.refused) {
    return (
      <div className="space-y-2" data-testid="refusal">
        <div className="flex items-center gap-2">
          <Badge tone="warn">Refused</Badge>
          <span className="text-sm font-semibold">{refusalLabel(result.refusal_reason)}</span>
          <code className="text-xs text-slate-500">{result.refusal_reason}</code>
        </div>
        <p className="text-sm">{result.answer}</p>
        {result.detail ? <p className="text-xs text-slate-500">{result.detail}</p> : null}
      </div>
    );
  }
  // The service leaves out what its check removed; an unsupported sentence is only shown with the check off.
  const shown = result.sentences.filter((s) => s.supported || !result.citation_check);
  return (
    <div className="space-y-3" data-testid="answer">
      {shown.map((s, i) => (
        <p key={i} className="text-sm leading-relaxed">
          {s.text}{' '}
          {s.markers.map((m) => {
            const chunkId = chunkForMarker(m, result.citations, result.retrieval);
            const quote = result.citations.find((c) => c.chunk_id === chunkId)?.quote;
            return chunkId ? (
              <button
                key={m}
                type="button"
                onClick={() => {
                  onOpen(chunkId, quote);
                }}
                className="mx-0.5 rounded bg-brand-100 px-1.5 py-0.5 text-xs font-medium text-brand-700 hover:bg-brand-600 hover:text-white"
                title={`Open ${chunkId}`}
              >
                {m.slice(1, -1)}
              </button>
            ) : (
              <span key={m} className="text-xs text-slate-500">
                {m}
              </span>
            );
          })}
          {s.supported ? null : <Badge tone="bad">unsupported</Badge>}
        </p>
      ))}
    </div>
  );
}

export function AskPage() {
  const [question, setQuestion] = useState('');
  const [asOf, setAsOf] = useState('');
  const [open, setOpen] = useState<{ chunkId: string; quote?: string | undefined } | null>(null);
  const mutation = useMutation({
    mutationFn: (q: string) => ask(q, asOf),
    onSuccess: () => {
      setOpen(null);
    },
  });

  function submit(e: SyntheticEvent) {
    e.preventDefault();
    const q = question.trim();
    if (q) mutation.mutate(q);
  }

  const result = mutation.data;
  return (
    <div className="grid gap-4 lg:grid-cols-[3fr_2fr]">
      <div className="space-y-4">
        <Card>
          <form onSubmit={submit} className="space-y-3">
            <label className="block text-sm font-medium" htmlFor="question">
              Question
            </label>
            <textarea
              id="question"
              value={question}
              onChange={(e) => {
                setQuestion(e.target.value);
              }}
              rows={3}
              maxLength={2000}
              className="w-full rounded-md border border-slate-300 p-2 text-sm"
              placeholder="Ask about the AML, KYC, complaints, retention, incident or outsourcing policies"
            />
            <div className="flex flex-wrap items-end gap-3">
              <label className="text-sm">
                <span className="block font-medium">As of (optional)</span>
                <input
                  type="date"
                  value={asOf}
                  onChange={(e) => {
                    setAsOf(e.target.value);
                  }}
                  className="rounded-md border border-slate-300 px-2 py-1 text-sm"
                />
              </label>
              <Button type="submit" disabled={mutation.isPending || !question.trim()}>
                {mutation.isPending ? 'Asking...' : 'Ask'}
              </Button>
            </div>
            <div className="flex flex-wrap gap-2 text-xs">
              {EXAMPLES.map((ex) => (
                <button
                  key={ex}
                  type="button"
                  className="rounded-full border border-slate-200 px-2 py-0.5 text-slate-600 hover:bg-slate-100"
                  onClick={() => {
                    setQuestion(ex);
                  }}
                >
                  {ex}
                </button>
              ))}
            </div>
          </form>
        </Card>
        {mutation.isPending ? <Loading label="Retrieving and checking..." /> : null}
        {mutation.isError ? <ErrorLine error={mutation.error} /> : null}
        {result ? (
          <Card title="Answer">
            <Answer
              result={result}
              onOpen={(chunkId, quote) => {
                setOpen({ chunkId, quote });
              }}
            />
            <Notes result={result} />
            <p className="mt-4 flex flex-wrap gap-2 text-xs text-slate-500">
              <span>as of {result.as_of}</span>
              <span>{result.mode}</span>
              <span>
                {result.generator}
                {result.generator_stand_in ? ' (offline stand-in)' : ''}
              </span>
              <span>{ms(result.latency_ms)}</span>
              {result.cached ? <Badge>cached</Badge> : null}
              <span>request {result.request_id}</span>
            </p>
          </Card>
        ) : null}
      </div>
      <div className="space-y-4">
        {open ? (
          <ChunkPanel
            chunkId={open.chunkId}
            quote={open.quote}
            onClose={() => {
              setOpen(null);
            }}
          />
        ) : null}
        {result && result.retrieval.length > 0 ? (
          <Card title="Retrieved sections">
            <ol className="space-y-1 text-xs">
              {result.retrieval.map((h) => (
                <li key={h.chunk_id}>
                  <button
                    type="button"
                    className="text-left hover:underline"
                    onClick={() => {
                      setOpen({ chunkId: h.chunk_id });
                    }}
                  >
                    {h.rank}. {h.doc_id} §{h.section} {h.heading}
                  </button>
                </li>
              ))}
            </ol>
          </Card>
        ) : null}
      </div>
    </div>
  );
}
