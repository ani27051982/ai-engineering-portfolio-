// React RAG page that streams a cited answer from one collection and shows
// support and retrieved chunks.
//
// Author: Animesh Kumar Dubey

import { useRef, useState, type SubmitEvent } from 'react';
import { useSearchParams } from 'react-router';

import { describeError } from '../api/client';
import type { AskRequest, AskResponse, RetrievalEvent, SentenceEvent } from '../api/types';
import { askStream } from '../api/vse';
import { CollectionPicker } from '../components/CollectionPicker';
import { FilterEditor } from '../components/FilterEditor';
import { StandInNotice } from '../components/StandInNotice';
import {
  Badge,
  Button,
  Card,
  EmptyState,
  ErrorState,
  Field,
  inputClass,
  PageHeader,
} from '../components/ui';
import { EMPTY_FILTER, resolveFilter, type FilterState } from '../lib/filter';

interface Run {
  retrieval?: RetrievalEvent;
  sentences: SentenceEvent[];
  done?: AskResponse;
  error?: string;
  streaming: boolean;
}

export function AskPage() {
  const [params, setParams] = useSearchParams();
  const collection = params.get('collection') ?? '';
  const [question, setQuestion] = useState('');
  const [k, setK] = useState(5);
  const [minSupport, setMinSupport] = useState('');
  const [filter, setFilter] = useState<FilterState>(EMPTY_FILTER);
  const [run, setRun] = useState<Run | null>(null);
  const abort = useRef<AbortController | null>(null);

  async function ask(req: AskRequest) {
    const ctrl = new AbortController();
    abort.current = ctrl;
    // Changes the shown run, unless another question or collection has replaced it.
    const update = (change: (r: Run) => Run) => {
      if (abort.current === ctrl) setRun((r) => r && change(r));
    };
    setRun({ sentences: [], streaming: true });
    try {
      await askStream(
        collection,
        req,
        (ev) => {
          update((r) => {
            switch (ev.type) {
              case 'retrieval':
                return { ...r, retrieval: ev.data };
              case 'sentence':
                return { ...r, sentences: [...r.sentences, ev.data] };
              case 'done':
                return { ...r, done: ev.data };
              case 'error':
                return {
                  ...r,
                  error: typeof ev.data === 'string' ? ev.data : describeError(ev.data),
                };
            }
          });
        },
        ctrl.signal,
      );
      update((r) => ({
        ...r,
        streaming: false,
        error:
          r.error ?? (r.done ? undefined : 'The connection ended before the answer was complete.'),
      }));
    } catch (err) {
      const stopped = ctrl.signal.aborted;
      update((r) => ({ ...r, streaming: false, error: stopped ? 'Stopped.' : describeError(err) }));
    }
  }

  function chooseCollection(name: string) {
    abort.current?.abort();
    abort.current = null;
    setRun(null); // it belongs to the collection chosen before
    setParams({ collection: name });
  }

  function onSubmit(e: SubmitEvent) {
    e.preventDefault();
    try {
      const req: AskRequest = { question, k };
      if (minSupport.trim()) req.min_support = Number(minSupport);
      const f = resolveFilter(filter);
      if (f) req.filter = f;
      void ask(req);
    } catch (err) {
      setRun({
        sentences: [],
        streaming: false,
        error: err instanceof Error ? err.message : String(err),
      });
    }
  }

  const sources = run?.done?.sources ?? run?.retrieval?.sources ?? [];
  const support = run?.done?.support ?? run?.retrieval?.support;
  const min = run?.done?.min_support ?? run?.retrieval?.min_support;
  const cited = new Set(
    run?.done?.citations.map((c) => c.n) ?? run?.sentences.flatMap((s) => s.citations) ?? [],
  );

  return (
    <>
      <PageHeader
        title="Ask (RAG)"
        description="Retrieval from one collection, then an answer whose every sentence must cite a retrieved chunk. Sentences stream as they pass the citation check; the question is refused when support is below the threshold."
      />
      <div className="grid gap-6 lg:grid-cols-[22rem_1fr]">
        <Card title="Question">
          <form onSubmit={onSubmit} className="space-y-4" aria-label="Ask">
            <Field label="Collection" htmlFor="collection" hint="Text collections only.">
              <CollectionPicker value={collection} onChange={chooseCollection} textOnly />
            </Field>
            <Field label="Question" htmlFor="question">
              <textarea
                id="question"
                rows={3}
                className={inputClass}
                value={question}
                onChange={(e) => setQuestion(e.target.value)}
                required
              />
            </Field>
            <div className="grid grid-cols-2 gap-3">
              <Field label="k" htmlFor="ask-k">
                <input
                  id="ask-k"
                  type="number"
                  min={1}
                  max={20}
                  className={inputClass}
                  value={k}
                  onChange={(e) => setK(Number(e.target.value))}
                />
              </Field>
              <Field
                label="Min support"
                htmlFor="min-support"
                hint="0 to 1; server default if empty"
              >
                <input
                  id="min-support"
                  type="number"
                  step="0.05"
                  min={0}
                  max={1}
                  className={inputClass}
                  value={minSupport}
                  onChange={(e) => setMinSupport(e.target.value)}
                />
              </Field>
            </div>
            <FilterEditor value={filter} onChange={setFilter} />
            <div className="flex gap-2">
              <Button type="submit" disabled={!collection || !!run?.streaming} className="flex-1">
                {run?.streaming ? 'Answering' : 'Ask'}
              </Button>
              {run?.streaming && (
                <Button variant="secondary" onClick={() => abort.current?.abort()}>
                  Stop
                </Button>
              )}
            </div>
          </form>
        </Card>
        <div className="space-y-4">
          {run?.done && <StandInNotice generator={run.done.generator} />}
          {!run && (
            <EmptyState title="Ask a question about a collection">
              The answer, its citations and the retrieved chunks show here.
            </EmptyState>
          )}
          {run && (
            <article
              aria-label="Answer"
              aria-busy={run.streaming}
              className="rounded-lg border border-slate-200 bg-white p-4 shadow-xs"
            >
              <div className="mb-3 flex flex-wrap items-center gap-2 text-xs">
                {support !== undefined && min !== undefined && (
                  <Badge
                    tone={support >= min ? 'green' : 'amber'}
                    title="Share of the question's terms found in the retrieved chunks"
                  >
                    support {support.toFixed(2)} / min {min.toFixed(2)}
                  </Badge>
                )}
                {run.done?.refused && <Badge tone="red">refused</Badge>}
                {run.done && (
                  <Badge tone={run.done.cached ? 'green' : 'neutral'}>
                    {run.done.cached ? 'cache hit' : 'cache miss'}
                  </Badge>
                )}
                {run.done && run.done.dropped_sentences > 0 && (
                  <Badge tone="amber">{run.done.dropped_sentences} uncited sentences dropped</Badge>
                )}
                {run.done && <Badge>generator {run.done.generator}</Badge>}
                {run.streaming && <Badge tone="blue">streaming</Badge>}
              </div>
              {run.done?.refused ? (
                <div>
                  <p className="text-sm text-slate-800">{run.done.answer}</p>
                  {run.done.reason && (
                    <p className="mt-1 text-xs text-slate-500">Reason: {run.done.reason}</p>
                  )}
                </div>
              ) : (
                <div className="space-y-1 text-sm leading-relaxed text-slate-800">
                  {run.sentences.map((s, i) => (
                    <p key={i}>{s.text}</p>
                  ))}
                  {run.streaming && run.sentences.length === 0 && (
                    <p className="text-slate-400">Retrieving</p>
                  )}
                </div>
              )}
              {run.error && (
                <div className="mt-3">
                  <ErrorState message={run.error} />
                </div>
              )}
            </article>
          )}
          {sources.length > 0 && (
            <Card title="Retrieved chunks">
              <ol className="space-y-3">
                {sources.map((s) => (
                  <li
                    key={s.n}
                    id={`source-${s.n}`}
                    className={`border-l-2 pl-3 ${cited.has(s.n) ? 'border-brand-600' : 'border-slate-200'}`}
                  >
                    <div className="flex flex-wrap items-center gap-2">
                      <span className="font-mono text-xs text-slate-500">[{s.n}]</span>
                      <span className="text-sm font-medium text-slate-900">{s.title ?? s.id}</span>
                      {s.heading && s.heading !== s.title && (
                        <span className="text-xs text-slate-500">{s.heading}</span>
                      )}
                      {cited.has(s.n) && <Badge tone="blue">cited</Badge>}
                      <span className="ml-auto text-xs tabular-nums text-slate-500">
                        score {s.score.toFixed(3)}
                      </span>
                    </div>
                    <p className="mt-1 text-sm text-slate-700">{s.text}</p>
                  </li>
                ))}
              </ol>
            </Card>
          )}
        </div>
      </div>
    </>
  );
}
