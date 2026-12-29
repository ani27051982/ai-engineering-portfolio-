// Chat page that streams answers to questions and shows their citations and
// retrieved sources.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useEffect, useReducer, useRef, useState, type SubmitEvent } from 'react';
import { Link } from 'react-router';

import { describeError } from '../api/client';
import { askStream, getReadiness } from '../api/rag';
import type { AskRequest, RetrievalMode } from '../api/types';
import { AnswerText } from '../components/AnswerText';
import { SourceList } from '../components/SourceList';
import { StandInNotice } from '../components/StandInNotice';
import { Badge, Button, EmptyState, ErrorState, inputClass } from '../components/ui';
import { useApiKey } from '../lib/apiKey';
import { chatReducer, citedNumbers, type Turn } from '../lib/chat';
import { formatMicros, totalMicros } from '../lib/format';

const CATEGORIES = ['', 'engineering', 'product', 'policy'];

interface Options {
  k: number;
  mode: RetrievalMode;
  mmr: boolean;
  rewrite: boolean;
  noCache: boolean;
  category: string;
}

const DEFAULT_OPTIONS: Options = {
  k: 5,
  mode: 'hybrid',
  mmr: false,
  rewrite: false,
  noCache: false,
  category: '',
};

function toRequest(question: string, o: Options): AskRequest {
  const req: AskRequest = {
    question,
    k: o.k,
    mode: o.mode,
    mmr: o.mmr,
    rewrite: o.rewrite,
    no_cache: o.noCache,
  };
  if (o.category) req.filter = { metadata: { category: o.category } };
  return req;
}

let nextId = 0;

export function ChatPage() {
  const apiKey = useApiKey();
  const [turns, dispatch] = useReducer(chatReducer, []);
  const [question, setQuestion] = useState('');
  const [options, setOptions] = useState<Options>(DEFAULT_OPTIONS);
  const [selected, setSelected] = useState<{ turn: string; n: number } | null>(null);
  const abortRef = useRef<AbortController | null>(null);
  const bottomRef = useRef<HTMLDivElement | null>(null);
  const ready = useQuery({ queryKey: ['readyz'], queryFn: ({ signal }) => getReadiness(signal) });

  const streaming = turns.some((t) => t.status === 'streaming');
  const current = turns.at(-1);
  const focusTurn = turns.find((t) => t.id === selected?.turn) ?? current;

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ block: 'end' });
  }, [turns.length, current?.answer]);

  useEffect(() => () => abortRef.current?.abort(), []);

  async function ask(text: string) {
    const q = text.trim();
    if (!q || streaming) return;
    const id = `t${++nextId}`;
    const controller = new AbortController();
    abortRef.current = controller;
    dispatch({ type: 'start', id, request: toRequest(q, options), at: performance.now() });
    setQuestion('');
    setSelected(null);
    try {
      await askStream(
        toRequest(q, options),
        (event) => {
          dispatch({ type: 'event', id, event, at: performance.now() });
        },
        controller.signal,
      );
    } catch (err) {
      if (controller.signal.aborted) dispatch({ type: 'cancel', id, at: performance.now() });
      else dispatch({ type: 'fail', id, error: describeError(err), at: performance.now() });
      return;
    }
    // Ignored for a finished turn. A stream that ends without "done" lost its connection
    // or its API pod; it must neither spin forever nor look as if the user had stopped it.
    if (controller.signal.aborted) dispatch({ type: 'cancel', id, at: performance.now() });
    else
      dispatch({
        type: 'fail',
        id,
        error: 'The connection was lost before the answer was complete.',
        at: performance.now(),
      });
  }

  function onSubmit(e: SubmitEvent) {
    e.preventDefault();
    void ask(question);
  }

  return (
    <div className="grid gap-6 lg:grid-cols-[minmax(0,1fr)_24rem]">
      <div className="flex min-h-[calc(100vh-6rem)] flex-col">
        <div className="mb-4 flex items-center justify-between gap-4">
          <div>
            <h1 className="text-xl font-semibold tracking-tight text-slate-900">Chat</h1>
            <p className="text-sm text-slate-600">
              Answers stream token by token; every sentence cites a retrieved source or is held
              back.
            </p>
          </div>
          {turns.length > 0 && (
            <Button
              variant="ghost"
              onClick={() => dispatch({ type: 'clear' })}
              disabled={streaming}
            >
              New conversation
            </Button>
          )}
        </div>

        {ready.data && (
          <div className="mb-4">
            <StandInNotice
              generator={ready.data.info.generator}
              embedder={ready.data.info.embedder}
            />
          </div>
        )}
        {!apiKey && (
          <div className="mb-4">
            <ErrorState message="No API key is set, so the API will refuse questions." />
            <p className="mt-2 text-sm">
              <Link to="/settings" className="font-medium text-brand-700 hover:underline">
                Set an API key
              </Link>
            </p>
          </div>
        )}

        <div className="flex-1 space-y-6" aria-live="polite">
          {turns.length === 0 && (
            <EmptyState title="Ask anything about the knowledge base">
              For example: &ldquo;How many approvals does a tier 1 change need?&rdquo;
            </EmptyState>
          )}
          {turns.map((t) => (
            <TurnView
              key={t.id}
              turn={t}
              active={selected?.turn === t.id ? selected.n : undefined}
              onCite={(n) => setSelected({ turn: t.id, n })}
            />
          ))}
          <div ref={bottomRef} />
        </div>

        <form
          onSubmit={onSubmit}
          className="sticky bottom-0 mt-6 rounded-lg border border-slate-200 bg-white p-3 shadow-sm"
        >
          <label htmlFor="question" className="sr-only">
            Question
          </label>
          <div className="flex gap-2">
            <textarea
              id="question"
              rows={2}
              className={`${inputClass} resize-none`}
              placeholder="Ask a question"
              value={question}
              onChange={(e) => setQuestion(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === 'Enter' && !e.shiftKey) {
                  e.preventDefault();
                  void ask(question);
                }
              }}
              maxLength={1000}
            />
            {streaming ? (
              <Button variant="secondary" onClick={() => abortRef.current?.abort()}>
                Stop
              </Button>
            ) : (
              <Button type="submit" disabled={!question.trim()}>
                Ask
              </Button>
            )}
          </div>
          <OptionsBar options={options} onChange={setOptions} />
        </form>
      </div>

      <aside
        aria-label="Sources"
        className="lg:sticky lg:top-6 lg:max-h-[calc(100vh-3rem)] lg:overflow-y-auto"
      >
        <h2 className="mb-3 text-sm font-semibold text-slate-900">Sources</h2>
        {!focusTurn?.retrieval ? (
          <EmptyState title="No sources yet">
            Retrieved chunks appear here as soon as retrieval finishes.
          </EmptyState>
        ) : (focusTurn.retrieval.sources ?? []).length === 0 ? (
          <EmptyState title="Nothing retrieved" />
        ) : (
          <SourceList
            sources={focusTurn.retrieval.sources ?? []}
            cited={citedNumbers(focusTurn)}
            active={selected?.turn === focusTurn.id ? selected.n : undefined}
            onSelect={(n) => setSelected({ turn: focusTurn.id, n })}
          />
        )}
      </aside>
    </div>
  );
}

function OptionsBar({ options, onChange }: { options: Options; onChange: (o: Options) => void }) {
  const set = <K extends keyof Options>(k: K, v: Options[K]) => onChange({ ...options, [k]: v });
  return (
    <div className="mt-3 flex flex-wrap items-center gap-x-5 gap-y-2 text-xs text-slate-600">
      <label className="flex items-center gap-1.5">
        Retrieval
        <select
          aria-label="Retrieval mode"
          className="rounded border-slate-300 py-0.5 text-xs ring-1 ring-slate-300"
          value={options.mode}
          onChange={(e) => set('mode', e.target.value as RetrievalMode)}
        >
          <option value="hybrid">hybrid (RRF)</option>
          <option value="keyword">keyword</option>
          <option value="vector">vector</option>
        </select>
      </label>
      <label className="flex items-center gap-1.5">
        k
        <input
          aria-label="Number of sources"
          type="number"
          min={1}
          max={50}
          className="w-14 rounded py-0.5 text-xs ring-1 ring-slate-300"
          value={options.k}
          onChange={(e) => set('k', Math.min(50, Math.max(1, Number(e.target.value) || 1)))}
        />
      </label>
      <label className="flex items-center gap-1.5">
        Category
        <select
          aria-label="Category filter"
          className="rounded py-0.5 text-xs ring-1 ring-slate-300"
          value={options.category}
          onChange={(e) => set('category', e.target.value)}
        >
          {CATEGORIES.map((c) => (
            <option key={c} value={c}>
              {c || 'any'}
            </option>
          ))}
        </select>
      </label>
      <label className="flex items-center gap-1.5">
        <input
          type="checkbox"
          checked={options.mmr}
          onChange={(e) => set('mmr', e.target.checked)}
        />
        MMR diversity
      </label>
      <label className="flex items-center gap-1.5">
        <input
          type="checkbox"
          checked={options.rewrite}
          onChange={(e) => set('rewrite', e.target.checked)}
        />
        Query rewrite
      </label>
      <label className="flex items-center gap-1.5">
        <input
          type="checkbox"
          checked={options.noCache}
          onChange={(e) => set('noCache', e.target.checked)}
        />
        Skip cache
      </label>
    </div>
  );
}

function TurnView({
  turn,
  active,
  onCite,
}: {
  turn: Turn;
  active: number | undefined;
  onCite: (n: number) => void;
}) {
  const r = turn.retrieval;
  const d = turn.done;
  const dropped = turn.citations?.dropped_sentences ?? [];
  // MIN_SUPPORT is a setting of the server, so its decision counts and not a number here.
  const lowSupport = d?.refused && d.reason?.startsWith('support');
  return (
    <article className="space-y-3">
      <div className="flex justify-end">
        <p className="max-w-[85%] rounded-lg bg-brand-600 px-4 py-2 text-sm text-white">
          {turn.request.question}
        </p>
      </div>
      <div className="rounded-lg border border-slate-200 bg-white p-4 shadow-xs">
        <div className="mb-2 flex flex-wrap items-center gap-2">
          {turn.status === 'streaming' && (
            <Badge tone="blue">{r ? 'streaming' : 'retrieving'}</Badge>
          )}
          {d?.cached && (
            <Badge
              tone="purple"
              title={`semantic cache, similarity ${(d.cache_similarity ?? 1).toFixed(3)}`}
            >
              cache hit
            </Badge>
          )}
          {d && !d.cached && <Badge>cache miss</Badge>}
          {d?.refused && (
            <Badge tone="amber" title={d.reason}>
              refused
            </Badge>
          )}
          {r && (
            <Badge
              tone={lowSupport ? 'amber' : 'green'}
              title="idf-weighted share of the question's terms found in a retrieved chunk"
            >
              support {r.support.toFixed(2)}
            </Badge>
          )}
          {dropped.length > 0 && (
            <Badge
              tone="red"
              title={dropped.map((s) => `${s.issue ?? 'dropped'}: ${s.text}`).join('\n')}
            >
              {dropped.length} sentence{dropped.length > 1 ? 's' : ''} held back
            </Badge>
          )}
          {turn.status === 'cancelled' && <Badge>stopped</Badge>}
        </div>

        {turn.status === 'error' && (
          <ErrorState message={turn.error ?? 'The answer could not be completed.'} />
        )}
        {turn.answer ? (
          <AnswerText text={turn.answer} onCite={onCite} activeSource={active} />
        ) : turn.status === 'error' ? null : turn.status === 'streaming' ? (
          <p className="text-sm text-slate-500">{r ? 'Generating...' : 'Retrieving sources...'}</p>
        ) : (
          <p className="text-sm text-slate-500">No answer.</p>
        )}

        {d?.reason && (
          <p className="mt-2 text-xs text-amber-800">
            {d.refused ? 'Reason' : 'Incomplete answer'}: {d.reason}
          </p>
        )}

        {(d ?? turn.totalMs !== undefined) && (
          <p className="mt-3 border-t border-slate-100 pt-2 text-xs text-slate-500">
            {[
              d?.generator,
              r && `${r.mode} retrieval`,
              r && r.retrieval_query !== r.question && `rewritten to "${r.retrieval_query}"`,
              turn.firstTokenMs !== undefined && `first token ${turn.firstTokenMs.toFixed(0)} ms`,
              turn.totalMs !== undefined && `total ${turn.totalMs.toFixed(0)} ms`,
              d?.timings_us && `server ${formatMicros(totalMicros(d.timings_us))}`,
              d?.usage &&
                `${d.usage.input_tokens} in / ${d.usage.output_tokens} out tokens${d.usage.estimated ? ' (estimated)' : ''}`,
              r && `corpus revision ${r.revision}`,
            ]
              .filter(Boolean)
              .join(' · ')}
          </p>
        )}
      </div>
    </article>
  );
}
