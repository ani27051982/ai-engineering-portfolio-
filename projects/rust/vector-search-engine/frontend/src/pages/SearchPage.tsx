// React search playground for nearest neighbour queries with k, ef, metadata
// filters and timings.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery } from '@tanstack/react-query';
import { useState, type SubmitEvent } from 'react';
import { useSearchParams } from 'react-router';

import { describeError } from '../api/client';
import type { SearchQuery } from '../api/types';
import { listCollections, search } from '../api/vse';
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
import { EMPTY_FILTER, parseVector, resolveFilter, type FilterState } from '../lib/filter';
import { formatMicros } from '../lib/format';

export function SearchPage() {
  const [params, setParams] = useSearchParams();
  const collection = params.get('collection') ?? '';
  const cols = useQuery({
    queryKey: ['collections'],
    queryFn: ({ signal }) => listCollections(signal),
  });
  const info = cols.data?.find((c) => c.name === collection);
  const [mode, setMode] = useState<'text' | 'vector'>('text');
  const [query, setQuery] = useState('');
  const [k, setK] = useState(5);
  const [ef, setEf] = useState('');
  const [includeText, setIncludeText] = useState(true);
  const [filter, setFilter] = useState<FilterState>(EMPTY_FILTER);
  const [formError, setFormError] = useState<string | null>(null);
  const run = useMutation({ mutationFn: (q: SearchQuery) => search(collection, q) });
  const textMode = mode === 'text' && (!info || !!info.embedder);

  function onSubmit(e: SubmitEvent) {
    e.preventDefault();
    setFormError(null);
    try {
      const q: SearchQuery = { k, include_text: includeText };
      if (textMode) q.text = query;
      else q.vector = parseVector(query);
      if (ef.trim()) q.ef = Number(ef);
      const f = resolveFilter(filter);
      if (f) q.filter = f;
      run.mutate(q);
    } catch (err) {
      setFormError(err instanceof Error ? err.message : String(err));
    }
  }

  function chooseCollection(name: string) {
    run.reset(); // the results belong to the collection chosen before
    setFormError(null);
    setParams({ collection: name });
  }

  const res = run.data;
  return (
    <>
      <PageHeader
        title="Search playground"
        description="Nearest neighbours from the HNSW index, with the metadata filter applied during the graph walk. Scores are similarities (higher is closer); distance is what the index ranks by."
      />
      <div className="grid gap-6 lg:grid-cols-[22rem_1fr]">
        <Card title="Query">
          <form onSubmit={onSubmit} className="space-y-4" aria-label="Search">
            <Field label="Collection" htmlFor="collection">
              <CollectionPicker value={collection} onChange={chooseCollection} />
            </Field>
            <fieldset>
              <legend className="text-xs font-medium text-slate-700">Query by</legend>
              <div className="mt-1 flex gap-4 text-sm">
                <label className="flex items-center gap-1">
                  <input
                    type="radio"
                    name="mode"
                    checked={textMode}
                    disabled={!!info && !info.embedder}
                    onChange={() => setMode('text')}
                  />
                  Text
                </label>
                <label className="flex items-center gap-1">
                  <input
                    type="radio"
                    name="mode"
                    checked={!textMode}
                    onChange={() => setMode('vector')}
                  />
                  Vector
                </label>
              </div>
            </fieldset>
            <Field
              label={textMode ? 'Query text' : 'Query vector'}
              htmlFor="query"
              hint={
                textMode
                  ? 'Embedded on the server.'
                  : info
                    ? `${info.dimension} numbers, comma or space separated.`
                    : undefined
              }
            >
              <textarea
                id="query"
                rows={3}
                className={`${inputClass} ${textMode ? '' : 'font-mono text-xs'}`}
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                required
              />
            </Field>
            <div className="grid grid-cols-2 gap-3">
              <Field label="k" htmlFor="k">
                <input
                  id="k"
                  type="number"
                  min={1}
                  max={100}
                  className={inputClass}
                  value={k}
                  onChange={(e) => setK(Number(e.target.value))}
                />
              </Field>
              <Field
                label="ef"
                htmlFor="ef"
                hint={info ? `default ${info.hnsw.ef_search}` : undefined}
              >
                <input
                  id="ef"
                  type="number"
                  min={1}
                  className={inputClass}
                  value={ef}
                  onChange={(e) => setEf(e.target.value)}
                />
              </Field>
            </div>
            <FilterEditor value={filter} onChange={setFilter} />
            <label className="flex items-center gap-2 text-sm text-slate-700">
              <input
                type="checkbox"
                checked={includeText}
                onChange={(e) => setIncludeText(e.target.checked)}
              />
              Include chunk text
            </label>
            {formError && <ErrorState message={formError} />}
            <Button type="submit" disabled={!collection || run.isPending} className="w-full">
              {run.isPending ? 'Searching' : 'Search'}
            </Button>
          </form>
        </Card>
        <div className="space-y-4">
          {info && <StandInNotice embedder={info.embedder} />}
          {run.isError && <ErrorState message={describeError(run.error)} />}
          {res && (
            <>
              <section
                aria-label="Search statistics"
                className="flex flex-wrap items-center gap-2 text-xs"
              >
                <Badge tone={res.stats.strategy === 'hnsw' ? 'blue' : 'purple'}>
                  strategy {res.stats.strategy}
                </Badge>
                <Badge>ef {res.stats.ef}</Badge>
                <Badge>{res.stats.distance_computations} distance computations</Badge>
                <Badge>selectivity {res.stats.selectivity.toFixed(2)}</Badge>
                <Badge>index {formatMicros(res.stats.index_micros)}</Badge>
                <Badge>round trip {res.clientMs.toFixed(1)} ms</Badge>
                <Badge tone={res.cached ? 'green' : 'neutral'}>
                  {res.cached ? 'cache hit' : 'cache miss'}
                </Badge>
                <Badge>version {res.version}</Badge>
              </section>
              {res.hits.length === 0 ? (
                <EmptyState title="No hits">
                  Nothing matched the filter, or the collection is empty.
                </EmptyState>
              ) : (
                <ol className="space-y-3">
                  {res.hits.map((h, i) => (
                    <li
                      key={`${h.id}#${h.chunk}`}
                      className="rounded-lg border border-slate-200 bg-white p-4 shadow-xs"
                    >
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <p className="text-sm font-medium text-slate-900">
                          <span className="mr-2 text-slate-400">#{i + 1}</span>
                          {h.title ?? h.id}
                          {h.heading && h.heading !== h.title && (
                            <span className="text-slate-500"> / {h.heading}</span>
                          )}
                        </p>
                        <div className="flex items-center gap-2 text-xs tabular-nums">
                          <span>score {h.score.toFixed(4)}</span>
                          <span className="text-slate-500">distance {h.distance.toFixed(4)}</span>
                        </div>
                      </div>
                      <div className="mt-1 h-1.5 overflow-hidden rounded bg-slate-100" aria-hidden>
                        <div
                          className="h-full bg-brand-600"
                          style={{ width: `${Math.max(0, Math.min(1, h.score)) * 100}%` }}
                        />
                      </div>
                      <p className="mt-1 font-mono text-xs text-slate-500">
                        {h.id} chunk {h.chunk}
                      </p>
                      {h.text && <p className="mt-2 text-sm text-slate-700">{h.text}</p>}
                      {Object.keys(h.metadata).length > 0 && (
                        <div className="mt-2 flex flex-wrap gap-1">
                          {Object.entries(h.metadata).map(([key, v]) => (
                            <Badge key={key}>
                              {key}: {typeof v === 'string' ? v : JSON.stringify(v)}
                            </Badge>
                          ))}
                        </div>
                      )}
                    </li>
                  ))}
                </ol>
              )}
            </>
          )}
          {!res && !run.isError && (
            <EmptyState title="Run a query to see hits">
              Results show score, distance, metadata and timings.
            </EmptyState>
          )}
        </div>
      </div>
    </>
  );
}
