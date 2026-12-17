// Retrieval page that runs a search with k, MMR and category options and lists
// ranked chunks.
//
// Author: Animesh Kumar Dubey

import { useMutation } from '@tanstack/react-query';
import { useState, type SubmitEvent } from 'react';

import { describeError } from '../api/client';
import { search } from '../api/rag';
import type { RetrievalMode, SearchRequest } from '../api/types';
import { SourceList } from '../components/SourceList';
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
import { formatMicros } from '../lib/format';

export function SearchPage() {
  const [query, setQuery] = useState('');
  const [mode, setMode] = useState<RetrievalMode>('hybrid');
  const [k, setK] = useState(8);
  const [mmr, setMmr] = useState(false);
  const [category, setCategory] = useState('');
  const run = useMutation({ mutationFn: (req: SearchRequest) => search(req) });

  function onSubmit(e: SubmitEvent) {
    e.preventDefault();
    const req: SearchRequest = { query: query.trim(), k, mode, mmr };
    if (category) req.filter = { metadata: { category } };
    run.mutate(req);
  }

  return (
    <>
      <PageHeader
        title="Retrieval"
        description="Search without generating an answer: compare keyword, vector and hybrid (weighted Reciprocal Rank Fusion) rankings and see each retriever's rank and score."
      />
      <div className="grid gap-6 lg:grid-cols-[20rem_minmax(0,1fr)]">
        <Card title="Query">
          <form onSubmit={onSubmit} className="space-y-4">
            <Field label="Query" htmlFor="q">
              <input
                id="q"
                className={inputClass}
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                required
              />
            </Field>
            <Field label="Mode" htmlFor="mode">
              <select
                id="mode"
                className={inputClass}
                value={mode}
                onChange={(e) => setMode(e.target.value as RetrievalMode)}
              >
                <option value="hybrid">hybrid</option>
                <option value="keyword">keyword</option>
                <option value="vector">vector</option>
              </select>
            </Field>
            <Field label="Results (k)" htmlFor="k">
              <input
                id="k"
                type="number"
                min={1}
                max={50}
                className={inputClass}
                value={k}
                onChange={(e) => setK(Math.min(50, Math.max(1, Number(e.target.value) || 1)))}
              />
            </Field>
            <Field label="Category filter" htmlFor="category">
              <select
                id="category"
                className={inputClass}
                value={category}
                onChange={(e) => setCategory(e.target.value)}
              >
                <option value="">any</option>
                <option value="engineering">engineering</option>
                <option value="product">product</option>
                <option value="policy">policy</option>
              </select>
            </Field>
            <label className="flex items-center gap-2 text-sm text-slate-700">
              <input type="checkbox" checked={mmr} onChange={(e) => setMmr(e.target.checked)} />
              Diversify with MMR
            </label>
            <Button type="submit" disabled={!query.trim() || run.isPending} className="w-full">
              {run.isPending ? 'Searching...' : 'Search'}
            </Button>
          </form>
        </Card>
        <div className="space-y-4">
          {run.isError && <ErrorState message={describeError(run.error)} />}
          {run.data ? (
            <>
              <div className="flex flex-wrap items-center gap-2 text-sm text-slate-600">
                <Badge tone="blue">{run.data.mode}</Badge>
                {run.data.mmr && <Badge tone="purple">MMR</Badge>}
                <span>{run.data.results.length} results</span>
                <span>· corpus revision {run.data.revision}</span>
                {Object.entries(run.data.timings_us).map(([name, us]) => (
                  <span key={name}>
                    · {name} {formatMicros(us)}
                  </span>
                ))}
              </div>
              {run.data.results.length === 0 ? (
                <EmptyState title="No results" />
              ) : (
                <SourceList sources={run.data.results} />
              )}
            </>
          ) : (
            !run.isError && <EmptyState title="Run a query to see ranked chunks" />
          )}
        </div>
      </div>
    </>
  );
}
