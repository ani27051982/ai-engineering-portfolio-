// React semantic search page with query, kind, category, sentiment, date range
// and result count filters.
//
// Author: Animesh Kumar Dubey

import { useMutation } from '@tanstack/react-query';
import { useState, type SyntheticEvent } from 'react';

import { describeError } from '../api/client';
import { api } from '../api/embedpipe';
import { CATEGORIES, SENTIMENTS, type Kind, type SearchRequest } from '../api/types';
import { HitList } from '../components/HitList';
import {
  Button,
  Card,
  EmptyState,
  ErrorState,
  Field,
  inputClass,
  PageHeader,
  Spinner,
} from '../components/ui';
import { dateToRFC3339 } from '../lib/format';

export function SearchPage() {
  const [query, setQuery] = useState('');
  const [kind, setKind] = useState<Kind | ''>('');
  const [category, setCategory] = useState('');
  const [sentiment, setSentiment] = useState('');
  const [from, setFrom] = useState('');
  const [to, setTo] = useState('');
  const [k, setK] = useState(10);

  const m = useMutation({ mutationFn: (req: SearchRequest) => api.search(req) });

  function submit(e: SyntheticEvent) {
    e.preventDefault();
    if (!query.trim()) return;
    const filter: SearchRequest['filter'] = {};
    if (kind) filter.kinds = [kind];
    if (category) filter.category = category;
    if (sentiment) filter.sentiment = sentiment;
    const f = dateToRFC3339(from);
    const t = dateToRFC3339(to);
    if (f) filter.from = f;
    if (t) filter.to = t;
    m.mutate({ query: query.trim(), filter, k });
  }

  return (
    <>
      <PageHeader
        title="Semantic search"
        description="Searches the chunk vectors (HNSW in pgvector, exact in memory) and returns each ticket or article once, with its best chunk. PII in the query is redacted before it is embedded."
      />
      <Card>
        <form onSubmit={submit} className="grid gap-4 md:grid-cols-6" aria-label="Search">
          <div className="md:col-span-6">
            <Field label="Query" htmlFor="q">
              <input
                id="q"
                className={inputClass}
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder="charged twice for the same invoice"
                maxLength={2000}
              />
            </Field>
          </div>
          <Field label="Kind" htmlFor="kind">
            <select
              id="kind"
              className={inputClass}
              value={kind}
              onChange={(e) => setKind(e.target.value as Kind | '')}
            >
              <option value="">tickets and articles</option>
              <option value="ticket">tickets</option>
              <option value="article">articles</option>
            </select>
          </Field>
          <Field label="Category" htmlFor="category">
            <select
              id="category"
              className={inputClass}
              value={category}
              onChange={(e) => setCategory(e.target.value)}
            >
              <option value="">any</option>
              {CATEGORIES.map((c) => (
                <option key={c} value={c}>
                  {c}
                </option>
              ))}
            </select>
          </Field>
          <Field label="Sentiment" htmlFor="sentiment">
            <select
              id="sentiment"
              className={inputClass}
              value={sentiment}
              onChange={(e) => setSentiment(e.target.value)}
            >
              <option value="">any</option>
              {SENTIMENTS.map((s) => (
                <option key={s} value={s}>
                  {s}
                </option>
              ))}
            </select>
          </Field>
          <Field label="Updated from" htmlFor="from">
            <input
              id="from"
              type="date"
              className={inputClass}
              value={from}
              onChange={(e) => setFrom(e.target.value)}
            />
          </Field>
          <Field label="Updated before" htmlFor="to">
            <input
              id="to"
              type="date"
              className={inputClass}
              value={to}
              onChange={(e) => setTo(e.target.value)}
            />
          </Field>
          <Field label="Results" htmlFor="k">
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
          <div className="md:col-span-6">
            <Button type="submit" disabled={!query.trim() || m.isPending}>
              Search
            </Button>
          </div>
        </form>
      </Card>

      <div className="mt-6">
        {m.isPending && <Spinner label="Searching" />}
        {m.isError && <ErrorState message={describeError(m.error)} />}
        {m.data &&
          (m.data.hits.length === 0 ? (
            <EmptyState title="No results.">Loosen the filters or try other words.</EmptyState>
          ) : (
            <Card
              title={`${m.data.hits.length} result${m.data.hits.length === 1 ? '' : 's'}`}
              actions={
                <span className="text-xs text-slate-500">
                  {m.data.embedder}, {m.data.took_ms.toFixed(1)} ms
                </span>
              }
            >
              <HitList hits={m.data.hits} />
            </Card>
          ))}
      </div>
    </>
  );
}
