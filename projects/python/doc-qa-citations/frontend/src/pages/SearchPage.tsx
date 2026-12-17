// Search page that runs a passage search with a chosen mode and k and lists
// ranked passages.
//
// Author: Animesh Kumar Dubey

import { useMutation } from '@tanstack/react-query';
import { type SyntheticEvent, useState } from 'react';

import { search } from '../api/client';
import type { Mode } from '../api/types';
import { ModeSelect } from '../components/ModeSelect';
import { Badge, Card, ErrorPanel, Field, Spinner, buttonClass, inputClass } from '../components/ui';

export function SearchPage() {
  const [query, setQuery] = useState('');
  const [mode, setMode] = useState<Mode>('hybrid');
  const [k, setK] = useState(5);
  const mutation = useMutation({
    mutationFn: (p: { query: string; mode: Mode; k: number }) => search(p.query, p.mode, p.k),
  });

  const submit = (e: SyntheticEvent) => {
    e.preventDefault();
    if (query.trim()) mutation.mutate({ query: query.trim(), mode, k });
  };

  return (
    <div className="space-y-6">
      <Card title="Search passages">
        <p className="mb-4 text-sm text-slate-600">
          Retrieval only, no answer: the passages each mode ranks highest, with their scores. Use it
          to compare keyword, vector and hybrid ranking on the same query.
        </p>
        <form onSubmit={submit} className="grid gap-4 md:grid-cols-[3fr_2fr_1fr_auto] md:items-end">
          <Field label="Query">
            <input
              className={inputClass}
              value={query}
              onChange={(e) => setQuery(e.target.value)}
            />
          </Field>
          <Field label="Mode">
            <ModeSelect
              id="search-mode"
              value={mode}
              onChange={(m) => setMode(m || 'hybrid')}
              allowDefault={false}
            />
          </Field>
          <Field label="Results">
            <input
              className={inputClass}
              type="number"
              min={1}
              max={50}
              value={k}
              onChange={(e) => setK(Math.min(50, Math.max(1, Number(e.target.value) || 1)))}
            />
          </Field>
          <button
            type="submit"
            className={`${buttonClass} md:mb-0.5`}
            disabled={!query.trim() || mutation.isPending}
          >
            Search
          </button>
        </form>
      </Card>
      {mutation.isPending && <Spinner label="Searching" />}
      {mutation.isError && <ErrorPanel error={mutation.error} />}
      {mutation.isSuccess && (
        <Card
          title={`${mutation.data.results.length} passage(s) for "${mutation.data.query}" (${mutation.data.mode})`}
        >
          {mutation.data.results.length === 0 ? (
            <p className="text-sm text-slate-500">Nothing matched.</p>
          ) : (
            <ol className="space-y-3">
              {mutation.data.results.map((r, i) => (
                <li key={r.chunk_id} className="rounded-lg border border-slate-200 p-3">
                  <div className="flex flex-wrap items-center gap-2 text-sm">
                    <span className="font-mono text-xs text-slate-400">#{i + 1}</span>
                    <span className="font-semibold">{r.title}</span>
                    <Badge>page {r.page}</Badge>
                    <Badge tone="blue">score {r.score.toFixed(4)}</Badge>
                    {r.bm25 && <Badge>bm25 #{r.bm25.rank}</Badge>}
                    {r.fts && <Badge>fts #{r.fts.rank}</Badge>}
                    {r.vector && <Badge>vector #{r.vector.rank}</Badge>}
                  </div>
                  <p className="mt-2 whitespace-pre-line text-sm text-slate-700">{r.text}</p>
                </li>
              ))}
            </ol>
          )}
        </Card>
      )}
    </div>
  );
}
