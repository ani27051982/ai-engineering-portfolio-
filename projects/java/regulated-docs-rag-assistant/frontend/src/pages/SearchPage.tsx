/**
 * Search debug screen: one query, the fused (RRF) order next to each chunk's BM25 and dense
 * ranks and scores, so it is visible which ranker put a section where.
 *
 * @author Animesh Kumar Dubey
 */
import { useMutation } from '@tanstack/react-query';
import { useState, type SyntheticEvent } from 'react';

import { search } from '../api/client';
import type { Mode, RankScore } from '../api/types';
import { Badge, Button, Card, ErrorLine, Loading } from '../components/ui';
import { fixed } from '../lib/format';

function Rank({ value, ran, digits }: { value: RankScore | null; ran: boolean; digits: number }) {
  if (!ran) return <span className="text-slate-400">not run</span>;
  if (!value) return <span className="text-slate-400">not in top 50</span>;
  return (
    <span>
      #{value.rank} <span className="text-slate-500">({fixed(value.score, digits)})</span>
    </span>
  );
}

export function SearchPage() {
  const [query, setQuery] = useState('complaint final response deadline');
  const [mode, setMode] = useState<Mode>('hybrid');
  const [k, setK] = useState(10);
  const [asOf, setAsOf] = useState('');
  const mutation = useMutation({
    mutationFn: () => search(query.trim(), mode, k, asOf),
  });

  function submit(e: SyntheticEvent) {
    e.preventDefault();
    if (query.trim()) mutation.mutate();
  }

  const data = mutation.data;
  return (
    <div className="space-y-4">
      <Card>
        <form onSubmit={submit} className="flex flex-wrap items-end gap-3 text-sm">
          <label className="grow">
            <span className="block font-medium">Query</span>
            <input
              value={query}
              onChange={(e) => {
                setQuery(e.target.value);
              }}
              className="w-full rounded-md border border-slate-300 px-2 py-1"
            />
          </label>
          <label>
            <span className="block font-medium">Order by</span>
            <select
              value={mode}
              onChange={(e) => {
                setMode(e.target.value as Mode);
              }}
              className="rounded-md border border-slate-300 px-2 py-1"
            >
              <option value="hybrid">fused (RRF)</option>
              <option value="bm25">BM25 only</option>
              <option value="dense">dense only</option>
            </select>
          </label>
          <label>
            <span className="block font-medium">k</span>
            <input
              type="number"
              min={1}
              max={50}
              value={k}
              onChange={(e) => {
                setK(Number(e.target.value));
              }}
              className="w-16 rounded-md border border-slate-300 px-2 py-1"
            />
          </label>
          <label>
            <span className="block font-medium">As of</span>
            <input
              type="date"
              value={asOf}
              onChange={(e) => {
                setAsOf(e.target.value);
              }}
              className="rounded-md border border-slate-300 px-2 py-1"
            />
          </label>
          <Button type="submit" disabled={mutation.isPending}>
            Search
          </Button>
        </form>
      </Card>
      {mutation.isPending ? <Loading label="Searching..." /> : null}
      {mutation.isError ? <ErrorLine error={mutation.error} /> : null}
      {data ? (
        <Card title={`${data.hits.length} results, ${data.index} index`}>
          <p className="mb-2 text-xs text-slate-500">
            embedder {data.embedder}
            {data.embedder_stand_in ? ' (offline stand-in)' : ''}, as of {data.as_of}
          </p>
          {data.ranking_note ? (
            <p className="mb-2 text-xs text-slate-600">Note: {data.ranking_note}.</p>
          ) : null}
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-200 text-slate-500">
                <tr>
                  <th className="py-1 pr-2">#</th>
                  <th className="pr-2">Section</th>
                  <th className="pr-2">Fused (RRF)</th>
                  <th className="pr-2">BM25</th>
                  <th className="pr-2">Dense</th>
                </tr>
              </thead>
              <tbody>
                {data.hits.map((h) => (
                  <tr key={h.chunk_id} className="border-b border-slate-100 align-top">
                    <td className="py-1 pr-2">{h.rank}</td>
                    <td className="pr-2">
                      <span className="font-medium">
                        {h.doc_id} §{h.section}
                      </span>{' '}
                      {h.heading} <Badge>v{h.version}</Badge>
                      <p className="mt-0.5 line-clamp-2 text-slate-500">{h.text}</p>
                    </td>
                    <td className="pr-2">{data.mode === 'hybrid' ? fixed(h.score, 6) : '-'}</td>
                    <td className="pr-2">
                      <Rank value={h.lexical} ran={data.mode !== 'dense'} digits={3} />
                    </td>
                    <td className="pr-2">
                      <Rank
                        value={h.dense}
                        ran={data.mode !== 'bm25' && !data.ranking_note}
                        digits={3}
                      />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Card>
      ) : null}
    </div>
  );
}
