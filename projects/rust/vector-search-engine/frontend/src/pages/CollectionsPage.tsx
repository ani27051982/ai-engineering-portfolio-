// React page that lists HNSW collections and has a form to create one with its
// own parameters.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useState, type SubmitEvent } from 'react';
import { Link, useNavigate } from 'react-router';

import { describeError } from '../api/client';
import type { CreateCollection, Metric } from '../api/types';
import { createCollection, listCollections } from '../api/vse';
import {
  Badge,
  Button,
  Card,
  EmptyState,
  ErrorState,
  Field,
  inputClass,
  PageHeader,
  Spinner,
} from '../components/ui';
import { formatBytes, NAME_PATTERN, tombstoneRatio } from '../lib/format';

function CreateForm() {
  const navigate = useNavigate();
  const qc = useQueryClient();
  const [name, setName] = useState('');
  const [kind, setKind] = useState<'text' | 'vector'>('text');
  const [dimension, setDimension] = useState('');
  const [metric, setMetric] = useState<Metric>('cosine');
  const [m, setM] = useState('');
  const [efc, setEfc] = useState('');
  const [efs, setEfs] = useState('');
  const create = useMutation({
    mutationFn: createCollection,
    onSuccess: async (info) => {
      await qc.invalidateQueries({ queryKey: ['collections'] });
      void navigate(`/collections/${encodeURIComponent(info.name)}`);
    },
  });
  const nameOk = NAME_PATTERN.test(name);
  const optional = (v: string) => (v.trim() ? Number(v) : undefined);

  const submit = (e: SubmitEvent) => {
    e.preventDefault();
    const req: CreateCollection = { name, metric };
    if (kind === 'vector') req.dimension = Number(dimension);
    const params = { m: optional(m), ef_construction: optional(efc), ef_search: optional(efs) };
    for (const [k, v] of Object.entries(params))
      if (v !== undefined) Object.assign(req, { [k]: v });
    create.mutate(req);
  };

  return (
    <form onSubmit={submit} className="space-y-4" aria-label="Create collection">
      <Field
        label="Name"
        htmlFor="name"
        hint="1 to 63 of a-z, 0-9, _ and -, starting with a letter or digit."
      >
        <input
          id="name"
          className={inputClass}
          value={name}
          onChange={(e) => setName(e.target.value)}
          required
        />
      </Field>
      <fieldset>
        <legend className="text-xs font-medium text-slate-700">Content</legend>
        <div className="mt-1 flex gap-4 text-sm">
          <label className="flex items-center gap-1">
            <input
              type="radio"
              name="kind"
              checked={kind === 'text'}
              onChange={() => setKind('text')}
            />
            Text (server embeds)
          </label>
          <label className="flex items-center gap-1">
            <input
              type="radio"
              name="kind"
              checked={kind === 'vector'}
              onChange={() => setKind('vector')}
            />
            Raw vectors
          </label>
        </div>
      </fieldset>
      <div className="grid grid-cols-2 gap-3">
        {kind === 'vector' && (
          <Field label="Dimension" htmlFor="dimension">
            <input
              id="dimension"
              type="number"
              min={1}
              className={inputClass}
              value={dimension}
              onChange={(e) => setDimension(e.target.value)}
              required
            />
          </Field>
        )}
        <Field label="Metric" htmlFor="metric">
          <select
            id="metric"
            className={inputClass}
            value={metric}
            onChange={(e) => setMetric(e.target.value as Metric)}
          >
            <option value="cosine">cosine</option>
            <option value="dot">dot</option>
            <option value="l2">l2</option>
          </select>
        </Field>
      </div>
      <details className="text-sm">
        <summary className="cursor-pointer text-xs font-medium text-slate-700">
          HNSW parameters (server defaults if empty)
        </summary>
        <div className="mt-2 grid grid-cols-3 gap-3">
          <Field label="M" htmlFor="m">
            <input
              id="m"
              type="number"
              min={2}
              className={inputClass}
              value={m}
              onChange={(e) => setM(e.target.value)}
            />
          </Field>
          <Field label="ef_construction" htmlFor="efc">
            <input
              id="efc"
              type="number"
              min={1}
              className={inputClass}
              value={efc}
              onChange={(e) => setEfc(e.target.value)}
            />
          </Field>
          <Field label="ef_search" htmlFor="efs">
            <input
              id="efs"
              type="number"
              min={1}
              className={inputClass}
              value={efs}
              onChange={(e) => setEfs(e.target.value)}
            />
          </Field>
        </div>
      </details>
      {create.isError && <ErrorState message={describeError(create.error)} />}
      <Button type="submit" disabled={!nameOk || create.isPending}>
        {create.isPending ? 'Creating' : 'Create collection'}
      </Button>
    </form>
  );
}

export function CollectionsPage() {
  const cols = useQuery({
    queryKey: ['collections'],
    queryFn: ({ signal }) => listCollections(signal),
  });

  return (
    <>
      <PageHeader
        title="Collections"
        description="Each collection is one HNSW index with its own dimension, metric and parameters."
      />
      <div className="grid gap-6 lg:grid-cols-[1fr_20rem]">
        <Card title="All collections">
          {cols.isPending ? (
            <Spinner />
          ) : cols.isError ? (
            <ErrorState message={describeError(cols.error)} onRetry={() => void cols.refetch()} />
          ) : cols.data.length === 0 ? (
            <EmptyState title="No collections yet">Create one with the form.</EmptyState>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full text-left text-sm">
                <thead className="text-xs uppercase tracking-wide text-slate-500">
                  <tr>
                    <th className="py-2 pr-3 font-medium">Name</th>
                    <th className="py-2 pr-3 font-medium">Content</th>
                    <th className="py-2 pr-3 font-medium">Metric</th>
                    <th className="py-2 pr-3 text-right font-medium">Vectors</th>
                    <th className="py-2 pr-3 text-right font-medium">Tombstones</th>
                    <th className="py-2 pr-3 text-right font-medium">Memory</th>
                    <th className="py-2 text-right font-medium">Version</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-100">
                  {cols.data.map((c) => (
                    <tr key={c.name}>
                      <td className="py-2 pr-3">
                        <Link
                          to={`/collections/${encodeURIComponent(c.name)}`}
                          className="font-medium text-brand-700 hover:underline"
                        >
                          {c.name}
                        </Link>
                      </td>
                      <td className="py-2 pr-3">
                        {c.embedder ? (
                          <Badge tone="blue">text, {c.dimension}-d</Badge>
                        ) : (
                          <Badge>{c.dimension}-d vectors</Badge>
                        )}
                      </td>
                      <td className="py-2 pr-3 font-mono text-xs">{c.metric}</td>
                      <td className="py-2 pr-3 text-right tabular-nums">
                        {c.vectors.toLocaleString()}
                      </td>
                      <td className="py-2 pr-3 text-right tabular-nums">
                        {c.tombstones}
                        {tombstoneRatio(c) > 0.2 && (
                          <Badge
                            tone="amber"
                            title="More than 20% of nodes are deleted; compact to rebuild"
                          >
                            compact
                          </Badge>
                        )}
                      </td>
                      <td className="py-2 pr-3 text-right tabular-nums">
                        {formatBytes(c.memory_bytes)}
                      </td>
                      <td className="py-2 text-right tabular-nums">{c.version}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </Card>
        <Card title="New collection">
          <CreateForm />
        </Card>
      </div>
    </>
  );
}
