// React page for one collection: index stats and parameters, upserts, deletes,
// snapshots and compaction.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useState, type SubmitEvent } from 'react';
import { Link, useNavigate, useParams } from 'react-router';

import { describeError } from '../api/client';
import type { CollectionInfo, Metadata, WriteResponse } from '../api/types';
import {
  compact,
  deleteCollection,
  deleteIds,
  getCollection,
  snapshot,
  upsertDocuments,
  upsertVectors,
} from '../api/vse';
import { StandInNotice } from '../components/StandInNotice';
import {
  Badge,
  Button,
  Card,
  ErrorState,
  Field,
  inputClass,
  PageHeader,
  Spinner,
  Stat,
} from '../components/ui';
import { parseVector } from '../lib/filter';
import { formatBytes, formatDate, tombstoneRatio } from '../lib/format';

function parseMetadata(text: string): Metadata | undefined {
  if (!text.trim()) return undefined;
  const v = JSON.parse(text) as unknown;
  if (typeof v !== 'object' || v === null || Array.isArray(v))
    throw new Error('metadata must be a JSON object');
  return v as Metadata;
}

function WriteResult({ result }: { result: WriteResponse }) {
  return (
    <p role="status" className="text-sm text-emerald-700">
      Version {result.version}: {result.upserted.length} upserted, {result.unchanged.length}{' '}
      unchanged, {result.deleted.length} deleted
      {result.chunks ? `, ${result.chunks} chunks indexed` : ''}.
    </p>
  );
}

function AddForm({ info }: { info: CollectionInfo }) {
  const qc = useQueryClient();
  const [id, setId] = useState('');
  const [title, setTitle] = useState('');
  const [body, setBody] = useState('');
  const [metadata, setMetadata] = useState('');
  const [formError, setFormError] = useState<string | null>(null);
  const text = !!info.embedder;
  const write = useMutation({
    mutationFn: () => {
      const meta = parseMetadata(metadata);
      if (text)
        return upsertDocuments(info.name, [
          { id, text: body, ...(title ? { title } : {}), ...(meta ? { metadata: meta } : {}) },
        ]);
      const vector = parseVector(body);
      if (vector.length !== info.dimension)
        throw new Error(
          `the vector has ${vector.length} numbers; this collection takes ${info.dimension}`,
        );
      return upsertVectors(info.name, [{ id, vector, ...(meta ? { metadata: meta } : {}) }]);
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: ['collections'] }),
  });
  const remove = useMutation({
    mutationFn: () => deleteIds(info.name, [id]),
    onSuccess: () => qc.invalidateQueries({ queryKey: ['collections'] }),
  });

  function onSubmit(e: SubmitEvent) {
    e.preventDefault();
    setFormError(null);
    try {
      parseMetadata(metadata);
    } catch (err) {
      setFormError(err instanceof Error ? err.message : String(err));
      return;
    }
    write.mutate();
  }

  const error =
    formError ??
    (write.isError
      ? describeError(write.error)
      : remove.isError
        ? describeError(remove.error)
        : null);
  return (
    <form
      onSubmit={onSubmit}
      className="space-y-3"
      aria-label={text ? 'Add document' : 'Add vector'}
    >
      <div className="grid gap-3 sm:grid-cols-2">
        <Field label="Id" htmlFor="doc-id">
          <input
            id="doc-id"
            className={inputClass}
            value={id}
            onChange={(e) => setId(e.target.value)}
            required
          />
        </Field>
        {text && (
          <Field label="Title" htmlFor="doc-title">
            <input
              id="doc-title"
              className={inputClass}
              value={title}
              onChange={(e) => setTitle(e.target.value)}
            />
          </Field>
        )}
      </div>
      <Field
        label={text ? 'Text' : `Vector (${info.dimension} numbers)`}
        htmlFor="doc-body"
        hint={
          text
            ? 'Split into chunks by heading and embedded on the server.'
            : 'Comma or space separated, or a JSON array.'
        }
      >
        <textarea
          id="doc-body"
          rows={text ? 6 : 3}
          className={`${inputClass} font-mono text-xs`}
          value={body}
          onChange={(e) => setBody(e.target.value)}
          required
        />
      </Field>
      <Field label="Metadata (JSON object, optional)" htmlFor="doc-meta">
        <input
          id="doc-meta"
          className={`${inputClass} font-mono text-xs`}
          placeholder='{"topic": "billing"}'
          value={metadata}
          onChange={(e) => setMetadata(e.target.value)}
        />
      </Field>
      {error && <ErrorState message={error} />}
      {write.isSuccess && <WriteResult result={write.data} />}
      {remove.isSuccess && <WriteResult result={remove.data} />}
      <div className="flex gap-2">
        <Button type="submit" disabled={write.isPending}>
          {write.isPending ? 'Saving' : text ? 'Upsert document' : 'Upsert vector'}
        </Button>
        <Button
          variant="danger"
          disabled={!id || remove.isPending}
          onClick={() => {
            if (window.confirm(`Delete "${id}" from ${info.name}?`)) remove.mutate();
          }}
        >
          Delete this id
        </Button>
      </div>
    </form>
  );
}

export function CollectionDetailPage() {
  const { name = '' } = useParams();
  const navigate = useNavigate();
  const qc = useQueryClient();
  const info = useQuery({
    queryKey: ['collections', name],
    queryFn: ({ signal }) => getCollection(name, signal),
  });
  const refresh = () => qc.invalidateQueries({ queryKey: ['collections'] });
  const snap = useMutation({ mutationFn: () => snapshot(name), onSuccess: refresh });
  const comp = useMutation({ mutationFn: () => compact(name), onSuccess: refresh });
  const drop = useMutation({
    mutationFn: () => deleteCollection(name),
    onSuccess: async () => {
      qc.removeQueries({ queryKey: ['collections', name] });
      await refresh();
      void navigate('/collections');
    },
  });

  if (info.isPending) return <Spinner />;
  if (info.isError)
    return (
      <>
        <PageHeader title={name} />
        <ErrorState message={describeError(info.error)} onRetry={() => void info.refetch()} />
      </>
    );
  const c = info.data;
  const ratio = tombstoneRatio(c);
  const opError = [snap, comp, drop].find((m) => m.isError)?.error;

  return (
    <>
      <PageHeader
        title={c.name}
        description={
          <>
            {c.embedder ? 'Text collection' : 'Vector collection'}, created{' '}
            {formatDate(c.created_at)}.{' '}
            <Link
              to={`/search?collection=${encodeURIComponent(c.name)}`}
              className="text-brand-700 hover:underline"
            >
              Search it
            </Link>
          </>
        }
        actions={
          <div className="flex gap-2">
            <Button variant="secondary" onClick={() => snap.mutate()} disabled={snap.isPending}>
              Snapshot
            </Button>
            <Button variant="secondary" onClick={() => comp.mutate()} disabled={comp.isPending}>
              Compact
            </Button>
            <Button
              variant="danger"
              onClick={() => {
                if (window.confirm(`Delete the collection ${c.name} and all its vectors?`))
                  drop.mutate();
              }}
              disabled={drop.isPending}
            >
              Delete
            </Button>
          </div>
        }
      />
      <div className="space-y-6">
        <StandInNotice embedder={c.embedder} />
        {opError && <ErrorState message={describeError(opError)} />}
        {snap.isSuccess && (
          <p role="status" className="text-sm text-emerald-700">
            Snapshot of version {snap.data.version} written ({formatBytes(snap.data.bytes)}).
          </p>
        )}
        {comp.isSuccess && (
          <p role="status" className="text-sm text-emerald-700">
            Compaction removed {comp.data.removed_tombstones} tombstones.
          </p>
        )}
        <dl className="grid grid-cols-2 gap-4 lg:grid-cols-4">
          <Stat
            label="Vectors"
            value={c.vectors.toLocaleString()}
            hint={`${c.documents} documents`}
          />
          <Stat
            label="Tombstones"
            value={c.tombstones}
            hint={`${(ratio * 100).toFixed(1)}% of graph nodes`}
          />
          <Stat
            label="Index memory"
            value={formatBytes(c.memory_bytes)}
            hint="graph links and vectors"
          />
          <Stat label="Version" value={c.version} hint="bumps on every write" />
        </dl>
        <div className="grid gap-6 lg:grid-cols-[18rem_1fr]">
          <Card title="Index parameters">
            <dl className="grid grid-cols-2 gap-y-2 text-sm">
              <dt className="text-slate-500">Dimension</dt>
              <dd className="font-mono text-xs">{c.dimension}</dd>
              <dt className="text-slate-500">Metric</dt>
              <dd className="font-mono text-xs">{c.metric}</dd>
              <dt className="text-slate-500">M</dt>
              <dd className="font-mono text-xs">{c.hnsw.m}</dd>
              <dt className="text-slate-500">ef_construction</dt>
              <dd className="font-mono text-xs">{c.hnsw.ef_construction}</dd>
              <dt className="text-slate-500">ef_search</dt>
              <dd className="font-mono text-xs">{c.hnsw.ef_search}</dd>
              <dt className="text-slate-500">Max level</dt>
              <dd className="font-mono text-xs">{c.max_level}</dd>
              <dt className="text-slate-500">Seed</dt>
              <dd className="font-mono text-xs">{c.hnsw.seed}</dd>
              <dt className="text-slate-500">Embedder</dt>
              <dd className="font-mono text-xs">{c.embedder ?? <Badge>none</Badge>}</dd>
            </dl>
          </Card>
          <Card title={c.embedder ? 'Add or replace a document' : 'Add or replace a vector'}>
            <AddForm info={c} />
          </Card>
        </div>
      </div>
    </>
  );
}
