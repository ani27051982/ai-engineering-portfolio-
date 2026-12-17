// Page that lists and filters documents, adds a document from a file or form,
// and deletes documents.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useMemo, useState, type ChangeEvent, type SubmitEvent } from 'react';
import { Link } from 'react-router';

import { describeError } from '../api/client';
import { deleteDocument, listDocuments, submitDocument } from '../api/rag';
import type { DocumentRecord, SubmitResult } from '../api/types';
import { StatusBadge } from '../components/StatusBadge';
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
import { useApiKey } from '../lib/apiKey';
import { formatDate, idFromFileName, ID_PATTERN } from '../lib/format';

export function DocumentsPage() {
  const apiKey = useApiKey();
  const [filter, setFilter] = useState('');
  const docs = useQuery({
    queryKey: ['documents'],
    queryFn: ({ signal }) => listDocuments(signal),
    enabled: !!apiKey,
    // While anything is queued for the Kafka worker, poll until it is indexed or failed.
    refetchInterval: (q) => (q.state.data?.some((d) => d.status === 'queued') ? 2_000 : false),
  });

  const shown = useMemo(() => {
    const f = filter.trim().toLowerCase();
    const rows = docs.data ?? [];
    if (!f) return rows;
    return rows.filter((d) =>
      [d.id, d.title, d.metadata?.category ?? '', d.metadata?.tags ?? ''].some((v) =>
        v.toLowerCase().includes(f),
      ),
    );
  }, [docs.data, filter]);

  return (
    <>
      <PageHeader
        title="Documents"
        description="The tenant's knowledge base. Submitting content that is already indexed is a no-op (it is matched by content hash); in Kafka ingest mode a document is queued and indexed by the worker."
      />
      <div className="grid gap-6 xl:grid-cols-[minmax(0,1fr)_26rem]">
        <Card
          title={docs.data ? `${docs.data.length} documents` : 'Documents'}
          actions={
            <input
              aria-label="Filter documents"
              placeholder="Filter by id, title, category"
              className={`${inputClass} max-w-64 py-1.5`}
              value={filter}
              onChange={(e) => setFilter(e.target.value)}
            />
          }
        >
          {!apiKey ? (
            <EmptyState title="No API key">
              Set one in{' '}
              <Link to="/settings" className="text-brand-700 hover:underline">
                Settings
              </Link>
              .
            </EmptyState>
          ) : docs.isPending ? (
            <Spinner />
          ) : docs.isError ? (
            <ErrorState message={describeError(docs.error)} onRetry={() => void docs.refetch()} />
          ) : shown.length === 0 ? (
            <EmptyState title={filter ? 'No document matches the filter' : 'No documents yet'}>
              {!filter && 'Add one with the form, or run the seed job.'}
            </EmptyState>
          ) : (
            <DocumentTable docs={shown} />
          )}
        </Card>
        <SubmitForm />
      </div>
    </>
  );
}

function DocumentTable({ docs }: { docs: DocumentRecord[] }) {
  const queryClient = useQueryClient();
  const remove = useMutation({
    mutationFn: deleteDocument,
    onSuccess: () => queryClient.invalidateQueries(),
  });
  return (
    <div className="overflow-x-auto">
      {remove.isError && <ErrorState message={describeError(remove.error)} />}
      <table className="min-w-full text-sm">
        <thead>
          <tr className="border-b border-slate-200 text-left text-xs uppercase tracking-wide text-slate-500">
            <th className="py-2 pr-4 font-medium">Document</th>
            <th className="py-2 pr-4 font-medium">Category</th>
            <th className="py-2 pr-4 font-medium">Status</th>
            <th className="py-2 pr-4 text-right font-medium">Chunks</th>
            <th className="py-2 pr-4 font-medium">Updated</th>
            <th className="py-2" />
          </tr>
        </thead>
        <tbody className="divide-y divide-slate-100">
          {docs.map((d) => (
            <tr key={d.id} className="align-top">
              <td className="py-2 pr-4">
                <Link
                  to={`/documents/${encodeURIComponent(d.id)}`}
                  className="font-medium text-slate-900 hover:text-brand-700"
                >
                  {d.title}
                </Link>
                <div className="font-mono text-xs text-slate-500">{d.id}</div>
              </td>
              <td className="py-2 pr-4 text-slate-600">{d.metadata?.category ?? '-'}</td>
              <td className="py-2 pr-4">
                <StatusBadge doc={d} />
              </td>
              <td className="py-2 pr-4 text-right tabular-nums">{d.chunk_count}</td>
              <td className="py-2 pr-4 whitespace-nowrap text-slate-600">
                {formatDate(d.updated_at)}
              </td>
              <td className="py-2 text-right">
                <Button
                  variant="ghost"
                  className="px-2 py-1 text-xs"
                  aria-label={`Delete ${d.id}`}
                  disabled={remove.isPending}
                  onClick={() => {
                    if (window.confirm(`Delete ${d.id} and its chunks?`)) remove.mutate(d.id);
                  }}
                >
                  Delete
                </Button>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function SubmitForm() {
  const queryClient = useQueryClient();
  const [id, setId] = useState('');
  const [title, setTitle] = useState('');
  const [text, setText] = useState('');
  const [category, setCategory] = useState('');
  const [tags, setTags] = useState('');
  const submit = useMutation({
    mutationFn: submitDocument,
    onSuccess: () => queryClient.invalidateQueries(),
  });

  const idValid = ID_PATTERN.test(id);

  async function onFile(e: ChangeEvent<HTMLInputElement>) {
    const file = e.target.files?.[0];
    if (!file) return;
    const content = await file.text();
    setText(content);
    if (!id) setId(idFromFileName(file.name));
    if (!title) {
      const heading = /^#\s+(.+)$/m.exec(content)?.[1];
      setTitle(heading?.trim() ?? file.name.replace(/\.[^.]+$/, ''));
    }
  }

  function onSubmit(e: SubmitEvent) {
    e.preventDefault();
    const metadata: Record<string, string> = {};
    if (category.trim()) metadata.category = category.trim();
    if (tags.trim()) metadata.tags = tags.trim();
    submit.mutate({ id, title: title.trim(), text, source: 'web-ui', metadata });
  }

  return (
    <Card title="Add or update a document">
      <form onSubmit={onSubmit} className="space-y-4">
        <Field
          label="Markdown or text file"
          htmlFor="doc-file"
          hint="Read in the browser; the content is sent as JSON (1 MiB at most)."
        >
          <input
            id="doc-file"
            type="file"
            accept=".md,.markdown,.txt,text/markdown,text/plain"
            onChange={(e) => void onFile(e)}
            className="block w-full text-sm text-slate-600 file:mr-3 file:rounded-md file:border-0 file:bg-slate-100 file:px-3 file:py-1.5 file:text-sm file:font-medium"
          />
        </Field>
        <Field
          label="Document id"
          htmlFor="doc-id"
          hint={
            id && !idValid
              ? 'Letters, digits, dot, dash and underscore; up to 128 characters.'
              : undefined
          }
        >
          <input
            id="doc-id"
            className={inputClass}
            value={id}
            onChange={(e) => setId(e.target.value)}
            required
            aria-invalid={!!id && !idValid}
          />
        </Field>
        <Field label="Title" htmlFor="doc-title">
          <input
            id="doc-title"
            className={inputClass}
            value={title}
            onChange={(e) => setTitle(e.target.value)}
            required
            maxLength={300}
          />
        </Field>
        <div className="grid grid-cols-2 gap-3">
          <Field label="Category" htmlFor="doc-category">
            <input
              id="doc-category"
              className={inputClass}
              value={category}
              onChange={(e) => setCategory(e.target.value)}
              placeholder="engineering"
            />
          </Field>
          <Field label="Tags" htmlFor="doc-tags">
            <input
              id="doc-tags"
              className={inputClass}
              value={tags}
              onChange={(e) => setTags(e.target.value)}
              placeholder="api,release"
            />
          </Field>
        </div>
        <Field label="Content" htmlFor="doc-text">
          <textarea
            id="doc-text"
            rows={8}
            className={`${inputClass} font-mono text-xs`}
            value={text}
            onChange={(e) => setText(e.target.value)}
            required
          />
        </Field>
        <Button
          type="submit"
          disabled={submit.isPending || !idValid || !title.trim() || !text.trim()}
        >
          {submit.isPending ? 'Submitting...' : 'Submit'}
        </Button>
        {submit.isError && <ErrorState message={describeError(submit.error)} />}
        {submit.data && <SubmitOutcome result={submit.data} />}
      </form>
    </Card>
  );
}

function SubmitOutcome({ result }: { result: SubmitResult }) {
  const d = result.document;
  let text: string;
  if (result.queued) {
    const ev = result.event;
    text = `Queued for the indexing worker${ev ? ` (${ev.topic}, partition ${ev.partition}, offset ${ev.offset})` : ''}. The list refreshes until it is indexed.`;
  } else if (result.outcome === 'unchanged') {
    text = 'Unchanged: the same content is already indexed.';
  } else {
    text = `${result.outcome === 'created' ? 'Created' : 'Updated'} and indexed: ${result.indexed?.Chunks ?? d.chunk_count} chunks, corpus revision ${result.indexed?.Revision ?? '-'}.`;
  }
  return (
    <div
      role="status"
      className="rounded-md border border-emerald-200 bg-emerald-50 px-3 py-2 text-sm text-emerald-900"
    >
      <span className="font-mono text-xs">{d.id}</span> <StatusBadge doc={d} /> {text}
    </div>
  );
}
