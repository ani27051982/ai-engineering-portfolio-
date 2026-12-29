// Documents page that lists ingested documents and uploads new ones, polling
// queued Kafka uploads.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { type SyntheticEvent, useRef, useState } from 'react';

import { ApiError, getDocument, listDocuments, uploadDocument } from '../api/client';
import { type DocumentEntry, type IngestJob, isJob } from '../api/types';
import {
  Badge,
  Card,
  ErrorPanel,
  Field,
  Spinner,
  buttonClass,
  inputClass,
  secondaryButtonClass,
} from '../components/ui';
import { ACCEPT, acceptedFile, formatDate, shortHash } from '../lib/format';
import { setApiKey, useApiKey } from '../lib/apiKey';

function StatusBadge({ status }: { status: DocumentEntry['status'] }) {
  const tone = status === 'ingested' ? 'green' : status === 'failed' ? 'red' : 'amber';
  return <Badge tone={tone}>{status}</Badge>;
}

/** Polls a Kafka-mode upload until the worker has ingested it or given up. */
function JobProgress({ job }: { job: IngestJob }) {
  const queryClient = useQueryClient();
  const status = useQuery({
    queryKey: ['document', job.id],
    queryFn: async () => {
      const entry = await getDocument(job.id);
      if (entry.status !== 'queued')
        await queryClient.invalidateQueries({ queryKey: ['documents'] });
      return entry;
    },
    initialData: job,
    refetchInterval: (q) => (q.state.data?.status === 'queued' ? 1_500 : false),
  });
  const entry = status.data;
  return (
    <div role="status" className="rounded-lg border border-slate-200 p-3 text-sm">
      <div className="flex items-center gap-2">
        <span className="font-medium">{isJob(entry) ? entry.source : entry.title}</span>
        <StatusBadge status={entry.status} />
      </div>
      {entry.status === 'queued' && (
        <p className="mt-1 text-slate-600">
          Queued for the ingestion worker over Kafka
          {job.event &&
            ` (topic ${job.event.topic}, partition ${job.event.partition}, offset ${job.event.offset})`}
          ; checking every 1.5 s.
        </p>
      )}
      {entry.status === 'ingested' && !isJob(entry) && (
        <p className="mt-1 text-emerald-700">
          Ingested: {entry.pages} page(s), {entry.chunks} chunks. It can be asked about now.
        </p>
      )}
      {isJob(entry) && entry.status === 'failed' && (
        <p className="mt-1 text-red-700">
          Failed after {entry.attempts} attempt(s): {entry.error ?? 'no detail'}
        </p>
      )}
      {isJob(entry) && entry.status === 'replaced' && (
        <p className="mt-1 text-slate-600">
          It was ingested, and a newer version of the same file has replaced it since.
        </p>
      )}
      {status.isError && <ErrorPanel error={status.error} title="Could not check the upload" />}
    </div>
  );
}

function ApiKeyField() {
  const apiKey = useApiKey();
  const [draft, setDraft] = useState('');
  if (apiKey)
    return (
      <div className="flex items-center gap-3 text-sm">
        <Badge tone="green">API key set for this tab</Badge>
        <button type="button" className={secondaryButtonClass} onClick={() => setApiKey('')}>
          Forget key
        </button>
      </div>
    );
  return (
    <form
      className="flex items-end gap-2"
      onSubmit={(e) => {
        e.preventDefault();
        setApiKey(draft);
        setDraft('');
      }}
    >
      <div className="grow">
        <Field
          label="API key (X-API-Key)"
          hint="Needed to upload. Kept in this browser tab's session storage only."
        >
          <input
            className={inputClass}
            type="password"
            autoComplete="off"
            value={draft}
            onChange={(e) => setDraft(e.target.value)}
          />
        </Field>
      </div>
      <button type="submit" className={`${secondaryButtonClass} mb-6`} disabled={!draft.trim()}>
        Use key
      </button>
    </form>
  );
}

function UploadCard() {
  const apiKey = useApiKey();
  const queryClient = useQueryClient();
  const input = useRef<HTMLInputElement>(null);
  const [file, setFile] = useState<File | null>(null);
  const mutation = useMutation({
    mutationFn: (f: File) => uploadDocument(f, apiKey),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ['documents'] }),
  });
  const wrongType = file !== null && !acceptedFile(file.name);

  const submit = (e: SyntheticEvent) => {
    e.preventDefault();
    if (file && !wrongType) mutation.mutate(file);
  };

  return (
    <Card title="Upload a document">
      <div className="space-y-4">
        <ApiKeyField />
        <form onSubmit={submit} className="space-y-3">
          <Field
            label="File"
            hint="PDF, Markdown or plain text; the API limits the size (20 MB by default)."
          >
            <input
              ref={input}
              type="file"
              accept={ACCEPT}
              className="block w-full text-sm file:mr-3 file:rounded-lg file:border-0 file:bg-brand-50 file:px-3 file:py-2 file:text-sm file:font-medium file:text-brand-700"
              onChange={(e) => {
                setFile(e.target.files?.[0] ?? null);
                mutation.reset();
              }}
            />
          </Field>
          {wrongType && (
            <p className="text-sm text-red-700">Only .pdf, .md and .txt files are accepted.</p>
          )}
          <button
            type="submit"
            className={buttonClass}
            disabled={!apiKey || !file || wrongType || mutation.isPending}
          >
            {mutation.isPending ? 'Uploading...' : 'Upload'}
          </button>
          {!apiKey && <p className="text-xs text-slate-500">Enter the API key first.</p>}
        </form>
        {mutation.isError && (
          <ErrorPanel
            error={mutation.error}
            title={
              mutation.error instanceof ApiError && mutation.error.status === 401
                ? 'The API rejected the key'
                : 'Upload failed'
            }
          />
        )}
        {mutation.isSuccess && mutation.data.kind === 'ingested' && (
          <div
            role="status"
            className="rounded-lg border border-emerald-200 bg-emerald-50 p-3 text-sm text-emerald-800"
          >
            {mutation.data.result.created
              ? `Added "${mutation.data.result.title}": ${mutation.data.result.pages} page(s), ${mutation.data.result.chunks} chunks.`
              : `This content is already in the store as "${mutation.data.result.title}" (${mutation.data.result.source}).`}
            {mutation.data.result.replaced &&
              ` The earlier version ${mutation.data.result.replaced} was removed.`}
          </div>
        )}
        {mutation.isSuccess && mutation.data.kind === 'queued' && (
          <JobProgress job={mutation.data.job} />
        )}
      </div>
    </Card>
  );
}

export function DocumentsPage() {
  const docs = useQuery({ queryKey: ['documents'], queryFn: listDocuments });
  return (
    <div className="grid gap-6 lg:grid-cols-[minmax(0,3fr)_minmax(0,2fr)]">
      <Card
        title="Documents"
        actions={
          <button
            type="button"
            className={secondaryButtonClass}
            onClick={() => void docs.refetch()}
          >
            Refresh
          </button>
        }
      >
        {docs.isPending && <Spinner label="Loading documents" />}
        {docs.isError && <ErrorPanel error={docs.error} />}
        {docs.isSuccess && docs.data.length === 0 && (
          <p className="text-sm text-slate-500">
            No documents yet. Upload one, or run{' '}
            <code className="font-mono">make ingest-sample</code>.
          </p>
        )}
        {docs.isSuccess && docs.data.length > 0 && (
          <div className="overflow-x-auto">
            <table className="w-full text-left text-sm">
              <thead className="text-xs uppercase tracking-wide text-slate-500">
                <tr>
                  <th className="py-2 pr-3">Title</th>
                  <th className="py-2 pr-3">Source</th>
                  <th className="py-2 pr-3">Pages</th>
                  <th className="py-2 pr-3">Chunks</th>
                  <th className="py-2 pr-3">Status</th>
                  <th className="py-2">Added</th>
                </tr>
              </thead>
              <tbody>
                {docs.data.map((d) => (
                  <tr key={d.id} className="border-t border-slate-100 align-top">
                    <td className="py-2 pr-3 font-medium text-slate-900">
                      {isJob(d) ? (
                        <span className="text-slate-500">(not ingested yet)</span>
                      ) : (
                        d.title
                      )}
                      <div className="font-mono text-xs text-slate-400" title={d.sha256}>
                        {d.id} · sha256 {shortHash(d.sha256)}
                      </div>
                    </td>
                    <td className="py-2 pr-3 text-slate-600">{d.source}</td>
                    <td className="py-2 pr-3">{isJob(d) ? '-' : d.pages}</td>
                    <td className="py-2 pr-3">{isJob(d) ? '-' : d.chunks}</td>
                    <td className="py-2 pr-3">
                      <StatusBadge status={d.status} />
                      {isJob(d) && d.error && (
                        <div className="mt-1 text-xs text-red-700">{d.error}</div>
                      )}
                    </td>
                    <td className="py-2 text-slate-600">{formatDate(d.created_at)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Card>
      <UploadCard />
    </div>
  );
}
