// Page that shows one document's details and its content.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { Link, useParams } from 'react-router';

import { describeError } from '../api/client';
import { getDocument } from '../api/rag';
import { StatusBadge } from '../components/StatusBadge';
import { Card, ErrorState, PageHeader, Spinner } from '../components/ui';
import { formatDate } from '../lib/format';

export function DocumentDetailPage() {
  const { id = '' } = useParams();
  const doc = useQuery({
    queryKey: ['document', id],
    queryFn: ({ signal }) => getDocument(id, signal),
  });

  return (
    <>
      <p className="mb-2 text-sm">
        <Link to="/documents" className="text-brand-700 hover:underline">
          Documents
        </Link>{' '}
        / <span className="font-mono text-slate-600">{id}</span>
      </p>
      {doc.isPending ? (
        <Spinner />
      ) : doc.isError ? (
        <ErrorState message={describeError(doc.error)} onRetry={() => void doc.refetch()} />
      ) : (
        <>
          <PageHeader
            title={doc.data.title}
            description={doc.data.source}
            actions={<StatusBadge doc={doc.data} />}
          />
          <div className="grid gap-6 lg:grid-cols-[18rem_minmax(0,1fr)]">
            <Card title="Details">
              <dl className="space-y-3 text-sm">
                {[
                  ['Chunks', String(doc.data.chunk_count)],
                  ['Embedder', doc.data.embedder ?? '-'],
                  ['Indexed', formatDate(doc.data.indexed_at)],
                  ['Updated', formatDate(doc.data.updated_at)],
                  ['Content hash', doc.data.content_hash.slice(0, 16)],
                  ...Object.entries(doc.data.metadata ?? {}),
                ].map(([k, v]) => (
                  <div key={k}>
                    <dt className="text-xs text-slate-500">{k}</dt>
                    <dd className="break-words text-slate-900">{v}</dd>
                  </div>
                ))}
                {doc.data.error && (
                  <div>
                    <dt className="text-xs text-red-600">Error</dt>
                    <dd className="text-red-800">{doc.data.error}</dd>
                  </div>
                )}
              </dl>
            </Card>
            <Card title="Content">
              <pre className="max-h-[70vh] overflow-auto whitespace-pre-wrap text-sm leading-6 text-slate-800">
                {doc.data.body}
              </pre>
            </Card>
          </div>
        </>
      )}
    </>
  );
}
