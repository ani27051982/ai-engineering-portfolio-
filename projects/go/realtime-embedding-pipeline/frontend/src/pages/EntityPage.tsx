// React page for one entity: indexed text, enrichment, similar tickets,
// suggested articles and history.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { Link, useParams } from 'react-router';

import { ApiError, describeError } from '../api/client';
import { api } from '../api/embedpipe';
import type { Entity } from '../api/types';
import { AnswerView } from '../components/AnswerView';
import { HitList } from '../components/HitList';
import { CategoryBadge, EnrichmentBadge, KindBadge, SentimentBadge } from '../components/Labels';
import { Badge, Card, EmptyState, ErrorState, PageHeader, Spinner } from '../components/ui';
import { formatInt, formatTime, opLabel } from '../lib/format';

function Facts({ e }: { e: Entity }) {
  const rows: [string, string | undefined][] = [
    ['Product', e.product],
    ['Status', e.status],
    ['Priority', e.priority],
    ['Channel', e.channel],
    ['Version', String(e.version)],
    ['Chunks', String(e.chunk_count)],
    ['Embedder', e.embedder],
    ['Created', formatTime(e.created_at)],
    ['Updated', formatTime(e.updated_at)],
    ['Indexed', formatTime(e.indexed_at)],
  ];
  return (
    <dl className="grid grid-cols-2 gap-x-4 gap-y-1.5 text-sm">
      {rows
        .filter(([, v]) => v)
        .map(([k, v]) => (
          <div key={k} className="contents">
            <dt className="text-slate-500">{k}</dt>
            <dd className="text-right text-slate-800">{v}</dd>
          </div>
        ))}
    </dl>
  );
}

function Similar({ id }: { id: string }) {
  const q = useQuery({
    queryKey: ['similar', id],
    queryFn: ({ signal }) => api.similar(id, 5, signal),
  });
  return (
    <Card title="Similar tickets">
      {q.isPending && <Spinner />}
      {q.isError && <ErrorState message={describeError(q.error)} />}
      {q.data &&
        (q.data.hits.length ? (
          <HitList hits={q.data.hits} />
        ) : (
          <p className="text-sm text-slate-500">No similar tickets indexed.</p>
        ))}
    </Card>
  );
}

function Suggestions({ id }: { id: string }) {
  const q = useQuery({
    queryKey: ['suggestions', id],
    queryFn: ({ signal }) => api.suggestionsFor(id, 3, signal),
  });
  return (
    <Card title="Suggested articles">
      {q.isPending && <Spinner />}
      {q.isError && <ErrorState message={describeError(q.error)} />}
      {q.data && (
        <div className="space-y-4">
          <AnswerView answer={q.data.answer} />
          {q.data.articles.length > 0 && (
            <div className="border-t border-slate-100 pt-4">
              <HitList hits={q.data.articles} numbered />
            </div>
          )}
        </div>
      )}
    </Card>
  );
}

function History({ id }: { id: string }) {
  const q = useQuery({
    queryKey: ['history', id],
    queryFn: ({ signal }) => api.history(id, signal),
  });
  return (
    <Card title="Version history">
      {q.isPending && <Spinner />}
      {q.isError && <ErrorState message={describeError(q.error)} />}
      {q.data &&
        (q.data.versions.length === 0 ? (
          <p className="text-sm text-slate-500">No versions recorded.</p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-sm">
              <thead>
                <tr className="text-left text-xs uppercase tracking-wide text-slate-500">
                  <th className="pb-2 font-medium">Version</th>
                  <th className="pb-2 font-medium">Change</th>
                  <th className="pb-2 font-medium">Status</th>
                  <th className="pb-2 font-medium">Category</th>
                  <th className="pb-2 font-medium">Sentiment</th>
                  <th className="pb-2 text-right font-medium">Lag</th>
                  <th className="pb-2 text-right font-medium">Applied</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-100">
                {q.data.versions.map((v) => (
                  <tr key={v.version}>
                    <td className="py-1.5 font-mono">{v.version}</td>
                    <td className="py-1.5">{opLabel(v.op)}</td>
                    <td className="py-1.5">{v.status ?? ''}</td>
                    <td className="py-1.5">{v.category ?? ''}</td>
                    <td className="py-1.5">{v.sentiment ?? ''}</td>
                    <td className="py-1.5 text-right font-mono">{formatInt(v.lag_ms)} ms</td>
                    <td className="py-1.5 text-right text-xs text-slate-500">
                      {formatTime(v.applied_at)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ))}
    </Card>
  );
}

export function EntityPage() {
  const { id = '' } = useParams();
  const q = useQuery({
    queryKey: ['entity', id],
    queryFn: ({ signal }) => api.entity(id, signal),
  });

  if (q.isPending) return <Spinner />;
  if (q.isError) {
    if (q.error instanceof ApiError && q.error.status === 404) {
      return (
        <EmptyState title={`${id} is not in the index for this tenant.`}>
          <Link to="/entities" className="text-brand-700 hover:underline">
            Back to the list
          </Link>
        </EmptyState>
      );
    }
    return <ErrorState message={describeError(q.error)} onRetry={() => void q.refetch()} />;
  }
  const e = q.data;
  const pii = Object.entries(e.pii ?? {});
  return (
    <>
      <PageHeader
        title={e.title || e.entity_id}
        description={
          <span className="flex flex-wrap items-center gap-2">
            <span className="font-mono">{e.entity_id}</span>
            <KindBadge kind={e.kind} />
            <CategoryBadge category={e.category} />
            <SentimentBadge sentiment={e.sentiment} />
            <EnrichmentBadge source={e.enrichment_source} model={e.enrichment_model} />
            {e.deleted && <Badge tone="red">deleted</Badge>}
          </span>
        }
      />
      <div className="grid gap-6 lg:grid-cols-3">
        <div className="space-y-6 lg:col-span-2">
          <Card title="Indexed text (after PII redaction)">
            {e.deleted ? (
              <p className="text-sm text-slate-500">
                Deleted at the source; its vectors were removed from the index.
              </p>
            ) : (
              <p className="whitespace-pre-wrap text-sm leading-6 text-slate-800">{e.body}</p>
            )}
          </Card>
          {e.kind === 'ticket' && !e.deleted && (
            <>
              <Suggestions id={e.entity_id} />
              <Similar id={e.entity_id} />
            </>
          )}
          <History id={e.entity_id} />
        </div>
        <div className="space-y-6">
          <Card title="Enrichment">
            {e.summary ? (
              <p className="text-sm text-slate-800">{e.summary}</p>
            ) : (
              <p className="text-sm text-slate-500">No summary.</p>
            )}
            {e.enrichment_model && (
              <p className="mt-2 text-xs text-slate-500">by {e.enrichment_model}</p>
            )}
            {pii.length > 0 && (
              <div className="mt-3">
                <p className="text-xs font-medium text-slate-600">Redacted before indexing</p>
                <ul className="mt-1 flex flex-wrap gap-2">
                  {pii.map(([type, n]) => (
                    <li key={type}>
                      <Badge tone="amber">
                        {type}: {n}
                      </Badge>
                    </li>
                  ))}
                </ul>
              </div>
            )}
          </Card>
          <Card title="Details">
            <Facts e={e} />
          </Card>
        </div>
      </div>
    </>
  );
}
