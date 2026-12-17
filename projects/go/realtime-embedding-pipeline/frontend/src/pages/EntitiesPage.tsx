// React page that lists indexed tickets and articles with kind and deleted
// filters and paging.
//
// Author: Animesh Kumar Dubey

import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { useState } from 'react';
import { Link } from 'react-router';

import { describeError } from '../api/client';
import { api } from '../api/embedpipe';
import type { Kind } from '../api/types';
import { CategoryBadge, KindBadge, SentimentBadge } from '../components/Labels';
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
import { formatTime } from '../lib/format';

const PAGE = 20;

export function EntitiesPage() {
  const [kind, setKind] = useState<Kind | ''>('ticket');
  const [includeDeleted, setIncludeDeleted] = useState(false);
  const [offset, setOffset] = useState(0);
  const q = useQuery({
    queryKey: ['entities', kind, includeDeleted, offset],
    queryFn: ({ signal }) => api.entities({ kind, limit: PAGE, offset, includeDeleted }, signal),
    placeholderData: keepPreviousData,
  });

  return (
    <>
      <PageHeader
        title="Tickets and articles"
        description="The current version of every indexed entity, most recently updated first. Open one for its enrichment, similar tickets, suggested articles and version history."
      />
      <div className="mb-4 flex flex-wrap items-end gap-4">
        <Field label="Kind" htmlFor="kind">
          <select
            id="kind"
            className={inputClass}
            value={kind}
            onChange={(e) => {
              setKind(e.target.value as Kind | '');
              setOffset(0);
            }}
          >
            <option value="ticket">tickets</option>
            <option value="article">articles</option>
            <option value="">both</option>
          </select>
        </Field>
        <label className="flex items-center gap-2 pb-2 text-sm text-slate-700">
          <input
            type="checkbox"
            checked={includeDeleted}
            onChange={(e) => {
              setIncludeDeleted(e.target.checked);
              setOffset(0);
            }}
          />
          include deleted
        </label>
      </div>
      {q.isPending && <Spinner />}
      {q.isError && (
        <ErrorState message={describeError(q.error)} onRetry={() => void q.refetch()} />
      )}
      {q.data &&
        (q.data.entities.length === 0 ? (
          <EmptyState title="Nothing indexed yet.">
            Produce change events (for example `embedpipe generate --kafka`) and they appear here as
            the pipeline indexes them.
          </EmptyState>
        ) : (
          <Card
            title={`${q.data.offset + 1} to ${q.data.offset + q.data.entities.length} of ${q.data.total}`}
            actions={
              <div className="flex gap-2">
                <Button
                  variant="secondary"
                  disabled={offset === 0}
                  onClick={() => setOffset(Math.max(0, offset - PAGE))}
                >
                  Previous
                </Button>
                <Button
                  variant="secondary"
                  disabled={offset + PAGE >= q.data.total}
                  onClick={() => setOffset(offset + PAGE)}
                >
                  Next
                </Button>
              </div>
            }
          >
            <ul className="divide-y divide-slate-100">
              {q.data.entities.map((e) => (
                <li key={e.entity_id} className="py-3 first:pt-0 last:pb-0">
                  <div className="flex flex-wrap items-center gap-2">
                    <Link
                      to={`/entities/${e.entity_id}`}
                      className="text-sm font-medium text-brand-700 hover:underline"
                    >
                      {e.title || e.entity_id}
                    </Link>
                    <span className="font-mono text-xs text-slate-500">{e.entity_id}</span>
                    <KindBadge kind={e.kind} />
                    <CategoryBadge category={e.category} />
                    <SentimentBadge sentiment={e.sentiment} />
                    {e.deleted && <Badge tone="red">deleted</Badge>}
                    <span className="ml-auto text-xs text-slate-500">
                      v{e.version}, {formatTime(e.updated_at)}
                    </span>
                  </div>
                  {e.summary && <p className="mt-1 text-sm text-slate-600">{e.summary}</p>}
                </li>
              ))}
            </ul>
          </Card>
        ))}
    </>
  );
}
