// React page that lists the tenant's dead letter records and shows each
// record's error headers.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { useState } from 'react';

import { describeError } from '../api/client';
import { api } from '../api/embedpipe';
import type { DeadLetter } from '../api/types';
import { Badge, Button, Card, EmptyState, ErrorState, PageHeader, Spinner } from '../components/ui';
import { formatTime } from '../lib/format';

function prettyPayload(payload: string): string {
  try {
    return JSON.stringify(JSON.parse(payload), null, 2);
  } catch {
    return payload;
  }
}

function Letter({ d }: { d: DeadLetter }) {
  const [open, setOpen] = useState(false);
  return (
    <li className="py-3 first:pt-0 last:pb-0">
      <div className="flex flex-wrap items-center gap-2">
        <Badge tone="red">{d.reason}</Badge>
        <span className="text-xs text-slate-600">stage {d.stage}</span>
        {d.entity_id && <span className="font-mono text-xs text-slate-700">{d.entity_id}</span>}
        <span className="font-mono text-xs text-slate-500">
          {d.topic}/{d.partition}@{d.offset}
        </span>
        <span className="text-xs text-slate-500">
          {d.attempts} attempt{d.attempts === 1 ? '' : 's'}
        </span>
        <span className="ml-auto text-xs text-slate-500">{formatTime(d.failed_at)}</span>
      </div>
      <p className="mt-1 text-sm text-slate-800">
        <span className="font-medium">{d.error_type}:</span> {d.error_message}
      </p>
      <Button
        variant="ghost"
        className="mt-1 px-0"
        onClick={() => setOpen(!open)}
        aria-expanded={open}
      >
        {open ? 'Hide record' : 'Show record'}
      </Button>
      {open && (
        <div className="mt-2 grid gap-3 lg:grid-cols-2">
          <div>
            <p className="mb-1 text-xs font-medium text-slate-600">Headers</p>
            <dl className="rounded-md bg-slate-50 p-3 font-mono text-xs">
              {Object.entries(d.headers)
                .sort(([a], [b]) => a.localeCompare(b))
                .map(([k, v]) => (
                  <div key={k} className="flex gap-2">
                    <dt className="text-slate-500">{k}</dt>
                    <dd className="break-all text-slate-800">{v}</dd>
                  </div>
                ))}
            </dl>
          </div>
          <div>
            <p className="mb-1 text-xs font-medium text-slate-600">Key {d.key}</p>
            <pre className="max-h-80 overflow-auto rounded-md bg-slate-900 p-3 text-xs text-slate-100">
              {prettyPayload(d.payload)}
            </pre>
          </div>
        </div>
      )}
    </li>
  );
}

export function DLQPage() {
  const q = useQuery({
    queryKey: ['dlq'],
    queryFn: ({ signal }) => api.deadLetters(100, signal),
    refetchInterval: 10_000,
  });
  return (
    <>
      <PageHeader
        title="Dead letters"
        description="Records the pipeline could not index: poison messages, schema violations and failures that outlasted the retries. Each one is also on emb.cdc.events.dlt with dlt-* headers; the offset was committed so the partition kept moving."
      />
      {q.isPending && <Spinner />}
      {q.isError && (
        <ErrorState message={describeError(q.error)} onRetry={() => void q.refetch()} />
      )}
      {q.data &&
        (q.data.dead_letters.length === 0 ? (
          <EmptyState title="No dead letters for this tenant." />
        ) : (
          <Card
            title={`${q.data.dead_letters.length} most recent`}
            actions={
              q.data.includes_unattributed ? (
                <Badge tone="purple" title="this tenant is an operator">
                  includes records with no tenant
                </Badge>
              ) : undefined
            }
          >
            <ul className="divide-y divide-slate-100">
              {q.data.dead_letters.map((d) => (
                <Letter key={d.id} d={d} />
              ))}
            </ul>
          </Card>
        ))}
    </>
  );
}
