// Page listing dead-lettered messages with their errors and a button to replay
// each one once.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Link } from 'react-router';
import { api, keys } from '../api/orders';
import type { DeadLetter } from '../api/types';
import {
  Badge,
  Button,
  Card,
  EmptyState,
  ErrorState,
  JsonBlock,
  LoadingState,
  PageHeader,
} from '../components/ui';
import { formatDateTime } from '../lib/format';

export function DeadLettersPage() {
  const letters = useQuery({
    queryKey: keys.deadLetters,
    queryFn: api.deadLetters,
    refetchInterval: 5_000,
  });
  return (
    <>
      <PageHeader
        title="Dead letters"
        description="Messages that failed every delivery attempt or could not be parsed (poison). When a saga command dies, the saga cancels the order and undoes its completed steps. If the command that undoes a step dies, the order stays on hold until it is replayed. A replay puts the original message back on its topic, once; a command goes back only while its order still waits for it. Payment tokens, addresses and free text are hidden."
      />
      {letters.isPending ? (
        <LoadingState />
      ) : letters.isError ? (
        <ErrorState error={letters.error} onRetry={() => void letters.refetch()} />
      ) : letters.data.length === 0 ? (
        <EmptyState title="No dead letters">
          The carrier outage scenario on the Place order page produces one.
        </EmptyState>
      ) : (
        <div className="space-y-4">
          {letters.data.map((d) => (
            <DeadLetterItem key={d.id} letter={d} />
          ))}
        </div>
      )}
    </>
  );
}

function DeadLetterItem({ letter }: { letter: DeadLetter }) {
  const queryClient = useQueryClient();
  const replay = useMutation({
    mutationFn: () => api.replayDeadLetter(letter.id),
    onSettled: () => queryClient.invalidateQueries({ queryKey: keys.deadLetters }),
  });
  const orderId =
    letter.headers.orderId ?? (letter.payload as { orderId?: string } | null)?.orderId;
  return (
    <Card
      title={
        <span className="flex flex-wrap items-center gap-2">
          <span className="font-mono">#{letter.id}</span>
          <span className="font-mono">{letter.type}</span>
          <Badge>{letter.topic}</Badge>
          {letter.replayedAt === null ? (
            <Badge tone="red">not replayed</Badge>
          ) : (
            <Badge tone="green">
              replayed {formatDateTime(letter.replayedAt)}
              {letter.replayedBy && ` by ${letter.replayedBy}`}
            </Badge>
          )}
        </span>
      }
      actions={
        <Button
          variant="secondary"
          disabled={letter.replayedAt !== null || replay.isPending}
          onClick={() => {
            if (
              window.confirm(
                `Replay ${letter.type} #${letter.id} onto ${letter.topic}? This can be done once.`,
              )
            )
              replay.mutate();
          }}
        >
          {replay.isPending ? 'Replaying...' : 'Replay once'}
        </Button>
      }
    >
      <dl className="grid gap-3 text-sm sm:grid-cols-4">
        <div>
          <dt className="text-xs text-slate-500 uppercase">Attempts</dt>
          <dd className="font-medium tabular-nums">{letter.attempts}</dd>
        </div>
        <div className="sm:col-span-2">
          <dt className="text-xs text-slate-500 uppercase">Last error</dt>
          <dd className="font-medium text-red-700">{letter.lastError ?? '-'}</dd>
        </div>
        <div>
          <dt className="text-xs text-slate-500 uppercase">Dead-lettered</dt>
          <dd>{formatDateTime(letter.deadAt)}</dd>
        </div>
      </dl>
      {orderId && (
        <p className="mt-2 text-sm">
          Order{' '}
          <Link className="font-mono text-blue-700 hover:underline" to={`/orders/${orderId}`}>
            {orderId}
          </Link>
        </p>
      )}
      {replay.isError && (
        <div className="mt-3">
          <ErrorState error={replay.error} />
        </div>
      )}
      <details className="mt-3">
        <summary className="cursor-pointer text-xs text-slate-500">Payload and headers</summary>
        <div className="mt-2 grid gap-3 md:grid-cols-2">
          <JsonBlock value={letter.payload} label="Payload" />
          <JsonBlock value={letter.headers} label="Headers" />
        </div>
      </details>
    </Card>
  );
}
