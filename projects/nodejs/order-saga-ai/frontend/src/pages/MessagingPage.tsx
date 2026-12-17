// Page showing outbox relay and consumer counters, with Kafka lag or database
// queue depth.
//
// Author: Animesh Kumar Dubey

import { useQuery } from '@tanstack/react-query';
import { api, keys } from '../api/orders';
import {
  Badge,
  Card,
  ErrorState,
  LoadingState,
  PageHeader,
  Stat,
  Table,
  Td,
  Th,
} from '../components/ui';

export function MessagingPage() {
  const stats = useQuery({
    queryKey: keys.messaging,
    queryFn: api.messagingStats,
    refetchInterval: 5_000,
  });
  if (stats.isPending) return <LoadingState label="Reading /messaging/stats" />;
  if (stats.isError) return <ErrorState error={stats.error} onRetry={() => void stats.refetch()} />;
  const s = stats.data;
  const kafka = s.transport === 'kafka';
  return (
    <>
      <PageHeader
        title="Messaging"
        description={
          kafka
            ? 'Kafka transport: the outbox relay publishes with an idempotent producer, each service consumes in its own group and commits offsets after its database transaction.'
            : 'Database queue transport (the offline default). The same consumers, outbox and saga run on Kafka when MESSAGE_TRANSPORT=kafka.'
        }
        actions={<Badge tone="blue">{kafka ? 'Kafka' : 'database queue'}</Badge>}
      />
      <dl className="grid grid-cols-2 gap-4 md:grid-cols-4">
        <Stat label="Outbox pending" value={s.relay.pending} />
        {s.relay.published !== undefined && (
          <Stat label="Relay published" value={s.relay.published} />
        )}
        {s.relay.sendErrors !== undefined && (
          <Stat
            label="Send errors"
            value={s.relay.sendErrors}
            tone={s.relay.sendErrors > 0 ? 'red' : undefined}
          />
        )}
        {s.relay.rejectedOnProduce !== undefined && (
          <Stat label="Rejected on produce" value={s.relay.rejectedOnProduce} />
        )}
        {s.deadLetterRecorder && (
          <Stat label="Dead letters recorded" value={s.deadLetterRecorder.recorded} />
        )}
      </dl>

      <Card title="Consumers (this process)" className="mt-6">
        <Table label="Consumers">
          <thead>
            <tr>
              <Th>Consumer</Th>
              <Th>Topic</Th>
              <Th className="text-right">Processed</Th>
              <Th className="text-right">Duplicates</Th>
              <Th className="text-right">Retried</Th>
              <Th className="text-right">Dead-lettered</Th>
              <Th className="text-right">Poison</Th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-100">
            {s.consumers.map((c) => (
              <tr key={c.name}>
                <Td className="font-medium">{c.name}</Td>
                <Td className="font-mono text-xs">{c.topic}</Td>
                <Td className="text-right tabular-nums">{c.processed}</Td>
                <Td className="text-right tabular-nums">{c.duplicates}</Td>
                <Td className="text-right tabular-nums">{c.retried}</Td>
                <Td
                  className={`text-right tabular-nums ${c.deadLettered > 0 ? 'text-red-700' : ''}`}
                >
                  {c.deadLettered}
                </Td>
                <Td className="text-right tabular-nums">{c.poison}</Td>
              </tr>
            ))}
          </tbody>
        </Table>
        {s.consumers.length === 0 && (
          <p className="text-sm text-slate-500">
            This process runs no consumers (PROCESS_ROLE=api); the workers do.
          </p>
        )}
      </Card>

      <Card title={kafka ? 'Consumer group lag' : 'Queue depth per topic'} className="mt-6">
        {s.lag === null ? (
          <p className="text-sm text-amber-800">
            Lag is unavailable: {s.lagError ?? 'the broker could not be asked'}.
          </p>
        ) : (
          <Table label="Lag">
            <thead>
              <tr>
                <Th>{kafka ? 'Group' : 'Consumer'}</Th>
                <Th>Topic</Th>
                <Th className="text-right">Lag</Th>
                {kafka && <Th>Partitions (committed / high)</Th>}
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-100">
              {s.lag.map((g) => (
                <tr key={`${g.group}-${g.topic}`}>
                  <Td className="font-mono text-xs">{g.group}</Td>
                  <Td className="font-mono text-xs">{g.topic}</Td>
                  <Td className={`text-right tabular-nums ${g.lag > 0 ? 'text-amber-700' : ''}`}>
                    {g.lag}
                  </Td>
                  {kafka && (
                    <Td className="font-mono text-xs">
                      {g.partitions
                        .map((p) => `p${p.partition}: ${p.committed} / ${p.high}`)
                        .join(', ') || '-'}
                    </Td>
                  )}
                </tr>
              ))}
            </tbody>
          </Table>
        )}
      </Card>
    </>
  );
}
