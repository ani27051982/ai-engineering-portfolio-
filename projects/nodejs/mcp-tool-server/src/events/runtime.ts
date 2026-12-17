// Author: Animesh Kumar Dubey

/** The server's Kafka parts: shared producer, tool-call publisher, incident queue, status read model. */
import { randomUUID } from 'node:crypto';
import type { KafkaSettings } from '../kafka/config.js';
import type { ConsumerClient, KafkaClients } from '../kafka/types.js';
import type { Metrics } from '../metrics.js';
import { startConsumer } from './consumer.js';
import { IncidentRequestQueue, TicketRequestStore } from './incidents.js';
import { BufferedPublisher, SharedProducer, sleep } from './publisher.js';
import { KafkaToolCallSink } from './toolCalls.js';

export interface KafkaRuntime {
  settings: KafkaSettings;
  producer: SharedProducer;
  publisher: BufferedPublisher;
  toolCalls: KafkaToolCallSink;
  incidents: IncidentRequestQueue;
  statusGroup: string;
  statusConsumer: ConsumerClient;
  /** Connects in the background; returns at once and never throws. */
  start(): void;
  /** Graceful shutdown: flush the buffer (bounded wait), stop the status consumer, disconnect. */
  close(timeoutMs?: number): Promise<void>;
  health(): Record<string, unknown>;
}

export function createKafkaRuntime(
  clients: KafkaClients,
  settings: KafkaSettings,
  metrics: Metrics,
  opts: { statusGroup?: string; clock?: () => Date } = {},
): KafkaRuntime {
  const producer = new SharedProducer(clients.producer());
  const publisher = new BufferedPublisher(producer, metrics, {
    bufferMax: settings.bufferMax,
    batchSize: settings.batchSize,
    sendTimeoutMs: settings.sendTimeoutMs,
  });
  const toolCalls = new KafkaToolCallSink(publisher, settings.topics.toolCalls, metrics);
  const store = new TicketRequestStore(opts.clock);
  const incidents = new IncidentRequestQueue(producer, settings.topics, store, metrics, settings.commandTimeoutMs, opts.clock);
  // Every server instance needs every outcome, so each one reads with its own group from the start.
  const statusGroup = opts.statusGroup ?? `${settings.statusGroupPrefix}-${randomUUID().slice(0, 8)}`;
  const statusConsumer = clients.consumer(statusGroup);
  let closed = false;
  let statusRunning = false;

  const runStatusConsumer = async (): Promise<void> => {
    let backoff = 1000;
    while (!closed) {
      try {
        await startConsumer({
          consumer: statusConsumer,
          group: statusGroup,
          topics: [settings.topics.incidentCommands, settings.topics.incidentEvents],
          fromBeginning: true,
          metrics,
          handle: (m) => incidents.handleStatusMessage(m),
        });
        statusRunning = true;
        return;
      } catch (err) {
        console.warn(`kafka status consumer: start failed, retrying in ${backoff} ms: ${err instanceof Error ? err.message : String(err)}`);
        await sleep(backoff);
        backoff = Math.min(backoff * 2, 30_000);
      }
    }
  };

  return {
    settings,
    producer,
    publisher,
    toolCalls,
    incidents,
    statusGroup,
    statusConsumer,
    start() {
      producer.ensureConnected().catch((err: unknown) => {
        console.warn(`kafka producer: not connected yet (${err instanceof Error ? err.message : String(err)}); events are buffered`);
      });
      void runStatusConsumer();
    },
    async close(timeoutMs = 5000) {
      closed = true;
      await publisher.close(timeoutMs);
      await Promise.allSettled([statusConsumer.disconnect(), producer.disconnect()]);
    },
    health() {
      return {
        enabled: true,
        brokers: settings.brokers,
        producer_connected: producer.connected,
        buffer_depth: publisher.depth,
        status_consumer_running: statusRunning,
        ticket_requests: store.countByStatus(),
      };
    },
  };
}
