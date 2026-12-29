// Author: Animesh Kumar Dubey

/** The server's Kafka parts: shared producer, tool-call publisher, incident queue, status read model. */
import { randomUUID } from 'node:crypto';
import type { KafkaSettings } from '../kafka/config.js';
import type { ConsumerClient, KafkaClients } from '../kafka/types.js';
import type { Metrics } from '../metrics.js';
import type { TicketSink } from '../tools/tickets.js';
import { startConsumer } from './consumer.js';
import { IncidentRequestQueue, TicketRequestStore } from './incidents.js';
import { BufferedPublisher, SharedProducer, sleep } from './publisher.js';
import { KafkaToolCallSink } from './toolCalls.js';

const MIN_BACKOFF_MS = 1_000;
const MAX_BACKOFF_MS = 30_000;
/** A consumer that ran this long was fine: the wait after its stop starts from the beginning again. */
const HEALTHY_RUN_MS = 60_000;

export interface KafkaRuntime {
  settings: KafkaSettings;
  producer: SharedProducer;
  publisher: BufferedPublisher;
  toolCalls: KafkaToolCallSink;
  incidents: IncidentRequestQueue;
  statusGroup: string;
  readonly statusConsumer: ConsumerClient;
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
  opts: { statusGroup?: string; clock?: () => Date; findRequest?: TicketSink['findRequest'] } = {},
): KafkaRuntime {
  const producer = new SharedProducer(clients.producer());
  const publisher = new BufferedPublisher(producer, metrics, {
    bufferMax: settings.bufferMax,
    batchSize: settings.batchSize,
    sendTimeoutMs: settings.sendTimeoutMs,
  });
  const toolCalls = new KafkaToolCallSink(publisher, settings.topics.toolCalls, metrics);
  const store = new TicketRequestStore(opts.clock);
  const incidents = new IncidentRequestQueue(producer, settings.topics, store, metrics, settings.commandTimeoutMs, opts.clock, opts.findRequest);
  // Every server instance needs every outcome, so each one reads with its own group from the start.
  const statusGroup = opts.statusGroup ?? `${settings.statusGroupPrefix}-${randomUUID().slice(0, 8)}`;
  // Replaced by a new one when it stopped for good.
  let statusConsumer = clients.consumer(statusGroup);
  let closed = false;
  let statusRunning = false;

  const runStatusConsumer = async (backoff = MIN_BACKOFF_MS): Promise<void> => {
    while (!closed) {
      // Each consumer is started once and replaced once, whether its start failed or it stopped later.
      const consumer = statusConsumer;
      let stopped = false;
      let startedAt = 0;
      const replace = (what: string, err: unknown): void => {
        stopped = true;
        statusRunning = false;
        console.warn(`kafka status consumer: ${what} in ${backoff} ms: ${err instanceof Error ? err.message : String(err)}`);
        void consumer.disconnect().catch(() => undefined);
        statusConsumer = clients.consumer(statusGroup);
      };
      try {
        await startConsumer({
          consumer,
          group: statusGroup,
          topics: [settings.topics.incidentCommands, settings.topics.incidentEvents],
          fromBeginning: true,
          metrics,
          handle: (m) => incidents.handleStatusMessage(m),
          onStopped: (err) => {
            if (stopped || closed) return;
            if (startedAt > 0 && Date.now() - startedAt >= HEALTHY_RUN_MS) backoff = MIN_BACKOFF_MS;
            replace('stopped, starting a new one', err);
            void sleep(backoff).then(() => runStatusConsumer(Math.min(backoff * 2, MAX_BACKOFF_MS)));
          },
        });
        statusRunning = !stopped;
        startedAt = Date.now();
        return;
      } catch (err) {
        if (stopped || closed) return;
        replace('start failed, retrying', err);
        await sleep(backoff);
        backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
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
    get statusConsumer() {
      return statusConsumer;
    },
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
        producer_connected: producer.connected,
        buffer_depth: publisher.depth,
        status_consumer_running: statusRunning,
        ticket_requests: store.countByStatus(),
      };
    },
  };
}
