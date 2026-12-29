// Author: Animesh Kumar Dubey

/**
 * The small Kafka client interface this project depends on.
 *
 * Everything else (publisher, verifier, ticket worker, status read model) is written against these
 * types, so unit tests run on the in-memory broker in memory.ts and production runs on the kafkajs
 * adapter in kafkajs.ts. Keys, values and header values are strings: every message is JSON.
 */

export type Headers = Record<string, string>;

export interface OutgoingMessage {
  /** The partition key; null spreads records over partitions (only dead-lettered records without a key). */
  key: string | null;
  value: string;
  headers: Headers;
}

export interface IncomingMessage {
  topic: string;
  partition: number;
  /** Kafka offsets are int64; kept as a decimal string like kafkajs does. */
  offset: string;
  key: string | null;
  value: string | null;
  headers: Headers;
}

export interface ProducerClient {
  connect(): Promise<void>;
  /** Resolves once every message is acknowledged by all in-sync replicas (acks=all). */
  send(topic: string, messages: OutgoingMessage[]): Promise<void>;
  disconnect(): Promise<void>;
}

export interface ConsumerClient {
  connect(): Promise<void>;
  subscribe(topics: string[], fromBeginning: boolean): Promise<void>;
  /**
   * Starts delivering messages one at a time per partition. Offsets are never committed
   * automatically; the handler's caller commits after processing succeeds.
   */
  run(handler: (message: IncomingMessage) => Promise<void>): Promise<void>;
  /** Commits `nextOffset` (the offset of the next message to read) for one partition. */
  commit(topic: string, partition: number, nextOffset: string): Promise<void>;
  /** Called with the consumer lag per partition after each fetched batch, when the client reports it. */
  onLag?(listener: (topic: string, partition: number, lag: number) => void): void;
  /** Called when the consumer stopped after an error the client does not retry: nothing is read any more. */
  onStopped?(listener: (err: Error) => void): void;
  disconnect(): Promise<void>;
}

export interface KafkaClients {
  producer(): ProducerClient;
  consumer(groupId: string): ConsumerClient;
}

/** The next offset to commit after processing `offset`. */
export function nextOffset(offset: string): string {
  return (BigInt(offset) + 1n).toString();
}
