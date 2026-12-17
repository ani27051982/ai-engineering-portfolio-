// Author: Animesh Kumar Dubey

/**
 * The small Kafka client interface this project uses. KafkaJsClient (kafkajs.ts) implements it
 * against a real broker; InMemoryKafka (memory.ts) implements it in process for unit tests and the
 * offline demo. Everything above this interface (relay, consumer runners, dead-letter recorder,
 * lag) is the same code for both.
 */

export type WireHeaders = Record<string, string>;

export interface OutgoingRecord {
  key: string;
  value: string;
  headers: WireHeaders;
}

export interface TopicBatch {
  topic: string;
  messages: OutgoingRecord[];
}

export interface RecordAck {
  topic: string;
  partition: number;
  /** Offset of the first record of this batch in that partition, as the broker reports it. */
  baseOffset: string;
}

export interface IncomingRecord {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  value: string | null;
  headers: WireHeaders;
  timestamp: string;
}

export interface ProducerPort {
  connect(): Promise<void>;
  /** Resolves once the broker has acknowledged every record (acks=all); rejects if any was not written. */
  send(batches: TopicBatch[]): Promise<RecordAck[]>;
  disconnect(): Promise<void>;
}

export type RecordHandler = (record: IncomingRecord, heartbeat: () => Promise<void>) => Promise<void>;

export interface ConsumerPort {
  connect(): Promise<void>;
  /** fromBeginning applies only when the group has no committed offset for a partition. */
  subscribe(topics: string[], fromBeginning: boolean): Promise<void>;
  /**
   * Starts delivery in the background and resolves once started. Records of one partition are
   * handed to handler one at a time, in offset order. Offsets are never committed automatically.
   * If handler rejects, the record is delivered again (from the last committed offset after a restart).
   */
  run(handler: RecordHandler): Promise<void>;
  /** Commits the next offset to read for one partition. */
  commit(topic: string, partition: number, nextOffset: string): Promise<void>;
  /** Stops delivery after the record in progress, leaves the group and closes the connection. */
  disconnect(): Promise<void>;
}

export interface PartitionOffsets {
  partition: number;
  low: string;
  high: string;
}

export interface CommittedOffset {
  topic: string;
  partition: number;
  /** "-1" when the group has not committed anything for the partition. */
  offset: string;
}

export interface TopicSpec {
  topic: string;
  numPartitions: number;
  replicationFactor: number;
}

export interface AdminPort {
  connect(): Promise<void>;
  /** Creates the topics that do not exist yet. */
  createTopics(topics: TopicSpec[]): Promise<void>;
  topicOffsets(topic: string): Promise<PartitionOffsets[]>;
  groupOffsets(groupId: string, topics: string[]): Promise<CommittedOffset[]>;
  listTopics(): Promise<string[]>;
  /** Deletes the named topics that exist. Used by the integration tests to clean up after a run. */
  deleteTopics(topics: string[]): Promise<void>;
  listGroups(): Promise<string[]>;
  /** Deletes the named consumer groups. The groups must have no active members. */
  deleteGroups(groupIds: string[]): Promise<void>;
  disconnect(): Promise<void>;
}

export interface KafkaPort {
  readonly name: string;
  producer(): ProducerPort;
  consumer(groupId: string): ConsumerPort;
  admin(): AdminPort;
}
