// Author: Animesh Kumar Dubey

/**
 * Wiring: builds the service from settings. Postgres when DATABASE_URL is set (support tables,
 * commerce schema, pgvector help centre and customer memory), Redis when REDIS_URL is set, Kafka when
 * KAFKA_BOOTSTRAP_SERVERS is set; each falls back to an in-process implementation otherwise.
 */
import type pg from "pg";
import type { Settings } from "./config.js";
import { createPool } from "./db/pool.js";
import { migrate } from "./db/migrate.js";
import { MemorySupportStore } from "./store/memory.js";
import { PostgresSupportStore } from "./store/postgres.js";
import { MemoryCommerceStore } from "./commerce/memory.js";
import { PostgresCommerceStore } from "./commerce/postgres.js";
import { generateDataset } from "./commerce/dataset.js";
import { MemoryHelpCenter } from "./helpcenter/search.js";
import { PostgresHelpCenter } from "./helpcenter/postgres.js";
import { InMemoryCustomerMemory, PostgresCustomerMemory } from "./agents/memory.js";
import { MemoryPlatform } from "./platform/memory.js";
import { RedisPlatform } from "./platform/redis.js";
import type { Platform } from "./platform/types.js";
import { KafkaBus, MemoryBus, type EventBus } from "./events/bus.js";
import { ensureTopics } from "./events/kafka.js";
import { createEmbedder, createModel } from "./llm/factory.js";
import type { ChatModel, FetchLike } from "./llm/types.js";
import { businessClock, type Clock } from "./util/clock.js";
import { randomIds, type IdGenerator } from "./util/ids.js";
import { createLogger, type Logger } from "./util/logger.js";
import { SupportService } from "./service.js";

export interface AppOverrides {
  model?: ChatModel;
  clock?: Clock;
  ids?: IdGenerator;
  log?: Logger;
  fetchImpl?: FetchLike;
  bus?: EventBus;
  platform?: Platform;
  /** Skip Kafka even when it is configured (the CLI's chat and eval). */
  noKafka?: boolean;
}

export interface App {
  service: SupportService;
  settings: Settings;
  pool?: pg.Pool;
  close(): Promise<void>;
}

export async function buildApp(settings: Settings, o: AppOverrides = {}): Promise<App> {
  const log = o.log ?? createLogger(settings.logLevel);
  const embedder = createEmbedder(settings.llm, o.fetchImpl);
  const model = o.model ?? createModel(settings.llm, settings.llm.provider, o.fetchImpl);
  const closers: (() => Promise<void>)[] = [];

  let pool: pg.Pool | undefined;
  let deps: Pick<ConstructorParameters<typeof SupportService>[0], "store" | "commerce" | "help" | "memory">;
  if (settings.databaseUrl) {
    pool = createPool(settings.databaseUrl, {
      max: settings.dbPoolMax,
      ...(settings.databaseCaCert ? { caCert: settings.databaseCaCert } : {}),
    });
    const p = pool;
    closers.push(() => p.end());
    if (settings.dbMigrate) {
      const applied = await migrate(
        settings.databaseUrl,
        settings.databaseCaCert ? { caCert: settings.databaseCaCert } : {},
      );
      if (applied.length) log.info("migrations applied", { applied });
    }
    deps = {
      store: new PostgresSupportStore(pool),
      commerce: new PostgresCommerceStore(pool),
      help: new PostgresHelpCenter(pool, embedder),
      memory: new PostgresCustomerMemory(pool, embedder),
    };
  } else {
    deps = {
      store: new MemorySupportStore(),
      commerce: new MemoryCommerceStore(generateDataset({ businessDate: settings.businessDate })),
      help: await MemoryHelpCenter.build(embedder),
      memory: new InMemoryCustomerMemory(embedder),
    };
  }

  let platform = o.platform;
  if (!platform) {
    platform = settings.redisUrl
      ? await RedisPlatform.connect(settings.redisUrl, settings.redisKeyPrefix, settings.redisCaCert)
      : new MemoryPlatform();
    const pl = platform;
    closers.push(() => pl.close());
  }

  let bus = o.bus;
  if (!bus) {
    if (settings.kafka.bootstrapServers.length && !o.noKafka) {
      if (settings.kafka.createTopics) await ensureTopics(settings.kafka);
      bus = await KafkaBus.connect(settings.kafka);
    } else {
      bus = new MemoryBus(settings.kafka.topicPrefix);
    }
    const b = bus;
    closers.push(() => b.close());
  }

  const service = new SupportService({
    settings,
    ...deps,
    platform,
    bus,
    model,
    embedder,
    clock: o.clock ?? businessClock(settings.businessDate),
    ids: o.ids ?? randomIds,
    log,
  });
  return {
    service,
    settings,
    ...(pool ? { pool } : {}),
    close: async () => {
      for (const c of closers.reverse()) await c().catch(() => undefined);
    },
  };
}
