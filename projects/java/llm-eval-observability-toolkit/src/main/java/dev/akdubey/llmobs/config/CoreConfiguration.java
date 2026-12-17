package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.alerts.AlertEngine;
import dev.akdubey.llmobs.alerts.AlertLock;
import dev.akdubey.llmobs.evals.CachedJudge;
import dev.akdubey.llmobs.evals.Evaluators;
import dev.akdubey.llmobs.evals.InMemoryJudgeCache;
import dev.akdubey.llmobs.evals.Judge;
import dev.akdubey.llmobs.evals.JudgeCache;
import dev.akdubey.llmobs.evals.ModelJudge;
import dev.akdubey.llmobs.evals.OnlineEvaluator;
import dev.akdubey.llmobs.evals.StandInJudge;
import dev.akdubey.llmobs.ingest.Collector;
import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.ingest.LocalRateLimiter;
import dev.akdubey.llmobs.ingest.RateLimiter;
import dev.akdubey.llmobs.ingest.SpanListener;
import dev.akdubey.llmobs.ingest.SpanValidator;
import dev.akdubey.llmobs.offline.Gate;
import dev.akdubey.llmobs.query.MetricsSummary;
import dev.akdubey.llmobs.query.TraceQueries;
import dev.akdubey.llmobs.sdk.HttpTransport;
import dev.akdubey.llmobs.sdk.llm.AnthropicProvider;
import dev.akdubey.llmobs.sdk.llm.OpenAiProvider;
import dev.akdubey.llmobs.sdk.llm.StandInSpec;
import dev.akdubey.llmobs.store.InMemoryStore;
import dev.akdubey.llmobs.store.Store;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;

/**
 * Wires the service: shared rule files, the evaluator set and judge, the collector, the online evaluator, the
 * alert engine and the query services. Store-specific beans (Postgres store, Redis cache, rate limiter and lock,
 * Kafka relay and consumer) come from {@link PostgresConfiguration}, {@link RedisConfiguration} and
 * {@code KafkaConfiguration}; the in-memory or local defaults here are used when those profiles are off.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
public class CoreConfiguration {

    private static final Logger log = LoggerFactory.getLogger(CoreConfiguration.class);

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    PriceTable priceTable() {
        return PriceTable.load();
    }

    @Bean
    EvaluatorSettings evaluatorSettings() {
        return EvaluatorSettings.load();
    }

    @Bean
    AlertRules alertRules() {
        return AlertRules.load();
    }

    @Bean
    GateThresholds gateThresholds() {
        return GateThresholds.load();
    }

    @Bean
    StandInSpec standInSpec() {
        return StandInSpecs.load();
    }

    @Bean
    LlmobsMetrics llmobsMetrics(MeterRegistry registry) {
        return new LlmobsMetrics(registry);
    }

    @Bean
    @Profile("!" + StoreProfiles.POSTGRES)
    Store inMemoryStore() {
        log.info("store=in-memory (set DATABASE_URL for Postgres)");
        return new InMemoryStore();
    }

    @Bean
    @Profile("!" + StoreProfiles.REDIS)
    JudgeCache inMemoryJudgeCache() {
        return new InMemoryJudgeCache();
    }

    @Bean
    @Profile("!" + StoreProfiles.REDIS)
    RateLimiter localRateLimiter(LlmobsProperties p) {
        return new LocalRateLimiter(p.ingestRatePerSecond(), p.ingestBurst());
    }

    @Bean
    @Profile("!" + StoreProfiles.REDIS)
    AlertLock localAlertLock() {
        return AlertLock.local();
    }

    /** The stand-in judge unless llmobs.judge names a provider whose API key is set. */
    @Bean
    Judge judge(LlmobsProperties p, EvaluatorSettings settings, JudgeCache cache,
                @Value("${OPENAI_API_KEY:}") String openAiKey, @Value("${ANTHROPIC_API_KEY:}") String anthropicKey) {
        Judge base = new StandInJudge(settings);
        HttpTransport http = HttpTransport.jdk(Duration.ofSeconds(30));
        if ("openai".equals(p.judge()) && !openAiKey.isBlank()) {
            base = new ModelJudge(new OpenAiProvider(p.openaiBaseUrl(), openAiKey, http),
                    p.judgeModel() == null || p.judgeModel().isBlank() ? "gpt-4o-mini" : p.judgeModel());
        } else if ("anthropic".equals(p.judge()) && !anthropicKey.isBlank()) {
            base = new ModelJudge(new AnthropicProvider(p.anthropicBaseUrl(), anthropicKey, http),
                    p.judgeModel() == null || p.judgeModel().isBlank() ? "claude-sonnet-5-5" : p.judgeModel());
        } else if (!"standin".equals(p.judge())) {
            log.warn("judge={} requested but its API key is not set; using the offline stand-in judge", p.judge());
        }
        log.info("judge={}", base.id());
        return new CachedJudge(base, cache);
    }

    @Bean
    Evaluators evaluators(EvaluatorSettings settings, Judge judge) {
        return new Evaluators(settings, judge);
    }

    @Bean
    OnlineEvaluator onlineEvaluator(Evaluators evaluators, Store store, LlmobsMetrics metrics, Clock clock) {
        return new OnlineEvaluator(evaluators, store, metrics, clock);
    }

    static boolean kafkaOn(Environment env) {
        return Arrays.asList(env.getActiveProfiles()).contains(StoreProfiles.KAFKA);
    }

    @Bean
    Collector collector(Store store, PriceTable prices, LlmobsMetrics metrics, ObjectMapper json, Clock clock,
                        LlmobsProperties p, Environment env, OnlineEvaluator online) {
        boolean kafka = kafkaOn(env);
        Collector c = new Collector(store, new SpanValidator(), prices, metrics, json, clock,
                kafka ? p.kafka().spansTopic() : null);
        if (!kafka && p.onlineEvalsInProcess()) {
            c.setListener(p.onlineEvalsAsync() ? asyncListener(online) : online::evaluateAll);
            log.info("online evaluation in-process async={}", p.onlineEvalsAsync());
        }
        metrics.outboxPending(store::outboxPending);
        return c;
    }

    /** One worker with a bounded queue: when evaluation falls behind, new spans are skipped, never ingest. */
    private static SpanListener asyncListener(OnlineEvaluator online) {
        ExecutorService pool = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(10_000),
                Thread.ofVirtual().name("online-evals").factory(), (r, e) -> log.warn("online eval queue full, skipped"));
        return spans -> pool.execute(() -> {
            try {
                online.evaluateAll(spans);
            } catch (RuntimeException e) {
                log.error("online evaluation failed spans={} error={}", spans.size(), e.toString());
            }
        });
    }

    @Bean
    AlertEngine alertEngine(AlertRules rules, Store store, AlertLock lock, LlmobsMetrics metrics, ObjectMapper json,
                            LlmobsProperties p, Environment env) {
        return new AlertEngine(rules, store, lock, metrics, json, kafkaOn(env) ? p.kafka().alertsTopic() : null);
    }

    @Bean
    TraceQueries traceQueries(Store store) {
        return new TraceQueries(store);
    }

    @Bean
    MetricsSummary metricsSummary(Store store) {
        return new MetricsSummary(store);
    }

    @Bean
    Gate gate(GateThresholds thresholds) {
        return new Gate(thresholds);
    }
}
