package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.alerts.AlertEngine;
import dev.akdubey.llmobs.evals.BackgroundEvaluation;
import dev.akdubey.llmobs.evals.CachedJudge;
import dev.akdubey.llmobs.evals.CountingJudge;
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
import dev.akdubey.llmobs.ingest.SpanValidator;
import dev.akdubey.llmobs.offline.Gate;
import dev.akdubey.llmobs.query.MetricsSummary;
import dev.akdubey.llmobs.query.TraceQueries;
import dev.akdubey.llmobs.sdk.HttpTransport;
import dev.akdubey.llmobs.sdk.llm.AnthropicProvider;
import dev.akdubey.llmobs.sdk.llm.OpenAiProvider;
import dev.akdubey.llmobs.sdk.llm.StandInSpec;
import dev.akdubey.llmobs.store.InMemoryStore;
import dev.akdubey.llmobs.store.BoundedProbe;
import dev.akdubey.llmobs.store.Store;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

/**
 * Wires the service: shared rule files, the evaluator set and judge, the collector, the online evaluator, the
 * alert engine and the query services. Store-specific beans (Postgres store, Redis cache and rate limiter,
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
    LlmobsMetrics llmobsMetrics(MeterRegistry registry, EvaluatorSettings settings, PriceTable prices) {
        return new LlmobsMetrics(registry, settings.routes().keySet(), prices.models().keySet());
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

    /** The stand-in judge unless llmobs.judge names a provider; its API key must then be set. */
    @Bean
    Judge judge(LlmobsProperties p, EvaluatorSettings settings, JudgeCache cache, LlmobsMetrics metrics,
                @Value("${OPENAI_API_KEY:}") String openAiKey, @Value("${ANTHROPIC_API_KEY:}") String anthropicKey) {
        Judge base = new StandInJudge(settings);
        HttpTransport http = HttpTransport.jdk(Duration.ofSeconds(30));
        if ("openai".equals(p.judge())) {
            requireKey("OPENAI_API_KEY", openAiKey, p);
            base = new ModelJudge(new OpenAiProvider(p.openaiBaseUrl(), openAiKey, http),
                    p.judgeModel() == null || p.judgeModel().isBlank() ? "gpt-4o-mini" : p.judgeModel());
        } else if ("anthropic".equals(p.judge())) {
            requireKey("ANTHROPIC_API_KEY", anthropicKey, p);
            base = new ModelJudge(new AnthropicProvider(p.anthropicBaseUrl(), anthropicKey, http),
                    p.judgeModel() == null || p.judgeModel().isBlank() ? "claude-sonnet-5-5" : p.judgeModel());
        }
        log.info("judge={}", base.id());
        return new CachedJudge(new CountingJudge(base, metrics), cache);
    }

    /** Falling back to the stand-in would show its scores under the name of a model that was never asked. */
    private static void requireKey(String variable, String key, LlmobsProperties p) {
        if (key.isBlank()) {
            throw new ConfigException("LLMOBS_JUDGE=" + p.judge() + " needs " + variable);
        }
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
            c.setListener(p.onlineEvalsAsync() ? new BackgroundEvaluation(online) : online::evaluateAll);
            log.info("online evaluation in-process async={}", p.onlineEvalsAsync());
        }
        metrics.outboxPending(new BoundedProbe<>(store::outboxPending, 0L)::get);
        return c;
    }

    /**
     * A thread per scheduled job. Spring's default for virtual threads runs every fixed-delay job on one thread, so a
     * long outbox backlog would hold up the alert evaluation.
     */
    @Bean
    ThreadPoolTaskScheduler taskScheduler() {
        ThreadPoolTaskScheduler s = new ThreadPoolTaskScheduler();
        s.setPoolSize(3);
        s.setThreadNamePrefix("llmobs-jobs-");
        s.setWaitForTasksToCompleteOnShutdown(true);
        s.setAwaitTerminationSeconds(20);
        return s;
    }

    @Bean
    AlertEngine alertEngine(AlertRules rules, Store store, LlmobsMetrics metrics, ObjectMapper json,
                            LlmobsProperties p, Environment env) {
        return new AlertEngine(rules, store, metrics, json, kafkaOn(env) ? p.kafka().alertsTopic() : null);
    }

    @Bean
    TraceQueries traceQueries(Store store) {
        return new TraceQueries(store);
    }

    @Bean
    MetricsSummary metricsSummary(Store store, Clock clock) {
        return new MetricsSummary(store, clock);
    }

    @Bean
    Gate gate(GateThresholds thresholds) {
        return new Gate(thresholds);
    }
}
