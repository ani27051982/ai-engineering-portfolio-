package dev.frauddecisioning.decision;

import dev.frauddecisioning.events.EventLog;
import dev.frauddecisioning.features.FeatureSnapshot;
import dev.frauddecisioning.features.FeatureStore;
import dev.frauddecisioning.model.FeatureVectorizer;
import dev.frauddecisioning.model.ModelResult;
import dev.frauddecisioning.model.ModelScorer;
import dev.frauddecisioning.review.ReviewQueue;
import dev.frauddecisioning.rules.RuleOutcome;
import dev.frauddecisioning.rules.RulesEngine;
import dev.frauddecisioning.stats.DecisionStats;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The decision pipeline:
 * idempotency check, feature snapshot, model score under a time budget (or rules only fallback),
 * hard rules, score to decision mapping, then review queue, event log and stats.
 */
public class DecisionService {

    private static final Logger log = LoggerFactory.getLogger(DecisionService.class);

    public static final String MODEL_TIMEOUT = "MODEL_TIMEOUT";
    public static final String MODEL_ERROR = "MODEL_ERROR";

    private final FeatureStore featureStore;
    private final ModelScorer scorer;
    private final RulesEngine rules;
    private final ReviewQueue reviewQueue;
    private final EventLog eventLog;
    private final DecisionStats stats;
    private final ExecutorService scoringExecutor;
    private final Duration modelBudget;
    private final ConcurrentMap<String, CompletableFuture<ScoreResponse>> decisions = new ConcurrentHashMap<>();

    public DecisionService(FeatureStore featureStore, ModelScorer scorer, RulesEngine rules, ReviewQueue reviewQueue,
                           EventLog eventLog, DecisionStats stats, ExecutorService scoringExecutor,
                           Duration modelBudget) {
        this.featureStore = featureStore;
        this.scorer = scorer;
        this.rules = rules;
        this.reviewQueue = reviewQueue;
        this.eventLog = eventLog;
        this.stats = stats;
        this.scoringExecutor = scoringExecutor;
        this.modelBudget = modelBudget;
    }

    public ScoreOutcome score(Transaction tx) {
        CompletableFuture<ScoreResponse> mine = new CompletableFuture<>();
        // putIfAbsent elects exactly one caller per transaction id to decide; duplicates wait on its future.
        // Deliberately not computeIfAbsent: that holds a monitor while scoring, which pins virtual threads.
        CompletableFuture<ScoreResponse> existing = decisions.putIfAbsent(tx.transactionId(), mine);
        if (existing != null) {
            stats.recordIdempotentReplay();
            return new ScoreOutcome(existing.join(), true);
        }
        try {
            ScoreResponse response = decide(tx);
            mine.complete(response);
            return new ScoreOutcome(response, false);
        } catch (RuntimeException e) {
            decisions.remove(tx.transactionId(), mine);
            mine.completeExceptionally(e);
            throw e;
        }
    }

    private ScoreResponse decide(Transaction tx) {
        long start = System.nanoTime();
        FeatureSnapshot snapshot = featureStore.snapshotAndRecord(tx);
        List<String> hardHits = rules.hardRuleHits(tx);

        Decision decision;
        Double score = null;
        boolean fallbackUsed = false;
        List<String> reasons = new ArrayList<>(hardHits);
        try {
            ModelResult result = scoreWithinBudget(FeatureVectorizer.vectorize(tx, snapshot));
            score = Math.round(result.score() * 1_000_000) / 1_000_000.0;
            decision = rules.mapScore(result.score());
            reasons.addAll(result.reasons());
        } catch (TimeoutException e) {
            fallbackUsed = true;
            reasons.add(MODEL_TIMEOUT);
            decision = fallback(tx, snapshot, reasons);
        } catch (RuntimeException | ExecutionException e) {
            fallbackUsed = true;
            reasons.add(MODEL_ERROR);
            log.warn("Model failed for {}, using rules only: {}", tx.transactionId(), rootMessage(e));
            decision = fallback(tx, snapshot, reasons);
        }
        if (!hardHits.isEmpty()) {
            decision = Decision.DECLINE;
        }

        double latencyMs = Math.round((System.nanoTime() - start) / 1_000.0) / 1_000.0;
        List<String> distinctReasons = reasons.stream().distinct().toList();
        ScoreResponse response = new ScoreResponse(tx.transactionId(), decision, score, distinctReasons,
                scorer.modelVersion(), latencyMs, fallbackUsed);

        eventLog.appendDecision(tx, decision, score, distinctReasons, fallbackUsed, scorer.modelVersion());
        if (decision == Decision.REVIEW) {
            reviewQueue.enqueue(tx, response);
        }
        stats.record(decision, latencyMs, fallbackUsed);
        return response;
    }

    private Decision fallback(Transaction tx, FeatureSnapshot snapshot, List<String> reasons) {
        RuleOutcome outcome = rules.fallback(tx, snapshot);
        reasons.addAll(outcome.reasons());
        return outcome.decision();
    }

    private ModelResult scoreWithinBudget(Map<String, Double> features)
            throws TimeoutException, ExecutionException {
        Future<ModelResult> future = scoringExecutor.submit(() -> scorer.score(features));
        try {
            return future.get(modelBudget.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw e;
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while scoring", e);
        }
    }

    private static String rootMessage(Throwable e) {
        Throwable t = e;
        while (t.getCause() != null) {
            t = t.getCause();
        }
        return t.getMessage();
    }

    public int storedDecisions() {
        return decisions.size();
    }
}
