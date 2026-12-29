package dev.frauddecisioning.decision;

import dev.frauddecisioning.events.EventLog;
import dev.frauddecisioning.features.FeatureSnapshot;
import dev.frauddecisioning.features.FeatureStore;
import dev.frauddecisioning.idempotency.IdempotencyGuard;
import dev.frauddecisioning.model.FeatureVectorizer;
import dev.frauddecisioning.model.ModelResult;
import dev.frauddecisioning.model.ModelScorer;
import dev.frauddecisioning.review.ReviewQueue;
import dev.frauddecisioning.rules.RuleOutcome;
import dev.frauddecisioning.rules.RulesEngine;
import dev.frauddecisioning.stats.DecisionStats;
import dev.frauddecisioning.store.DecisionStore;
import dev.frauddecisioning.store.InMemoryDecisionStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
 * hard rules, score to decision mapping, then the store (decision, review case and event in one write) and stats.
 *
 * <p>Idempotency has three layers: an in-process map (concurrent duplicates on this instance wait for the first),
 * an optional Redis SET NX EX guard (new ids skip the database lookup), and the store (Postgres primary key;
 * the loser of a cross-replica race returns the winner's decision).
 *
 * @author Animesh Kumar Dubey
 */
public class DecisionService {

    private static final Logger log = LoggerFactory.getLogger(DecisionService.class);

    public static final String MODEL_TIMEOUT = "MODEL_TIMEOUT";
    public static final String MODEL_ERROR = "MODEL_ERROR";

    private final FeatureStore featureStore;
    private final ModelScorer scorer;
    private final RulesEngine rules;
    private final DecisionStore store;
    private final IdempotencyGuard guard;
    private final DecisionStats stats;
    private final ExecutorService scoringExecutor;
    private final Duration modelBudget;
    private final Duration inFlightWait;
    private final ConcurrentMap<String, Claimed> decisions = new ConcurrentHashMap<>();

    /** A transaction this process decides or, without a durable store, has decided. */
    private record Claimed(Transaction tx, CompletableFuture<ScoreResponse> response) {
    }

    /** In-memory wiring: event log and review queue, no idempotency guard. */
    public DecisionService(FeatureStore featureStore, ModelScorer scorer, RulesEngine rules, ReviewQueue reviewQueue,
                           EventLog eventLog, DecisionStats stats, ExecutorService scoringExecutor,
                           Duration modelBudget) {
        this(featureStore, scorer, rules, new InMemoryDecisionStore(eventLog, reviewQueue, null),
                IdempotencyGuard.NONE, stats, scoringExecutor, modelBudget, Duration.ZERO);
    }

    /**
     * @param inFlightWait how long to wait for another replica's decision when the guard says SEEN but the store
     *                     has no row yet; after that this request decides itself and the primary key settles it
     */
    public DecisionService(FeatureStore featureStore, ModelScorer scorer, RulesEngine rules, DecisionStore store,
                           IdempotencyGuard guard, DecisionStats stats, ExecutorService scoringExecutor,
                           Duration modelBudget, Duration inFlightWait) {
        this.featureStore = featureStore;
        this.scorer = scorer;
        this.rules = rules;
        this.store = store;
        this.guard = guard;
        this.stats = stats;
        this.scoringExecutor = scoringExecutor;
        this.modelBudget = modelBudget;
        this.inFlightWait = inFlightWait;
    }

    /**
     * Decides the transaction, or returns the stored decision when this transaction was decided before.
     *
     * @throws TransactionConflictException the id was used before for a transaction with other details
     */
    public ScoreOutcome score(Transaction tx) {
        Claimed mine = new Claimed(tx, new CompletableFuture<>());
        // putIfAbsent elects exactly one caller per transaction id to decide; duplicates wait on its future.
        // Deliberately not computeIfAbsent: that holds a monitor while scoring, which pins virtual threads.
        Claimed existing = decisions.putIfAbsent(tx.transactionId(), mine);
        if (existing != null) {
            if (!existing.tx().sameAs(tx)) {
                throw new TransactionConflictException(tx.transactionId());
            }
            stats.recordIdempotentReplay();
            return new ScoreOutcome(existing.response().join(), true);
        }
        try {
            ScoreOutcome outcome = decideOnce(tx);
            mine.response().complete(outcome.response());
            if (store.durable()) {
                // The database answers later duplicates; the map only has to cover requests in flight.
                decisions.remove(tx.transactionId(), mine);
            }
            if (outcome.idempotentReplay()) {
                stats.recordIdempotentReplay();
            }
            return outcome;
        } catch (RuntimeException e) {
            decisions.remove(tx.transactionId(), mine);
            mine.response().completeExceptionally(e);
            throw e;
        }
    }

    private ScoreOutcome decideOnce(Transaction tx) {
        IdempotencyGuard.Claim claim = guard.claim(tx.transactionId());
        if (claim != IdempotencyGuard.Claim.NEW) {
            Optional<ScoreResponse> prior = store.findDecision(tx);
            if (prior.isEmpty() && claim == IdempotencyGuard.Claim.SEEN) {
                prior = awaitInFlight(tx);
            }
            if (prior.isPresent()) {
                return new ScoreOutcome(prior.get(), true);
            }
        }
        try {
            return decide(tx);
        } catch (RuntimeException e) {
            guard.release(tx.transactionId());
            throw e;
        }
    }

    /** Polls the store while another replica may still be deciding the same id. */
    private Optional<ScoreResponse> awaitInFlight(Transaction tx) {
        long deadline = System.nanoTime() + inFlightWait.toNanos();
        while (System.nanoTime() < deadline) {
            try {
                Thread.sleep(25);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            Optional<ScoreResponse> found = store.findDecision(tx);
            if (found.isPresent()) {
                return found;
            }
        }
        return Optional.empty();
    }

    private ScoreOutcome decide(Transaction tx) {
        long start = System.nanoTime();
        FeatureSnapshot snapshot;
        try {
            snapshot = featureStore.snapshotAndRecord(tx);
        } catch (TransactionConflictException e) {
            // Another body used this id within the last 24 hours. If the store holds a decision, that settles which one
            // is right: it has the decision for this body, or refuses it as well.
            return new ScoreOutcome(store.findDecision(tx).orElseThrow(() -> e), true);
        }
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

        Optional<ScoreResponse> winner = store.recordDecision(tx, response);
        if (winner.isPresent()) {
            log.info("Transaction {} was decided by another request first; returning that decision",
                    tx.transactionId());
            return new ScoreOutcome(winner.get(), true);
        }
        stats.record(decision, latencyMs, fallbackUsed);
        return new ScoreOutcome(response, false);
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
