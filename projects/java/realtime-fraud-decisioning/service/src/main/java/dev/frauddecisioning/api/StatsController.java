package dev.frauddecisioning.api;

import dev.frauddecisioning.model.FaultInjectingScorer;
import dev.frauddecisioning.review.ReviewQueue;
import dev.frauddecisioning.rules.RulesEngine;
import dev.frauddecisioning.stats.DecisionStats;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class StatsController {

    private final DecisionStats stats;
    private final ReviewQueue reviewQueue;
    private final RulesEngine rules;
    private final FaultInjectingScorer scorer;

    public StatsController(DecisionStats stats, ReviewQueue reviewQueue, RulesEngine rules,
                           FaultInjectingScorer scorer) {
        this.stats = stats;
        this.reviewQueue = reviewQueue;
        this.rules = rules;
        this.scorer = scorer;
    }

    @GetMapping("/v1/stats")
    public Map<String, Object> stats() {
        DecisionStats.Snapshot s = stats.snapshot();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("total", s.total());
        body.put("byDecision", s.byDecision());
        body.put("fallbacks", s.fallbacks());
        body.put("idempotentReplays", s.idempotentReplays());
        body.put("pendingReviews", reviewQueue.pendingCount());
        body.put("latencyMs", s.latencyMs());
        body.put("modelVersion", scorer.modelVersion());
        body.put("thresholds", Map.of("review", rules.reviewThreshold(), "decline", rules.declineThreshold()));
        return body;
    }
}
