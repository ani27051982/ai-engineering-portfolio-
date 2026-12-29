package dev.akdubey.llmobs.api;

import dev.akdubey.llmobs.alerts.AlertEngine;
import dev.akdubey.llmobs.store.AlertRecord;
import dev.akdubey.llmobs.store.Num;
import dev.akdubey.llmobs.store.Store;
import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code GET /v1/alerts?state=&rule=} and {@code POST /v1/alerts/evaluate?at=}.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class AlertsController {

    private static final Set<String> STATES = Set.of("pending", "firing", "resolved");

    private final Store store;
    private final AlertEngine engine;
    private final Clock clock;
    private final ApiKeyGuard apiKeys;

    public AlertsController(Store store, AlertEngine engine, Clock clock, ApiKeyGuard apiKeys) {
        this.store = store;
        this.engine = engine;
        this.clock = clock;
        this.apiKeys = apiKeys;
    }

    @GetMapping("/v1/alerts")
    public Map<String, Object> alerts(@RequestParam(required = false) String state,
                                      @RequestParam(required = false) String rule,
                                      @RequestParam(defaultValue = "200") int limit) {
        String s = TracesController.blank(state);
        if (s != null && !STATES.contains(s)) {
            throw new ApiException(400, "state must be pending, firing or resolved");
        }
        return Map.of("alerts", store.alerts(s, TracesController.blank(rule), Math.max(1, Math.min(1000, limit))).stream()
                .map(AlertRecord::toJson).toList());
    }

    @PostMapping("/v1/alerts/evaluate")
    public Map<String, Object> evaluate(@RequestParam(required = false) String at,
                                        @RequestHeader(value = "X-API-Key", required = false) String apiKey) {
        apiKeys.authenticate(apiKey);
        Instant t = MetricsController.parseInstant(at);
        Instant when = t == null ? clock.instant() : t;
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("evaluated_at", Num.iso(when));
        m.put("transitions", engine.evaluate(when).stream().map(AlertEngine.Transition::toJson).toList());
        return m;
    }
}
