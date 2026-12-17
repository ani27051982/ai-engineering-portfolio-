package dev.akdubey.llmobs.api;

import dev.akdubey.llmobs.store.Store;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.util.Map;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Liveness ({@code /healthz}), readiness ({@code /readyz}: the store answers) and the Prometheus exposition at
 * {@code /metrics}, the paths of the shared contract.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class OpsController {

    private final Store store;
    private final PrometheusMeterRegistry prometheus;

    public OpsController(Store store, PrometheusMeterRegistry prometheus) {
        this.store = store;
        this.prometheus = prometheus;
    }

    @GetMapping("/healthz")
    public Map<String, Object> health() {
        return Map.of("status", "ok");
    }

    @GetMapping("/readyz")
    public ResponseEntity<Map<String, Object>> ready() {
        boolean ok = store.ping();
        return ResponseEntity.status(ok ? 200 : 503).body(Map.of("status", ok ? "ready" : "store unavailable"));
    }

    @GetMapping(value = "/metrics", produces = "text/plain;version=0.0.4;charset=utf-8")
    public ResponseEntity<String> metrics() {
        return ResponseEntity.ok().contentType(MediaType.parseMediaType("text/plain;version=0.0.4;charset=utf-8"))
                .body(prometheus.scrape());
    }
}
