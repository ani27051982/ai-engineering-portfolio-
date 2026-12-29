package dev.akdubey.llmobs.api;

import dev.akdubey.llmobs.store.BoundedProbe;
import dev.akdubey.llmobs.store.Store;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Liveness ({@code /healthz}), readiness ({@code /readyz}: the store answers; Redis and the outbox backlog are only
 * reported) and the Prometheus exposition at {@code /metrics}, the paths of the shared contract. All of them answer
 * within seconds whatever the stores do.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class OpsController {

    private final BoundedProbe<Boolean> storeUp;
    private final BoundedProbe<Long> outboxPending;
    private final BoundedProbe<Boolean> redisUp;
    private final PrometheusMeterRegistry prometheus;

    public OpsController(Store store, PrometheusMeterRegistry prometheus,
                         ObjectProvider<RedisConnectionFactory> redis) {
        this.storeUp = new BoundedProbe<>(store::ping, false);
        this.outboxPending = new BoundedProbe<>(store::outboxPending, 0L);
        RedisConnectionFactory factory = redis.getIfAvailable();
        this.redisUp = factory == null ? null : new BoundedProbe<>(() -> ping(factory), false);
        this.prometheus = prometheus;
    }

    private static boolean ping(RedisConnectionFactory factory) {
        try (RedisConnection c = factory.getConnection()) {
            return "PONG".equals(c.ping());
        }
    }

    @GetMapping("/healthz")
    public Map<String, Object> health() {
        return Map.of("status", "ok");
    }

    @GetMapping("/readyz")
    public ResponseEntity<Map<String, Object>> ready() {
        boolean ok = storeUp.get(false);
        Map<String, Object> checks = new LinkedHashMap<>();
        checks.put("store", ok);
        if (redisUp != null) {
            checks.put("redis", redisUp.get(false));
        }
        if (ok) {
            checks.put("outbox_pending", outboxPending.get());
        }
        return ResponseEntity.status(ok ? 200 : 503)
                .body(Map.of("status", ok ? "ready" : "store unavailable", "checks", checks));
    }

    @GetMapping(value = "/metrics", produces = "text/plain;version=0.0.4;charset=utf-8")
    public ResponseEntity<String> metrics() {
        return ResponseEntity.ok().contentType(MediaType.parseMediaType("text/plain;version=0.0.4;charset=utf-8"))
                .body(prometheus.scrape());
    }
}
