package dev.akdubey.regrag.web;

import dev.akdubey.regrag.cache.AnswerCache;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.store.AuditStore;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code /healthz} (liveness: the process answers) and {@code /readyz} (readiness: the index is built and every
 * configured store answers a ping). Prometheus metrics are served at {@code /metrics} by the actuator.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class HealthController {

    private final RagEngine engine;
    private final AuditStore audit;
    private final AnswerCache cache;
    private final ObjectProvider<DataSource> dataSource;
    private final ObjectProvider<RedisConnectionFactory> redis;

    public HealthController(RagEngine engine, AuditStore audit, AnswerCache cache,
            ObjectProvider<DataSource> dataSource, ObjectProvider<RedisConnectionFactory> redis) {
        this.engine = engine;
        this.audit = audit;
        this.cache = cache;
        this.dataSource = dataSource;
        this.redis = redis;
    }

    @GetMapping("/healthz")
    public Map<String, Object> health() {
        return Map.of("status", "ok");
    }

    @GetMapping("/readyz")
    public ResponseEntity<Map<String, Object>> ready() {
        Map<String, Object> body = new LinkedHashMap<>();
        boolean ok = engine.ready();
        body.put("index_ready", engine.ready());
        if (engine.ready()) {
            body.put("documents", engine.corpus().documents().size());
            body.put("chunks", engine.corpus().chunks().size());
            body.put("corpus_version", engine.corpus().version());
        }
        body.put("index", engine.index().name());
        body.put("embedder", engine.embedder().name());
        body.put("generator", engine.generator().name());
        body.put("generator_stand_in", engine.generator().standIn());
        body.put("audit_store", audit.name());
        body.put("answer_cache", cache.name());
        DataSource ds = dataSource.getIfAvailable();
        if (ds != null) {
            boolean db = ping(() -> {
                try (var c = ds.getConnection()) {
                    return c.isValid(2);
                }
            });
            body.put("postgres", db ? "ok" : "down");
            ok &= db;
        }
        RedisConnectionFactory rf = redis.getIfAvailable();
        if (rf != null) {
            // Redis only holds caches and rate-limit windows, so it being down degrades, it does not unready.
            body.put("redis", ping(() -> {
                try (var c = rf.getConnection()) {
                    return "PONG".equals(c.ping());
                }
            }) ? "ok" : "degraded");
        }
        body.put("status", ok ? "ready" : "not_ready");
        return ResponseEntity.status(ok ? 200 : 503).body(body);
    }

    private interface Check {
        boolean run() throws Exception;
    }

    private static boolean ping(Check check) {
        try {
            return check.run();
        } catch (Exception e) {
            return false;
        }
    }
}
