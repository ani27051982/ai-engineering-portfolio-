package dev.akdubey.llmobs.api;

import com.fasterxml.jackson.databind.JsonNode;
import dev.akdubey.llmobs.ingest.Collector;
import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.ingest.RateLimiter;
import dev.akdubey.llmobs.query.TraceQueries;
import dev.akdubey.llmobs.store.TraceFilter;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code POST /v1/traces} (ingest, API key and rate limit), {@code GET /v1/traces} and
 * {@code GET /v1/traces/{trace_id}}.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class TracesController {

    private final Collector collector;
    private final TraceQueries queries;
    private final RateLimiter rateLimiter;
    private final LlmobsMetrics metrics;
    private final ApiKeyGuard apiKeys;

    public TracesController(Collector collector, TraceQueries queries, RateLimiter rateLimiter, LlmobsMetrics metrics,
                            ApiKeyGuard apiKeys) {
        this.collector = collector;
        this.queries = queries;
        this.rateLimiter = rateLimiter;
        this.metrics = metrics;
        this.apiKeys = apiKeys;
    }

    @PostMapping("/v1/traces")
    public Map<String, Object> ingest(@RequestBody(required = false) JsonNode body,
                                      @RequestHeader(value = "X-API-Key", required = false) String apiKey,
                                      HttpServletRequest request) {
        String key = apiKeys.authenticate(apiKey);
        long retryAfter = rateLimiter.tryAcquire(key);
        if (retryAfter > 0) {
            metrics.rateLimited();
            throw new ApiException(429, "ingest rate exceeded for this API key", retryAfter);
        }
        return collector.ingest(body, (String) request.getAttribute(CorrelationIdFilter.ATTRIBUTE)).toJson();
    }

    @GetMapping("/v1/traces")
    public Map<String, Object> list(@RequestParam(required = false) String route,
                                    @RequestParam(required = false) String app,
                                    @RequestParam(required = false) String model,
                                    @RequestParam(required = false) String status,
                                    @RequestParam(name = "min_latency_ms", required = false) Double minLatencyMs,
                                    @RequestParam(required = false) Integer limit) {
        if (blank(status) != null && !status.equalsIgnoreCase("OK") && !status.equalsIgnoreCase("ERROR")) {
            throw new ApiException(400, "status must be OK or ERROR");
        }
        return Map.of("traces", queries.list(new TraceFilter(blank(route), blank(app), blank(model), blank(status),
                minLatencyMs), limit));
    }

    @GetMapping("/v1/traces/{traceId}")
    public Map<String, Object> trace(@PathVariable String traceId) {
        return queries.trace(traceId).orElseThrow(() -> new ApiException(404, "trace not found: " + traceId));
    }

    /** The parameter, or null when it is empty; Postgres knows no text with a NUL character. */
    static String blank(String s) {
        if (s != null && s.indexOf(0) >= 0) {
            throw new ApiException(400, "a NUL character is not allowed");
        }
        return s == null || s.isBlank() ? null : s;
    }
}
