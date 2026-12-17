package dev.akdubey.llmobs.api;

import dev.akdubey.llmobs.query.MetricsSummary;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code GET /v1/metrics/summary?window=5m|1h|1d&group_by=model|route&end=}.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class MetricsController {

    private final MetricsSummary summary;

    public MetricsController(MetricsSummary summary) {
        this.summary = summary;
    }

    @GetMapping("/v1/metrics/summary")
    public Map<String, Object> summary(@RequestParam(defaultValue = "1h") String window,
                                       @RequestParam(name = "group_by", defaultValue = "model") String groupBy,
                                       @RequestParam(required = false) String end) {
        return summary.summary(window, groupBy, parseInstant(end));
    }

    static Instant parseInstant(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(text);
        } catch (DateTimeParseException e) {
            throw new ApiException(400, "not an ISO-8601 UTC time: " + text);
        }
    }
}
