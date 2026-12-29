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

    private static final Instant MIN = Instant.parse("1700-01-01T00:00:00Z");
    private static final Instant MAX = Instant.parse("2262-01-01T00:00:00Z");

    static Instant parseInstant(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        try {
            Instant t = Instant.parse(text);
            // Times are Unix nanoseconds in 64 bits: 1677 to 2262. Beyond, a window would wrap to another century.
            if (t.isBefore(MIN) || t.isAfter(MAX)) {
                throw new ApiException(400, "time out of range: " + text);
            }
            return t;
        } catch (DateTimeParseException e) {
            throw new ApiException(400, "not an ISO-8601 UTC time: " + text);
        }
    }
}
