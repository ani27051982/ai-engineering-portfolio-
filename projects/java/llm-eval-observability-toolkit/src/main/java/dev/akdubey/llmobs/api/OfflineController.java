package dev.akdubey.llmobs.api;

import com.fasterxml.jackson.databind.JsonNode;
import dev.akdubey.llmobs.ingest.SpanValidator;
import dev.akdubey.llmobs.offline.Gate;
import dev.akdubey.llmobs.store.Store;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Offline run reports: store one, list them, read one, and the gate verdict between two stored runs.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class OfflineController {

    private static final Pattern RUN_ID = Pattern.compile("^[A-Za-z0-9._-]{1,100}$");

    private final Store store;
    private final Gate gate;
    private final ApiKeyGuard apiKeys;

    public OfflineController(Store store, Gate gate, ApiKeyGuard apiKeys) {
        this.store = store;
        this.gate = gate;
        this.apiKeys = apiKeys;
    }

    @PostMapping("/v1/offline/runs")
    public Map<String, Object> save(@RequestBody JsonNode report,
                                    @RequestHeader(value = "X-API-Key", required = false) String apiKey) {
        apiKeys.authenticate(apiKey);
        String runId = report == null ? null : report.path("run_id").textValue();
        if (runId == null || !RUN_ID.matcher(runId).matches() || !report.path("summary").isObject()
                || !report.path("items").isArray()) {
            throw new ApiException(400, "body must be an offline run report with run_id, summary and items");
        }
        for (String field : List.of("dataset", "variant", "model", "created_at")) {
            if (!report.path(field).isTextual()) {
                throw new ApiException(400, "an offline run report needs the text " + field);
            }
        }
        MetricsController.parseInstant(report.path("created_at").asText());
        List<String> unstorable = SpanValidator.unstorable("report", report);
        if (!unstorable.isEmpty()) {
            throw new ApiException(400, String.join("; ", unstorable));
        }
        store.saveOfflineRun(runId, report);
        return Map.of("run_id", runId, "stored", true);
    }

    @GetMapping("/v1/offline/runs")
    public Map<String, Object> list() {
        List<Map<String, Object>> runs = store.offlineRuns().stream().map(r -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("run_id", r.path("run_id").asText());
            m.put("dataset", r.path("dataset").asText());
            m.put("variant", r.path("variant").asText());
            m.put("model", r.path("model").asText());
            m.put("created_at", r.path("created_at").asText());
            m.put("summary", r.path("summary"));
            return m;
        }).toList();
        return Map.of("runs", runs);
    }

    @GetMapping("/v1/offline/runs/{runId}")
    public JsonNode get(@PathVariable String runId) {
        return store.offlineRun(runId).orElseThrow(() -> new ApiException(404, "offline run not found: " + runId));
    }

    private static String id(String runId) {
        String id = TracesController.blank(runId);
        return id == null ? "" : id;
    }

    @GetMapping("/v1/offline/compare")
    public Map<String, Object> compare(@RequestParam String baseline, @RequestParam String candidate) {
        JsonNode b = store.offlineRun(id(baseline)).orElseThrow(() -> new ApiException(404, "run not found: " + baseline));
        JsonNode c = store.offlineRun(id(candidate))
                .orElseThrow(() -> new ApiException(404, "run not found: " + candidate));
        return gate.compare(b, c);
    }
}
