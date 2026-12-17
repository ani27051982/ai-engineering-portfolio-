package dev.akdubey.llmobs.offline;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.config.SharedFiles;
import java.util.ArrayList;
import java.util.List;

/**
 * One item of {@code data/datasets/offline_eval.jsonl}: route, user input, an optional tool call result, retrieved
 * context, the reference answer the stand-in starts from, and the expected block for reference_match and refusal.
 *
 * @author Animesh Kumar Dubey
 */
public record DatasetItem(String id, String route, String input, String toolName, String toolResult,
                          List<String> context, String reference, JsonNode expected) {

    public static final String DEFAULT_DATASET = "data/datasets/offline_eval.jsonl";

    public boolean expectRefusal() {
        return expected != null && expected.path("refusal").asBoolean(false);
    }

    public static List<DatasetItem> load(String relativePath) {
        return parse(SharedFiles.read(relativePath));
    }

    public static List<DatasetItem> parse(String jsonl) {
        ObjectMapper json = new ObjectMapper();
        List<DatasetItem> items = new ArrayList<>();
        int line = 0;
        for (String raw : jsonl.split("\n")) {
            line++;
            if (raw.isBlank()) {
                continue;
            }
            try {
                JsonNode n = json.readTree(raw);
                List<String> ctx = new ArrayList<>();
                n.path("context").forEach(c -> ctx.add(c.asText()));
                JsonNode tool = n.path("tool");
                items.add(new DatasetItem(n.path("id").asText(), n.path("route").asText(), n.path("input").asText(),
                        tool.hasNonNull("name") ? tool.get("name").asText() : null,
                        tool.hasNonNull("result") ? tool.get("result").asText() : null, List.copyOf(ctx),
                        n.path("reference").asText(), n.get("expected")));
            } catch (Exception e) {
                throw new IllegalArgumentException("dataset line " + line + " is not a valid item: " + e.getMessage(), e);
            }
        }
        return List.copyOf(items);
    }
}
