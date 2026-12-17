package dev.akdubey.regrag.eval;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

/**
 * One line of the shared golden set {@code data/eval/golden.jsonl}: a question, whether the corpus answers it,
 * the relevant chunk ids, the refusal reason expected when it does not, and the key facts a correct answer must
 * contain (matched case-insensitively).
 *
 * @author Animesh Kumar Dubey
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record GoldenItem(
        String id,
        String question,
        @JsonProperty("as_of") LocalDate asOf,
        boolean answerable,
        @JsonProperty("expected_chunk_ids") List<String> expectedChunkIds,
        @JsonProperty("expected_refusal") String expectedRefusal,
        @JsonProperty("key_facts") List<String> keyFacts,
        List<String> tags) {

    public GoldenItem {
        expectedChunkIds = expectedChunkIds == null ? List.of() : List.copyOf(expectedChunkIds);
        keyFacts = keyFacts == null ? List.of() : List.copyOf(keyFacts);
        tags = tags == null ? List.of() : List.copyOf(tags);
    }

    public static List<GoldenItem> load(Path file, ObjectMapper json) {
        List<GoldenItem> out = new ArrayList<>();
        try {
            for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                if (!line.isBlank()) {
                    out.add(json.readValue(line, GoldenItem.class));
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read golden set " + file, e);
        }
        return out;
    }
}
