package dev.akdubey.regrag.regression;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.regrag.TestEngines;
import dev.akdubey.regrag.eval.GoldenItem;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.retrieval.RankedChunk;
import dev.akdubey.regrag.retrieval.RetrievalMode;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Cross-implementation regression: for every golden question the Java top 10 in each retrieval mode must equal the
 * Python build's top 10, chunk id for chunk id. The fixture comes from {@code scripts/python_parity_dump.py}, run
 * against the Python project (see that script for the command). Questions the Python search refuses because they
 * contain personal data are not in the fixture.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("regression")
class PythonParityTest {

    @Test
    void javaRanksEveryGoldenQuestionExactlyLikePython() throws Exception {
        ObjectMapper json = dev.akdubey.regrag.eval.EvalCli.mapper();
        JsonNode python = json.readTree(Path.of("src/test/resources/golden/python_rankings.json").toFile());
        Map<String, GoldenItem> items = GoldenItem.load(TestEngines.GOLDEN, json).stream()
                .collect(Collectors.toMap(GoldenItem::id, i -> i));
        RagEngine engine = TestEngines.offline();
        List<String> mismatches = new ArrayList<>();
        int compared = 0;
        for (var entry : python.properties()) {
            GoldenItem item = items.get(entry.getKey());
            for (RetrievalMode mode : RetrievalMode.values()) {
                List<String> expected = new ArrayList<>();
                entry.getValue().path(mode.wire()).forEach(n -> expected.add(n.asText()));
                List<String> actual = engine.search(item.question(), mode, 10, item.asOf()).stream()
                        .map(r -> r.chunk().chunkId()).toList();
                compared++;
                if (!actual.equals(expected)) {
                    mismatches.add(item.id() + "/" + mode.wire() + ": java=" + actual + " python=" + expected);
                }
            }
        }
        assertThat(compared).isEqualTo(76 * 3);
        assertThat(mismatches).isEmpty();
    }
}
