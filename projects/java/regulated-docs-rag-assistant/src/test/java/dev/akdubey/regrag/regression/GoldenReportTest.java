package dev.akdubey.regrag.regression;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.regrag.TestEngines;
import dev.akdubey.regrag.answer.AnswerGenerator;
import dev.akdubey.regrag.answer.ExtractiveGenerator;
import dev.akdubey.regrag.answer.MisattributingGenerator;
import dev.akdubey.regrag.eval.EvalCli;
import dev.akdubey.regrag.eval.EvalGate;
import dev.akdubey.regrag.eval.EvalRunner;
import dev.akdubey.regrag.eval.GoldenItem;
import dev.akdubey.regrag.pipeline.EngineSettings;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Regression goldens: the full evaluation report (every metric and every per-question outcome, latency removed)
 * for the default and the degraded configuration must match the committed files exactly. Any change to the
 * tokenizer, chunker, rankers, guards, generator or citation checker shows up here as a reviewable diff.
 *
 * <p>Regenerate after an intended change with {@code make regen-golden}, that is
 * {@code mvn -B test -Dtest=GoldenReportTest -Dregrag.regenerateGoldens=true}, and review the JSON diff.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("regression")
class GoldenReportTest {

    private static final Path DIR = Path.of("src/test/resources/golden");
    private static final ObjectMapper JSON = EvalCli.mapper();

    @ParameterizedTest
    @ValueSource(strings = {"default", "degraded"})
    void evaluationReportMatchesTheGolden(String config) throws Exception {
        EngineSettings settings = EngineSettings.named(config);
        AnswerGenerator generator = config.equals("degraded") ? new MisattributingGenerator()
                : new ExtractiveGenerator();
        Map<String, Object> report = EvalRunner.run(TestEngines.offline(settings, generator),
                GoldenItem.load(TestEngines.GOLDEN, JSON), 5, config);
        JsonNode actual = stripLatency(JSON.valueToTree(report));
        Path golden = DIR.resolve("eval_" + config + ".json");
        if (Boolean.getBoolean("regrag.regenerateGoldens")) {
            Files.createDirectories(DIR);
            JSON.writeValue(golden.toFile(), actual);
        }
        assertThat(Files.exists(golden)).as("golden file %s (regenerate with -Dregrag.regenerateGoldens=true)",
                golden).isTrue();
        JsonNode expected = JSON.readTree(golden.toFile());
        for (String section : new String[] {"config", "counts", "retrieval", "answer"}) {
            assertThat(actual.path(section)).as(section).isEqualTo(expected.path(section));
        }
        for (int i = 0; i < expected.path("per_question").size(); i++) {
            assertThat(actual.path("per_question").get(i)).as("per_question[%d]", i)
                    .isEqualTo(expected.path("per_question").get(i));
        }
        assertThat(actual).isEqualTo(expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {"default", "degraded"})
    void gateAgainstTheCommittedBaseline(String config) throws Exception {
        Map<String, Object> baseline = JSON.readValue(Path.of("baselines/baseline.json").toFile(),
                JSON.getTypeFactory().constructMapType(Map.class, String.class, Object.class));
        Map<String, Object> report = JSON.convertValue(JSON.readTree(DIR.resolve("eval_" + config + ".json")
                .toFile()), JSON.getTypeFactory().constructMapType(Map.class, String.class, Object.class));
        assertThat(EvalGate.check(report, baseline).passed()).isEqualTo(config.equals("default"));
    }

    private static JsonNode stripLatency(JsonNode node) {
        if (node instanceof ObjectNode o) {
            o.remove("latency_ms");
            for (Iterator<JsonNode> it = o.elements(); it.hasNext();) {
                stripLatency(it.next());
            }
        } else if (node.isArray()) {
            node.forEach(GoldenReportTest::stripLatency);
        }
        return node;
    }
}
