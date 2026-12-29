package dev.akdubey.llmobs.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The shared rule files are checked when they load: a typo stops the start with the file and the field named, and
 * never becomes a default.
 *
 * @author Animesh Kumar Dubey
 */
class RuleFilesTest {

    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());

    /** Loads the shipped file with one text replaced. */
    private static void refuses(String file, Function<JsonNode, ?> loader, String from, String to, String... message) {
        String text = SharedFiles.read(file);
        assertThat(text).as("the file holds the text to change").contains(from);
        assertThatThrownBy(() -> loader.apply(YAML.readTree(text.replaceFirst(Pattern.quote(from),
                Matcher.quoteReplacement(to))))).as(to).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(file).hasMessageContainingAll(message);
    }

    @Test
    void aTypoInTheAlertRulesNamesTheField() {
        String file = "config/alert_rules.yaml";
        refuses(file, AlertRules::fromYaml, "threshold_ms:", "threshold_mss:", "unknown key threshold_mss");
        refuses(file, AlertRules::fromYaml, "    window:", "    windw:", "unknown key windw");
        refuses(file, AlertRules::fromYaml, "budget_usd: ", "summary2: ", "unknown key summary2");
        refuses(file, AlertRules::fromYaml, "evaluator: llm_judge", "evaluator: llm_juge", "unknown: llm_juge");
        refuses(file, AlertRules::fromYaml, "severity: critical", "severity: urgent", "info, warning or critical");
        refuses(file, AlertRules::fromYaml, "max_drop: ", "max_drop: -", "max_drop must be a number");
        refuses(file, AlertRules::fromYaml, "rules:", "rulez:", "unknown key rulez");
    }

    @Test
    void aTypoInTheEvaluatorSettingsNamesTheField() {
        String file = "config/evaluators.yaml";
        refuses(file, EvaluatorSettings::fromYaml, "    sample_rate:", "    sample_rat:", "support.answer",
                "unknown key sample_rat");
        refuses(file, EvaluatorSettings::fromYaml, "[json_schema, pii_leak", "[json_schema, pii_leek",
                "unknown evaluator: pii_leek");
        refuses(file, EvaluatorSettings::fromYaml, "    groundedness_min: 0.6\n", "", "groundedness_min is missing");
        refuses(file, EvaluatorSettings::fromYaml, "default_evaluators: [pii_leak]", "default_evaluators: [llm_judge]",
                "can only hold pii_leak and refusal");
        refuses(file, EvaluatorSettings::fromYaml, "\\binternal (note", "\\binternal ((note",
                "is not a regular expression");
    }

    @Test
    void pricesAndGateLimitsAreCheckedToo() {
        refuses("config/prices.yaml", PriceTable::fromYaml, "input:", "imput:", "unknown key imput");
        refuses("config/gate.yaml", GateThresholds::fromYaml, "max_cost_increase:", "max_cost_increse:",
                "unknown key max_cost_increse");
    }

    @Test
    void optionalFieldsHaveTheDocumentedDefaults() throws Exception {
        AlertRules r = AlertRules.fromYaml(YAML.readTree(
                "rules: [{name: leaks, type: pii_leak_count, window: 1h, threshold: 0}]"));
        assertThat(r.evaluationInterval()).isEqualTo(Duration.ofMinutes(1));
        assertThat(r.rules().getFirst().severity()).isEqualTo("warning");
        assertThat(r.rules().getFirst().forDuration()).isZero();
        assertThat(r.rules().getFirst().summary()).isEqualTo("leaks");
    }

    @Test
    void aFileMissingUnderTheHomeFolderIsAnError(@TempDir Path home) throws Exception {
        Path prices = Files.createDirectories(home.resolve("config")).resolve("prices.yaml");
        Files.writeString(prices, SharedFiles.read("config/prices.yaml"));
        System.setProperty("llmobs.home", home.toString());
        try {
            assertThatCode(PriceTable::load).doesNotThrowAnyException();
            assertThatThrownBy(GateThresholds::load).hasMessageContaining("has no readable config/gate.yaml");
        } finally {
            System.clearProperty("llmobs.home");
        }
    }
}
