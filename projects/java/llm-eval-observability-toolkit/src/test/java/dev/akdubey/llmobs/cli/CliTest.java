package dev.akdubey.llmobs.cli;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The command line's exit codes: 0 when the gate passes, 1 when it fails, 2 for bad input.
 *
 * @author Animesh Kumar Dubey
 */
class CliTest {

    @TempDir
    Path dir;

    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private final ByteArrayOutputStream err = new ByteArrayOutputStream();

    private int run(String... args) {
        return Cli.run(args, new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8));
    }

    private String file(String name) {
        return dir.resolve(name).toString();
    }

    @Test
    void runAndGateExitCodes() throws Exception {
        assertThat(run("evals", "run", "--variant", "pro", "--out", file("pro.json"))).isZero();
        assertThat(run("evals", "run", "--variant", "lite", "--out", file("lite.json"))).isZero();
        assertThat(run("evals", "run", "--variant", "lite-v2", "--out", file("v2.json"))).isZero();
        assertThat(out.toString(StandardCharsets.UTF_8)).contains("run offline-pro: 48 items, pass rate 1.0");

        assertThat(run("evals", "gate", "--baseline", file("pro.json"), "--candidate", file("v2.json"),
                "--out", file("gate-good.json"))).isZero();
        assertThat(run("evals", "gate", "--baseline", file("pro.json"), "--candidate", file("lite.json"),
                "--out", file("gate-bad.json"))).isEqualTo(1);
        assertThat(out.toString(StandardCharsets.UTF_8)).contains("gate FAILED: [pass_rate, evaluator:json_schema]");
        assertThat(new ObjectMapper().readTree(Files.readString(dir.resolve("gate-bad.json"))).path("passed")
                .asBoolean()).isFalse();
    }

    @Test
    void badInputExitsWithTwo() throws Exception {
        Files.writeString(dir.resolve("junk.json"), "{\"hello\": 1}");
        assertThat(run("evals", "gate", "--baseline", file("junk.json"), "--candidate", file("junk.json"))).isEqualTo(2);
        assertThat(run("evals", "gate", "--baseline", file("missing.json"), "--candidate", file("junk.json")))
                .isEqualTo(2);
        assertThat(run("evals", "gate", "--baseline", file("junk.json"))).isEqualTo(2);
        assertThat(run("evals", "run", "--variant", "nope")).isEqualTo(2);
        assertThat(run("bogus")).isEqualTo(2);
        assertThat(err.toString(StandardCharsets.UTF_8)).contains("error:");
    }

    @Test
    void reportsWithDifferentItemsExitWithTwo() throws Exception {
        assertThat(run("evals", "run", "--variant", "pro", "--out", file("pro.json"))).isZero();
        ObjectMapper json = new ObjectMapper();
        ObjectNode fewer = (ObjectNode) json.readTree(dir.resolve("pro.json").toFile());
        fewer.withArray("items").remove(0);
        json.writeValue(dir.resolve("fewer.json").toFile(), fewer);
        assertThat(run("evals", "gate", "--baseline", file("pro.json"), "--candidate", file("fewer.json"))).isEqualTo(2);
        assertThat(err.toString(StandardCharsets.UTF_8)).contains("different items");
    }
}
