package dev.akdubey.llmobs.support;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

/**
 * Golden files under {@code src/test/resources/golden}. A check compares a result with its golden; with
 * {@code -Dllmobs.updateGoldens=true} (or {@code make goldens}) it rewrites the golden instead. Python goldens
 * under {@code golden/python} are copies of the Python implementation's and are never rewritten here.
 *
 * @author Animesh Kumar Dubey
 */
public final class Goldens {

    public static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
    private static final Path DIR = Path.of("src/test/resources/golden");

    private Goldens() {
    }

    public static boolean updating() {
        return Boolean.getBoolean("llmobs.updateGoldens");
    }

    /** Compares {@code actual} with {@code golden/<name>}, or rewrites the golden when updating. */
    public static void check(String name, Object actual) {
        JsonNode node = JSON.valueToTree(actual);
        if (updating()) {
            try {
                Files.createDirectories(DIR);
                Files.writeString(DIR.resolve(name), JSON.writeValueAsString(node) + "\n");
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return;
        }
        // Compared by value: a number read back from the file may have another node type than the one written.
        assertThat(differences(read(name), node, Set.of())).as("differences from golden %s (regenerate with make "
                + "goldens)", name).isEmpty();
    }

    public static JsonNode read(String name) {
        try (InputStream in = Goldens.class.getResourceAsStream("/golden/" + name)) {
            if (in == null) {
                throw new IllegalStateException("missing golden " + name + "; run make goldens");
            }
            return JSON.readTree(in);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * The paths where {@code a} and {@code b} differ, skipping object fields named in {@code ignored} (texts and
     * wall-clock times that the two implementations may word or stamp differently). Numbers compare by value.
     */
    public static List<String> differences(JsonNode a, JsonNode b, Set<String> ignored) {
        List<String> out = new ArrayList<>();
        diff(a, b, "", ignored, out);
        return out;
    }

    private static void diff(JsonNode a, JsonNode b, String path, Set<String> ignored, List<String> out) {
        if (a.isNumber() && b.isNumber()) {
            if (a.decimalValue().compareTo(b.decimalValue()) != 0) {
                out.add(path + ": " + a + " vs " + b);
            }
        } else if (a.isObject() && b.isObject()) {
            Set<String> keys = new java.util.TreeSet<>();
            a.fieldNames().forEachRemaining(keys::add);
            b.fieldNames().forEachRemaining(keys::add);
            for (String k : keys) {
                if (ignored.contains(k)) {
                    continue;
                }
                if (!a.has(k) || !b.has(k)) {
                    out.add(path + "/" + k + ": only in " + (a.has(k) ? "first" : "second"));
                } else {
                    diff(a.get(k), b.get(k), path + "/" + k, ignored, out);
                }
            }
        } else if (a.isArray() && b.isArray()) {
            if (a.size() != b.size()) {
                out.add(path + ": " + a.size() + " vs " + b.size() + " elements");
            }
            Iterator<JsonNode> x = a.elements();
            Iterator<JsonNode> y = b.elements();
            for (int i = 0; x.hasNext() && y.hasNext(); i++) {
                diff(x.next(), y.next(), path + "[" + i + "]", ignored, out);
            }
        } else if (!a.equals(b)) {
            out.add(path + ": " + a + " vs " + b);
        }
    }

    /** A copy of {@code node} without the named top-level fields. */
    public static ObjectNode without(JsonNode node, String... fields) {
        ObjectNode copy = ((ObjectNode) node).deepCopy();
        copy.remove(List.of(fields));
        return copy;
    }
}
