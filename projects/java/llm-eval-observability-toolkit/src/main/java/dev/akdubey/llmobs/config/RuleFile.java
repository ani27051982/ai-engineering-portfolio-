package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Strict reading of one object of a shared rule file: an unknown key, a missing field or a value of the wrong kind is
 * a {@link ConfigException} that names the file and the field. A default would hide a typo: {@code threshold_mss}
 * would mean "limit 0" and {@code sample_rat} "never evaluated".
 *
 * @author Animesh Kumar Dubey
 */
final class RuleFile {

    private final String path;
    private final JsonNode node;

    RuleFile(String path, JsonNode node) {
        this.path = path;
        this.node = node;
        if (node == null || !node.isObject()) {
            throw new ConfigException(path + " must be a mapping");
        }
    }

    RuleFile allow(Set<String> keys) {
        node.fieldNames().forEachRemaining(k -> {
            if (!keys.contains(k)) {
                throw new ConfigException(path + ": unknown key " + k);
            }
        });
        return this;
    }

    boolean has(String field) {
        return node.hasNonNull(field);
    }

    JsonNode raw(String field) {
        if (!has(field)) {
            throw new ConfigException(path + "." + field + " is missing");
        }
        return node.get(field);
    }

    RuleFile object(String field) {
        return new RuleFile(path + "." + field, raw(field));
    }

    /** The members of an object, each with its path. */
    List<RuleFile> members(String field) {
        List<RuleFile> out = new ArrayList<>();
        object(field).node.fields().forEachRemaining(e ->
                out.add(new RuleFile(path + "." + field + "." + e.getKey(), e.getValue())));
        return out;
    }

    List<RuleFile> list(String field) {
        JsonNode n = raw(field);
        if (!n.isArray()) {
            throw new ConfigException(path + "." + field + " must be a list");
        }
        List<RuleFile> out = new ArrayList<>();
        for (int i = 0; i < n.size(); i++) {
            JsonNode name = n.get(i).path("name");
            out.add(new RuleFile(path + "." + field + "[" + (name.isTextual() ? name.asText() : i) + "]", n.get(i)));
        }
        return out;
    }

    String text(String field) {
        JsonNode n = raw(field);
        if (!n.isTextual() || n.asText().isBlank()) {
            throw new ConfigException(path + "." + field + " must be a text");
        }
        return n.asText();
    }

    String optionalText(String field) {
        return has(field) ? text(field) : null;
    }

    List<String> texts(String field) {
        JsonNode n = raw(field);
        List<String> out = new ArrayList<>();
        n.forEach(x -> out.add(x.isTextual() ? x.asText() : null));
        if (!n.isArray() || out.contains(null)) {
            throw new ConfigException(path + "." + field + " must be a list of texts");
        }
        return List.copyOf(out);
    }

    double number(String field, double min, double max) {
        JsonNode n = raw(field);
        double v = n.isNumber() ? n.asDouble() : Double.NaN;
        if (!(v >= min && v <= max)) {
            throw new ConfigException(path + "." + field + " must be a number"
                    + (max < Double.MAX_VALUE ? " from " + min + " to " + max : " of at least " + min));
        }
        return v;
    }

    int whole(String field, int min) {
        JsonNode n = raw(field);
        if (!n.isInt() || n.asInt() < min) {
            throw new ConfigException(path + "." + field + " must be a whole number of at least " + min);
        }
        return n.asInt();
    }

    Duration duration(String field) {
        try {
            return Durations.parse(raw(field).asText());
        } catch (IllegalArgumentException e) {
            throw new ConfigException(path + "." + field + ": " + e.getMessage());
        }
    }

    /** A duration that is not zero: a window of nothing never holds a span. */
    Duration window(String field) {
        Duration d = duration(field);
        if (d.isZero()) {
            throw new ConfigException(path + "." + field + " must be longer than 0");
        }
        return d;
    }

    String path() {
        return path;
    }

    ConfigException error(String field, String message) {
        return new ConfigException(path + "." + field + " " + message);
    }
}
