package dev.akdubey.llmgateway.tools;

import java.util.Optional;

/**
 * Parses the gateway's text tool protocol: a model reply consisting of a
 * single line {@code /tool <name> <arguments>}. Keeping the protocol in the
 * gateway means every provider adapter stays a plain chat client.
 *
 * @author Animesh Kumar Dubey
 */
public final class ToolCallParser {

    public static final String PREFIX = "/tool";

    private ToolCallParser() {
    }

    public record ToolCall(String name, String arguments) {
    }

    public static Optional<ToolCall> parse(String modelOutput) {
        if (modelOutput == null) {
            return Optional.empty();
        }
        String text = modelOutput.strip();
        if (!text.startsWith(PREFIX + " ") || text.contains("\n")) {
            return Optional.empty();
        }
        String rest = text.substring(PREFIX.length()).strip();
        int space = rest.indexOf(' ');
        String name = space < 0 ? rest : rest.substring(0, space);
        String args = space < 0 ? "" : rest.substring(space + 1).strip();
        return name.isEmpty() ? Optional.empty() : Optional.of(new ToolCall(name, args));
    }
}
