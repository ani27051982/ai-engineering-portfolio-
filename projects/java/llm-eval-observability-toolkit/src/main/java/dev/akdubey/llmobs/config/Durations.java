package dev.akdubey.llmobs.config;

import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parses the short durations of the shared YAML files and query parameters: {@code 0m}, {@code 5m},
 * {@code 2h}, {@code 1d}, {@code 30s}.
 *
 * @author Animesh Kumar Dubey
 */
public final class Durations {

    private static final Pattern SHORT = Pattern.compile("^(\\d+)([smhd])$");

    private Durations() {
    }

    public static Duration parse(String text) {
        if (text == null) {
            throw new IllegalArgumentException("duration is missing");
        }
        Matcher m = SHORT.matcher(text.strip());
        if (!m.matches()) {
            throw new IllegalArgumentException("not a duration like 5m, 1h or 1d: '" + text + "'");
        }
        long n = Long.parseLong(m.group(1));
        return switch (m.group(2)) {
            case "s" -> Duration.ofSeconds(n);
            case "m" -> Duration.ofMinutes(n);
            case "h" -> Duration.ofHours(n);
            default -> Duration.ofDays(n);
        };
    }
}
