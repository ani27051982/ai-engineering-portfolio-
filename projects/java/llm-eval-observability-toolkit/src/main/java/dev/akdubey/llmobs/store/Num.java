package dev.akdubey.llmobs.store;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.List;

/**
 * The number and time conventions of the shared contract: durations in ms rounded half-up to 3 decimals, rates
 * to 4, costs to 8; nearest-rank percentiles; ISO-8601 UTC timestamps with milliseconds and a Z suffix.
 * Rounding goes through {@link BigDecimal#valueOf(double)} (the shortest decimal that reads back as the same
 * double, like Python's {@code repr}) so both implementations round the same digits.
 *
 * @author Animesh Kumar Dubey
 */
public final class Num {

    private static final DateTimeFormatter ISO_MILLIS =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private Num() {
    }

    public static double round(double value, int scale) {
        return BigDecimal.valueOf(value).setScale(scale, RoundingMode.HALF_UP).doubleValue();
    }

    /** Nanoseconds to milliseconds, exact in decimal, rounded half-up to 3 decimals. */
    public static double nanosToMs(long nanos) {
        return BigDecimal.valueOf(nanos).movePointLeft(6).setScale(3, RoundingMode.HALF_UP).doubleValue();
    }

    public static Double rate(long part, long total) {
        if (total == 0) {
            return null;
        }
        return BigDecimal.valueOf(part).divide(BigDecimal.valueOf(total), 4, RoundingMode.HALF_UP).doubleValue();
    }

    /** Nearest rank on ascending values: element {@code ceil(p / 100 * n) - 1}; null when empty. */
    public static Double percentile(List<Double> sortedAscending, double p) {
        int n = sortedAscending.size();
        if (n == 0) {
            return null;
        }
        int rank = (int) Math.ceil(p / 100.0 * n);
        return sortedAscending.get(Math.min(n - 1, Math.max(0, rank - 1)));
    }

    public static String iso(Instant instant) {
        return instant == null ? null : ISO_MILLIS.format(instant.truncatedTo(ChronoUnit.MILLIS));
    }

    /** A cost as a JSON number without trailing zeros (0.025, not 0.02500000); null stays null. */
    public static Double money(BigDecimal value) {
        return value == null ? null : cost(value).doubleValue();
    }

    public static BigDecimal cost(BigDecimal value) {
        return value == null ? null : value.setScale(8, RoundingMode.HALF_EVEN);
    }
}
