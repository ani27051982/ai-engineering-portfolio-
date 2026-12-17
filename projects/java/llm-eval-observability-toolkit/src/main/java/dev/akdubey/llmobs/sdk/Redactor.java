package dev.akdubey.llmobs.sdk;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Removes personal data from prompts, completions and retrieved documents before a span leaves the process:
 * payment card numbers (only digit runs that pass the Luhn check, so order numbers and timestamps survive),
 * email addresses and North American phone numbers, in that order. Each match becomes a placeholder such as
 * {@code [REDACTED:CARD]}, so the online PII leak evaluator can still count what the model produced without the
 * collector ever storing it.
 *
 * <p>The patterns and the order are the {@code pii_patterns} of {@code config/evaluators.yaml}, shared with the
 * Python SDK; {@code RedactorTest} checks that the constants here equal that file. Cards go first because a
 * 16 digit card would otherwise also match the phone pattern.
 *
 * @author Animesh Kumar Dubey
 */
public final class Redactor {

    public static final String CARD = "[REDACTED:CARD]";
    public static final String EMAIL = "[REDACTED:EMAIL]";
    public static final String PHONE = "[REDACTED:PHONE]";

    public static final String CARD_REGEX = "(?<![0-9])(?:[0-9][ -]?){12,18}[0-9](?![0-9])";
    public static final String EMAIL_REGEX = "[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}";
    public static final String PHONE_REGEX =
            "(?<![0-9])(?:\\+?1[ .-]?)?(?:\\([0-9]{3}\\)|[0-9]{3})[ .-]?[0-9]{3}[ .-]?[0-9]{4}(?![0-9])";

    static final Pattern CARD_PATTERN = Pattern.compile(CARD_REGEX);
    static final Pattern EMAIL_PATTERN = Pattern.compile(EMAIL_REGEX);
    static final Pattern PHONE_PATTERN = Pattern.compile(PHONE_REGEX);

    /** The redacted text and how many values were replaced. */
    public record Result(String text, int count) {
    }

    public Result redact(String text) {
        if (text == null || text.isEmpty()) {
            return new Result(text, 0);
        }
        int[] count = {0};
        String out = replace(CARD_PATTERN, text, Redactor::isLuhnValid, CARD, count);
        out = replace(EMAIL_PATTERN, out, m -> true, EMAIL, count);
        out = replace(PHONE_PATTERN, out, m -> true, PHONE, count);
        return new Result(out, count[0]);
    }

    /** Number of PII values in {@code text}, by the same rules, without changing it. */
    public int count(String text) {
        return redact(text).count();
    }

    private interface Check {
        boolean test(String match);
    }

    private static String replace(Pattern pattern, String text, Check check, String placeholder, int[] count) {
        Matcher m = pattern.matcher(text);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            if (check.test(m.group())) {
                m.appendReplacement(sb, Matcher.quoteReplacement(placeholder));
                count[0]++;
            } else {
                m.appendReplacement(sb, Matcher.quoteReplacement(m.group()));
            }
        }
        m.appendTail(sb);
        return sb.toString();
    }

    /** The Luhn checksum over the digits of {@code candidate}; separators are ignored. */
    public static boolean isLuhnValid(String candidate) {
        String digits = candidate.replaceAll("[^0-9]", "");
        if (digits.length() < 13 || digits.length() > 19) {
            return false;
        }
        int sum = 0;
        boolean dbl = false;
        for (int i = digits.length() - 1; i >= 0; i--) {
            int d = digits.charAt(i) - '0';
            if (dbl) {
                d *= 2;
                if (d > 9) {
                    d -= 9;
                }
            }
            sum += d;
            dbl = !dbl;
        }
        return sum % 10 == 0;
    }
}
