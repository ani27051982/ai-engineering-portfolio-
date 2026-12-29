package dev.akdubey.llmobs.sdk;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Removes personal data from prompts, completions and retrieved documents before a span leaves the process:
 * payment card numbers (only digit runs that pass the Luhn check), email addresses and North American phone numbers
 * (only with a separator, brackets or a leading +, so plain order numbers and timestamps survive), in that order.
 * Each match becomes a placeholder such as {@code [REDACTED:CARD]}, so the online PII leak evaluator can still count
 * what the model produced without the collector ever storing it.
 *
 * <p>The patterns and the order are the {@code pii_patterns} of {@code config/evaluators.yaml}, shared with the
 * Python SDK; {@code SdkTest} checks that the constants here equal that file. Cards go first because a
 * 16 digit card would otherwise also match the phone pattern.
 *
 * @author Animesh Kumar Dubey
 */
public final class Redactor {

    public static final String CARD = "[REDACTED:CARD]";
    public static final String EMAIL = "[REDACTED:EMAIL]";
    public static final String PHONE = "[REDACTED:PHONE]";

    public static final String CARD_REGEX = "(?<![0-9])(?:[0-9][ -]?){12,18}[0-9](?![0-9])";
    public static final String EMAIL_REGEX = "[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,253}\\.[A-Za-z]{2,24}";
    public static final String PHONE_REGEX = "(?<![0-9])(?:"
            + "\\+(?:1[ .-]?)?(?:\\([0-9]{3}\\)|[0-9]{3})[ .-]?[0-9]{3}[ .-]?[0-9]{4}"
            + "|(?:1[ .-]?)?(?:\\([0-9]{3}\\)[ .-]?[0-9]{3}[ .-]?[0-9]{4}"
            + "|[0-9]{3}[ .-][0-9]{3}[ .-]?[0-9]{4}|[0-9]{6}[ .-][0-9]{4}))(?![0-9])";

    private static final int MIN_CARD = 13;
    private static final int MAX_CARD = 19;
    private static final Pattern DIGITS = Pattern.compile("[0-9]+");
    /** Digit groups joined by single spaces or hyphens; possessive, so a long text of numbers needs no deep stack. */
    private static final Pattern DIGIT_GROUPS = Pattern.compile("[0-9]++(?:[ -][0-9]++)*+");
    static final Pattern CARD_PATTERN = Pattern.compile(CARD_REGEX);
    static final Pattern EMAIL_PATTERN = Pattern.compile(EMAIL_REGEX);
    static final Pattern PHONE_PATTERN = Pattern.compile(PHONE_REGEX);

    private final Pattern card;
    private final Pattern email;
    private final Pattern phone;

    /** The patterns above. */
    public Redactor() {
        this(CARD_PATTERN, EMAIL_PATTERN, PHONE_PATTERN);
    }

    public Redactor(Pattern card, Pattern email, Pattern phone) {
        this.card = card;
        this.email = email;
        this.phone = phone;
    }

    /** The redacted text and how many values were replaced. */
    public record Result(String text, int count) {
    }

    public Result redact(String text) {
        if (text == null || text.isEmpty()) {
            return new Result(text, 0);
        }
        int[] count = {0};
        String out = DIGIT_GROUPS.matcher(text).replaceAll(m -> Matcher.quoteReplacement(maskCards(m.group(), count)));
        out = replace(email, out, EMAIL, count);
        out = replace(phone, out, PHONE, count);
        return new Result(out, count[0]);
    }

    /** Number of PII values in {@code text}, by the same rules, without changing it. */
    public int count(String text) {
        return redact(text).count();
    }

    private static String replace(Pattern pattern, String text, String placeholder, int[] count) {
        return pattern.matcher(text).replaceAll(m -> {
            count[0]++;
            return Matcher.quoteReplacement(placeholder);
        });
    }

    /**
     * Masks every run of whole digit groups that matches the card pattern and passes the Luhn check, so neither an
     * expiry date behind a card ("4111 1111 1111 1111 12/27") nor an order number in front of it hides the card. Runs
     * that overlap are one item, so no rest of the real number stays visible.
     */
    private String maskCards(String run, int[] count) {
        if (run.length() < MIN_CARD) {
            return run;
        }
        List<int[]> groups = new ArrayList<>();
        Matcher g = DIGITS.matcher(run);
        while (g.find()) {
            groups.add(new int[] {g.start(), g.end()});
        }
        StringBuilder sb = new StringBuilder();
        int maskedTo = 0;
        for (int first = 0; first < groups.size(); first++) {
            int start = groups.get(first)[0];
            int digits = 0;
            int cardEnd = -1;
            for (int last = first; last < groups.size() && digits <= MAX_CARD; last++) {
                int end = groups.get(last)[1];
                digits += end - groups.get(last)[0];
                if (digits >= MIN_CARD && digits <= MAX_CARD && isCard(run.substring(start, end))) {
                    cardEnd = end;
                }
            }
            if (cardEnd > maskedTo) {
                if (start >= maskedTo) {
                    sb.append(run, maskedTo, start).append(CARD);
                    count[0]++;
                }
                maskedTo = cardEnd;
            }
        }
        return sb.append(run, maskedTo, run.length()).toString();
    }

    private boolean isCard(String run) {
        return isLuhnValid(run) && card.matcher(run).matches();
    }

    /** The Luhn checksum over the digits of {@code candidate}; separators are ignored. */
    public static boolean isLuhnValid(String candidate) {
        String digits = candidate.replaceAll("[^0-9]", "");
        if (digits.length() < MIN_CARD || digits.length() > MAX_CARD) {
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
