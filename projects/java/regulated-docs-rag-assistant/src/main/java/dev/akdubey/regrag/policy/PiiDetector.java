package dev.akdubey.regrag.policy;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Finds personal data in a question so the assistant can refuse without echoing, logging, caching or retrieving
 * on it. Same rules and order as the Python build ({@code data/SPEC.md}): email addresses, IBANs (mod-97 checked),
 * payment card numbers (13 to 19 digits that may be broken by spaces, dashes, dots or slashes, Luhn checked), UK
 * National Insurance numbers and phone numbers (10 to 15 digits). Each pass works on the output of the one before, so
 * a matched span is replaced by {@code [REDACTED:KIND]} and cannot match again.
 *
 * <p>Detection is pattern based: it catches the obvious formats, not names or addresses.
 *
 * @author Animesh Kumar Dubey
 */
public final class PiiDetector {

    /** The kinds found (in detection order) and a copy of the text that is safe to log and store. */
    public record Finding(List<String> kinds, String redacted) {
        public Finding {
            kinds = List.copyOf(kinds);
        }

        public boolean found() {
            return !kinds.isEmpty();
        }
    }

    private static final String SPACE = "\\p{IsWhite_Space}";
    private static final String DASH = "\\-\\u2010-\\u2015";
    /** At most one white space or dash between the parts of an IBAN or a National Insurance number. */
    private static final String SEP = "[" + SPACE + DASH + "]?";
    private static final Pattern DIGIT_RUN = Pattern.compile("[0-9]+(?:[" + SPACE + DASH + "./]+[0-9]+)*");
    private static final Pattern DIGITS = Pattern.compile("[0-9]+");
    private static final Pattern EMAIL = Pattern.compile(
            "[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)*\\.[A-Za-z]{2,}");
    private static final Pattern NINO = Pattern.compile("(?<![A-Za-z0-9])[A-Za-z]{2}" + SEP + "[0-9]{2}" + SEP
            + "[0-9]{2}" + SEP + "[0-9]{2}" + SEP + "[A-Da-d](?![A-Za-z0-9])");
    private static final Pattern IBAN_START = Pattern.compile("(?<![A-Za-z0-9])[A-Za-z]{2}[0-9]{2}");
    private static final Pattern IBAN_GROUP = Pattern.compile(SEP + "[A-Za-z0-9]{4}");
    private static final Pattern IBAN_LAST = Pattern.compile(SEP + "[A-Za-z0-9]{1,3}(?![A-Za-z0-9])");
    private static final Pattern PHONE = Pattern.compile("(?<![\\w+])(?:\\+|00)[0-9(][0-9" + SPACE + DASH
            + ".()]{7,17}[0-9](?!\\w)"
            + "|(?<![\\w+])\\(?0[0-9]{2,4}\\)?[" + SPACE + DASH + ".]?[0-9]{3,4}[" + SPACE + DASH
            + ".]?[0-9]{3,4}(?!\\w)");

    /** A piece of the text to replace. */
    private record Span(int start, int end) {
    }

    public Finding detect(String text) {
        List<String> kinds = new ArrayList<>();
        String out = text;
        out = redact(out, matches(out, EMAIL), "EMAIL", kinds);
        out = redact(out, ibans(out), "IBAN", kinds);
        out = redact(out, cards(out), "CARD_NUMBER", kinds);
        out = redact(out, matches(out, NINO), "NATIONAL_ID", kinds);
        out = redact(out, phones(out), "PHONE", kinds);
        return new Finding(kinds, out);
    }

    private static String redact(String text, List<Span> spans, String label, List<String> kinds) {
        if (spans.isEmpty()) {
            return text;
        }
        kinds.add(label);
        StringBuilder sb = new StringBuilder();
        int from = 0;
        for (Span s : spans) {
            sb.append(text, from, s.start()).append("[REDACTED:").append(label).append(']');
            from = s.end();
        }
        return sb.append(text, from, text.length()).toString();
    }

    private static List<Span> matches(String text, Pattern pattern) {
        List<Span> out = new ArrayList<>();
        Matcher m = pattern.matcher(text);
        while (m.find()) {
            out.add(new Span(m.start(), m.end()));
        }
        return out;
    }

    /**
     * Card numbers, also with other digits next to them (an expiry date, a security code, an account number). Each run
     * of digits is split at its separators, and every row of whole groups with 13 to 19 digits is tested. Part of a
     * group is never tested: a long number without separators would often pass by chance.
     */
    private static List<Span> cards(String text) {
        List<Span> out = new ArrayList<>();
        Matcher run = DIGIT_RUN.matcher(text);
        while (run.find()) {
            List<Span> groups = matches(run.group(), DIGITS);
            boolean[] hit = new boolean[groups.size()];
            for (int i = 0; i < groups.size(); i++) {
                StringBuilder digits = new StringBuilder();
                for (int j = i; j < groups.size() && digits.length() < 19; j++) {
                    digits.append(run.group(), groups.get(j).start(), groups.get(j).end());
                    if (cardNumber(digits.toString())) {
                        Arrays.fill(hit, i, j + 1, true);
                    }
                }
            }
            for (int i = 0; i < hit.length; i++) {
                int first = i;
                while (i < hit.length && hit[i]) {
                    i++;
                }
                if (i > first) {
                    out.add(new Span(run.start() + groups.get(first).start(), run.start() + groups.get(i - 1).end()));
                }
            }
        }
        return out;
    }

    private static boolean cardNumber(String digits) {
        return digits.length() >= 13 && digits.length() <= 19 && digits.charAt(0) >= '2' && digits.charAt(0) <= '6'
                && luhn(digits);
    }

    /** IBANs: when the check fails, trailing groups are dropped, so that a word after the number does not hide it. */
    private static List<Span> ibans(String text) {
        List<Span> out = new ArrayList<>();
        Matcher start = IBAN_START.matcher(text);
        int from = 0;
        while (from < text.length() && start.find(from)) {
            List<Integer> ends = new ArrayList<>();
            Matcher group = IBAN_GROUP.matcher(text);
            Matcher last = IBAN_LAST.matcher(text);
            int end = start.end();
            for (int n = 0; n <= 7; n++) {
                if (end == text.length() || !asciiAlphanumeric(text.charAt(end))) {
                    ends.add(end);
                }
                if (last.region(end, text.length()).lookingAt()) {
                    ends.add(last.end());
                }
                if (!group.region(end, text.length()).lookingAt()) {
                    break;
                }
                end = group.end();
            }
            from = start.end();
            for (int e : ends.reversed()) {
                if (ibanValid(text.substring(start.start(), e))) {
                    out.add(new Span(start.start(), e));
                    from = e;
                    break;
                }
            }
        }
        return out;
    }

    private static boolean asciiAlphanumeric(char c) {
        return c < 128 && Character.isLetterOrDigit(c);
    }

    /** Phone numbers of 10 to 15 digits; more digits after one are cut off at their separator. */
    private static List<Span> phones(String text) {
        List<Span> out = new ArrayList<>();
        for (Span s : matches(text, PHONE)) {
            int end = s.end();
            while (digits(text, s.start(), end) > 15) {
                while (end > s.start() && Character.isDigit(text.charAt(end - 1))) {
                    end--;
                }
                while (end > s.start() && !Character.isDigit(text.charAt(end - 1))) {
                    end--;
                }
            }
            if (digits(text, s.start(), end) >= 10) {
                out.add(new Span(s.start(), end));
            }
        }
        return out;
    }

    private static long digits(String text, int start, int end) {
        return text.substring(start, end).chars().filter(Character::isDigit).count();
    }

    static boolean luhn(String digits) {
        int sum = 0;
        for (int i = 0; i < digits.length(); i++) {
            int d = digits.charAt(digits.length() - 1 - i) - '0';
            if (i % 2 == 1) {
                d *= 2;
                if (d > 9) {
                    d -= 9;
                }
            }
            sum += d;
        }
        return sum % 10 == 0;
    }

    static boolean ibanValid(String raw) {
        String s = raw.replaceAll("[^A-Za-z0-9]", "");
        if (s.length() < 15 || s.length() > 34) {
            return false;
        }
        String rearranged = s.substring(4) + s.substring(0, 4);
        StringBuilder number = new StringBuilder();
        for (char c : rearranged.toCharArray()) {
            int v = Character.digit(c, 36);
            if (v < 0) {
                return false;
            }
            number.append(v);
        }
        return new BigInteger(number.toString()).mod(BigInteger.valueOf(97)).intValue() == 1;
    }
}
