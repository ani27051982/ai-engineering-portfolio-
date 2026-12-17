package dev.akdubey.regrag.policy;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Finds personal data in a question so the assistant can refuse without echoing, logging, caching or retrieving
 * on it. Same patterns and order as the Python build: email addresses, IBANs (mod-97 checked), payment card
 * numbers (13 to 19 digits, spaces or dashes allowed, Luhn checked so a policy number or a year never matches),
 * UK National Insurance numbers and phone numbers (10 to 15 digits). Each pass works on the output of the one
 * before, so a matched span is replaced by {@code [REDACTED:KIND]} and cannot match again.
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

    private static final Pattern CARD = Pattern.compile("(?<![\\d])(?:\\d[ -]?){12,18}\\d(?![\\d])");
    private static final Pattern EMAIL = Pattern.compile(
            "[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)*\\.[A-Za-z]{2,}");
    private static final Pattern NINO = Pattern.compile("\\b[A-Za-z]{2}\\s?\\d{2}\\s?\\d{2}\\s?\\d{2}\\s?[A-Da-d]\\b");
    private static final Pattern IBAN = Pattern.compile("\\b[A-Z]{2}\\d{2}(?:\\s?[A-Z0-9]{4}){2,7}(?:\\s?[A-Z0-9]{1,3})?\\b");
    private static final Pattern PHONE = Pattern.compile(
            "(?<![\\w+])(?:\\+|00)\\d[\\d\\s()-]{7,17}\\d(?!\\w)|(?<![\\w+])0\\d{2,4}[\\s-]?\\d{3,4}[\\s-]?\\d{3,4}(?!\\w)");

    public Finding detect(String text) {
        List<String> kinds = new ArrayList<>();
        String out = text;
        out = replace(out, EMAIL, "EMAIL", null, kinds);
        out = replace(out, IBAN, "IBAN", PiiDetector::ibanValid, kinds);
        out = replace(out, CARD, "CARD_NUMBER", s -> {
            String d = s.replaceAll("\\D", "");
            return d.length() >= 13 && d.length() <= 19 && luhn(d);
        }, kinds);
        out = replace(out, NINO, "NATIONAL_ID", null, kinds);
        out = replace(out, PHONE, "PHONE", s -> {
            int n = s.replaceAll("\\D", "").length();
            return n >= 10 && n <= 15;
        }, kinds);
        return new Finding(kinds, out);
    }

    private static String replace(String text, Pattern pattern, String label, Predicate<String> check,
            List<String> kinds) {
        Matcher m = pattern.matcher(text);
        StringBuilder sb = new StringBuilder();
        while (m.find()) {
            if (check != null && !check.test(m.group())) {
                m.appendReplacement(sb, Matcher.quoteReplacement(m.group()));
                continue;
            }
            if (!kinds.contains(label)) {
                kinds.add(label);
            }
            m.appendReplacement(sb, Matcher.quoteReplacement("[REDACTED:" + label + "]"));
        }
        m.appendTail(sb);
        return sb.toString();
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
        String s = raw.replace(" ", "");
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
