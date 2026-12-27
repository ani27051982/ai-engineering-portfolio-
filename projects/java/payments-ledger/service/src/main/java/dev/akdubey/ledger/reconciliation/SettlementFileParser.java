package dev.akdubey.ledger.reconciliation;

import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.payment.PaymentService;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Parses a processor settlement file:
 * <pre>
 * processor_ref,payment_id,amount,currency,status,settled_at
 * psp_3f9c0a1b2c3d4e5f,pay_0123456789abcdef01234567,10000,USD,SETTLED,2026-12-16T10:00:00Z
 * </pre>
 * The header is required, column order is free and extra columns are ignored. {@code amount} is an integer in
 * minor units, {@code status} must be SETTLED, {@code settled_at} an ISO 8601 date or date-time, and at least one
 * of {@code payment_id} and {@code processor_ref} must be set. Double quotes follow RFC 4180, except that a quoted
 * field cannot contain a line break. Any malformed row rejects the whole file with 400
 * {@code invalid_settlement_file} naming the line, so a half-read file is never reconciled.
 *
 * @author Animesh Kumar Dubey
 */
public final class SettlementFileParser {

    public static final List<String> COLUMNS = List.of("processor_ref", "payment_id", "amount", "currency", "status",
            "settled_at");
    /** One file is one transaction and one HTTP call, so it has to finish well inside the proxies' 60 s. */
    public static final int MAX_ROWS = 50_000;
    private static final Pattern AMOUNT = Pattern.compile("^[0-9]{1,13}$");
    private static final Pattern CURRENCY = Pattern.compile("^[A-Z]{3}$");

    private SettlementFileParser() {
    }

    public static List<SettlementRow> parse(byte[] data) {
        String text;
        try {
            text = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(data)).toString();
        } catch (CharacterCodingException e) {
            throw invalid("file is not UTF-8", null);
        }
        if (text.startsWith("\uFEFF")) {
            text = text.substring(1);
        }
        if (text.indexOf('\0') >= 0) {
            throw invalid("file contains a NUL character", null);
        }
        String[] lines = text.split("\r?\n", -1);
        if (lines.length == 0 || lines[0].isBlank()) {
            throw invalid("file is empty; a header line is required", null);
        }
        List<String> header = splitLine(lines[0], 1).stream().map(h -> h.strip().toLowerCase(Locale.ROOT)).toList();
        Map<String, Integer> index = new HashMap<>();
        for (int i = 0; i < header.size(); i++) {
            index.putIfAbsent(header.get(i), i);
        }
        List<String> missing = COLUMNS.stream().filter(c -> !index.containsKey(c)).toList();
        if (!missing.isEmpty()) {
            throw invalid("header is missing column(s): " + String.join(", ", missing), 1);
        }
        List<String> repeated = COLUMNS.stream().filter(c -> Collections.frequency(header, c) > 1).toList();
        if (!repeated.isEmpty()) {
            throw invalid("header repeats column(s): " + String.join(", ", repeated), 1);
        }
        List<SettlementRow> rows = new ArrayList<>();
        for (int i = 1; i < lines.length; i++) {
            int lineNo = i + 1;
            if (lines[i].isBlank()) {
                continue;
            }
            if (rows.size() >= MAX_ROWS) {
                throw invalid("file has more than " + MAX_ROWS + " rows", null);
            }
            List<String> fields = splitLine(lines[i], lineNo);
            if (fields.size() != header.size()) {
                throw invalid("expected " + header.size() + " fields, got " + fields.size(), lineNo);
            }
            Map<String, String> v = new HashMap<>();
            COLUMNS.forEach(c -> v.put(c, fields.get(index.get(c)).strip()));
            if (v.get("payment_id").isEmpty() && v.get("processor_ref").isEmpty()) {
                throw invalid("payment_id or processor_ref is required", lineNo);
            }
            if (!AMOUNT.matcher(v.get("amount")).matches() || Long.parseLong(v.get("amount")) == 0
                    || Long.parseLong(v.get("amount")) > PaymentService.MAX_AMOUNT) {
                throw invalid("amount must be a positive integer in minor units up to " + PaymentService.MAX_AMOUNT
                        + ", got '" + v.get("amount") + "'", lineNo);
            }
            if (!CURRENCY.matcher(v.get("currency")).matches()) {
                throw invalid("currency must be a 3 letter code, got '" + v.get("currency") + "'", lineNo);
            }
            if (!"SETTLED".equalsIgnoreCase(v.get("status"))) {
                throw invalid("status must be SETTLED, got '" + v.get("status") + "'", lineNo);
            }
            if (!isIsoTime(v.get("settled_at"))) {
                throw invalid("settled_at must be an ISO 8601 date or date-time, got '" + v.get("settled_at") + "'",
                        lineNo);
            }
            rows.add(new SettlementRow(lineNo, v.get("processor_ref"), v.get("payment_id"),
                    Long.parseLong(v.get("amount")), v.get("currency"), "SETTLED", v.get("settled_at")));
        }
        return rows;
    }

    private static boolean isIsoTime(String value) {
        try {
            OffsetDateTime.parse(value);
            return true;
        } catch (DateTimeParseException e) {
            try {
                LocalDate.parse(value);
                return true;
            } catch (DateTimeParseException e2) {
                return false;
            }
        }
    }

    /** Splits one CSV line; quoted fields may contain commas and doubled quotes. */
    static List<String> splitLine(String line, int lineNo) {
        List<String> fields = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean quoted = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (quoted) {
                if (c == '"' && i + 1 < line.length() && line.charAt(i + 1) == '"') {
                    current.append('"');
                    i++;
                } else if (c == '"') {
                    quoted = false;
                } else {
                    current.append(c);
                }
            } else if (c == '"') {
                quoted = true;
            } else if (c == ',') {
                fields.add(current.toString());
                current.setLength(0);
            } else {
                current.append(c);
            }
        }
        if (quoted) {
            throw invalid("unterminated quoted field", lineNo);
        }
        fields.add(current.toString());
        return fields;
    }

    private static LedgerException invalid(String detail, Integer line) {
        return new LedgerException(ErrorCode.INVALID_SETTLEMENT_FILE, detail,
                line == null ? Map.of() : Map.of("line", line));
    }
}
