package dev.akdubey.ledger.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Settlement file parsing: header handling, quoting, and whole-file rejection with the line number.
 *
 * @author Animesh Kumar Dubey
 */
class SettlementFileParserTest {

    static List<SettlementRow> parse(String csv) {
        return SettlementFileParser.parse(csv.getBytes(StandardCharsets.UTF_8));
    }

    static void assertInvalid(String csv, String message, Integer line) {
        assertThatThrownBy(() -> parse(csv)).isInstanceOfSatisfying(LedgerException.class, e -> {
            assertThat(e.code()).isEqualTo(ErrorCode.INVALID_SETTLEMENT_FILE);
            assertThat(e.getMessage()).contains(message);
            if (line != null) {
                assertThat(e.properties()).containsEntry("line", line);
            }
        });
    }

    @Test
    void parsesRowsInAnyColumnOrderWithBomQuotesAndBlankLines() {
        List<SettlementRow> rows = parse("\uFEFFpayment_id,amount,currency,status,settled_at,processor_ref,extra\r\n"
                + "pay_1,1000,USD,settled,2026-12-02T10:00:00Z,psp_1,\"a, b\"\r\n"
                + "\r\n"
                + ",250,EUR,SETTLED,2026-12-02,\"psp_\"\"2\",x\n");
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0)).isEqualTo(new SettlementRow(2, "psp_1", "pay_1", 1000, "USD", "SETTLED",
                "2026-12-02T10:00:00Z"));
        assertThat(rows.get(1).line()).isEqualTo(4);
        assertThat(rows.get(1).processorRef()).isEqualTo("psp_\"2");
        assertThat(rows.get(1).paymentId()).isEmpty();
    }

    @Test
    void rejectsBadFilesNamingTheLine() {
        String h = "processor_ref,payment_id,amount,currency,status,settled_at\n";
        assertInvalid("", "empty", null);
        assertInvalid("payment_id,amount\n", "missing column(s): processor_ref, currency, status, settled_at", 1);
        assertInvalid("processor_ref,payment_id,amount,currency,status,settled_at,Amount\n",
                "header repeats column(s): amount", 1);
        assertInvalid(h + "psp,pay,1000000000001,USD,SETTLED,2026-12-02\n", "up to 1000000000000", 2);
        assertInvalid(h + "psp,pay,10.50,USD,SETTLED,2026-12-02\n", "amount must be a positive integer", 2);
        assertInvalid(h + "psp,pay,0,USD,SETTLED,2026-12-02\n", "amount must be a positive integer", 2);
        assertInvalid(h + "psp,pay,10,usd1,SETTLED,2026-12-02\n", "currency must be a 3 letter code", 2);
        assertInvalid(h + "psp,pay,10,USD,PENDING,2026-12-02\n", "status must be SETTLED", 2);
        assertInvalid(h + "psp,pay,10,USD,SETTLED,yesterday\n", "settled_at", 2);
        assertInvalid(h + ",,10,USD,SETTLED,2026-12-02\n", "payment_id or processor_ref is required", 2);
        assertInvalid(h + "psp,pay,10,USD\n", "expected 6 fields, got 4", 2);
        assertInvalid(h + "\"psp,pay,10,USD,SETTLED,2026-12-02\n", "unterminated", 2);
        assertInvalid(h + "psp,pay\0,10,USD,SETTLED,2026-12-02\n", "NUL character", null);
    }

    @Test
    void headerOnlyIsAnEmptyFile() {
        assertThat(parse("processor_ref,payment_id,amount,currency,status,settled_at\n")).isEmpty();
    }

    @Test
    void aFileHoldsAtMostFiftyThousandRows() {
        String h = "processor_ref,payment_id,amount,currency,status,settled_at\n";
        String row = "psp,pay,10,USD,SETTLED,2026-12-02\n";
        assertThat(parse(h + row.repeat(50_000))).hasSize(50_000);
        assertInvalid(h + row.repeat(50_001), "more than 50000 rows", null);
    }

    @Test
    void rejectsNonUtf8() {
        assertThatThrownBy(() -> SettlementFileParser.parse(new byte[] {(byte) 0xff, (byte) 0xfe, 0x41}))
                .hasMessageContaining("UTF-8");
    }
}
