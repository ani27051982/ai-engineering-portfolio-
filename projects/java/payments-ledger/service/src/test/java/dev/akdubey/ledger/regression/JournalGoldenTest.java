package dev.akdubey.ledger.regression;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.ledger.ledger.Fees;
import dev.akdubey.ledger.ledger.LedgerTransaction;
import dev.akdubey.ledger.ledger.Posting;
import dev.akdubey.ledger.payment.PaymentDetails;
import dev.akdubey.ledger.payment.PaymentEvent;
import dev.akdubey.ledger.security.Actor;
import dev.akdubey.ledger.support.Golden;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Regression goldens for the money itself: the fee table (round-half-even edge cases) and the exact journal every
 * scenario payment leaves behind (state history and each transaction's postings by account code), after both
 * settlement files are reconciled. A change in fees, posting rules or state transitions fails here even when the
 * totals still balance. Ids and timestamps are left out on purpose, so only the accounting is pinned.
 * Regenerate on purpose with {@code mvn -B verify -Dgolden.update=true} and review the diff.
 *
 * @author Animesh Kumar Dubey
 */
public class JournalGoldenTest {

    @Test
    void feeTableMatchesTheGolden() throws Exception {
        long[] amounts = {1, 29, 30, 31, 50, 99, 100, 101, 172, 173, 1_000, 1_724, 1_725, 1_726, 9_999, 12_000,
                150_000, 4_999_999};
        int[][] configs = {{290, 30}, {250, 25}, {199, 0}, {0, 0}, {10_000, 0}};
        Map<String, Map<String, Long>> table = new LinkedHashMap<>();
        for (int[] c : configs) {
            Map<String, Long> row = new LinkedHashMap<>();
            for (long a : amounts) {
                long fee = Fees.fee(a, c[0], c[1]);
                // A fee never exceeds the amount, so a merchant credit is never negative.
                assertThat(fee).isBetween(0L, a);
                row.put(Long.toString(a), fee);
            }
            table.put(c[0] + "bps+" + c[1], row);
        }
        Golden.check(Golden.goldenDir().resolve("fees.json"), ReconciliationGoldenTest.pretty(table));
    }

    @Test
    void scenarioJournalMatchesTheGolden() throws Exception {
        RegressionScenario s = new RegressionScenario();
        s.t.reconciliation.reconcile(s.day1().getBytes(StandardCharsets.UTF_8), "day1.csv", Actor.LOCAL);
        s.t.reconciliation.reconcile(s.day2().getBytes(StandardCharsets.UTF_8), "day2.csv", Actor.LOCAL);

        Map<String, Object> journal = new LinkedHashMap<>();
        s.p.forEach((name, created) -> {
            PaymentDetails d = s.t.payments.details(created.id());
            Map<String, Object> view = new LinkedHashMap<>();
            view.put("merchant", d.payment().merchantId());
            view.put("currency", d.payment().currency().name());
            view.put("state", d.payment().state().name());
            Map<String, Long> amounts = new LinkedHashMap<>();
            amounts.put("authorized", d.payment().authorizedAmount());
            amounts.put("captured", d.payment().capturedAmount());
            amounts.put("fee", d.payment().feeAmount());
            amounts.put("refunded", d.payment().refundedAmount());
            amounts.put("settled", d.payment().settledAmount());
            view.put("amounts", amounts);
            List<String> history = new ArrayList<>();
            for (PaymentEvent e : d.history()) {
                history.add((e.fromState() == null ? "-" : e.fromState().name()) + " -> " + e.toState().name()
                        + " " + e.amount());
            }
            view.put("history", history);
            List<Map<String, Object>> txs = new ArrayList<>();
            for (String txId : d.ledgerTransactionIds()) {
                LedgerTransaction tx = s.t.ledger.transaction(txId);
                long debits = 0;
                long credits = 0;
                List<String> lines = new ArrayList<>();
                for (Posting p : tx.postings()) {
                    lines.add(p.direction().name() + " " + s.t.ledger.account(p.accountId()).code() + " "
                            + p.amount() + " " + p.currency().name());
                    if (p.direction().name().equals("DEBIT")) {
                        debits += p.amount();
                    } else {
                        credits += p.amount();
                    }
                }
                assertThat(debits).as(name + " " + tx.type()).isEqualTo(credits);
                Map<String, Object> txView = new LinkedHashMap<>();
                txView.put("type", tx.type().name());
                txView.put("postings", lines);
                txs.add(txView);
            }
            view.put("transactions", txs);
            journal.put(name, view);
        });
        assertThat(s.t.ledger.verifyBalances()).isEmpty();
        Golden.check(Golden.goldenDir().resolve("scenario-journal.json"), ReconciliationGoldenTest.pretty(journal));
    }
}
