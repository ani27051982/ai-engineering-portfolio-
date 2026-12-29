package dev.akdubey.ledger.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.ledger.ledger.AccountIds;
import dev.akdubey.ledger.ledger.CurrencyCode;
import dev.akdubey.ledger.payment.Payment;
import dev.akdubey.ledger.payment.PaymentState;
import dev.akdubey.ledger.security.Actor;
import dev.akdubey.ledger.store.LedgerStore;
import dev.akdubey.ledger.support.TestLedger;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Reconciliation outcomes one by one, settlement postings, and idempotent re-runs.
 *
 * @author Animesh Kumar Dubey
 */
class ReconciliationServiceTest {

    final TestLedger t = new TestLedger();
    static final String M = "pixel-forge-games";
    static final String HEADER = "processor_ref,payment_id,amount,currency,status,settled_at\n";

    @BeforeEach
    void merchant() {
        t.payments.createMerchant(M, "Pixel Forge Games", null, null);
    }

    Payment captured(long amount, String currency) {
        return t.payments.create(t.payment(M, amount, currency, "c", true), Actor.LOCAL);
    }

    static String row(Payment p, long amount, String currency) {
        return p.processorRef() + "," + p.id() + "," + amount + "," + currency + ",SETTLED,2026-12-02T08:00:00Z\n";
    }

    ReconciliationService.Run run(String csv) {
        return t.reconciliation.reconcile(csv.getBytes(StandardCharsets.UTF_8), "test.csv", Actor.LOCAL);
    }

    @Test
    void matchedRowsSettleAndPostToTheBank() {
        Payment p = captured(9_900, "USD");
        var run = run(HEADER + row(p, 9_900, "USD"));

        assertThat(run.rerun()).isFalse();
        assertThat(run.report().summary()).containsEntry("matched", 1).containsEntry("missing_in_file", 0);
        assertThat(run.report().settledByCurrency()).containsEntry("USD", 9_900L);
        Payment after = t.payments.payment(p.id());
        assertThat(after.state()).isEqualTo(PaymentState.SETTLED);
        assertThat(after.settledAmount()).isEqualTo(9_900);
        var bank = t.ledger.balance(AccountIds.of("bank:settlement", CurrencyCode.USD));
        assertThat(bank.debitTotal()).isEqualTo(9_900);
        var clearing = t.ledger.balance(AccountIds.of("cash:clearing", CurrencyCode.USD));
        assertThat(clearing.debitTotal() - clearing.creditTotal()).isZero();
        assertThat(run.report().rows().get(0).ledgerTransactionId()).startsWith("ltx_");
    }

    @Test
    void classifiesEveryOutcome() {
        Payment ok = captured(1_000, "USD");
        Payment amount = captured(2_000, "USD");
        Payment currency = captured(3_000, "EUR");
        Payment notInFile = captured(4_000, "GBP");
        Payment authorizedOnly = t.payments.create(t.payment(M, 500, "USD", "c", false), Actor.LOCAL);
        Payment byRef = captured(600, "INR");
        String csv = HEADER + row(ok, 1_000, "USD") + row(amount, 1_999, "USD") + row(currency, 3_000, "USD")
                + row(authorizedOnly, 500, "USD") + "psp_unknown,pay_ffffffffffffffffffffffff,10,USD,SETTLED,2026-12-02\n"
                + byRef.processorRef() + ",,600,INR,SETTLED,2026-12-02\n" + row(ok, 1_000, "USD");
        var report = run(csv).report();

        assertThat(report.summary()).containsExactly(
                java.util.Map.entry("matched", 2), java.util.Map.entry("amount_mismatch", 1),
                java.util.Map.entry("currency_mismatch", 1), java.util.Map.entry("missing_in_ledger", 2),
                java.util.Map.entry("missing_in_file", 1), java.util.Map.entry("duplicate_in_file", 1),
                java.util.Map.entry("already_settled", 0));
        assertThat(report.rows()).filteredOn(r -> r.outcome().equals("missing_in_file")).singleElement()
                .satisfies(r -> {
                    assertThat(r.paymentId()).isEqualTo(notInFile.id());
                    assertThat(r.line()).isNull();
                });
        assertThat(t.payments.payment(amount.id()).state()).isEqualTo(PaymentState.CAPTURED);
        assertThat(t.payments.payment(byRef.id()).state()).isEqualTo(PaymentState.SETTLED);
        assertThat(t.ledger.trialBalance().balanced()).isTrue();
    }

    @Test
    void aSecondFileReportsAlreadySettled() {
        Payment p = captured(1_000, "USD");
        run(HEADER + row(p, 1_000, "USD"));
        var second = run(HEADER + row(p, 1_000, "USD") + "\n");
        assertThat(second.rerun()).isFalse();
        assertThat(second.report().summary()).containsEntry("already_settled", 1).containsEntry("matched", 0);
    }

    @Test
    void reRunningTheSameFileChangesNothingAndReturnsTheSameReport() {
        Payment p = captured(1_000, "USD");
        captured(2_000, "USD");
        String csv = HEADER + row(p, 1_000, "USD");
        var first = run(csv);
        long tx = t.ledger.transactionCount();
        var again = run(csv);

        assertThat(again.rerun()).isTrue();
        assertThat(again.report()).isEqualTo(first.report());
        assertThat(t.ledger.transactionCount()).isEqualTo(tx);
        assertThat(t.reconciliation.report(first.report().id())).isEqualTo(first.report());
        assertThat(t.reconciliation.recent(10)).hasSize(1);
    }

    @Test
    void aPaymentRefundedAfterItsSettlementIsStillAlreadySettled() {
        Payment p = captured(1_000, "USD");
        run(HEADER + row(p, 1_000, "USD"));
        t.payments.refund(p.id(), 100L, null, Actor.LOCAL);
        assertThat(run(HEADER + row(p, 1_000, "USD") + "\n").report().summary())
                .containsEntry("already_settled", 1).containsEntry("missing_in_ledger", 0);
        t.payments.refund(p.id(), 900L, null, Actor.LOCAL);
        assertThat(run(HEADER + row(p, 1_000, "USD") + "\n\n").report().summary())
                .containsEntry("already_settled", 1);
        // The currency is compared first, as in the Python implementation.
        assertThat(run(HEADER + row(p, 1_000, "EUR")).report().summary()).containsEntry("currency_mismatch", 1);
    }

    @Test
    void aRowWhoseIdAndReferenceNameDifferentPaymentsSettlesNeither() {
        Payment a = captured(1_000, "USD");
        Payment b = captured(1_000, "USD");
        String swapped = b.processorRef() + "," + a.id() + ",1000,USD,SETTLED,2026-12-02\n";
        String unknown = "psp_unknown," + b.id() + ",1000,USD,SETTLED,2026-12-02\n";
        var report = run(HEADER + swapped + unknown).report();
        assertThat(report.summary()).containsEntry("matched", 0).containsEntry("missing_in_ledger", 2)
                .containsEntry("missing_in_file", 2);
        assertThat(report.rows().get(0)).satisfies(r -> {
            assertThat(r.paymentId()).isEqualTo(a.id());
            assertThat(r.processorRef()).isEqualTo(b.processorRef());
        });
        // Also true for psp_unknown, which names no payment at all.
        assertThat(report.rows().subList(0, 2)).extracting(ReconciliationReport.Row::detail)
                .containsOnly("processor_ref is not the one of this payment_id");
        assertThat(t.payments.payment(a.id()).state()).isEqualTo(PaymentState.CAPTURED);
        // A clean row after the contradictory one is not a duplicate.
        assertThat(run(HEADER + swapped + row(a, 1_000, "USD")).report().summary()).containsEntry("matched", 1)
                .containsEntry("duplicate_in_file", 0);
        assertThat(t.payments.payment(a.id()).state()).isEqualTo(PaymentState.SETTLED);
    }

    @Test
    void theSharedBalanceRowsAreLockedOnlyAfterEverythingElseIsWritten() {
        List<String> calls = new ArrayList<>();
        TestLedger spied = new TestLedger(3L, clock -> {
            TestLedger.Backend b = TestLedger.inMemory(clock);
            LedgerStore recording = (LedgerStore) Proxy.newProxyInstance(LedgerStore.class.getClassLoader(),
                    new Class<?>[] {LedgerStore.class}, (proxy, method, args) -> {
                        calls.add(method.getName());
                        return method.invoke(b.store(), args);
                    });
            return new TestLedger.Backend(recording, b.tx(), b.idempotency(), b.statements(), b.outbox());
        });
        spied.payments.createMerchant(M, "Pixel Forge Games", null, null);
        StringBuilder csv = new StringBuilder(HEADER);
        for (String currency : List.of("USD", "EUR", "USD")) {
            csv.append(row(spied.payments.create(spied.payment(M, 500, currency, "c", true), Actor.LOCAL), 500, currency));
        }
        calls.clear();
        var report = spied.reconciliation.reconcile(csv.toString().getBytes(StandardCharsets.UTF_8), "f.csv", Actor.LOCAL).report();
        assertThat(report.summary()).containsEntry("matched", 3);
        assertThat(calls).filteredOn("lockBalances"::equals).hasSize(1);
        assertThat(calls.subList(calls.indexOf("lockBalances"), calls.size()))
                .containsExactly("lockBalances", "saveBalances");
        assertThat(spied.ledger.verifyBalances()).isEmpty();
        assertThat(spied.ledger.trialBalance().balanced()).isTrue();
    }

    @Test
    void theListOfRunsLeavesTheReportsOut() {
        var report = run(HEADER + row(captured(1_000, "USD"), 1_000, "USD")).report();
        assertThat(t.reconciliation.recent(10)).singleElement().satisfies(r -> {
            assertThat(r.id()).isEqualTo(report.id());
            assertThat(r.reportJson()).isNull();
        });
    }
}
