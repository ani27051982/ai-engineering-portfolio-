package dev.akdubey.ledger.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.events.PaymentEventMessage;
import dev.akdubey.ledger.ledger.AccountIds;
import dev.akdubey.ledger.ledger.CurrencyCode;
import dev.akdubey.ledger.ledger.Direction;
import dev.akdubey.ledger.ledger.LedgerTransaction;
import dev.akdubey.ledger.ledger.Posting;
import dev.akdubey.ledger.ledger.TransactionType;
import dev.akdubey.ledger.outbox.OutboxMessage;
import dev.akdubey.ledger.security.Actor;
import dev.akdubey.ledger.support.TestLedger;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The payment state machine end to end on the in-memory store: ledger effects of every transition, events and
 * outbox rows, amount limits and illegal moves.
 *
 * @author Animesh Kumar Dubey
 */
class PaymentServiceTest {

    final TestLedger t = new TestLedger();
    static final String M = "blue-heron-books";

    @BeforeEach
    void merchant() {
        t.payments.createMerchant(M, "Blue Heron Books", 290, 30L);
    }

    long balance(String code, CurrencyCode c) {
        var account = t.ledger.account(AccountIds.of(code, c));
        var b = t.ledger.balance(account.id());
        return account.type().balance(b.debitTotal(), b.creditTotal());
    }

    @Test
    void createAuthorizesAndHoldsTheAmount() {
        Payment p = t.payments.create(t.payment(M, 10_000, "USD", "c-1", false), Actor.LOCAL);

        assertThat(p.state()).isEqualTo(PaymentState.AUTHORIZED);
        assertThat(p.processorRef()).isEqualTo(SimulatedProcessor.processorRef(p.id()));
        assertThat(balance("auth:holds", CurrencyCode.USD)).isEqualTo(10_000);
        assertThat(balance("auth:receivable", CurrencyCode.USD)).isEqualTo(10_000);
        PaymentDetails d = t.payments.details(p.id());
        assertThat(d.history()).extracting(PaymentEvent::toState)
                .containsExactly(PaymentState.CREATED, PaymentState.AUTHORIZED);
        assertThat(d.ledgerTransactionIds()).hasSize(1);
    }

    @Test
    void captureReleasesTheHoldAndSplitsMerchantAndFee() {
        Payment p = t.payments.create(t.payment(M, 10_000, "USD", "c-1", false), Actor.LOCAL);
        Payment captured = t.payments.capture(p.id(), 8_000L, Actor.LOCAL);

        // fee = round_half_even(8000 * 290 / 10000) + 30 = 232 + 30
        assertThat(captured.feeAmount()).isEqualTo(262);
        assertThat(captured.state()).isEqualTo(PaymentState.CAPTURED);
        assertThat(balance("auth:holds", CurrencyCode.USD)).isZero();
        assertThat(balance("auth:receivable", CurrencyCode.USD)).isZero();
        assertThat(balance("cash:clearing", CurrencyCode.USD)).isEqualTo(8_000);
        assertThat(balance("merchant:" + M, CurrencyCode.USD)).isEqualTo(8_000 - 262);
        assertThat(balance("revenue:fees", CurrencyCode.USD)).isEqualTo(262);
        LedgerTransaction capture = t.ledger.transaction(t.payments.details(p.id()).ledgerTransactionIds().get(1));
        assertThat(capture.type()).isEqualTo(TransactionType.CAPTURE);
        assertThat(capture.postings()).hasSize(5);
        assertThat(t.ledger.trialBalance().balanced()).isTrue();
    }

    @Test
    void captureTrueCapturesInTheSameCall() {
        Payment p = t.payments.create(t.payment(M, 2_500, "EUR", "c-2", true), Actor.LOCAL);
        assertThat(p.state()).isEqualTo(PaymentState.CAPTURED);
        assertThat(p.capturedAmount()).isEqualTo(2_500);
        assertThat(t.payments.details(p.id()).history()).hasSize(3);
    }

    @Test
    void captureAboveTheAuthorizationIs422AndChangesNothing() {
        Payment p = t.payments.create(t.payment(M, 1_000, "USD", "c-1", false), Actor.LOCAL);
        long before = t.ledger.transactionCount();
        assertThatThrownBy(() -> t.payments.capture(p.id(), 1_001L, Actor.LOCAL))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.AMOUNT_EXCEEDS_AUTHORIZED);
        assertThat(t.ledger.transactionCount()).isEqualTo(before);
        assertThat(t.payments.payment(p.id()).state()).isEqualTo(PaymentState.AUTHORIZED);
    }

    @Test
    void declinedAuthorizationFailsWithoutLedgerEffect() {
        Payment p = t.payments.create(t.payment(M, 1_000, "USD", "decline-me", false), Actor.LOCAL);
        assertThat(p.state()).isEqualTo(PaymentState.FAILED);
        assertThat(p.failureReason()).isEqualTo("card_declined");
        assertThat(t.ledger.transactionCount()).isZero();
        Payment big = t.payments.create(t.payment(M, 5_000_001, "USD", "c", false), Actor.LOCAL);
        assertThat(big.failureReason()).isEqualTo("amount_over_limit");
    }

    @Test
    void voidReleasesTheHold() {
        Payment p = t.payments.create(t.payment(M, 4_000, "INR", "c", false), Actor.LOCAL);
        Payment voided = t.payments.voidPayment(p.id(), Actor.LOCAL);
        assertThat(voided.state()).isEqualTo(PaymentState.VOIDED);
        assertThat(balance("auth:holds", CurrencyCode.INR)).isZero();
        assertThatThrownBy(() -> t.payments.capture(p.id(), null, Actor.LOCAL))
                .isInstanceOfSatisfying(LedgerException.class, e -> {
                    assertThat(e.code()).isEqualTo(ErrorCode.ILLEGAL_STATE_TRANSITION);
                    assertThat(e.properties()).containsEntry("from_state", "VOIDED");
                });
        assertThat(t.metrics.count("ledger.illegal.transitions", "kind", "illegal")).isEqualTo(1.0);
    }

    @Test
    void refundsArePartialThenFullAndNeverExceedTheCapture() {
        Payment p = t.payments.create(t.payment(M, 10_000, "GBP", "c", true), Actor.LOCAL);
        Payment partial = t.payments.refund(p.id(), 3_000L, "damaged item", Actor.LOCAL);
        assertThat(partial.state()).isEqualTo(PaymentState.PARTIALLY_REFUNDED);
        assertThat(partial.refundable()).isEqualTo(7_000);
        assertThatThrownBy(() -> t.payments.refund(p.id(), 7_001L, null, Actor.LOCAL))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.REFUND_EXCEEDS_CAPTURED);
        Payment full = t.payments.refund(p.id(), 7_000L, null, Actor.LOCAL);
        assertThat(full.state()).isEqualTo(PaymentState.REFUNDED);
        // Fees are not returned: the merchant owes back exactly the fee it was charged.
        assertThat(balance("merchant:" + M, CurrencyCode.GBP)).isEqualTo(-full.feeAmount());
        assertThat(balance("cash:clearing", CurrencyCode.GBP)).isZero();
        assertThatThrownBy(() -> t.payments.refund(p.id(), 1L, null, Actor.LOCAL))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.ILLEGAL_STATE_TRANSITION);
    }

    @Test
    void refundBeforeCaptureIsIllegal() {
        Payment p = t.payments.create(t.payment(M, 1_000, "USD", "c", false), Actor.LOCAL);
        assertThatThrownBy(() -> t.payments.refund(p.id(), 100L, null, Actor.LOCAL))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.ILLEGAL_STATE_TRANSITION);
    }

    @Test
    void everyTransitionWritesOneSchemaValidOutboxEventKeyedByPayment() {
        Payment p = t.payments.create(t.payment(M, 1_000, "USD", "c", true), Actor.LOCAL);
        t.payments.refund(p.id(), 1_000L, null, Actor.LOCAL);
        List<OutboxMessage> outbox = t.outbox();
        assertThat(outbox).extracting(OutboxMessage::eventType).containsExactly("payment.created",
                "payment.authorized", "payment.captured", "payment.refunded");
        assertThat(outbox).allSatisfy(m -> {
            assertThat(m.key()).isEqualTo(p.id());
            assertThat(m.topic()).isEqualTo(TestLedger.TOPIC);
        });
        PaymentEventMessage captured = t.codec.decode(outbox.get(2).payload());
        assertThat(captured.sequence()).isEqualTo(3);
        assertThat(captured.fee()).isEqualTo(59); // 29 + 30
        assertThat(captured.eventId()).isEqualTo(PaymentEventMessage.eventId(p.id(), 3).toString());
    }

    @Test
    void validatesInput() {
        assertThatThrownBy(() -> t.payments.create(t.payment(M, 0, "USD", "c", false), Actor.LOCAL))
                .hasMessageContaining("amount must be between");
        assertThatThrownBy(() -> t.payments.create(t.payment(M, 10, "JPY", "c", false), Actor.LOCAL))
                .hasMessageContaining("currency must be one of");
        assertThatThrownBy(() -> t.payments.create(t.payment("no-such-shop", 10, "USD", "c", false), Actor.LOCAL))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.UNKNOWN_MERCHANT);
        assertThatThrownBy(() -> t.payments.createMerchant("Bad Id", "x", null, null))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.VALIDATION_FAILED);
        assertThatThrownBy(() -> t.payments.createMerchant(M, "again", null, null))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.MERCHANT_EXISTS);
    }

    @Test
    void merchantPayableAccountsExistInEveryCurrency() {
        for (CurrencyCode c : CurrencyCode.values()) {
            assertThat(t.ledger.account(AccountIds.of("merchant:" + M, c)).type().normalSide())
                    .isEqualTo(Direction.CREDIT);
        }
    }

    @Test
    void cachedBalancesAlwaysEqualTheSumOfPostings() {
        for (int i = 0; i < 30; i++) {
            Payment p = t.payments.create(t.payment(M, 1_000 + i * 37, i % 2 == 0 ? "USD" : "EUR", "c" + i, i % 3 != 0), Actor.LOCAL);
            if (i % 3 == 0) {
                t.payments.voidPayment(p.id(), Actor.LOCAL);
            } else if (i % 5 == 0) {
                t.payments.refund(p.id(), 100L, null, Actor.LOCAL);
            }
        }
        assertThat(t.ledger.verifyBalances()).isEmpty();
        assertThat(t.ledger.trialBalance().balanced()).isTrue();
        long postings = t.store.postingTotalsByAccount().values().stream().mapToLong(v -> v[0] + v[1]).sum();
        assertThat(postings).isPositive();
        assertThat(t.ledger.postings(AccountIds.of("cash:clearing", CurrencyCode.USD), 500))
                .allMatch(x -> x.amount() > 0).extracting(Posting::currency).containsOnly(CurrencyCode.USD);
    }
}
