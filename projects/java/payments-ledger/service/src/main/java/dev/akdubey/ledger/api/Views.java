package dev.akdubey.ledger.api;

import dev.akdubey.ledger.ledger.Account;
import dev.akdubey.ledger.ledger.AccountBalance;
import dev.akdubey.ledger.ledger.LedgerTransaction;
import dev.akdubey.ledger.ledger.Posting;
import dev.akdubey.ledger.payment.Merchant;
import dev.akdubey.ledger.payment.Payment;
import dev.akdubey.ledger.payment.PaymentDetails;
import dev.akdubey.ledger.payment.PaymentEvent;
import dev.akdubey.ledger.payment.PaymentState;
import dev.akdubey.ledger.payment.PaymentTransitions;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * JSON views of the API (serialized in snake_case). The Python implementation returns the same shapes.
 *
 * @author Animesh Kumar Dubey
 */
public final class Views {

    private Views() {
    }

    /** A payment; {@code history} and {@code ledgerTransactionIds} are null in lists. */
    public record PaymentView(String id, String merchantId, long amount, String currency, String state,
                              long authorizedAmount, long capturedAmount, long refundedAmount, long refundableAmount,
                              long feeAmount, long settledAmount, String processorRef, String customerRef,
                              String description, String failureReason, List<String> allowedTransitions,
                              Instant createdAt, Instant updatedAt, List<EventView> history,
                              List<String> ledgerTransactionIds) {
    }

    /** One step of a payment's state history. {@code by} is who took it; a merchant's system never reads names. */
    public record EventView(int seq, String eventId, String fromState, String toState, long amount,
                            String ledgerTransactionId, String reason, Instant createdAt, String by) {
    }

    public record ListView<T>(List<T> items, int count) {
        public static <T> ListView<T> of(List<T> items) {
            return new ListView<>(items, items.size());
        }
    }

    public record AccountView(String id, String code, String type, String currency, boolean system,
                              String normalSide, Instant createdAt) {
    }

    public record BalanceView(String accountId, String code, String type, String currency, long debitTotal,
                              long creditTotal, long balance, long version) {
    }

    public record PostingView(long id, String transactionId, String accountId, String accountCode, String direction,
                              long amount, String currency, Instant createdAt) {
    }

    public record TransactionView(String id, String type, String paymentId, String description, Instant createdAt,
                                  List<PostingView> postings) {
    }

    public record MerchantView(String id, String name, int feeBps, long feeFixed, Instant createdAt) {
    }

    public static PaymentView payment(Payment p) {
        return payment(p, null, null);
    }

    public static PaymentView payment(PaymentDetails d, boolean withNames) {
        return payment(d.payment(), d.history().stream().map(e -> event(e, withNames)).toList(),
                d.ledgerTransactionIds());
    }

    private static PaymentView payment(Payment p, List<EventView> history, List<String> ltx) {
        List<String> allowed = PaymentTransitions.allowedFrom(p.state()).stream().map(PaymentState::name).sorted()
                .toList();
        return new PaymentView(p.id(), p.merchantId(), p.amount(), p.currency().name(), p.state().name(),
                p.authorizedAmount(), p.capturedAmount(), p.refundedAmount(), p.refundable(), p.feeAmount(),
                p.settledAmount(), p.processorRef(), p.customerRef(), p.description(), p.failureReason(), allowed,
                p.createdAt(), p.updatedAt(), history, ltx);
    }

    private static EventView event(PaymentEvent e, boolean withNames) {
        return new EventView(e.seq(), e.id().toString(), e.fromState() == null ? null : e.fromState().name(),
                e.toState().name(), e.amount(), e.ledgerTransactionId(), e.reason(), e.createdAt(),
                withNames ? e.actorName() : null);
    }

    public static AccountView account(Account a) {
        return new AccountView(a.id(), a.code(), a.type().name(), a.currency().name(), a.system(),
                a.type().normalSide().name(), a.createdAt());
    }

    public static BalanceView balance(Account a, AccountBalance b) {
        return new BalanceView(a.id(), a.code(), a.type().name(), a.currency().name(), b.debitTotal(),
                b.creditTotal(), a.type().balance(b.debitTotal(), b.creditTotal()), b.version());
    }

    public static PostingView posting(Posting p, Map<String, Account> accounts) {
        Account a = accounts.get(p.accountId());
        return new PostingView(p.id(), p.transactionId(), p.accountId(), a == null ? null : a.code(),
                p.direction().name(), p.amount(), p.currency().name(), p.createdAt());
    }

    public static TransactionView transaction(LedgerTransaction t, Map<String, Account> accounts) {
        return new TransactionView(t.id(), t.type().name(), t.paymentId(), t.description(), t.createdAt(),
                t.postings().stream().map(p -> posting(p, accounts)).toList());
    }

    public static MerchantView merchant(Merchant m) {
        return new MerchantView(m.id(), m.name(), m.feeBps(), m.feeFixed(), m.createdAt());
    }
}
