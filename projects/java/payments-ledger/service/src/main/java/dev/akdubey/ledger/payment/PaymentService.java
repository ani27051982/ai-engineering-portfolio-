package dev.akdubey.ledger.payment;

import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.events.EventCodec;
import dev.akdubey.ledger.events.PaymentEventMessage;
import dev.akdubey.ledger.ledger.AccountIds;
import dev.akdubey.ledger.ledger.AccountType;
import dev.akdubey.ledger.ledger.CurrencyCode;
import dev.akdubey.ledger.ledger.Fees;
import dev.akdubey.ledger.ledger.LedgerService;
import dev.akdubey.ledger.ledger.LedgerTransaction;
import dev.akdubey.ledger.ledger.PostingLine;
import dev.akdubey.ledger.ledger.TransactionType;
import dev.akdubey.ledger.metrics.LedgerMetrics;
import dev.akdubey.ledger.outbox.Outbox;
import dev.akdubey.ledger.security.Actor;
import dev.akdubey.ledger.store.IdGenerator;
import dev.akdubey.ledger.store.LedgerStore;
import dev.akdubey.ledger.store.Transactor;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Merchants and the payment state machine. Every transition runs in one database transaction that
 * <ol>
 *   <li>locks the payment row ({@code SELECT ... FOR UPDATE}) and checks the move against
 *       {@link PaymentTransitions},</li>
 *   <li>posts the ledger transaction for it (balanced, cached balances updated),</li>
 *   <li>writes the payment one version later, a {@code payment_events} row and an outbox row for
 *       {@code <prefix>.payment-events.v1} keyed by the payment id.</li>
 * </ol>
 * The event row names who took the step ({@link Actor}); the message for Kafka does not.
 * Ledger effects (A = authorized amount, C = captured amount, F = fee):
 * <pre>
 * authorize   DR auth:receivable A        CR auth:holds A
 * void        DR auth:holds A             CR auth:receivable A
 * capture     DR auth:holds A             CR auth:receivable A      (release the whole hold)
 *             DR cash:clearing C          CR merchant:&lt;id&gt; C - F, CR revenue:fees F
 * refund(R)   DR merchant:&lt;id&gt; R         CR cash:clearing R        (fees are not returned)
 * settle(S)   DR bank:settlement S        CR cash:clearing S
 * </pre>
 * The payout of a refund at the bank is not modelled, so once the payment has settled {@code cash:clearing} keeps a
 * credit of R.
 *
 * @author Animesh Kumar Dubey
 */
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);
    private static final int MAX_MERCHANT_ID_LENGTH = 63;
    private static final Pattern MERCHANT_ID = Pattern.compile("^[a-z0-9][a-z0-9-]{0,62}$");
    /** Upper bound on any single amount: 10^12 minor units, far below Long overflow in any sum. */
    public static final long MAX_AMOUNT = 1_000_000_000_000L;

    private final LedgerStore store;
    private final LedgerService ledger;
    private final Transactor tx;
    private final IdGenerator ids;
    private final Clock clock;
    private final PaymentProcessor processor;
    private final EventCodec codec;
    private final String topic;
    private final LedgerMetrics metrics;

    public PaymentService(LedgerStore store, LedgerService ledger, Transactor tx, IdGenerator ids, Clock clock,
                          PaymentProcessor processor, EventCodec codec, String topic, LedgerMetrics metrics) {
        this.store = store;
        this.ledger = ledger;
        this.tx = tx;
        this.ids = ids;
        this.clock = clock;
        this.processor = processor;
        this.codec = codec;
        this.topic = topic;
        this.metrics = metrics;
    }

    /** Input of POST /v1/payments. */
    public record CreatePayment(String merchantId, Long amount, String currency, String customerRef,
                                String description, boolean capture) {
    }

    // --- merchants ---

    /** Creates a merchant and its payable account (LIABILITY {@code merchant:<id>}) in every currency. */
    public Merchant createMerchant(String id, String name, Integer feeBps, Long feeFixed) {
        if (id == null || !MERCHANT_ID.matcher(id).matches()) {
            throw LedgerException.validation("id must match " + MERCHANT_ID.pattern());
        }
        if (name == null || name.isBlank() || name.length() > 200) {
            throw LedgerException.validation("name must be 1 to 200 characters");
        }
        LedgerException.requireStorable(name, "name");
        int bps = feeBps == null ? Fees.DEFAULT_FEE_BPS : feeBps;
        long fixed = feeFixed == null ? Fees.DEFAULT_FEE_FIXED : feeFixed;
        if (bps < 0 || bps > 10_000) {
            throw LedgerException.validation("fee_bps must be between 0 and 10000");
        }
        if (fixed < 0 || fixed > MAX_AMOUNT) {
            throw LedgerException.validation("fee_fixed must be between 0 and " + MAX_AMOUNT);
        }
        Merchant merchant = new Merchant(id, name.strip(), bps, fixed, clock.instant());
        try {
            tx.run(() -> {
                store.insertMerchant(merchant);
                for (CurrencyCode c : CurrencyCode.values()) {
                    ledger.ensureAccount(AccountIds.merchantCode(id), AccountType.LIABILITY, c);
                }
            });
        } catch (LedgerStore.DuplicateException e) {
            throw new LedgerException(ErrorCode.MERCHANT_EXISTS, "merchant " + id + " exists",
                    Map.of("merchant_id", id));
        }
        log.info("Merchant created: {} fee_bps={} fee_fixed={}", id, bps, fixed);
        return merchant;
    }

    public Merchant merchant(String id) {
        return store.findMerchant(id).orElseThrow(() -> LedgerException.notFound("merchant", id));
    }

    public List<Merchant> merchants() {
        return store.listMerchants();
    }

    // --- payments ---

    /** Refuses a {@code merchant_id} no merchant can have; the API also calls it before the id becomes a key scope. */
    public static void requireMerchantId(String merchantId) {
        if (merchantId == null || merchantId.isBlank()) {
            throw LedgerException.validation("merchant_id is required");
        }
        if (merchantId.length() > MAX_MERCHANT_ID_LENGTH) {
            throw LedgerException.validation("merchant_id must be at most " + MAX_MERCHANT_ID_LENGTH + " characters");
        }
        if (!MERCHANT_ID.matcher(merchantId).matches()) {
            throw unknownMerchant(merchantId);
        }
    }

    public static LedgerException unknownMerchant(String merchantId) {
        return new LedgerException(ErrorCode.UNKNOWN_MERCHANT, "merchant " + merchantId + " does not exist",
                Map.of("merchant_id", merchantId));
    }

    /** CREATED, then authorized in the same call (and captured too with {@code capture: true}). */
    public Payment create(CreatePayment cmd, Actor by) {
        requireMerchantId(cmd.merchantId());
        long amount = requireAmount(cmd.amount(), "amount");
        CurrencyCode currency = CurrencyCode.parse(cmd.currency());
        if (cmd.customerRef() != null && cmd.customerRef().length() > 128) {
            throw LedgerException.validation("customer_ref must be at most 128 characters");
        }
        if (cmd.description() != null && cmd.description().length() > 500) {
            throw LedgerException.validation("description must be at most 500 characters");
        }
        LedgerException.requireStorable(cmd.customerRef(), "customer_ref");
        LedgerException.requireStorable(cmd.description(), "description");
        return tx.inTransaction(() -> {
            Merchant merchant = store.findMerchant(cmd.merchantId())
                    .orElseThrow(() -> unknownMerchant(cmd.merchantId()));
            Instant now = clock.instant();
            Payment created = new Payment(ids.paymentId(), merchant.id(), amount, currency, PaymentState.CREATED, 0, 0,
                    0, 0, 0, null, cmd.customerRef(), cmd.description(), null, 0, now, now);
            store.insertPayment(created);
            PaymentEvent creation = event(created, null, 0, null, null, by);
            store.insertPaymentEvent(creation);
            store.append(List.of(message(created, creation, 0)));
            Payment current = switch (processor.authorize(created)) {
                case PaymentProcessor.Approved approved -> {
                    if (cmd.capture()) {
                        // Two postings follow. Take the rows of both now, in one id order, as a lone capture does.
                        ledger.lockBalances(captureAccounts(created));
                    }
                    yield authorize(created, approved.processorRef(), by);
                }
                case PaymentProcessor.Declined declined -> fail(created, declined.reason(), by);
            };
            if (cmd.capture() && current.state() == PaymentState.AUTHORIZED) {
                current = doCapture(current, current.authorizedAmount(), by);
            }
            log.info("Payment {} for merchant {}: {} {} -> {}", current.id(), merchant.id(), amount, currency,
                    current.state());
            return current;
        });
    }

    private Payment authorize(Payment p, String processorRef, Actor by) {
        PaymentTransitions.require(p.id(), p.state(), PaymentState.AUTHORIZED);
        String ltx = ledger.post(TransactionType.AUTHORIZATION, p.id(), "authorization hold for " + p.id(), List.of(
                PostingLine.debit(AccountIds.of(AccountIds.AUTH_RECEIVABLE, p.currency()), p.amount()),
                PostingLine.credit(AccountIds.of(AccountIds.AUTH_HOLDS, p.currency()), p.amount())));
        return move(p.withAuthorization(p.amount(), processorRef), PaymentState.AUTHORIZED, p.amount(), ltx, null, 0,
                by);
    }

    private Payment fail(Payment p, String reason, Actor by) {
        PaymentTransitions.require(p.id(), p.state(), PaymentState.FAILED);
        String ltx = null;
        if (p.authorizedAmount() > 0) {
            ltx = releaseHold(p, TransactionType.FAILURE);
        }
        return move(p.withFailure(reason), PaymentState.FAILED, p.authorizedAmount(), ltx, reason, 0, by);
    }

    /** Captures {@code amount} (default: the whole authorization). Single capture: the rest of the hold is released. */
    public Payment capture(String paymentId, Long amount, Actor by) {
        return tx.inTransaction(() -> {
            Payment p = lock(paymentId);
            requireTransition(p, PaymentState.CAPTURED);
            long captureAmount = amount == null ? p.authorizedAmount() : requireAmount(amount, "amount");
            if (captureAmount > p.authorizedAmount()) {
                throw new LedgerException(ErrorCode.AMOUNT_EXCEEDS_AUTHORIZED, "capture of " + captureAmount
                        + " exceeds the authorized " + p.authorizedAmount(),
                        Map.of("authorized_amount", p.authorizedAmount(), "requested_amount", captureAmount));
            }
            return doCapture(p, captureAmount, by);
        });
    }

    /** Every account a capture can post to; an authorization uses a subset of them. */
    private static List<String> captureAccounts(Payment p) {
        return Stream.of(AccountIds.AUTH_HOLDS, AccountIds.AUTH_RECEIVABLE, AccountIds.CASH_CLEARING,
                AccountIds.merchantCode(p.merchantId()), AccountIds.REVENUE_FEES)
                .map(code -> AccountIds.of(code, p.currency())).toList();
    }

    private Payment doCapture(Payment p, long amount, Actor by) {
        requireTransition(p, PaymentState.CAPTURED);
        Merchant merchant = merchant(p.merchantId());
        long fee = Fees.fee(amount, merchant.feeBps(), merchant.feeFixed());
        String merchantAccount = ledger.ensureAccount(AccountIds.merchantCode(merchant.id()), AccountType.LIABILITY,
                p.currency()).id();
        List<PostingLine> lines = new ArrayList<>();
        lines.add(PostingLine.debit(AccountIds.of(AccountIds.AUTH_HOLDS, p.currency()), p.authorizedAmount()));
        lines.add(PostingLine.credit(AccountIds.of(AccountIds.AUTH_RECEIVABLE, p.currency()), p.authorizedAmount()));
        lines.add(PostingLine.debit(AccountIds.of(AccountIds.CASH_CLEARING, p.currency()), amount));
        if (amount - fee > 0) {
            lines.add(PostingLine.credit(merchantAccount, amount - fee));
        }
        if (fee > 0) {
            lines.add(PostingLine.credit(AccountIds.of(AccountIds.REVENUE_FEES, p.currency()), fee));
        }
        String ltx = ledger.post(TransactionType.CAPTURE, p.id(), "capture of " + p.id(), lines);
        return move(p.withCapture(amount, fee), PaymentState.CAPTURED, amount, ltx, null, fee, by);
    }

    /** Voids a payment before capture and releases its hold. */
    public Payment voidPayment(String paymentId, Actor by) {
        return tx.inTransaction(() -> {
            Payment p = lock(paymentId);
            requireTransition(p, PaymentState.VOIDED);
            String ltx = p.authorizedAmount() > 0 ? releaseHold(p, TransactionType.VOID) : null;
            return move(p, PaymentState.VOIDED, p.authorizedAmount(), ltx, "voided", 0, by);
        });
    }

    private String releaseHold(Payment p, TransactionType type) {
        return ledger.post(type, p.id(), "release of the hold on " + p.id(), List.of(
                PostingLine.debit(AccountIds.of(AccountIds.AUTH_HOLDS, p.currency()), p.authorizedAmount()),
                PostingLine.credit(AccountIds.of(AccountIds.AUTH_RECEIVABLE, p.currency()), p.authorizedAmount())));
    }

    /** Refunds part or all of what is still refundable. Fees are not returned to the merchant. */
    public Payment refund(String paymentId, Long amount, String reason, Actor by) {
        long refund = requireAmount(amount, "amount");
        if (reason != null && reason.length() > 200) {
            throw LedgerException.validation("reason must be at most 200 characters");
        }
        LedgerException.requireStorable(reason, "reason");
        return tx.inTransaction(() -> {
            Payment p = lock(paymentId);
            if (p.capturedAmount() == 0 || PaymentTransitions.isTerminal(p.state())) {
                // Covers CREATED, AUTHORIZED, VOIDED, FAILED and REFUNDED with one 409 naming both states.
                requireTransition(p, PaymentState.REFUNDED);
            }
            if (refund > p.refundable()) {
                throw new LedgerException(ErrorCode.REFUND_EXCEEDS_CAPTURED, "refund of " + refund
                        + " exceeds the refundable " + p.refundable(),
                        Map.of("refundable_amount", p.refundable(), "requested_amount", refund));
            }
            long refundedAfter = p.refundedAmount() + refund;
            PaymentState to = refundedAfter == p.capturedAmount() ? PaymentState.REFUNDED
                    : PaymentState.PARTIALLY_REFUNDED;
            requireTransition(p, to);
            String merchantAccount = AccountIds.of(AccountIds.merchantCode(p.merchantId()), p.currency());
            String ltx = ledger.post(TransactionType.REFUND, p.id(), "refund of " + p.id(), List.of(
                    PostingLine.debit(merchantAccount, refund),
                    PostingLine.credit(AccountIds.of(AccountIds.CASH_CLEARING, p.currency()), refund)));
            return move(p.withRefunded(refundedAfter), to, refund, ltx, reason, 0, by);
        });
    }

    /** A captured payment, already locked, and the amount the processor settled for it. */
    public record Settlement(Payment locked, long amount) {
    }

    /**
     * Settles captured payments from a reconciliation run: CAPTURED to SETTLED, DR bank:settlement, CR
     * cash:clearing for each. Runs inside the reconciliation's transaction and writes everything except the cached
     * balances; the caller finishes with {@link #applySettlements}, as late as it can, because every capture and
     * refund of the same currency waits for those rows.
     *
     * @return the settlement ledger transactions, in the order of {@code settlements}
     */
    public List<LedgerTransaction> settle(List<Settlement> settlements, String reconciliationId, Actor by) {
        settlements.forEach(s -> requireTransition(s.locked(), PaymentState.SETTLED));
        List<LedgerTransaction> written = ledger.writeJournal(settlements.stream()
                .map(s -> new LedgerService.JournalEntry(TransactionType.SETTLEMENT, s.locked().id(),
                        "settlement of " + s.locked().id() + " (" + reconciliationId + ")", List.of(
                                PostingLine.debit(AccountIds.of(AccountIds.BANK_SETTLEMENT, s.locked().currency()),
                                        s.amount()),
                                PostingLine.credit(AccountIds.of(AccountIds.CASH_CLEARING, s.locked().currency()),
                                        s.amount())))).toList());
        List<Move> moves = new ArrayList<>(settlements.size());
        for (int i = 0; i < settlements.size(); i++) {
            Settlement s = settlements.get(i);
            moves.add(new Move(s.locked().withSettled(s.amount()), PaymentState.SETTLED, s.amount(),
                    written.get(i).id(), reconciliationId, 0));
        }
        move(moves, by);
        return written;
    }

    /** Adds the settlements' postings to the shared balance rows. */
    public void applySettlements(List<LedgerTransaction> written) {
        ledger.applyToBalances(written);
    }

    public PaymentDetails details(String paymentId) {
        Payment p = payment(paymentId);
        return new PaymentDetails(p, store.paymentEvents(paymentId), store.transactionIdsForPayment(paymentId));
    }

    public Payment payment(String paymentId) {
        return store.findPayment(paymentId).orElseThrow(() -> LedgerException.notFound("payment", paymentId));
    }

    public List<Payment> list(String state, String merchantId, Integer limit) {
        PaymentState s = null;
        if (state != null && !state.isBlank()) {
            try {
                s = PaymentState.valueOf(state.strip().toUpperCase(java.util.Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw LedgerException.validation("state must be one of " + java.util.Arrays.toString(
                        PaymentState.values()));
            }
        }
        LedgerException.requireStorable(merchantId, "merchant_id");
        int n = limit == null ? 100 : Math.max(1, Math.min(limit, 1000));
        return store.listPayments(s, merchantId == null || merchantId.isBlank() ? null : merchantId, n);
    }

    public Map<PaymentState, Long> countsByState() {
        return store.paymentCountsByState();
    }

    // --- helpers ---

    private Payment lock(String paymentId) {
        return store.lockPayment(paymentId).orElseThrow(() -> LedgerException.notFound("payment", paymentId));
    }

    private void requireTransition(Payment p, PaymentState to) {
        if (!PaymentTransitions.isAllowed(p.state(), to)) {
            metrics.illegalTransition();
            log.info("Illegal transition refused: payment {} {} -> {}", p.id(), p.state(), to);
        }
        PaymentTransitions.require(p.id(), p.state(), to);
    }

    private static long requireAmount(Long amount, String field) {
        if (amount == null) {
            throw LedgerException.validation(field + " is required (integer minor units)");
        }
        if (amount <= 0 || amount > MAX_AMOUNT) {
            throw LedgerException.validation(field + " must be between 1 and " + MAX_AMOUNT + " minor units");
        }
        return amount;
    }

    /** One state change to write: {@code before} already carries the new amounts, but still the old state. */
    private record Move(Payment before, PaymentState to, long amount, String ledgerTransactionId, String reason,
                        long fee) {
    }

    private Payment move(Payment before, PaymentState to, long amount, String ledgerTransactionId, String reason,
                         long fee, Actor by) {
        return move(List.of(new Move(before, to, amount, ledgerTransactionId, reason, fee)), by).get(0);
    }

    /** Writes the payments in their new state plus the event and outbox rows, all in the caller's transaction. */
    private List<Payment> move(List<Move> moves, Actor by) {
        List<Payment> after = moves.stream().map(m -> m.before().moved(m.to(), clock.instant())).toList();
        store.updatePayments(after);
        List<PaymentEvent> events = new ArrayList<>(moves.size());
        List<Outbox.Entry> messages = new ArrayList<>(moves.size());
        for (int i = 0; i < moves.size(); i++) {
            Move m = moves.get(i);
            Payment p = after.get(i);
            PaymentEvent event = event(p, m.before().state(), m.amount(), m.ledgerTransactionId(), m.reason(), by);
            events.add(event);
            messages.add(message(p, event, m.fee()));
            metrics.transition(m.to().name());
            log.info("Payment {} {} -> {} amount={} ltx={} by={}", p.id(), m.before().state(), m.to(), m.amount(),
                    m.ledgerTransactionId(), by.name());
        }
        store.insertPaymentEvents(events);
        store.append(messages);
        return after;
    }

    private static PaymentEvent event(Payment after, PaymentState from, long amount, String ledgerTransactionId,
                                      String reason, Actor by) {
        int seq = (int) after.version() + 1;
        return new PaymentEvent(PaymentEventMessage.eventId(after.id(), seq), after.id(), seq, from, after.state(),
                amount, ledgerTransactionId, reason, after.updatedAt(), by.id(), by.name());
    }

    private Outbox.Entry message(Payment after, PaymentEvent event, long fee) {
        PaymentEventMessage message = PaymentEventMessage.of(after, event, fee);
        return new Outbox.Entry(event.id().toString(), topic, message.eventType(), after.id(), codec.encode(message));
    }
}
