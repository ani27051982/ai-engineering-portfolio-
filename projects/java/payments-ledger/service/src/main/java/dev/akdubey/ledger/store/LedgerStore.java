package dev.akdubey.ledger.store;

import dev.akdubey.ledger.ledger.Account;
import dev.akdubey.ledger.ledger.AccountBalance;
import dev.akdubey.ledger.ledger.CurrencyCode;
import dev.akdubey.ledger.ledger.LedgerTransaction;
import dev.akdubey.ledger.ledger.Posting;
import dev.akdubey.ledger.outbox.Outbox;
import dev.akdubey.ledger.payment.Merchant;
import dev.akdubey.ledger.payment.Payment;
import dev.akdubey.ledger.payment.PaymentEvent;
import dev.akdubey.ledger.payment.PaymentState;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Persistence for the ledger, payments and reconciliations. Two implementations with the same behaviour:
 * {@link InMemoryLedgerStore} (default, no services) and {@link JdbcLedgerStore} (Postgres). Business rules live
 * in the services; the store only reads, locks and writes. Writes are expected inside {@link Transactor} calls.
 *
 * @author Animesh Kumar Dubey
 */
public interface LedgerStore extends Outbox {

    // --- accounts and balances ---

    /** Inserts the account and its zero balance row. Throws {@link DuplicateException} on (code, currency). */
    void insertAccount(Account account);

    Optional<Account> findAccount(String id);

    List<Account> listAccounts();

    Map<String, Account> findAccounts(Collection<String> ids);

    /** Locks the balance rows of {@code accountIds} in ascending id order (deadlock free) and returns them. */
    Map<String, AccountBalance> lockBalances(Collection<String> accountIds);

    /** Writes balances read by {@link #lockBalances}; each one's version must still match (optimistic check). */
    void saveBalances(Collection<AccountBalance> balances);

    Optional<AccountBalance> balance(String accountId);

    Map<String, AccountBalance> allBalances();

    // --- journal ---

    void insertTransaction(LedgerTransaction transaction);

    /** Inserts many transactions with their postings, in order; the Postgres store sends them as JDBC batches. */
    default void insertTransactions(List<LedgerTransaction> transactions) {
        transactions.forEach(this::insertTransaction);
    }

    /**
     * Runs the commit-time journal checks for everything written so far, so that a large batch does not spend that
     * time while it holds balance rows. Nothing to do in memory.
     */
    default void checkJournalNow() {
    }

    Optional<LedgerTransaction> findTransaction(String id);

    /** Newest first. */
    List<Posting> postingsForAccount(String accountId, int limit);

    /** Debit and credit totals per account summed from the postings themselves (for cache verification). */
    Map<String, long[]> postingTotalsByAccount();

    long transactionCount();

    List<String> transactionIdsForPayment(String paymentId);

    // --- merchants ---

    /** Throws {@link DuplicateException} when the id exists. */
    void insertMerchant(Merchant merchant);

    Optional<Merchant> findMerchant(String id);

    List<Merchant> listMerchants();

    // --- payments ---

    void insertPayment(Payment payment);

    Optional<Payment> findPayment(String id);

    /** Reads the payment with a row lock held until the transaction ends. */
    Optional<Payment> lockPayment(String id);

    /** Locks several payments in ascending id order. */
    List<Payment> lockPayments(Collection<String> ids);

    /** Writes a payment one version later than the stored one (optimistic check on version - 1). */
    void updatePayment(Payment payment);

    /** {@link #updatePayment} for many payments. */
    default void updatePayments(List<Payment> payments) {
        payments.forEach(this::updatePayment);
    }

    /** The payments with these ids; unknown ids are left out. */
    List<Payment> findPayments(Collection<String> ids);

    /** The payments with these processor references; unknown references are left out. */
    List<Payment> findPaymentsByProcessorRef(Collection<String> processorRefs);

    /** Newest first; {@code state} and {@code merchantId} are optional filters. */
    List<Payment> listPayments(PaymentState state, String merchantId, int limit);

    /** Every payment in {@code state}, ordered by id. */
    List<Payment> paymentsInState(PaymentState state);

    Map<PaymentState, Long> paymentCountsByState();

    void insertPaymentEvent(PaymentEvent event);

    /** {@link #insertPaymentEvent} for many events, in order. */
    default void insertPaymentEvents(List<PaymentEvent> events) {
        events.forEach(this::insertPaymentEvent);
    }

    /** Oldest first. */
    List<PaymentEvent> paymentEvents(String paymentId);

    // --- reconciliations ---

    /** A stored reconciliation run with its report as JSON, and who uploaded the file. */
    record ReconciliationRecord(String id, String fileSha256, String fileName, int rowsInFile, String reportJson,
                                java.time.Instant createdAt, String actorId, String actorName) {
    }

    /**
     * Waits until no other transaction works on the file with this hash and keeps the others out until this one
     * ends. In memory the transactor's lock already does that.
     */
    default void lockSettlementFile(String fileSha256) {
    }

    /** Inserts the run; throws {@link DuplicateException} when a run for the same file hash exists. */
    void insertReconciliation(ReconciliationRecord record);

    Optional<ReconciliationRecord> findReconciliation(String id);

    Optional<ReconciliationRecord> findReconciliationByHash(String fileSha256);

    /** Newest first. {@code reportJson} is null: a report can be megabytes, and a list never needs it. */
    List<ReconciliationRecord> listReconciliations(int limit);

    /** Thrown when a unique key already exists. */
    final class DuplicateException extends RuntimeException {
        public DuplicateException(String message) {
            super(message);
        }
    }

    /** Thrown when an optimistic version check fails: someone else wrote the row first. */
    final class ConcurrentUpdateException extends RuntimeException {
        public ConcurrentUpdateException(String message) {
            super(message);
        }
    }

    /** Helper for the stores: the system accounts of one currency. */
    static List<String[]> systemAccountCodes() {
        return List.of(new String[] {"cash:clearing", "ASSET"}, new String[] {"bank:settlement", "ASSET"},
                new String[] {"revenue:fees", "REVENUE"}, new String[] {"auth:holds", "LIABILITY"},
                new String[] {"auth:receivable", "ASSET"});
    }

    /** Every supported currency, in a stable order. */
    static List<CurrencyCode> currencies() {
        return List.of(CurrencyCode.values());
    }
}
