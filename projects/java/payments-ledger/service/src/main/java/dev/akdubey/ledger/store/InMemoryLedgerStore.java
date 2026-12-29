package dev.akdubey.ledger.store;

import dev.akdubey.ledger.ledger.Account;
import dev.akdubey.ledger.ledger.AccountBalance;
import dev.akdubey.ledger.ledger.AccountIds;
import dev.akdubey.ledger.ledger.AccountType;
import dev.akdubey.ledger.ledger.CurrencyCode;
import dev.akdubey.ledger.ledger.Direction;
import dev.akdubey.ledger.ledger.LedgerTransaction;
import dev.akdubey.ledger.ledger.Posting;
import dev.akdubey.ledger.outbox.OutboxMessage;
import dev.akdubey.ledger.outbox.OutboxPublisher;
import dev.akdubey.ledger.payment.Merchant;
import dev.akdubey.ledger.payment.Payment;
import dev.akdubey.ledger.payment.PaymentEvent;
import dev.akdubey.ledger.payment.PaymentState;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The default store: plain maps guarded by the {@link InMemoryTransactor}'s lock. Every write registers its undo
 * with the transactor, so a failed unit of work leaves no trace, as a rolled back database transaction would.
 * Behaviour matches {@link JdbcLedgerStore}; the same service tests run against both.
 *
 * @author Animesh Kumar Dubey
 */
public class InMemoryLedgerStore implements LedgerStore {

    private final InMemoryTransactor tx;
    private final Clock clock;
    private final ReentrantLock lock;

    private final Map<String, Account> accounts = new LinkedHashMap<>();
    private final Map<String, AccountBalance> balances = new HashMap<>();
    private final Map<String, LedgerTransaction> transactions = new LinkedHashMap<>();
    private final List<Posting> postings = new ArrayList<>();
    private final Map<String, Merchant> merchants = new LinkedHashMap<>();
    private final Map<String, Payment> payments = new LinkedHashMap<>();
    private final Map<String, List<PaymentEvent>> events = new HashMap<>();
    private final Map<String, ReconciliationRecord> reconciliations = new LinkedHashMap<>();
    private final List<OutboxEntry> outbox = new ArrayList<>();
    private long postingSeq;
    private long outboxSeq;

    private static final class OutboxEntry {
        final OutboxMessage message;
        Instant publishedAt;

        OutboxEntry(OutboxMessage message) {
            this.message = message;
        }
    }

    public InMemoryLedgerStore(InMemoryTransactor tx, Clock clock) {
        this.tx = tx;
        this.clock = clock;
        this.lock = tx.lock();
        Instant now = clock.instant();
        for (CurrencyCode currency : CurrencyCode.values()) {
            for (String[] system : LedgerStore.systemAccountCodes()) {
                Account account = new Account(AccountIds.of(system[0], currency), system[0],
                        AccountType.valueOf(system[1]), currency, true, now);
                accounts.put(account.id(), account);
                balances.put(account.id(), AccountBalance.empty(account.id()));
            }
        }
    }

    private <T> T read(Supplier<T> s) {
        lock.lock();
        try {
            return s.get();
        } finally {
            lock.unlock();
        }
    }

    private void write(Runnable w) {
        lock.lock();
        try {
            w.run();
        } finally {
            lock.unlock();
        }
    }

    // --- accounts and balances ---

    @Override
    public void insertAccount(Account account) {
        write(() -> {
            boolean exists = accounts.values().stream()
                    .anyMatch(a -> a.code().equals(account.code()) && a.currency() == account.currency());
            if (exists || accounts.containsKey(account.id())) {
                throw new DuplicateException("account " + account.code() + " " + account.currency() + " exists");
            }
            accounts.put(account.id(), account);
            balances.put(account.id(), AccountBalance.empty(account.id()));
            tx.onRollback(() -> {
                accounts.remove(account.id());
                balances.remove(account.id());
            });
        });
    }

    @Override
    public Optional<Account> findAccount(String id) {
        return read(() -> Optional.ofNullable(accounts.get(id)));
    }

    @Override
    public List<Account> listAccounts() {
        return read(() -> accounts.values().stream()
                .sorted(Comparator.comparing(Account::currency).thenComparing(Account::code)).toList());
    }

    @Override
    public Map<String, Account> findAccounts(Collection<String> ids) {
        return read(() -> {
            Map<String, Account> found = new HashMap<>();
            ids.forEach(id -> {
                Account a = accounts.get(id);
                if (a != null) {
                    found.put(id, a);
                }
            });
            return found;
        });
    }

    @Override
    public Map<String, AccountBalance> lockBalances(Collection<String> accountIds) {
        // The global lock already serializes writers; the map is sorted only to mirror the Postgres lock order.
        return read(() -> {
            Map<String, AccountBalance> found = new TreeMap<>();
            accountIds.stream().sorted().distinct().forEach(id -> {
                AccountBalance b = balances.get(id);
                if (b != null) {
                    found.put(id, b);
                }
            });
            return found;
        });
    }

    @Override
    public void saveBalances(Collection<AccountBalance> updated) {
        write(() -> {
            for (AccountBalance b : updated) {
                AccountBalance old = balances.get(b.accountId());
                if (old == null || old.version() != b.version()) {
                    throw new ConcurrentUpdateException("balance of " + b.accountId() + " changed concurrently");
                }
            }
            for (AccountBalance b : updated) {
                AccountBalance old = balances.put(b.accountId(), b.nextVersion());
                tx.onRollback(() -> balances.put(b.accountId(), old));
            }
        });
    }

    @Override
    public Optional<AccountBalance> balance(String accountId) {
        return read(() -> Optional.ofNullable(balances.get(accountId)));
    }

    @Override
    public Map<String, AccountBalance> allBalances() {
        return read(() -> new TreeMap<>(balances));
    }

    // --- journal ---

    @Override
    public void insertTransaction(LedgerTransaction t) {
        write(() -> {
            if (transactions.containsKey(t.id())) {
                throw new DuplicateException("ledger transaction " + t.id() + " exists");
            }
            List<Posting> numbered = new ArrayList<>();
            for (Posting p : t.postings()) {
                numbered.add(new Posting(++postingSeq, t.id(), p.accountId(), p.currency(), p.direction(), p.amount(),
                        p.createdAt()));
            }
            LedgerTransaction stored = new LedgerTransaction(t.id(), t.type(), t.paymentId(), t.description(),
                    t.createdAt(), numbered);
            transactions.put(t.id(), stored);
            postings.addAll(numbered);
            int added = numbered.size();
            tx.onRollback(() -> {
                transactions.remove(t.id());
                for (int i = 0; i < added; i++) {
                    postings.remove(postings.size() - 1);
                }
                postingSeq -= added;
            });
        });
    }

    @Override
    public Optional<LedgerTransaction> findTransaction(String id) {
        return read(() -> Optional.ofNullable(transactions.get(id)));
    }

    @Override
    public List<Posting> postingsForAccount(String accountId, int limit) {
        return read(() -> {
            List<Posting> out = new ArrayList<>();
            for (int i = postings.size() - 1; i >= 0 && out.size() < limit; i--) {
                if (postings.get(i).accountId().equals(accountId)) {
                    out.add(postings.get(i));
                }
            }
            return out;
        });
    }

    @Override
    public Map<String, long[]> postingTotalsByAccount() {
        return read(() -> {
            Map<String, long[]> totals = new TreeMap<>();
            for (Posting p : postings) {
                long[] t = totals.computeIfAbsent(p.accountId(), k -> new long[2]);
                t[p.direction() == Direction.DEBIT ? 0 : 1] += p.amount();
            }
            return totals;
        });
    }

    @Override
    public long transactionCount() {
        return read(() -> (long) transactions.size());
    }

    @Override
    public List<String> transactionIdsForPayment(String paymentId) {
        return read(() -> transactions.values().stream().filter(t -> paymentId.equals(t.paymentId()))
                .map(LedgerTransaction::id).toList());
    }

    // --- merchants ---

    @Override
    public void insertMerchant(Merchant merchant) {
        write(() -> {
            if (merchants.containsKey(merchant.id())) {
                throw new DuplicateException("merchant " + merchant.id() + " exists");
            }
            merchants.put(merchant.id(), merchant);
            tx.onRollback(() -> merchants.remove(merchant.id()));
        });
    }

    @Override
    public Optional<Merchant> findMerchant(String id) {
        return read(() -> Optional.ofNullable(merchants.get(id)));
    }

    @Override
    public List<Merchant> listMerchants() {
        return read(() -> merchants.values().stream().sorted(Comparator.comparing(Merchant::id)).toList());
    }

    // --- payments ---

    @Override
    public void insertPayment(Payment payment) {
        write(() -> {
            if (payments.containsKey(payment.id())) {
                throw new DuplicateException("payment " + payment.id() + " exists");
            }
            payments.put(payment.id(), payment);
            tx.onRollback(() -> payments.remove(payment.id()));
        });
    }

    @Override
    public Optional<Payment> findPayment(String id) {
        return read(() -> Optional.ofNullable(payments.get(id)));
    }

    @Override
    public Optional<Payment> lockPayment(String id) {
        return findPayment(id);
    }

    @Override
    public List<Payment> lockPayments(Collection<String> ids) {
        return read(() -> ids.stream().sorted().distinct().map(payments::get).filter(p -> p != null).toList());
    }

    @Override
    public void updatePayment(Payment payment) {
        write(() -> {
            Payment old = payments.get(payment.id());
            if (old == null || old.version() != payment.version() - 1) {
                throw new ConcurrentUpdateException("payment " + payment.id() + " changed concurrently");
            }
            payments.put(payment.id(), payment);
            tx.onRollback(() -> payments.put(payment.id(), old));
        });
    }

    @Override
    public List<Payment> findPayments(Collection<String> ids) {
        return read(() -> ids.stream().distinct().map(payments::get).filter(p -> p != null).toList());
    }

    @Override
    public List<Payment> findPaymentsByProcessorRef(Collection<String> processorRefs) {
        Set<String> wanted = Set.copyOf(processorRefs);
        return read(() -> payments.values().stream()
                .filter(p -> p.processorRef() != null && wanted.contains(p.processorRef())).toList());
    }

    @Override
    public List<Payment> listPayments(PaymentState state, String merchantId, int limit) {
        return read(() -> {
            List<Payment> all = new ArrayList<>(payments.values());
            List<Payment> out = new ArrayList<>();
            for (int i = all.size() - 1; i >= 0 && out.size() < limit; i--) {
                Payment p = all.get(i);
                if ((state == null || p.state() == state) && (merchantId == null || merchantId.equals(p.merchantId()))) {
                    out.add(p);
                }
            }
            return out;
        });
    }

    @Override
    public List<Payment> paymentsInState(PaymentState state) {
        return read(() -> payments.values().stream().filter(p -> p.state() == state)
                .sorted(Comparator.comparing(Payment::id)).toList());
    }

    @Override
    public Map<PaymentState, Long> paymentCountsByState() {
        return read(() -> {
            Map<PaymentState, Long> counts = new EnumMap<>(PaymentState.class);
            payments.values().forEach(p -> counts.merge(p.state(), 1L, Long::sum));
            return counts;
        });
    }

    @Override
    public void insertPaymentEvent(PaymentEvent event) {
        write(() -> {
            List<PaymentEvent> list = events.computeIfAbsent(event.paymentId(), k -> new ArrayList<>());
            if (list.stream().anyMatch(e -> e.seq() == event.seq())) {
                throw new DuplicateException("event " + event.seq() + " of " + event.paymentId() + " exists");
            }
            list.add(event);
            tx.onRollback(() -> list.remove(event));
        });
    }

    @Override
    public List<PaymentEvent> paymentEvents(String paymentId) {
        return read(() -> List.copyOf(events.getOrDefault(paymentId, List.of())));
    }

    // --- reconciliations ---

    @Override
    public void insertReconciliation(ReconciliationRecord record) {
        write(() -> {
            if (reconciliations.values().stream().anyMatch(r -> r.fileSha256().equals(record.fileSha256()))) {
                throw new DuplicateException("reconciliation for file " + record.fileSha256() + " exists");
            }
            reconciliations.put(record.id(), record);
            tx.onRollback(() -> reconciliations.remove(record.id()));
        });
    }

    @Override
    public Optional<ReconciliationRecord> findReconciliation(String id) {
        return read(() -> Optional.ofNullable(reconciliations.get(id)));
    }

    @Override
    public Optional<ReconciliationRecord> findReconciliationByHash(String fileSha256) {
        return read(() -> reconciliations.values().stream().filter(r -> r.fileSha256().equals(fileSha256))
                .findFirst());
    }

    @Override
    public List<ReconciliationRecord> listReconciliations(int limit) {
        return read(() -> {
            List<ReconciliationRecord> all = new ArrayList<>(reconciliations.values());
            List<ReconciliationRecord> out = new ArrayList<>();
            for (int i = all.size() - 1; i >= 0 && out.size() < limit; i--) {
                ReconciliationRecord r = all.get(i);
                out.add(new ReconciliationRecord(r.id(), r.fileSha256(), r.fileName(), r.rowsInFile(), null,
                        r.createdAt(), r.actorId(), r.actorName()));
            }
            return out;
        });
    }

    // --- outbox ---

    @Override
    public void append(List<Entry> entries) {
        write(() -> entries.forEach(e -> {
            OutboxEntry entry = new OutboxEntry(new OutboxMessage(++outboxSeq, e.eventId(), e.topic(), e.eventType(),
                    e.key(), e.payload(), clock.instant()));
            outbox.add(entry);
            tx.onRollback(() -> {
                outbox.remove(entry);
                outboxSeq--;
            });
        }));
    }

    @Override
    public int relayBatch(int limit, Function<List<OutboxMessage>, OutboxPublisher.Result> publish) {
        // Only the batch is read under the lock; publishing happens outside it so requests are never blocked on
        // the publisher. A single relay thread per process makes that safe.
        List<OutboxEntry> batch = read(() -> outbox.stream().filter(e -> e.publishedAt == null).limit(limit).toList());
        if (batch.isEmpty()) {
            return 0;
        }
        OutboxPublisher.Result result = publish.apply(batch.stream().map(e -> e.message).toList());
        Instant now = clock.instant();
        write(() -> batch.stream().filter(e -> result.publishedIds().contains(e.message.id()))
                .forEach(e -> e.publishedAt = now));
        return result.publishedIds().size();
    }

    @Override
    public long pendingCount() {
        return read(() -> outbox.stream().filter(e -> e.publishedAt == null).count());
    }

    @Override
    public int purgePublished(Duration retention) {
        Instant cutoff = clock.instant().minus(retention);
        return read(() -> {
            int before = outbox.size();
            outbox.removeIf(e -> e.publishedAt != null && e.publishedAt.isBefore(cutoff));
            return before - outbox.size();
        });
    }

    /** All outbox messages, published or not (tests and the demo). */
    public List<OutboxMessage> outboxMessages() {
        return read(() -> outbox.stream().map(e -> e.message).toList());
    }
}
