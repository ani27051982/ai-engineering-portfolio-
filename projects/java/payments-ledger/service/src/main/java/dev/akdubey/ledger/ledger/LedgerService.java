package dev.akdubey.ledger.ledger;

import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.metrics.LedgerMetrics;
import dev.akdubey.ledger.store.IdGenerator;
import dev.akdubey.ledger.store.LedgerStore;
import dev.akdubey.ledger.store.Transactor;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The double-entry journal: creates accounts, posts balanced transactions and answers balance questions. Posting
 * validates the entry, locks the balance rows of every touched account in id order, writes the transaction and
 * its postings and updates the cached balances, all in the caller's transaction. A caller that posts more than once
 * in one database transaction must lock every balance row it will touch before the first post
 * ({@link #lockBalances}), or write the whole batch first and the balances last ({@link #writeJournal}, then
 * {@link #applyToBalances}); otherwise the id order holds per posting only and two callers can deadlock.
 *
 * @author Animesh Kumar Dubey
 */
public class LedgerService {

    private static final Logger log = LoggerFactory.getLogger(LedgerService.class);

    private final LedgerStore store;
    private final Transactor tx;
    private final IdGenerator ids;
    private final Clock clock;
    private final LedgerMetrics metrics;

    public LedgerService(LedgerStore store, Transactor tx, IdGenerator ids, Clock clock, LedgerMetrics metrics) {
        this.store = store;
        this.tx = tx;
        this.ids = ids;
        this.clock = clock;
        this.metrics = metrics;
    }

    /** Creates a non-system account; 409 {@code account_exists} when (code, currency) is taken. */
    public Account createAccount(String code, AccountType type, CurrencyCode currency) {
        if (code == null || code.isBlank() || code.length() > 128) {
            throw LedgerException.validation("code must be 1 to 128 characters");
        }
        LedgerException.requireStorable(code, "code");
        if (code.startsWith(AccountIds.MERCHANT_PREFIX)) {
            // The service creates these itself, as LIABILITY, together with the merchant.
            throw LedgerException.validation("codes starting with " + AccountIds.MERCHANT_PREFIX
                    + " are reserved for merchant accounts");
        }
        Account account = new Account(AccountIds.of(code, currency), code, type, currency, false, clock.instant());
        try {
            tx.run(() -> store.insertAccount(account));
        } catch (LedgerStore.DuplicateException e) {
            throw new LedgerException(ErrorCode.ACCOUNT_EXISTS, "account " + code + " in " + currency + " exists",
                    Map.of("account_id", account.id()));
        }
        log.info("Account created: {} {} {} ({})", code, currency, type, account.id());
        return account;
    }

    /**
     * Creates the account if it does not exist yet; used for merchant payable accounts. An account that is there
     * with another type is refused: its balance would have the wrong sign, and a type never changes.
     */
    public Account ensureAccount(String code, AccountType type, CurrencyCode currency) {
        String id = AccountIds.of(code, currency);
        Account account = store.findAccount(id).orElseGet(() -> {
            Account created = new Account(id, code, type, currency, false, clock.instant());
            store.insertAccount(created);
            return created;
        });
        if (account.type() != type) {
            throw new LedgerException(ErrorCode.ACCOUNT_EXISTS, "account " + code + " in " + currency + " exists as "
                    + account.type() + ", expected " + type, Map.of("account_id", id));
        }
        return account;
    }

    public Account account(String id) {
        return store.findAccount(id).orElseThrow(() -> LedgerException.notFound("account", id));
    }

    public List<Account> accounts() {
        return store.listAccounts();
    }

    public AccountBalance balance(String accountId) {
        account(accountId);
        return store.balance(accountId).orElse(AccountBalance.empty(accountId));
    }

    public List<Posting> postings(String accountId, int limit) {
        account(accountId);
        return store.postingsForAccount(accountId, Math.max(1, Math.min(limit, 500)));
    }

    public LedgerTransaction transaction(String id) {
        return store.findTransaction(id).orElseThrow(() -> LedgerException.notFound("ledger transaction", id));
    }

    public Optional<LedgerTransaction> findTransaction(String id) {
        return store.findTransaction(id);
    }

    /**
     * Writes one balanced ledger transaction and updates the cached balances; must run inside the caller's
     * transaction so the journal, the balances and whatever caused them commit together.
     *
     * @return the new ledger transaction id
     */
    public String post(TransactionType type, String paymentId, String description, List<PostingLine> lines) {
        return tx.inTransaction(() -> {
            Map<String, Account> accounts = store.findAccounts(lines.stream().map(PostingLine::accountId).toList());
            JournalValidator.validate(lines, accounts);
            Map<String, AccountBalance> locked = store.lockBalances(accounts.keySet());
            LedgerTransaction t = transaction(new JournalEntry(type, paymentId, description, lines), accounts);
            store.insertTransaction(t);
            store.saveBalances(applied(locked, List.of(t)));
            metrics.ledgerTransaction(type.name());
            log.debug("Ledger transaction {} {} for {}: {} postings", t.id(), type, paymentId, lines.size());
            return t.id();
        });
    }

    /** One entry of {@link #writeJournal}. */
    public record JournalEntry(TransactionType type, String paymentId, String description, List<PostingLine> lines) {
    }

    /**
     * First half of a batch: writes many balanced ledger transactions without touching a balance row, so shared
     * accounts such as {@code cash:clearing} stay free while it runs. The caller must finish with
     * {@link #applyToBalances} in the same database transaction.
     */
    public List<LedgerTransaction> writeJournal(List<JournalEntry> entries) {
        Map<String, Account> accounts = store.findAccounts(entries.stream().flatMap(e -> e.lines().stream())
                .map(PostingLine::accountId).distinct().toList());
        List<LedgerTransaction> written = new ArrayList<>(entries.size());
        for (JournalEntry e : entries) {
            JournalValidator.validate(e.lines(), accounts);
            written.add(transaction(e, accounts));
        }
        store.insertTransactions(written);
        entries.forEach(e -> metrics.ledgerTransaction(e.type().name()));
        return written;
    }

    /**
     * Second half: locks the balance rows of every account in {@code written} in id order and adds all postings to
     * them. The commit-time checks of the journal rows run first, before any row is locked.
     */
    public void applyToBalances(List<LedgerTransaction> written) {
        if (written.isEmpty()) {
            return;
        }
        store.checkJournalNow();
        store.saveBalances(applied(store.lockBalances(written.stream().flatMap(t -> t.postings().stream())
                .map(Posting::accountId).distinct().toList()), written));
    }

    /** Locks these balance rows in id order, ahead of several {@link #post} calls in one database transaction. */
    public void lockBalances(List<String> accountIds) {
        store.lockBalances(accountIds);
    }

    private LedgerTransaction transaction(JournalEntry e, Map<String, Account> accounts) {
        Instant now = clock.instant();
        String id = ids.transactionId();
        return new LedgerTransaction(id, e.type(), e.paymentId(), e.description(), now, e.lines().stream()
                .map(line -> new Posting(0, id, line.accountId(), accounts.get(line.accountId()).currency(),
                        line.direction(), line.amount(), now)).toList());
    }

    private static Collection<AccountBalance> applied(Map<String, AccountBalance> balances,
                                                      List<LedgerTransaction> transactions) {
        Map<String, AccountBalance> updated = new HashMap<>(balances);
        for (LedgerTransaction t : transactions) {
            for (Posting p : t.postings()) {
                updated.compute(p.accountId(), (k, b) -> (b == null ? AccountBalance.empty(k) : b)
                        .apply(p.direction(), p.amount()));
            }
        }
        return updated.values();
    }

    /** Trial balance from the cached balances: per currency, total debits and credits must be equal. */
    public TrialBalance trialBalance() {
        Map<String, AccountBalance> balances = store.allBalances();
        Map<CurrencyCode, List<TrialBalance.AccountLine>> lines = new EnumMap<>(CurrencyCode.class);
        Map<CurrencyCode, long[]> totals = new EnumMap<>(CurrencyCode.class);
        for (Account a : store.listAccounts()) {
            AccountBalance b = balances.getOrDefault(a.id(), AccountBalance.empty(a.id()));
            lines.computeIfAbsent(a.currency(), c -> new ArrayList<>()).add(new TrialBalance.AccountLine(a.id(),
                    a.code(), a.type(), b.debitTotal(), b.creditTotal(), a.type().balance(b.debitTotal(),
                    b.creditTotal())));
            long[] t = totals.computeIfAbsent(a.currency(), c -> new long[2]);
            t[0] += b.debitTotal();
            t[1] += b.creditTotal();
        }
        List<TrialBalance.CurrencyTotals> currencies = new ArrayList<>();
        boolean all = true;
        for (CurrencyCode c : CurrencyCode.values()) {
            long[] t = totals.getOrDefault(c, new long[2]);
            boolean balanced = t[0] == t[1];
            all &= balanced;
            currencies.add(new TrialBalance.CurrencyTotals(c, t[0], t[1], balanced, lines.getOrDefault(c, List.of())));
        }
        if (!all) {
            log.error("Trial balance does not balance: {}", currencies);
        }
        return new TrialBalance(all, clock.instant(), currencies);
    }

    /**
     * Compares every cached balance with the sum of its postings. Returns the accounts that differ (empty when the
     * cache is correct).
     */
    public List<String> verifyBalances() {
        Map<String, long[]> fromPostings = store.postingTotalsByAccount();
        List<String> mismatched = new ArrayList<>();
        store.allBalances().forEach((id, b) -> {
            long[] t = fromPostings.getOrDefault(id, new long[2]);
            if (t[0] != b.debitTotal() || t[1] != b.creditTotal()) {
                mismatched.add(id);
            }
        });
        return mismatched;
    }

    public long transactionCount() {
        return store.transactionCount();
    }
}
