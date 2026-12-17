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
 * its postings and updates the cached balances, all in the caller's transaction.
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

    /** Creates the account if it does not exist yet; used for merchant payable accounts. */
    public Account ensureAccount(String code, AccountType type, CurrencyCode currency) {
        String id = AccountIds.of(code, currency);
        return store.findAccount(id).orElseGet(() -> {
            Account account = new Account(id, code, type, currency, false, clock.instant());
            store.insertAccount(account);
            return account;
        });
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
            Map<String, AccountBalance> updated = new HashMap<>(locked);
            Instant now = clock.instant();
            String id = ids.transactionId();
            List<Posting> postings = new ArrayList<>(lines.size());
            for (PostingLine line : lines) {
                Account account = accounts.get(line.accountId());
                updated.compute(line.accountId(), (k, b) -> (b == null ? AccountBalance.empty(k) : b)
                        .apply(line.direction(), line.amount()));
                postings.add(new Posting(0, id, line.accountId(), account.currency(), line.direction(), line.amount(),
                        now));
            }
            store.insertTransaction(new LedgerTransaction(id, type, paymentId, description, now, postings));
            store.saveBalances(updated.values());
            metrics.ledgerTransaction(type.name());
            log.debug("Ledger transaction {} {} for {}: {} postings", id, type, paymentId, postings.size());
            return id;
        });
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
