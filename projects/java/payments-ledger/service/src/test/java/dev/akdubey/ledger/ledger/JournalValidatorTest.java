package dev.akdubey.ledger.ledger;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The code-side double-entry checks (the database re-checks the balance at commit).
 *
 * @author Animesh Kumar Dubey
 */
class JournalValidatorTest {

    static final Account CASH = new Account("a1", "cash:clearing", AccountType.ASSET, CurrencyCode.USD, true,
            Instant.EPOCH);
    static final Account FEES = new Account("a2", "revenue:fees", AccountType.REVENUE, CurrencyCode.USD, true,
            Instant.EPOCH);
    static final Account EUR = new Account("a3", "cash:clearing", AccountType.ASSET, CurrencyCode.EUR, true,
            Instant.EPOCH);
    static final Map<String, Account> ACCOUNTS = Map.of("a1", CASH, "a2", FEES, "a3", EUR);

    @Test
    void acceptsABalancedEntry() {
        assertThatCode(() -> JournalValidator.validate(List.of(PostingLine.debit("a1", 100),
                PostingLine.credit("a2", 60), PostingLine.credit("a2", 40)), ACCOUNTS)).doesNotThrowAnyException();
    }

    @Test
    void rejectsUnbalancedEntries() {
        assertThatThrownBy(() -> JournalValidator.validate(List.of(PostingLine.debit("a1", 100),
                PostingLine.credit("a2", 99)), ACCOUNTS))
                .isInstanceOf(LedgerException.class).hasMessageContaining("unbalanced in USD")
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.LEDGER_INVARIANT_VIOLATED);
    }

    @Test
    void balancesPerCurrencyNotAcrossCurrencies() {
        // 100 USD against 100 EUR is two unbalanced currencies, not one balanced entry.
        assertThatThrownBy(() -> JournalValidator.validate(List.of(PostingLine.debit("a1", 100),
                PostingLine.credit("a3", 100)), ACCOUNTS)).hasMessageContaining("unbalanced");
    }

    @Test
    void rejectsSingleLineNonPositiveAndUnknownAccounts() {
        assertThatThrownBy(() -> JournalValidator.validate(List.of(PostingLine.debit("a1", 1)), ACCOUNTS))
                .hasMessageContaining("at least 2");
        assertThatThrownBy(() -> JournalValidator.validate(List.of(PostingLine.debit("a1", 0),
                PostingLine.credit("a2", 0)), ACCOUNTS)).hasMessageContaining("positive");
        assertThatThrownBy(() -> JournalValidator.validate(List.of(PostingLine.debit("a1", 5),
                PostingLine.credit("nope", 5)), ACCOUNTS)).hasMessageContaining("unknown account nope");
    }
}
