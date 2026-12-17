package dev.akdubey.ledger.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.ledger.error.LedgerException;
import org.junit.jupiter.api.Test;

/**
 * Account ids, normal balance sides and currency parsing.
 *
 * @author Animesh Kumar Dubey
 */
class AccountModelTest {

    @Test
    void idsAreDerivedFromCodeAndCurrency() {
        // Pinned: the V2 migration computes the same value in SQL (checked against Postgres in PostgresLedgerIT).
        assertThat(AccountIds.of("cash:clearing", CurrencyCode.USD)).isEqualTo(AccountIds.of("cash:clearing",
                CurrencyCode.USD)).startsWith("acc_").hasSize(24);
        assertThat(AccountIds.of("cash:clearing", CurrencyCode.USD))
                .isNotEqualTo(AccountIds.of("cash:clearing", CurrencyCode.EUR));
    }

    @Test
    void normalSideFollowsTheType() {
        assertThat(AccountType.ASSET.balance(100, 30)).isEqualTo(70);
        assertThat(AccountType.EXPENSE.balance(100, 30)).isEqualTo(70);
        assertThat(AccountType.LIABILITY.balance(30, 100)).isEqualTo(70);
        assertThat(AccountType.REVENUE.balance(30, 100)).isEqualTo(70);
        assertThat(AccountType.EQUITY.normalSide()).isEqualTo(Direction.CREDIT);
    }

    @Test
    void parsesSupportedCurrenciesOnly() {
        assertThat(CurrencyCode.parse(" inr ")).isEqualTo(CurrencyCode.INR);
        assertThatThrownBy(() -> CurrencyCode.parse("JPY")).isInstanceOf(LedgerException.class)
                .hasMessageContaining("USD, EUR, INR, GBP");
        assertThatThrownBy(() -> CurrencyCode.parse(null)).isInstanceOf(LedgerException.class);
    }
}
