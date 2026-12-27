package dev.akdubey.ledger.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.support.TestLedger;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Posting, cached balances, the trial balance and all-or-nothing writes on the in-memory store.
 *
 * @author Animesh Kumar Dubey
 */
class LedgerServiceTest {

    final TestLedger t = new TestLedger();
    final String cash = AccountIds.of("cash:clearing", CurrencyCode.GBP);
    final String fees = AccountIds.of("revenue:fees", CurrencyCode.GBP);

    @Test
    void postingUpdatesBalancesAndKeepsTheTrialBalance() {
        String id = t.ledger.post(TransactionType.MANUAL, null, "test", List.of(PostingLine.debit(cash, 500),
                PostingLine.credit(fees, 500)));

        assertThat(t.ledger.transaction(id).postings()).hasSize(2);
        assertThat(t.ledger.balance(cash).debitTotal()).isEqualTo(500);
        assertThat(t.ledger.balance(fees).creditTotal()).isEqualTo(500);
        assertThat(t.ledger.balance(cash).version()).isEqualTo(1);
        assertThat(t.ledger.trialBalance().balanced()).isTrue();
        assertThat(t.ledger.verifyBalances()).isEmpty();
        assertThat(t.ledger.postings(cash, 10)).singleElement().extracting(Posting::amount).isEqualTo(500L);
    }

    @Test
    void anInvalidEntryWritesNothing() {
        assertThatThrownBy(() -> t.ledger.post(TransactionType.MANUAL, null, "bad",
                List.of(PostingLine.debit(cash, 500), PostingLine.credit(fees, 499))))
                .isInstanceOf(LedgerException.class);
        assertThat(t.ledger.transactionCount()).isZero();
        assertThat(t.ledger.balance(cash).debitTotal()).isZero();
    }

    @Test
    void aFailureLaterInTheUnitOfWorkRollsBackEarlierPostings() {
        assertThatThrownBy(() -> t.tx.run(() -> {
            t.ledger.post(TransactionType.MANUAL, null, "first", List.of(PostingLine.debit(cash, 7),
                    PostingLine.credit(fees, 7)));
            throw new IllegalStateException("boom");
        })).hasMessage("boom");
        assertThat(t.ledger.transactionCount()).isZero();
        assertThat(t.ledger.balance(cash).debitTotal()).isZero();
        assertThat(t.ledger.verifyBalances()).isEmpty();
    }

    @Test
    void createsAccountsOnceAndAnswers404ForUnknownOnes() {
        Account a = t.ledger.createAccount("expense:chargebacks", AccountType.EXPENSE, CurrencyCode.INR);
        assertThat(t.ledger.account(a.id()).code()).isEqualTo("expense:chargebacks");
        assertThatThrownBy(() -> t.ledger.createAccount("expense:chargebacks", AccountType.EXPENSE,
                CurrencyCode.INR)).extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.ACCOUNT_EXISTS);
        assertThatThrownBy(() -> t.ledger.account("acc_missing")).extracting(e -> ((LedgerException) e).code())
                .isEqualTo(ErrorCode.NOT_FOUND);
    }

    @Test
    void trialBalanceListsEveryCurrencyAndSystemAccount() {
        TrialBalance tb = t.ledger.trialBalance();
        assertThat(tb.currencies()).extracting(TrialBalance.CurrencyTotals::currency)
                .containsExactly(CurrencyCode.values());
        assertThat(tb.currencies().get(0).accounts()).extracting(TrialBalance.AccountLine::code)
                .contains("cash:clearing", "bank:settlement", "revenue:fees", "auth:holds", "auth:receivable");
    }

    @Test
    void aMerchantAccountOfAnotherTypeIsRefused() {
        // Only a row written around the API can be there: createAccount refuses these codes.
        assertThatThrownBy(() -> t.ledger.createAccount("merchant:new-shop", AccountType.ASSET, CurrencyCode.USD))
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.VALIDATION_FAILED);
        t.store.insertAccount(new Account(AccountIds.of("merchant:new-shop", CurrencyCode.USD), "merchant:new-shop",
                AccountType.ASSET, CurrencyCode.USD, false, t.clock.instant()));
        assertThatThrownBy(() -> t.payments.createMerchant("new-shop", "New Shop", null, null))
                .hasMessageContaining("exists as ASSET, expected LIABILITY")
                .extracting(e -> ((LedgerException) e).code()).isEqualTo(ErrorCode.ACCOUNT_EXISTS);
        assertThat(t.payments.merchants()).isEmpty();
    }
}
