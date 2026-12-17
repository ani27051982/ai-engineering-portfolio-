package dev.akdubey.ledger.api;

import dev.akdubey.ledger.ledger.Account;
import dev.akdubey.ledger.ledger.LedgerService;
import dev.akdubey.ledger.ledger.LedgerTransaction;
import dev.akdubey.ledger.ledger.Posting;
import dev.akdubey.ledger.ledger.TrialBalance;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * The journal: one ledger transaction with its postings, and the trial balance.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
@RequestMapping(path = "/v1/ledger", produces = MediaType.APPLICATION_JSON_VALUE)
public class LedgerController {

    private final LedgerService ledger;

    public LedgerController(LedgerService ledger) {
        this.ledger = ledger;
    }

    @GetMapping("/transactions/{id}")
    public Views.TransactionView transaction(@PathVariable String id) {
        LedgerTransaction t = ledger.transaction(id);
        Map<String, Account> accounts = t.postings().stream().map(Posting::accountId).distinct()
                .map(ledger::account).collect(Collectors.toMap(Account::id, a -> a));
        return Views.transaction(t, accounts);
    }

    /** Per currency debit and credit totals; {@code balanced} is computed, never assumed. */
    @GetMapping("/trial-balance")
    public TrialBalance trialBalance() {
        return ledger.trialBalance();
    }
}
