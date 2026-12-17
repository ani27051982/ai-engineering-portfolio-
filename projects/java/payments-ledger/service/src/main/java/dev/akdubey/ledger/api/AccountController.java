package dev.akdubey.ledger.api;

import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.idempotency.IdempotencyService;
import dev.akdubey.ledger.idempotency.IdempotencyService.Result;
import dev.akdubey.ledger.ledger.Account;
import dev.akdubey.ledger.ledger.AccountType;
import dev.akdubey.ledger.ledger.CurrencyCode;
import dev.akdubey.ledger.ledger.LedgerService;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Accounts of the chart of accounts, their cached balances and their postings.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
@RequestMapping(path = "/v1/accounts", produces = MediaType.APPLICATION_JSON_VALUE)
public class AccountController {

    /** POST /v1/accounts body. */
    public record CreateRequest(String code, String type, String currency) {
    }

    /** GET /v1/accounts/{id}/postings response. */
    public record PostingsView(String accountId, List<Views.PostingView> postings) {
    }

    private final LedgerService ledger;
    private final Idempotent idem;

    public AccountController(LedgerService ledger, Idempotent idem) {
        this.ledger = ledger;
        this.idem = idem;
    }

    @PostMapping
    public ResponseEntity<String> create(@RequestHeader(value = Idempotent.KEY_HEADER, required = false) String key,
                                         @RequestBody(required = false) String body, HttpServletRequest request) {
        IdempotencyService.requireKey(key);
        CreateRequest req = idem.parse(body, CreateRequest.class);
        return idem.json(Idempotent.PLATFORM_SCOPE, key, request, body, () -> {
            AccountType type = parseType(req.type());
            CurrencyCode currency = CurrencyCode.parse(req.currency());
            return new Result(201, Views.account(ledger.createAccount(req.code(), type, currency)));
        });
    }

    @GetMapping
    public Views.ListView<Views.AccountView> list() {
        return Views.ListView.of(ledger.accounts().stream().map(Views::account).toList());
    }

    @GetMapping("/balances")
    public Views.ListView<Views.BalanceView> balances() {
        return Views.ListView.of(ledger.accounts().stream().map(a -> Views.balance(a, ledger.balance(a.id())))
                .toList());
    }

    @GetMapping("/{id}")
    public Views.AccountView get(@PathVariable String id) {
        return Views.account(ledger.account(id));
    }

    @GetMapping("/{id}/balance")
    public Views.BalanceView balance(@PathVariable String id) {
        return Views.balance(ledger.account(id), ledger.balance(id));
    }

    @GetMapping("/{id}/postings")
    public PostingsView postings(@PathVariable String id, @RequestParam(defaultValue = "50") int limit) {
        Account account = ledger.account(id);
        return new PostingsView(id, ledger.postings(id, limit).stream()
                .map(p -> Views.posting(p, Map.of(account.id(), account))).toList());
    }

    private static AccountType parseType(String type) {
        try {
            return AccountType.valueOf(type == null ? "" : type.strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw LedgerException.validation("type must be one of " + Arrays.toString(AccountType.values()));
        }
    }
}
