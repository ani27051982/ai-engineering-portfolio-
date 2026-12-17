package dev.akdubey.ledger.api;

import dev.akdubey.ledger.idempotency.IdempotencyService;
import dev.akdubey.ledger.idempotency.IdempotencyService.Result;
import dev.akdubey.ledger.payment.PaymentService;
import dev.akdubey.ledger.statements.MerchantStatement;
import dev.akdubey.ledger.statements.StatementProjection;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Merchants with their pricing, and the daily statements the merchant-statements consumer builds from events.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
@RequestMapping(path = "/v1/merchants", produces = MediaType.APPLICATION_JSON_VALUE)
public class MerchantController {

    /** POST /v1/merchants body; fees default to 290 bps + 30 minor units. */
    public record CreateRequest(String id, String name, Integer feeBps, Long feeFixed) {
    }

    private final PaymentService payments;
    private final StatementProjection statements;
    private final Idempotent idem;

    public MerchantController(PaymentService payments, StatementProjection statements, Idempotent idem) {
        this.payments = payments;
        this.statements = statements;
        this.idem = idem;
    }

    @PostMapping
    public ResponseEntity<String> create(@RequestHeader(value = Idempotent.KEY_HEADER, required = false) String key,
                                         @RequestBody(required = false) String body, HttpServletRequest request) {
        IdempotencyService.requireKey(key);
        CreateRequest req = idem.parse(body, CreateRequest.class);
        return idem.json(Idempotent.PLATFORM_SCOPE, key, request, body, () -> new Result(201,
                Views.merchant(payments.createMerchant(req.id(), req.name(), req.feeBps(), req.feeFixed()))));
    }

    @GetMapping
    public Views.ListView<Views.MerchantView> list() {
        return Views.ListView.of(payments.merchants().stream().map(Views::merchant).toList());
    }

    @GetMapping("/{id}")
    public Views.MerchantView get(@PathVariable String id) {
        return Views.merchant(payments.merchant(id));
    }

    @GetMapping("/{id}/statements")
    public Views.ListView<MerchantStatement> statements(@PathVariable String id) {
        payments.merchant(id);
        return Views.ListView.of(statements.statements(id));
    }
}
