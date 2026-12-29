package dev.akdubey.ledger.api;

import dev.akdubey.ledger.idempotency.IdempotencyService;
import dev.akdubey.ledger.idempotency.IdempotencyService.Result;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.payment.Payment;
import dev.akdubey.ledger.payment.PaymentService;
import dev.akdubey.ledger.security.Actor;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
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
 * Payments: create (authorize, optionally capture), capture, void, refund, read and list. Every POST needs an
 * {@code Idempotency-Key}; keys are scoped to the payment's merchant.
 *
 * <p>For a merchant's own system, whatever belongs to another merchant does not exist. That is checked before the key
 * is used, so a repeated key never brings back another merchant's answer.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
@RequestMapping(path = "/v1/payments", produces = MediaType.APPLICATION_JSON_VALUE)
public class PaymentController {

    /** POST /v1/payments body. */
    public record CreateRequest(String merchantId, Long amount, String currency, String customerRef,
                                String description, Boolean capture) {
    }

    /** POST /v1/payments/{id}/capture body (optional; amount defaults to the authorized amount). */
    public record CaptureRequest(Long amount) {
    }

    /** POST /v1/payments/{id}/refunds body. */
    public record RefundRequest(Long amount, String reason) {
    }

    private final PaymentService payments;
    private final Idempotent idem;

    public PaymentController(PaymentService payments, Idempotent idem) {
        this.payments = payments;
        this.idem = idem;
    }

    @PostMapping
    public ResponseEntity<String> create(@RequestHeader(value = Idempotent.KEY_HEADER, required = false) String key,
                                         @RequestBody(required = false) String body, HttpServletRequest request) {
        IdempotencyService.requireKey(key);
        CreateRequest req = idem.parse(body, CreateRequest.class);
        // Before the key is used: the id becomes the key's scope, so it must be one a merchant can have.
        PaymentService.requireMerchantId(req.merchantId());
        Actor by = Actor.current();
        if (!by.mayKnow(req.merchantId())) {
            throw PaymentService.unknownMerchant(req.merchantId());
        }
        return idem.json(req.merchantId(), key, request, body, () -> new Result(201, Views.payment(payments.create(
                new PaymentService.CreatePayment(req.merchantId(), req.amount(), req.currency(), req.customerRef(),
                        req.description(), Boolean.TRUE.equals(req.capture())), by))));
    }

    @PostMapping("/{id}/capture")
    public ResponseEntity<String> capture(@PathVariable String id,
                                          @RequestHeader(value = Idempotent.KEY_HEADER, required = false) String key,
                                          @RequestBody(required = false) String body, HttpServletRequest request) {
        IdempotencyService.requireKey(key);
        CaptureRequest req = idem.parse(body, CaptureRequest.class);
        return idem.json(scope(id), key, request, body,
                () -> new Result(200, Views.payment(payments.capture(id, req.amount(), Actor.current()))));
    }

    @PostMapping("/{id}/void")
    public ResponseEntity<String> voidPayment(@PathVariable String id,
                                              @RequestHeader(value = Idempotent.KEY_HEADER, required = false)
                                              String key,
                                              @RequestBody(required = false) String body,
                                              HttpServletRequest request) {
        IdempotencyService.requireKey(key);
        idem.parse(body, java.util.Map.class);
        return idem.json(scope(id), key, request, body,
                () -> new Result(200, Views.payment(payments.voidPayment(id, Actor.current()))));
    }

    @PostMapping("/{id}/refunds")
    public ResponseEntity<String> refund(@PathVariable String id,
                                         @RequestHeader(value = Idempotent.KEY_HEADER, required = false) String key,
                                         @RequestBody(required = false) String body, HttpServletRequest request) {
        IdempotencyService.requireKey(key);
        RefundRequest req = idem.parse(body, RefundRequest.class);
        return idem.json(scope(id), key, request, body,
                () -> new Result(201, Views.payment(payments.refund(id, req.amount(), req.reason(),
                        Actor.current()))));
    }

    @GetMapping("/{id}")
    public Views.PaymentView get(@PathVariable String id) {
        own(id);
        return Views.payment(payments.details(id), !Actor.current().isMerchantOnly());
    }

    @GetMapping
    public Views.ListView<Views.PaymentView> list(@RequestParam(required = false) String state,
                                                  @RequestParam(name = "merchant_id", required = false)
                                                  String merchantId,
                                                  @RequestParam(required = false) Integer limit) {
        Actor caller = Actor.current();
        String merchant = merchantId;
        if (caller.isMerchantOnly()) {
            if (caller.merchantId() == null || (merchantId != null && !merchantId.isBlank()
                    && !caller.mayKnow(merchantId))) {
                return Views.ListView.of(List.of());
            }
            merchant = caller.merchantId();
        }
        return Views.ListView.of(payments.list(state, merchant, limit).stream().map(Views::payment).toList());
    }

    /** Keys of follow-up calls belong to the payment's merchant; an unknown payment is a 404 before anything. */
    private String scope(String paymentId) {
        return own(paymentId).merchantId();
    }

    /** The payment, if the caller may know of it. */
    private Payment own(String paymentId) {
        Payment payment = payments.payment(paymentId);
        if (!Actor.current().mayKnow(payment.merchantId())) {
            throw LedgerException.notFound("payment", paymentId);
        }
        return payment;
    }
}
