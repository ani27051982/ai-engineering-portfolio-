package dev.akdubey.ledger.regression;

import dev.akdubey.ledger.payment.Payment;
import dev.akdubey.ledger.security.Actor;
import dev.akdubey.ledger.support.MutableClock;
import dev.akdubey.ledger.support.TestLedger;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Function;

/**
 * The fixed scenario behind the committed sample settlement files in data/ and the regression goldens: three
 * fictional merchants, eleven payments in all four currencies, a refund, and two settlement files that between
 * them produce every reconciliation outcome. Seeded ids and a fixed clock make it identical on every run.
 *
 * @author Animesh Kumar Dubey
 */
public final class RegressionScenario {

    public static final String HEADER = "processor_ref,payment_id,amount,currency,status,settled_at\n";

    public final TestLedger t;
    public final Map<String, Payment> p = new LinkedHashMap<>();

    public RegressionScenario() {
        this(TestLedger::inMemory);
    }

    /** The same scenario on another backend (the Postgres integration test passes one). */
    public RegressionScenario(Function<MutableClock, TestLedger.Backend> backend) {
        t = new TestLedger(42L, backend);
        t.payments.createMerchant("blue-heron-books", "Blue Heron Books", 290, 30L);
        t.payments.createMerchant("cobalt-cycles", "Cobalt Cycles", 250, 25L);
        t.payments.createMerchant("juniper-tea", "Juniper Tea House", 199, 0L);
        p.put("settled-early", capture("blue-heron-books", 5_000, "GBP"));
        p.put("matched-usd", capture("blue-heron-books", 12_000, "USD"));
        p.put("matched-eur", capture("cobalt-cycles", 4_999, "EUR"));
        p.put("amount-mismatch", capture("cobalt-cycles", 2_500, "EUR"));
        p.put("currency-mismatch", capture("juniper-tea", 7_300, "GBP"));
        p.put("missing-in-file", capture("juniper-tea", 150_000, "INR"));
        p.put("by-processor-ref", capture("blue-heron-books", 800, "USD"));
        p.put("duplicated", capture("cobalt-cycles", 2_000, "USD"));
        p.put("authorized-only", t.payments.create(t.payment("juniper-tea", 1_000, "USD", "c-auth", false), Actor.LOCAL));
        Payment refunded = capture("blue-heron-books", 3_300, "EUR");
        p.put("partially-refunded", t.payments.refund(refunded.id(), 300L, "one item returned", Actor.LOCAL));
        p.put("declined", t.payments.create(t.payment("cobalt-cycles", 900, "INR", "decline-test", false), Actor.LOCAL));
        t.clock.advance(Duration.ofHours(20));
    }

    private Payment capture(String merchant, long amount, String currency) {
        t.clock.advance(Duration.ofMinutes(7));
        return t.payments.create(t.payment(merchant, amount, currency, "c-" + amount, true), Actor.LOCAL);
    }

    static String row(Payment p, long amount, String currency, String day) {
        return p.processorRef() + "," + p.id() + "," + amount + "," + currency + ",SETTLED," + day + "T06:00:00Z\n";
    }

    /** Day one: settles one payment, so day two can report it as already settled. */
    public String day1() {
        return HEADER + row(p.get("settled-early"), 5_000, "GBP", "2026-12-01");
    }

    /** Day two: every outcome at least once. */
    public String day2() {
        Payment byRef = p.get("by-processor-ref");
        return HEADER
                + row(p.get("matched-usd"), 12_000, "USD", "2026-12-02")
                + row(p.get("matched-eur"), 4_999, "EUR", "2026-12-02")
                + row(p.get("amount-mismatch"), 2_400, "EUR", "2026-12-02")
                + row(p.get("currency-mismatch"), 7_300, "EUR", "2026-12-02")
                + byRef.processorRef() + ",,800,USD,SETTLED,2026-12-02T06:00:00Z\n"
                + row(p.get("duplicated"), 2_000, "USD", "2026-12-02")
                + row(p.get("duplicated"), 2_000, "USD", "2026-12-02")
                + row(p.get("authorized-only"), 1_000, "USD", "2026-12-02")
                + "psp_0000000000000000,pay_000000000000000000000000,4100,USD,SETTLED,2026-12-02T06:00:00Z\n"
                + row(p.get("settled-early"), 5_000, "GBP", "2026-12-02");
    }
}
