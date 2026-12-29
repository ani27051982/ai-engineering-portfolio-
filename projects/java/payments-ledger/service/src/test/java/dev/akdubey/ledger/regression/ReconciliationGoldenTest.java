package dev.akdubey.ledger.regression;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.ledger.config.Json;
import dev.akdubey.ledger.ledger.TrialBalance;
import dev.akdubey.ledger.reconciliation.ReconciliationReport;
import dev.akdubey.ledger.reconciliation.ReconciliationService;
import dev.akdubey.ledger.security.Actor;
import dev.akdubey.ledger.support.Golden;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationFeature;

/**
 * Regression goldens on the committed sample data: the two settlement files in data/ are exactly what the fixed
 * scenario produces, the reconciliation reports for them, and the trial balance and statements afterwards. A
 * change in matching, fees, postings or report format fails here. Regenerate on purpose with
 * {@code mvn -B verify -Dgolden.update=true} and review the diff.
 *
 * @author Animesh Kumar Dubey
 */
public class ReconciliationGoldenTest {

    static final ObjectMapper PRETTY = Json.newMapper().rebuild().enable(SerializationFeature.INDENT_OUTPUT)
            .build();

    static String pretty(Object value) throws Exception {
        return PRETTY.writeValueAsString(value) + "\n";
    }

    @Test
    void sampleFilesReportsTrialBalanceAndStatementsMatchTheGoldens() throws Exception {
        checkReportsAndTrialBalance(new RegressionScenario());
    }

    /** Shared with the Postgres integration test, which must produce byte-identical goldens. */
    public static void checkReportsAndTrialBalance(RegressionScenario s) throws Exception {
        Path data = Golden.dataDir();
        Golden.check(data.resolve("settlement-2026-12-01.csv"), s.day1());
        Golden.check(data.resolve("settlement-2026-12-02.csv"), s.day2());

        // Reconcile the committed files (not the strings), as a user would.
        ReconciliationService.Run day1 = s.t.reconciliation.reconcile(
                Golden.read(data.resolve("settlement-2026-12-01.csv")), "settlement-2026-12-01.csv", Actor.LOCAL);
        s.t.clock.advance(Duration.ofDays(1));
        ReconciliationService.Run day2 = s.t.reconciliation.reconcile(
                Golden.read(data.resolve("settlement-2026-12-02.csv")), "settlement-2026-12-02.csv", Actor.LOCAL);

        Path golden = Golden.goldenDir();
        Golden.check(golden.resolve("reconciliation-2026-12-01.json"), pretty(day1.report()));
        Golden.check(golden.resolve("reconciliation-2026-12-02.json"), pretty(day2.report()));

        ReconciliationReport r = day2.report();
        for (String outcome : ReconciliationReport.OUTCOMES) {
            assertThat(r.summary().get(outcome)).as(outcome).isPositive();
        }

        TrialBalance tb = s.t.ledger.trialBalance();
        assertThat(tb.balanced()).isTrue();
        assertThat(s.t.ledger.verifyBalances()).isEmpty();
        // generated_at is the only volatile field; pin the rest.
        Golden.check(golden.resolve("trial-balance.json"), pretty(new TrialBalance(tb.balanced(), null,
                tb.currencies())));

        // Re-running day two changes nothing and returns the identical report.
        long tx = s.t.ledger.transactionCount();
        ReconciliationService.Run again = s.t.reconciliation.reconcile(
                Golden.read(data.resolve("settlement-2026-12-02.csv")), "renamed.csv", Actor.LOCAL);
        assertThat(again.rerun()).isTrue();
        assertThat(pretty(again.report())).isEqualTo(pretty(r));
        assertThat(s.t.ledger.transactionCount()).isEqualTo(tx);
    }

    @Test
    void merchantStatementsAfterTheScenarioMatchTheGolden() throws Exception {
        checkStatements(new RegressionScenario());
    }

    /** Shared with the Postgres integration test. */
    public static void checkStatements(RegressionScenario s) throws Exception {
        s.t.reconciliation.reconcile(s.day1().getBytes(StandardCharsets.UTF_8), "day1.csv", Actor.LOCAL);
        s.t.reconciliation.reconcile(s.day2().getBytes(StandardCharsets.UTF_8), "day2.csv", Actor.LOCAL);
        new dev.akdubey.ledger.outbox.LocalEventPublisher(s.t.codec, s.t.statements, "golden")
                .publish(s.t.outbox());
        compareStatements(s);
    }

    /** The three merchants' statements against the golden. */
    public static void compareStatements(RegressionScenario s) throws Exception {
        Map<String, Object> all = new LinkedHashMap<>();
        for (String m : new String[] {"blue-heron-books", "cobalt-cycles", "juniper-tea"}) {
            all.put(m, s.t.statements.statements(m));
        }
        Golden.check(Golden.goldenDir().resolve("merchant-statements.json"), pretty(all));
    }
}
