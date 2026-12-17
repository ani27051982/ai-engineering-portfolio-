package dev.akdubey.llmobs.alerts;

import dev.akdubey.llmobs.config.LlmobsProperties;
import java.time.Clock;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Evaluates the alert rules on the wall clock every {@code evaluation_interval_s} (60 s in the shared rules file).
 * Off when {@code llmobs.alerts-enabled=false}; {@code POST /v1/alerts/evaluate} still works then.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class AlertScheduler {

    private static final Logger log = LoggerFactory.getLogger(AlertScheduler.class);

    private final AlertEngine engine;
    private final Clock clock;
    private final boolean enabled;

    public AlertScheduler(AlertEngine engine, Clock clock, LlmobsProperties p) {
        this.engine = engine;
        this.clock = clock;
        this.enabled = p.alertsEnabled();
    }

    @Scheduled(initialDelayString = "#{@alertRules.evaluationInterval().toMillis()}",
            fixedDelayString = "#{@alertRules.evaluationInterval().toMillis()}")
    public void tick() {
        if (!enabled) {
            return;
        }
        List<AlertEngine.Transition> t = engine.evaluate(clock.instant());
        if (!t.isEmpty()) {
            log.info("alert evaluation transitions={}", t.size());
        }
    }
}
