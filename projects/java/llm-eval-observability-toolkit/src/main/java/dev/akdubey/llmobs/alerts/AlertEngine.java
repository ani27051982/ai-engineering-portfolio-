package dev.akdubey.llmobs.alerts;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.config.AlertRules;
import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.sdk.TimeSource;
import dev.akdubey.llmobs.sdk.Units;
import dev.akdubey.llmobs.store.AlertRecord;
import dev.akdubey.llmobs.store.EvalResult;
import dev.akdubey.llmobs.store.Num;
import dev.akdubey.llmobs.store.OutboxMessage;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoredSpan;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Evaluates every rule of {@code config/alert_rules.yaml} at a time T and moves each rule's alert through
 * inactive, pending, firing and resolved (see the file's header). The state lives in the store, so any replica
 * can evaluate; transitions to firing and resolved are deduplicated with {@link AlertLock} and the store's unique
 * (alert id, state) key, stored with their outbox message in one transaction and published to
 * {@code <prefix>.alerts.v1} by the relay. The alert id is derived from the rule and the start time, so the demo's
 * alerts are reproducible.
 *
 * @author Animesh Kumar Dubey
 */
public final class AlertEngine {

    private static final Logger log = LoggerFactory.getLogger(AlertEngine.class);

    /** A state change of one rule's alert. */
    public record Transition(String rule, String from, String to, Double value) {

        public Map<String, Object> toJson() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("rule", rule);
            m.put("from", from);
            m.put("to", to);
            m.put("value", value);
            return m;
        }
    }

    /** A rule's measured value at T and whether it breaches the rule. */
    public record Condition(Double value, boolean breached) {
    }

    private final AlertRules rules;
    private final Store store;
    private final AlertLock lock;
    private final LlmobsMetrics metrics;
    private final ObjectMapper json;
    private final String alertsTopic;

    /** @param alertsTopic the topic to write outbox messages for, or null when Kafka is off */
    public AlertEngine(AlertRules rules, Store store, AlertLock lock, LlmobsMetrics metrics, ObjectMapper json,
                       String alertsTopic) {
        this.rules = rules;
        this.store = store;
        this.lock = lock;
        this.metrics = metrics;
        this.json = json;
        this.alertsTopic = alertsTopic;
    }

    public AlertRules rules() {
        return rules;
    }

    public synchronized List<Transition> evaluate(Instant t) {
        List<Transition> transitions = new ArrayList<>();
        for (AlertRules.Rule rule : rules.rules()) {
            try {
                Transition tr = step(rule, condition(rule, t), t);
                if (tr != null) {
                    transitions.add(tr);
                }
            } catch (RuntimeException e) {
                log.error("alert rule evaluation failed rule={} at={} error={}", rule.name(), t, e.toString());
            }
        }
        return transitions;
    }

    Transition step(AlertRules.Rule rule, Condition c, Instant t) {
        AlertRecord open = store.openAlert(rule.name()).orElse(null);
        if (open == null) {
            if (!c.breached()) {
                return null;
            }
            AlertRecord pending = new AlertRecord(alertId(rule.name(), t), rule.name(), rule.type(), rule.name(),
                    rule.severity(), "pending", c.value(), rule.threshold(), rule.labels(), t, null, null, t,
                    rule.summary());
            if (rule.forDuration().isZero()) {
                return fire(pending, c, t, "inactive");
            }
            store.saveAlert(pending);
            log.info("alert pending rule={} value={} at={}", rule.name(), c.value(), Num.iso(t));
            return new Transition(rule.name(), "inactive", "pending", c.value());
        }
        if ("pending".equals(open.state())) {
            if (!c.breached()) {
                store.deleteAlert(open.alertId());
                log.info("alert cleared before firing rule={} at={}", rule.name(), Num.iso(t));
                return new Transition(rule.name(), "pending", "inactive", c.value());
            }
            if (!t.isBefore(open.startedAt().plus(rule.forDuration()))) {
                return fire(open, c, t, "pending");
            }
            store.saveAlert(open.with("pending", c.value(), null, null, t));
            return null;
        }
        // firing
        if (c.breached()) {
            store.saveAlert(open.with("firing", c.value(), open.firedAt(), null, t));
            return null;
        }
        AlertRecord resolved = open.with("resolved", c.value(), open.firedAt(), t, t);
        if (publish(resolved, t)) {
            metrics.alertFiring(rule.name(), false);
            log.info("alert resolved rule={} alert_id={} value={} at={}", rule.name(), resolved.alertId(), c.value(),
                    Num.iso(t));
        }
        return new Transition(rule.name(), "firing", "resolved", c.value());
    }

    private Transition fire(AlertRecord alert, Condition c, Instant t, String from) {
        AlertRecord firing = alert.with("firing", c.value(), t, null, t);
        if (publish(firing, t)) {
            metrics.alertFiring(alert.rule(), true);
            log.warn("alert firing rule={} alert_id={} severity={} value={} threshold={} at={}", alert.rule(),
                    alert.alertId(), alert.severity(), c.value(), alert.threshold(), Num.iso(t));
        }
        return new Transition(alert.rule(), from, "firing", c.value());
    }

    /** Records the transition once (lock, then the store's unique key) together with its outbox message. */
    private boolean publish(AlertRecord alert, Instant t) {
        if (!lock.tryAcquire(alert.fingerprint(), alert.state(), alert.alertId())) {
            log.info("alert transition taken by another replica rule={} state={}", alert.rule(), alert.state());
            return false;
        }
        OutboxMessage message = alertsTopic == null ? null : outbox(alert, t);
        return store.recordAlertTransition(alert, t, message);
    }

    private OutboxMessage outbox(AlertRecord a, Instant t) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("schema_version", 1);
        m.put("alert_id", a.alertId());
        m.put("rule", a.rule());
        m.put("type", a.type());
        m.put("fingerprint", a.fingerprint());
        m.put("state", a.state());
        m.put("severity", a.severity());
        m.put("value", a.value());
        m.put("threshold", a.threshold());
        m.put("labels", a.labels());
        m.put("started_at", Num.iso(a.startedAt()));
        m.put("fired_at", Num.iso(a.firedAt()));
        m.put("resolved_at", Num.iso(a.resolvedAt()));
        m.put("event_at", Num.iso(t));
        m.put("summary", a.summary());
        try {
            return new OutboxMessage(0, alertsTopic, a.fingerprint(), json.writeValueAsString(m),
                    Map.of("schema-version", "1", "correlation-id", a.alertId()), t);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    public static String alertId(String rule, Instant startedAt) {
        return Units.sha256Hex(rule + "|" + Num.iso(startedAt)).substring(0, 32);
    }

    /** The rule's value at T and whether the rule is breached. */
    public Condition condition(AlertRules.Rule rule, Instant t) {
        long end = TimeSource.toNanos(t);
        long start = end - rule.window().toNanos();
        return switch (rule.type()) {
            case "latency_p95" -> {
                List<Double> lat = llmSpans(rule, start, end).stream().map(StoredSpan::durationMs).sorted().toList();
                if (lat.isEmpty() || lat.size() < rule.minRequests()) {
                    yield new Condition(null, false);
                }
                double p95 = Num.round(Num.percentile(lat, 95), 3);
                yield new Condition(p95, p95 > rule.threshold());
            }
            case "error_rate" -> {
                List<StoredSpan> spans = llmSpans(rule, start, end);
                long errors = spans.stream().filter(StoredSpan::isError).count();
                if (spans.isEmpty() || spans.size() < rule.minRequests()) {
                    yield new Condition(null, false);
                }
                double rate = Num.rate(errors, spans.size());
                yield new Condition(rate, rate > rule.threshold());
            }
            case "daily_cost" -> {
                long dayStart = TimeSource.toNanos(t.atOffset(ZoneOffset.UTC).truncatedTo(ChronoUnit.DAYS).toInstant());
                BigDecimal total = BigDecimal.ZERO;
                // (00:00 UTC of T's day, T]: half-open like every other window, so it is empty at exactly 24:00.
                for (StoredSpan s : store.spansEndingIn(dayStart, end)) {
                    if (matches(rule, s.app(), s.route(), s.model()) && s.costUsd() != null) {
                        total = total.add(s.costUsd());
                    }
                }
                double v = Num.cost(total).doubleValue();
                yield new Condition(v, v > rule.threshold());
            }
            case "eval_pass_rate_drop" -> {
                long baseStart = start - rule.baselineWindow().toNanos();
                int[] cur = passCounts(rule, start, end);
                int[] base = passCounts(rule, baseStart, start);
                if (cur[0] == 0 || base[0] == 0 || cur[0] < rule.minSamples() || base[0] < rule.minSamples()) {
                    yield new Condition(null, false);
                }
                // Compared unrounded (exact fractions), reported rounded to 4 decimals.
                double drop = (double) base[1] / base[0] - (double) cur[1] / cur[0];
                yield new Condition(Num.round(drop, 4), drop > rule.threshold());
            }
            case "pii_leak_count" -> {
                long leaks = store.evalResultsEndingIn(start, end).stream()
                        .filter(r -> "pii_leak".equals(r.evaluator()) && !r.passed())
                        .filter(r -> matches(rule, r.app(), r.route(), r.model())).count();
                yield new Condition((double) leaks, leaks > rule.threshold());
            }
            default -> throw new IllegalArgumentException("unknown rule type " + rule.type());
        };
    }

    private List<StoredSpan> llmSpans(AlertRules.Rule rule, long start, long end) {
        return store.spansEndingIn(start, end).stream()
                .filter(StoredSpan::isLlm).filter(s -> matches(rule, s.app(), s.route(), s.model())).toList();
    }

    private int[] passCounts(AlertRules.Rule rule, long start, long end) {
        int[] c = new int[2];
        for (EvalResult r : store.evalResultsEndingIn(start, end)) {
            if (Objects.equals(rule.evaluator(), r.evaluator()) && matches(rule, r.app(), r.route(), r.model())) {
                c[0]++;
                if (r.passed()) {
                    c[1]++;
                }
            }
        }
        return c;
    }

    private static boolean matches(AlertRules.Rule rule, String app, String route, String model) {
        return (rule.app() == null || rule.app().equals(app)) && (rule.route() == null || rule.route().equals(route))
                && (rule.model() == null || rule.model().equals(model));
    }
}
