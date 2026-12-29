package dev.akdubey.llmobs.alerts;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.config.AlertRules;
import dev.akdubey.llmobs.config.MessageSchema;
import dev.akdubey.llmobs.ingest.LlmobsMetrics;
import dev.akdubey.llmobs.sdk.TimeSource;
import dev.akdubey.llmobs.sdk.Units;
import dev.akdubey.llmobs.store.AlertRecord;
import dev.akdubey.llmobs.store.EvalCount;
import dev.akdubey.llmobs.store.Num;
import dev.akdubey.llmobs.store.OutboxMessage;
import dev.akdubey.llmobs.store.SpanSelector;
import dev.akdubey.llmobs.store.Store;
import dev.akdubey.llmobs.store.StoredSpan;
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
 * can evaluate, and every API replica does: a transition is a compare and set on the state that was read, in one
 * transaction with its outbox message, so of two replicas one records it and the other changes nothing. A failed
 * write leaves the stored state as it was, and the next evaluation goes on from there. The relay publishes the
 * messages to {@code <prefix>.alerts.v1}. The alert id is derived from the rule and the start time, so the demo's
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
    private final LlmobsMetrics metrics;
    private final ObjectMapper json;
    private final String alertsTopic;
    private final MessageSchema messageSchema = new MessageSchema("schemas/alert.v1.schema.json");

    /** @param alertsTopic the topic to write outbox messages for, or null when Kafka is off */
    public AlertEngine(AlertRules rules, Store store, LlmobsMetrics metrics, ObjectMapper json, String alertsTopic) {
        this.rules = rules;
        this.store = store;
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
                // The state first: an alert that another replica resolves during the measurement must not look like
                // no alert, or the old measurement would open a second one.
                AlertRecord open = store.openAlert(rule.name()).orElse(null);
                Transition tr = step(rule, open, condition(rule, t), t);
                if (tr != null) {
                    transitions.add(tr);
                }
                // From the stored state, not from this replica's transitions: another replica may have fired or
                // resolved the alert, and a restarted one has seen no transition at all.
                metrics.alertFiring(rule.name(), store.openAlert(rule.name())
                        .filter(a -> "firing".equals(a.state())).isPresent());
            } catch (RuntimeException e) {
                log.error("alert rule evaluation failed rule={} at={} error={}", rule.name(), t, e.toString());
            }
        }
        return transitions;
    }

    /** Moves the rule's alert by at most one transition; null when nothing changed (or another replica was faster). */
    private Transition step(AlertRules.Rule rule, AlertRecord open, Condition c, Instant t) {
        if (open == null) {
            if (!c.breached()) {
                return null;
            }
            AlertRecord pending = new AlertRecord(alertId(rule.name(), t), rule.name(), rule.type(), rule.name(),
                    rule.severity(), "pending", c.value(), rule.threshold(), rule.labels(), t, null, null, t,
                    rule.summary());
            if (rule.forDuration().isZero()) {
                return fire(null, pending, c, t);
            }
            if (!store.transitionAlert(null, pending, t, null)) {
                return null;
            }
            log.info("alert pending rule={} value={} at={}", rule.name(), c.value(), Num.iso(t));
            return new Transition(rule.name(), "inactive", "pending", c.value());
        }
        if ("pending".equals(open.state())) {
            if (!c.breached()) {
                if (!store.deletePendingAlert(open.alertId())) {
                    return null;
                }
                log.info("alert cleared before firing rule={} at={}", rule.name(), Num.iso(t));
                return new Transition(rule.name(), "pending", "inactive", c.value());
            }
            if (!t.isBefore(open.startedAt().plus(rule.forDuration()))) {
                return fire("pending", open, c, t);
            }
            store.updateAlertValue(open.with("pending", c.value(), null, null, t));
            return null;
        }
        // firing
        if (c.breached()) {
            store.updateAlertValue(open.with("firing", c.value(), open.firedAt(), null, t));
            return null;
        }
        AlertRecord resolved = open.with("resolved", c.value(), open.firedAt(), t, t);
        if (!record("firing", resolved, t)) {
            return null;
        }
        log.info("alert resolved rule={} alert_id={} value={} at={}", rule.name(), resolved.alertId(), c.value(),
                Num.iso(t));
        return new Transition(rule.name(), "firing", "resolved", c.value());
    }

    private Transition fire(String fromState, AlertRecord alert, Condition c, Instant t) {
        AlertRecord firing = alert.with("firing", c.value(), t, null, t);
        if (!record(fromState, firing, t)) {
            return null;
        }
        log.warn("alert firing rule={} alert_id={} severity={} value={} threshold={} at={}", alert.rule(),
                alert.alertId(), alert.severity(), c.value(), alert.threshold(), Num.iso(t));
        return new Transition(alert.rule(), fromState == null ? "inactive" : fromState, "firing", c.value());
    }

    /** Stores the transition and its outbox message, if the stored state is still {@code fromState}. */
    private boolean record(String fromState, AlertRecord alert, Instant t) {
        boolean recorded = store.transitionAlert(fromState, alert, t, alertsTopic == null ? null : outbox(alert, t));
        if (!recorded) {
            log.info("alert transition taken by another replica rule={} state={}", alert.rule(), alert.state());
        }
        return recorded;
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
            messageSchema.check(json.valueToTree(m));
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
                List<Double> lat = store.llmSpansEndingIn(start, end, selector(rule)).stream()
                        .map(StoredSpan::durationMs).sorted().toList();
                if (lat.isEmpty() || lat.size() < rule.minRequests()) {
                    yield new Condition(null, false);
                }
                double p95 = Num.round(Num.percentile(lat, 95), 3);
                yield new Condition(p95, p95 > rule.threshold());
            }
            case "error_rate" -> {
                List<StoredSpan> spans = store.llmSpansEndingIn(start, end, selector(rule));
                long errors = spans.stream().filter(StoredSpan::isError).count();
                if (spans.isEmpty() || spans.size() < rule.minRequests()) {
                    yield new Condition(null, false);
                }
                double rate = Num.rate(errors, spans.size());
                yield new Condition(rate, rate > rule.threshold());
            }
            case "daily_cost" -> {
                long dayStart = TimeSource.toNanos(t.atOffset(ZoneOffset.UTC).truncatedTo(ChronoUnit.DAYS).toInstant());
                // (00:00 UTC of T's day, T]: half-open like every other window, so it is empty at exactly 24:00.
                double v = Num.cost(store.costEndingIn(dayStart, end, selector(rule))).doubleValue();
                yield new Condition(v, v > rule.threshold());
            }
            case "eval_pass_rate_drop" -> {
                long baseStart = start - rule.baselineWindow().toNanos();
                long[] cur = counts(rule, rule.evaluator(), start, end);
                long[] base = counts(rule, rule.evaluator(), baseStart, start);
                if (cur[0] == 0 || base[0] == 0 || cur[0] < rule.minSamples() || base[0] < rule.minSamples()) {
                    yield new Condition(null, false);
                }
                // Compared unrounded (exact fractions), reported rounded to 4 decimals.
                double drop = (double) base[1] / base[0] - (double) cur[1] / cur[0];
                yield new Condition(Num.round(drop, 4), drop > rule.threshold());
            }
            case "pii_leak_count" -> {
                long[] c = counts(rule, "pii_leak", start, end);
                long leaks = c[0] - c[1];
                yield new Condition((double) leaks, leaks > rule.threshold());
            }
            default -> throw new IllegalArgumentException("unknown rule type " + rule.type());
        };
    }

    /** Total and passed verdicts of one evaluator for the spans the rule selects. */
    private long[] counts(AlertRules.Rule rule, String evaluator, long start, long end) {
        long[] c = new long[2];
        for (EvalCount e : store.evalCountsEndingIn(start, end, selector(rule))) {
            if (Objects.equals(evaluator, e.evaluator())) {
                c[0] += e.total();
                c[1] += e.passed();
            }
        }
        return c;
    }

    private static SpanSelector selector(AlertRules.Rule rule) {
        return new SpanSelector(rule.app(), rule.route(), rule.model());
    }
}
