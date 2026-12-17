package dev.frauddecisioning.messaging;

import dev.frauddecisioning.decision.Decision;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Projection kept in process memory, used with the {@code kafka} profile when there is no database.
 *
 * @author Animesh Kumar Dubey
 */
public class InMemoryCaseNotifications implements CaseNotifications {

    private final Set<String> processed = new HashSet<>();
    private final Map<String, CaseNotification> cases = new LinkedHashMap<>();

    @Override
    public synchronized Result apply(DecisionEventMessage e, String consumerGroup) {
        if (!processed.add(consumerGroup + "|" + e.eventId())) {
            return Result.DUPLICATE;
        }
        Instant at = Instant.parse(e.occurredAt());
        if ("DECISION".equals(e.eventType())) {
            if (!"REVIEW".equals(e.decision())) {
                return Result.IGNORED;
            }
            cases.putIfAbsent(e.transactionId(), new CaseNotification(e.transactionId(), e.accountId(),
                    CaseNotification.Status.OPEN, e.score(), e.reasons(), at, null, null));
            return Result.APPLIED;
        }
        CaseNotification current = cases.get(e.transactionId());
        cases.put(e.transactionId(), new CaseNotification(e.transactionId(), e.accountId(),
                CaseNotification.Status.CLOSED, current == null ? null : current.score(),
                current == null ? List.of() : current.reasons(), current == null ? null : current.openedAt(),
                Decision.valueOf(e.decision()), at));
        return Result.APPLIED;
    }

    @Override
    public synchronized List<CaseNotification> list(Optional<CaseNotification.Status> status) {
        return cases.values().stream()
                .filter(c -> status.isEmpty() || c.status() == status.get())
                .sorted(Comparator.comparing(CaseNotification::transactionId))
                .toList();
    }

    @Override
    public synchronized Optional<CaseNotification> find(String transactionId) {
        return Optional.ofNullable(cases.get(transactionId));
    }
}
