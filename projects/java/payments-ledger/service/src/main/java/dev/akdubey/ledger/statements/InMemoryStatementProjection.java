package dev.akdubey.ledger.statements;

import dev.akdubey.ledger.events.PaymentEventMessage;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Statements in process memory (offline mode, fed by the local outbox relay).
 *
 * @author Animesh Kumar Dubey
 */
public class InMemoryStatementProjection implements StatementProjection {

    private final Set<String> processed = new HashSet<>();
    private final Map<String, MerchantStatement> statements = new ConcurrentHashMap<>();

    @Override
    public synchronized Result apply(PaymentEventMessage event, String consumerGroup) {
        if (!processed.add(consumerGroup + "|" + event.eventId())) {
            return Result.DUPLICATE;
        }
        StatementDelta d = StatementDelta.of(event);
        statements.compute(d.merchantId() + "|" + d.day() + "|" + d.currency(),
                (k, s) -> (s == null ? MerchantStatement.empty(d.merchantId(), d.day(), d.currency()) : s).plus(d));
        return Result.APPLIED;
    }

    @Override
    public List<MerchantStatement> statements(String merchantId) {
        return statements.values().stream().filter(s -> s.merchantId().equals(merchantId))
                .sorted(Comparator.comparing(MerchantStatement::day).reversed()
                        .thenComparing(MerchantStatement::currency))
                .toList();
    }

    @Override
    public synchronized long processedCount(String consumerGroup) {
        return processed.stream().filter(p -> p.startsWith(consumerGroup + "|")).count();
    }
}
