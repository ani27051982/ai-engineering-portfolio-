package dev.akdubey.ledger.statements;

import dev.akdubey.ledger.events.PaymentEventMessage;
import java.util.List;

/**
 * The per-merchant daily statement read model. {@link #apply} is idempotent by event id: the event id and the
 * statement change are written together, so a redelivered event changes nothing.
 *
 * @author Animesh Kumar Dubey
 */
public interface StatementProjection {

    /** What {@link #apply} did. */
    enum Result { APPLIED, DUPLICATE }

    Result apply(PaymentEventMessage event, String consumerGroup);

    /** A merchant's statements, newest day first. */
    List<MerchantStatement> statements(String merchantId);

    long processedCount(String consumerGroup);
}
