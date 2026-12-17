package dev.frauddecisioning.api;

import dev.frauddecisioning.config.FraudProperties;
import dev.frauddecisioning.messaging.MessagingMetrics;
import dev.frauddecisioning.outbox.Outbox;
import dev.frauddecisioning.outbox.OutboxRelay;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** Outbox backlog and consumer counters in one place; the same numbers are Micrometer meters.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
@Profile("kafka")
public class MessagingController {

    private final Outbox outbox;
    private final ObjectProvider<OutboxRelay> relay;
    private final MessagingMetrics metrics;
    private final FraudProperties props;

    public MessagingController(Outbox outbox, ObjectProvider<OutboxRelay> relay, MessagingMetrics metrics,
                               FraudProperties props) {
        this.outbox = outbox;
        this.relay = relay;
        this.metrics = metrics;
        this.props = props;
    }

    @GetMapping("/v1/admin/messaging")
    public Map<String, Object> messaging() {
        Map<String, Object> body = new LinkedHashMap<>();
        Map<String, Object> outboxBody = new LinkedHashMap<>();
        outboxBody.put("pending", outbox.pendingCount());
        OutboxRelay r = relay.getIfAvailable();
        outboxBody.put("relayRunning", r != null && r.isRunning());
        outboxBody.put("published", r == null ? 0 : r.publishedCount());
        outboxBody.put("failedBatches", r == null ? 0 : r.failureCount());
        body.put("outbox", outboxBody);
        body.put("topics", Map.of("decisions", props.kafka().topics().decisions(),
                "resolutions", props.kafka().topics().resolutions()));
        body.put("consumers", metrics.snapshot());
        return body;
    }
}
