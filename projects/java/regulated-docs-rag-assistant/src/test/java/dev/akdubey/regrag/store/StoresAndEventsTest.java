package dev.akdubey.regrag.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.regrag.cache.LocalAnswerCache;
import dev.akdubey.regrag.cache.LocalRateLimiter;
import dev.akdubey.regrag.events.AnswerEvents;
import dev.akdubey.regrag.events.AnswerStatsConsumer;
import dev.akdubey.regrag.events.PoisonMessageException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

/**
 * In-memory stores, the per-document stat deltas, the answer event schema, the consumer's idempotency and poison
 * handling, and the local cache and rate limiter.
 *
 * @author Animesh Kumar Dubey
 */
class StoresAndEventsTest {

    private final ObjectMapper json = new ObjectMapper();
    private final AnswerEvents events = new AnswerEvents(json);

    private ObjectNode event(String id, boolean refused) throws Exception {
        return (ObjectNode) json.readTree("""
                {"event_id":"%s","schema_version":1,"request_id":"%s","occurred_at":"2026-12-17T10:00:00Z",
                 "refused":%s,"refusal_reason":%s,"as_of":"2026-12-17","mode":"hybrid",
                 "corpus_version":"efd1862e9126a8de","generator":"extractive-stand-in","latency_ms":1.5,
                 "retrieved":[{"chunk_id":"kyc-cdd-policy:3.1:3.2:1","doc_id":"kyc-cdd-policy","version":"3.1",
                               "section":"3.2","rank":1},
                              {"chunk_id":"aml-policy:2.0:4:1","doc_id":"aml-policy","version":"2.0",
                               "section":"4","rank":2}],
                 "cited":%s}
                """.formatted(id, id, refused, refused ? "\"NO_EVIDENCE\"" : "null",
                refused ? "[]" : "[{\"chunk_id\":\"kyc-cdd-policy:3.1:3.2:1\",\"doc_id\":\"kyc-cdd-policy\","
                        + "\"version\":\"3.1\",\"section\":\"3.2\"}]"));
    }

    @Test
    void deltasCountEachDocumentOncePerAnswer() throws Exception {
        Map<String, long[]> d = StatsStore.deltas(event("e1", false));
        assertThat(d.keySet()).containsExactly("aml-policy:2.0", "kyc-cdd-policy:3.1");
        assertThat(d.get("kyc-cdd-policy:3.1")).containsExactly(1, 1, 1, 0);
        assertThat(d.get("aml-policy:2.0")).containsExactly(1, 0, 1, 0);
        assertThat(StatsStore.deltas(event("e2", true)).get("aml-policy:2.0")).containsExactly(1, 0, 0, 1);
    }

    @Test
    void statsApplyEachEventOnce() throws Exception {
        InMemoryStatsStore stats = new InMemoryStatsStore();
        assertThat(stats.apply("e1", event("e1", false))).isTrue();
        assertThat(stats.apply("e1", event("e1", false))).isFalse(); // redelivery
        assertThat(stats.apply("e2", event("e2", true))).isTrue();
        assertThat(stats.docStats()).contains(new StatsStore.DocStat("kyc-cdd-policy", "3.1", 2, 1, 1, 1));
        assertThat(stats.refusalStats()).containsExactly(Map.entry("NO_EVIDENCE", 1L));
    }

    @Test
    void auditKeepsTheNewestEntriesUpToItsLimit() {
        InMemoryAuditStore audit = new InMemoryAuditStore(2);
        for (String id : new String[] {"a", "b", "c"}) {
            audit.record(new AuditRecord(id, Instant.EPOCH, "q", false, null, "hybrid", null, "", null, false, null,
                    null, "g", "v", 1, false), null);
        }
        assertThat(audit.find("a")).isEmpty();
        assertThat(audit.recent(5)).extracting(AuditRecord::requestId).containsExactly("c", "b");
    }

    @Test
    void schemaAcceptsWellFormedEventsAndRejectsDrift() throws Exception {
        assertThat(events.validate(event("e1", false))).isEmpty();
        assertThat(events.validate(event("e2", true))).isEmpty();
        ObjectNode bad = event("e3", false);
        bad.put("question", "who?"); // no free text may travel on the topic
        bad.put("refusal_reason", "MAYBE");
        assertThat(events.validate(bad)).hasSize(2);
    }

    @Test
    void consumerAcknowledgesAfterApplyingAndTreatsBadMessagesAsPoison() throws Exception {
        InMemoryStatsStore stats = new InMemoryStatsStore();
        AnswerStatsConsumer consumer = new AnswerStatsConsumer(json, events, stats);
        Acknowledgment ack = mock(Acknowledgment.class);
        consumer.onMessage(new ConsumerRecord<>("t", 0, 7, "e1", json.writeValueAsString(event("e1", false))), ack);
        verify(ack).acknowledge();
        assertThat(stats.docStats()).hasSize(2);
        Acknowledgment ack2 = mock(Acknowledgment.class);
        assertThatThrownBy(() -> consumer.onMessage(new ConsumerRecord<>("t", 0, 8, "x", "{not json"), ack2))
                .isInstanceOf(PoisonMessageException.class);
        assertThatThrownBy(() -> consumer.onMessage(new ConsumerRecord<>("t", 0, 9, "x", "{\"event_id\":\"x\"}"),
                ack2)).isInstanceOf(PoisonMessageException.class).hasMessageContaining("schema");
        verify(ack2, never()).acknowledge();
    }

    @Test
    void localCacheAndRateLimiter() {
        LocalAnswerCache cache = new LocalAnswerCache(Duration.ofMinutes(5), 10);
        cache.put("k", "v");
        assertThat(cache.get("k")).contains("v");
        assertThat(cache.get("other")).isEmpty();
        LocalRateLimiter limiter = new LocalRateLimiter(2,
                Clock.fixed(Instant.parse("2026-12-17T10:00:00Z"), ZoneOffset.UTC));
        assertThat(limiter.allow("a")).isTrue();
        assertThat(limiter.allow("a")).isTrue();
        assertThat(limiter.allow("a")).isFalse();
        assertThat(limiter.allow("b")).isTrue();
        assertThat(new LocalRateLimiter(0, Clock.systemUTC()).allow("a")).isTrue();
    }

}
