package dev.akdubey.ledger.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.core.NestedRuntimeException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.transaction.CannotCreateTransactionException;

/**
 * What happens to a record whose handling failed: a bad record is dead-lettered after its retries, but a database
 * that cannot be reached only makes the partition wait.
 *
 * @author Animesh Kumar Dubey
 */
class KafkaErrorHandlerTest {

    private final KafkaTemplate<String, String> template = template();
    private final CommonErrorHandler handler = new KafkaConfig().kafkaErrorHandler(template, props(),
            new SimpleMeterRegistry());
    private final ConsumerRecord<String, String> record = new ConsumerRecord<>("t.payment-events.v1", 0, 5L, "k", "v");

    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, String> template() {
        KafkaTemplate<String, String> t = mock(KafkaTemplate.class);
        when(t.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        return t;
    }

    private static LedgerProperties props() {
        LedgerProperties.Kafka kafka = new LedgerProperties.Kafka("t", 3, (short) 1, true,
                new LedgerProperties.Retry(3, Duration.ofMillis(1), 1.0, Duration.ofMillis(1)));
        return new LedgerProperties(null, null, null, kafka, null, null, null);
    }

    /** Delivers the record {@code attempts} times, failing each time; returns how often it is delivered again. */
    private int fail(RuntimeException cause, int attempts) {
        MessageListenerContainer container = mock(MessageListenerContainer.class);
        when(container.isRunning()).thenReturn(true);
        when(container.getContainerProperties()).thenReturn(new ContainerProperties("t.payment-events.v1"));
        int again = 0;
        for (int i = 0; i < attempts; i++) {
            try {
                handler.handleRemaining(new ListenerExecutionFailedException("listener failed", cause), List.of(record),
                        mock(Consumer.class), container);
                return again; // recovered: sent to the dead-letter topic
            } catch (NestedRuntimeException notYetRecovered) {
                again++;
            }
        }
        return again;
    }

    @Test
    @SuppressWarnings("unchecked")
    void anUnreachableDatabaseMakesTheRecordWaitInsteadOfDeadLetteringIt() {
        assertThat(fail(new CannotCreateTransactionException("no connection",
                new CannotGetJdbcConnectionException("refused", new SQLException("refused", "08001"))), 20))
                .isEqualTo(20);
        assertThat(fail(new CannotGetJdbcConnectionException("refused", new SQLException("refused", "08001")), 20))
                .isEqualTo(20);
        verify(template, never()).send(any(ProducerRecord.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void anyOtherFailureIsDeadLetteredAfterItsRetries() {
        assertThat(fail(new IllegalStateException("bug"), 20)).isEqualTo(3);
        verify(template, times(1)).send(any(ProducerRecord.class));
    }
}
