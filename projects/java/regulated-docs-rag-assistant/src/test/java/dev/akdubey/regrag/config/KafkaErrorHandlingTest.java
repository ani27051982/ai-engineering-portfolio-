package dev.akdubey.regrag.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.transaction.CannotCreateTransactionException;

/**
 * The consumer's error handler: a database outage is waited out, a record the database refuses goes to the dead-letter
 * topic after its retries, and a dead letter that cannot be written is not given up.
 *
 * @author Animesh Kumar Dubey
 */
class KafkaErrorHandlingTest {

    private static final ConsumerRecord<String, String> RECORD = new ConsumerRecord<>("t", 0, 7, "k", "v");

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
    private final Consumer<?, ?> consumer = mock(Consumer.class);

    private DefaultErrorHandler handler() {
        RegragProperties props = new Binder(new MapConfigurationPropertySource(Map.of(
                "regrag.kafka.retry-initial-interval", "1ms", "regrag.kafka.retry-max-interval", "2ms",
                "regrag.kafka.outage-retry-max-interval", "2ms")))
                .bindOrCreate("regrag", RegragProperties.class);
        return new KafkaConfiguration().kafkaErrorHandler(template, props);
    }

    /** One delivery of the record that failed; true when the handler is done with it, so its offset is committed. */
    private boolean given(DefaultErrorHandler handler, Exception failure) {
        MessageListenerContainer container = mock(MessageListenerContainer.class);
        when(container.isRunning()).thenReturn(true);
        ContainerProperties properties = new ContainerProperties("t");
        properties.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        when(container.getContainerProperties()).thenReturn(properties);
        try {
            handler.handleRemaining(new ListenerExecutionFailedException("listener failed", failure),
                    List.of(RECORD), consumer, container);
            return true;
        } catch (RuntimeException retry) {
            return false;
        }
    }

    @SuppressWarnings("unchecked")
    private void verifyNoDeadLetter() {
        verify(template, never()).send(any(ProducerRecord.class));
    }

    @Test
    void aDatabaseOutageIsWaitedOutAndUsesUpNoAttempt() {
        // One kind of failure at a time: a change of the exception type alone would start the retries again.
        for (Exception outage : List.of(new CannotCreateTransactionException("no connection"),
                new DataAccessResourceFailureException("gone", new SQLException("shutting down", "57P01")))) {
            DefaultErrorHandler handler = handler();
            for (int i = 0; i < 12; i++) {
                assertThat(given(handler, outage)).as("delivery %d", i).isFalse();
            }
        }
        verifyNoDeadLetter();
    }

    @Test
    @SuppressWarnings("unchecked")
    void aRecordTheDatabaseRefusesIsDeadLetteredAfterItsRetriesAndOnlyOnceThatIsWritten() {
        DefaultErrorHandler handler = handler();
        // Spring reports a too long index value (class 54) as a resource failure; waiting would block the partition.
        Exception refused = new DataAccessResourceFailureException("index row", new SQLException("too long", "54000"));
        when(template.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("topic missing")))
                .thenReturn(CompletableFuture.completedFuture(null));
        for (int i = 0; i < 3; i++) {
            assertThat(given(handler, refused)).isFalse();
        }
        verifyNoDeadLetter();
        assertThat(given(handler, refused)).as("the dead letter was not written").isFalse();
        boolean done = false;
        for (int i = 0; i < 5 && !done; i++) {
            done = given(handler, new DataIntegrityViolationException("bad", new SQLException("bad", "22021")));
        }
        assertThat(done).isTrue();
    }
}
