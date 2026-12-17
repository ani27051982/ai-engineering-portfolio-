package dev.frauddecisioning.api;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.CannotCreateTransactionException;

/**
 * Tests that an unreachable Redis or Postgres store maps to a 503 with Retry-
 * After instead of a 500.
 *
 * @author Animesh Kumar Dubey
 */
class ApiExceptionHandlerTest {

    @Test
    void anUnreachableStoreIsA503WithRetryAfterNotA500() {
        ResponseEntity<ProblemDetail> response = new ApiExceptionHandler()
                .storeUnavailable(new RedisConnectionFailureException("Unable to connect to Redis"));

        assertThat(response.getStatusCode().value()).isEqualTo(503);
        assertThat(response.getHeaders().getFirst(HttpHeaders.RETRY_AFTER)).isEqualTo("1");
        assertThat(response.getBody().getDetail()).contains("not decided").contains("same transactionId");
        // Postgres refusing connections surfaces as CannotCreateTransactionException from the transaction manager.
        assertThat(new ApiExceptionHandler().storeUnavailable(new CannotCreateTransactionException("pool timeout"))
                .getStatusCode().value()).isEqualTo(503);
    }
}
