package dev.frauddecisioning.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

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

    @RestController
    static class SlowStoreController {
        @GetMapping("/redis-timeout")
        void redis() {
            throw new QueryTimeoutException("Redis command timed out");
        }
    }

    @Test
    void aStoreThatStopsAnsweringIsAlsoA503() throws Exception {
        MockMvcBuilders.standaloneSetup(new SlowStoreController()).setControllerAdvice(new ApiExceptionHandler()).build()
                .perform(get("/redis-timeout"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(header().string(HttpHeaders.RETRY_AFTER, "1"));
    }
}
