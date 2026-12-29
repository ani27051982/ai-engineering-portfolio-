package dev.akdubey.ledger.it;

import static org.assertj.core.api.Assertions.assertThat;

import dev.akdubey.ledger.support.TestRealm;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Postgres (DATABASE_URL) with a Redis that cannot be reached: the service stays ready, takes payments and replays
 * them from Postgres; only {@code /health} shows the outage.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = ".+")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles({"postgres", "redis"})
@DirtiesContext
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RedisDownIT {

    static final String SCHEMA = "it_" + IntegrationSupport.runId();

    @DynamicPropertySource
    static void platform(DynamicPropertyRegistry r) {
        IntegrationSupport.jdbcProperties(SCHEMA).forEach((k, v) -> r.add(k, () -> v));
        r.add("OIDC_ISSUER_URI", TestRealm.shared()::issuer);
        r.add("OIDC_AUDIENCE", () -> TestRealm.AUDIENCE);
        r.add("spring.flyway.schemas", () -> SCHEMA);
        r.add("spring.flyway.default-schema", () -> SCHEMA);
        r.add("spring.data.redis.url", () -> "redis://localhost:1");
    }

    @LocalServerPort
    int port;
    @Autowired
    JdbcTemplate jdbc;
    @Autowired
    dev.akdubey.ledger.outbox.OutboxRelay relay;

    @AfterAll
    void cleanUp() {
        relay.stop();
        jdbc.execute("DROP SCHEMA IF EXISTS " + SCHEMA + " CASCADE");
    }

    @Test
    void theServiceStaysReadyAndIdempotentWithoutRedis() {
        Http http = new Http(port);
        assertThat(http.get("/readyz").status()).isEqualTo(200);
        assertThat(http.get("/health").json().path("components").path("redis").path("status").asString())
                .isEqualTo("DOWN");
        http.post("/v1/merchants", "m-1", "{\"id\":\"acme\",\"name\":\"Acme\"}");
        String body = "{\"merchant_id\":\"acme\",\"amount\":100,\"currency\":\"USD\"}";
        Http.Reply first = http.post("/v1/payments", "p-1", body);
        assertThat(first.status()).isEqualTo(201);
        Http.Reply again = http.post("/v1/payments", "p-1", body);
        assertThat(again.replayed()).isTrue();
        assertThat(again.body()).isEqualTo(first.body());
    }
}
