package dev.akdubey.ledger.idempotency;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * Canonical request hashing: key order and whitespace do not matter, values do.
 *
 * @author Animesh Kumar Dubey
 */
class RequestHasherTest {

    @Test
    void sameJsonInAnotherOrderHashesTheSame() {
        String a = RequestHasher.hashJson("{\"amount\": 100, \"meta\": {\"b\": 1, \"a\": [2, 1]}, \"currency\": \"USD\"}");
        String b = RequestHasher.hashJson("{\"currency\":\"USD\",\"meta\":{\"a\":[2,1],\"b\":1},\"amount\":100}");
        assertThat(a).isEqualTo(b).hasSize(64);
    }

    @Test
    void differentValuesOrArrayOrderHashDifferently() {
        assertThat(RequestHasher.hashJson("{\"amount\":100}")).isNotEqualTo(RequestHasher.hashJson("{\"amount\":101}"));
        assertThat(RequestHasher.hashJson("[1,2]")).isNotEqualTo(RequestHasher.hashJson("[2,1]"));
    }

    @Test
    void emptyBodiesAndNonJsonAreHashedToo() {
        assertThat(RequestHasher.hashJson(null)).isEqualTo(RequestHasher.hashJson("  "))
                .isEqualTo("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
        assertThat(RequestHasher.hashJson("not json")).hasSize(64);
    }
}
