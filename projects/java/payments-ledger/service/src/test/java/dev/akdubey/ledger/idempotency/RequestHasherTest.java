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

    /** Stored keys hold these hashes. If one changes, a client's retry after an upgrade is refused as another request. */
    @Test
    void theHashesStayTheOnesThatAreStored() {
        assertThat(RequestHasher.hashJson("{\"merchantId\":\"m\",\"amount\":1000,\"currency\":\"USD\"}"))
                .isEqualTo("5f2edd077e2b78b4bf574653adad0caedff8a8015a156862107f783b74347352");
        assertThat(RequestHasher.hashJson("{\"b\":1.10,\"a\":[1e3,99999999999999999999999,\"\\u00e9/<\\u2028\",null,true],"
                + "\"c\":{\"z\":0.1234567890123456789,\"y\":-0.0}}"))
                .isEqualTo("6a7c2455acc86dc2e6a7f48fb21ae2b2a44574cc2e002ebaddb2cd7998c17f2c");
        assertThat(RequestHasher.hashJson("{\"a\":1} trailing"))
                .isEqualTo("015abd7f5cc57a2dd94b7590f04ad8084273905ee33ec5cebeae62276a97f862");
        assertThat(RequestHasher.hashJson("{\"a\":1,\"a\":2}"))
                .isEqualTo("7e8059f495589fcd981232cc11d00b00da3802c01d688fa1cf1f6bed6e5bb33c");
    }
}
