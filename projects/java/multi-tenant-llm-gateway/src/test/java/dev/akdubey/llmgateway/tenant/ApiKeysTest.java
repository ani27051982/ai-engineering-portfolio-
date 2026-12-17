package dev.akdubey.llmgateway.tenant;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * Tests that issued API keys are random and only their hashes are compared.
 *
 * @author Animesh Kumar Dubey
 */
class ApiKeysTest {

    @Test
    void issuedKeysAreRandomAndOnlyTheirHashIsComparable() {
        String a = ApiKeys.newKey();
        String b = ApiKeys.newKey();

        assertThat(a).startsWith("gw_").hasSize(46).isNotEqualTo(b);
        assertThat(ApiKeys.hash(a)).hasSize(32);
        assertThat(ApiKeys.hashHex(a)).isEqualTo(ApiKeys.hashHex(a)).doesNotContain(a.substring(3));
        assertThat(ApiKeys.keyId(a)).matches("key_[0-9a-f]{12}");
    }
}
