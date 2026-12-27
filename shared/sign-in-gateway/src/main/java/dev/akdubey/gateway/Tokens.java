// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import java.time.Instant;
import org.springframework.util.Assert;

/**
 * What Keycloak gave for one signed-in person. The browser never sees any of it.
 *
 * @param access goes to the API with each request
 * @param accessEnds when it stops working
 * @param refresh gets the next pair, once
 * @param signedIn when the person signed in, which starts the clock for the longest session
 */
record Tokens(String access, Instant accessEnds, String refresh, Instant signedIn) {
    private static final int FIELDS = 4;

    String text() {
        return String.join("\n", access, accessEnds.toString(), refresh, signedIn.toString());
    }

    static Tokens parse(String text) {
        String[] fields = text.split("\n");
        Assert.state(fields.length == FIELDS, "Not a set of tokens");
        return new Tokens(fields[0], Instant.parse(fields[1]), fields[2], Instant.parse(fields[3]));
    }
}
