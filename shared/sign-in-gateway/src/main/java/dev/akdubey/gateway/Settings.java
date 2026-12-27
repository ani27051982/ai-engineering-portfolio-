// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import java.net.URI;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * What differs from project to project. The gateway does not start with settings that would leave a door open.
 *
 * @param publicUrl where browsers reach this gateway; https, except on your own computer
 * @param issuer the realm as browsers and tokens name it
 * @param internalIssuer the same realm as this gateway reaches it
 * @param clientId the gateway's own client in the realm
 * @param clientSecret its secret, for one computer only
 * @param assertionFile in place of the secret: a file with a signed token that proves who this gateway is, such as
 *         the Kubernetes service account token, which Kubernetes renews by itself
 * @param sessionKeys Base64 keys of 32 bytes: the first one seals, all of them open, so a key can be changed
 * @param sessionMax nobody stays signed in for longer, however busy they are
 * @param renewEarly how long before its end a token is renewed
 * @param screensNeedSession true when the screens' server calls the API for the person, as Streamlit does
 */
@ConfigurationProperties("gateway")
public record Settings(URI publicUrl, URI issuer, URI internalIssuer, String clientId, String clientSecret,
        String assertionFile, List<String> sessionKeys, Duration sessionMax, Duration renewEarly,
        boolean screensNeedSession) {
    /** The key in the Compose files. Everybody can read it there. */
    static final String LOCAL_KEY = "bG9jYWwtZGV2ZWxvcG1lbnQtb25seS1rZXktMzItYi4=";
    private static final Set<String> OWN_COMPUTER = Set.of("localhost", "127.0.0.1", "[::1]");
    private static final int KEY_BYTES = 32;

    public Settings {
        boolean secure = "https".equals(publicUrl.getScheme());
        require(secure || OWN_COMPUTER.contains(String.valueOf(publicUrl.getHost())),
                "PUBLIC_URL must start with https, except on your own computer");
        require(clientSecret.isEmpty() != assertionFile.isEmpty(),
                "Set either OIDC_CLIENT_SECRET or OIDC_CLIENT_ASSERTION_FILE");
        require(!sessionKeys.isEmpty(), "SESSION_KEYS is missing");
        for (String key : sessionKeys) {
            require(Base64.getDecoder().decode(key).length == KEY_BYTES, "Each of SESSION_KEYS must hold 32 bytes");
            require(!secure || !LOCAL_KEY.equals(key), "SESSION_KEYS holds the key for development, which is public");
        }
    }

    private static void require(boolean fine, String problem) {
        if (!fine) {
            throw new IllegalArgumentException(problem);
        }
    }

    boolean secure() {
        return "https".equals(publicUrl.getScheme());
    }

    /** Scheme, host and port, as browsers write them in the Origin header. */
    String origin() {
        return publicUrl.getScheme() + "://" + publicUrl.getRawAuthority();
    }

    String internal(String endpoint) {
        return internalIssuer + "/protocol/openid-connect/" + endpoint;
    }
}
