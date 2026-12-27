// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import java.io.IOException;
import java.net.CookieManager;
import java.net.CookiePolicy;
import java.net.HttpCookie;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/** A browser with cookies of its own that shows every redirect instead of following it. */
final class Browser {
    /** Browsers send Secure cookies to localhost over http too. Java does not, so this one forgets the mark. */
    final CookieManager jar = new CookieManager(null, CookiePolicy.ACCEPT_ALL) {
        @Override
        public void put(URI from, Map<String, List<String>> headers) throws IOException {
            List<String> cookies = headers.getOrDefault("Set-Cookie", headers.getOrDefault("set-cookie", List.of()));
            super.put(from, Map.of("Set-Cookie", cookies.stream()
                    .map(cookie -> cookie.replaceAll("(?i);\\s*secure", "")).toList()));
        }
    };
    private final HttpClient http = HttpClient.newBuilder().cookieHandler(jar).followRedirects(Redirect.NEVER).build();
    private final String home;

    Browser(int port) {
        home = "http://localhost:" + port;
    }

    String cookie(String name) {
        return jar.getCookieStore().getCookies().stream().filter(cookie -> cookie.getName().equals(name))
                .map(HttpCookie::getValue).findFirst().orElse(null);
    }

    void plant(String name, String value) {
        HttpCookie cookie = new HttpCookie(name, value);
        cookie.setPath("/");
        cookie.setVersion(0);
        jar.getCookieStore().add(URI.create(home), cookie);
    }

    HttpRequest request(String method, String path, String body, String... headers) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(path.startsWith("http") ? path : home + path))
                .method(method, body == null ? BodyPublishers.noBody() : BodyPublishers.ofString(body));
        if (headers.length > 0) {
            request.headers(headers);
        }
        return request.build();
    }

    HttpResponse<String> call(String method, String path, String body, String... headers) throws Exception {
        return http.send(request(method, path, body, headers), BodyHandlers.ofString());
    }

    HttpResponse<String> get(String path) throws Exception {
        return call("GET", path, null);
    }

    /** What the page's own script does for a change. */
    HttpResponse<String> change(String path, String body) throws Exception {
        return call("POST", path, body, "X-XSRF-TOKEN", String.valueOf(cookie("XSRF-TOKEN")), "Origin", home);
    }

    CompletableFuture<HttpResponse<String>> soon(HttpRequest request) {
        return http.sendAsync(request, BodyHandlers.ofString());
    }

    static String location(HttpResponse<String> answer) {
        return answer.headers().firstValue("Location").orElseThrow();
    }

    /** Presses "Sign in" on the page and comes back from Keycloak as this person. Gives the last answer. */
    HttpResponse<String> signIn(String person, String returnTo) throws Exception {
        var start = get("/auth/sign-in?returnTo=" + returnTo);
        Map<String, String> asked = StubKeycloak.query(URI.create(location(get(location(start)))).getRawQuery());
        return get("/auth/callback/keycloak?code=" + person + "~" + asked.get("nonce") + "~"
                + asked.get("code_challenge") + "&state=" + asked.get("state").replace("=", "%3D"));
    }
}
