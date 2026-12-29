// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import java.nio.charset.StandardCharsets;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/** The gateway's own answers: problem details for programs, and a plain page for a browser's address bar. */
final class Problems {
    static final String RETRY_AFTER_SECONDS = "10";

    private Problems() {
    }

    static String json(HttpStatus status, String detail) {
        return "{\"type\":\"about:blank\",\"title\":\"" + status.getReasonPhrase() + "\",\"status\":" + status.value()
                + ",\"detail\":\"" + detail + "\"}";
    }

    static Mono<Void> write(ServerWebExchange exchange, HttpStatus status, String detail) {
        if (exchange.getRequest().getHeaders().getAccept().contains(MediaType.TEXT_HTML)) {
            return page(exchange, status, status.getReasonPhrase(),
                    "<p>" + detail + "</p><p><a href=\"/\">Go to the start page</a></p>");
        }
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_PROBLEM_JSON);
        return send(exchange.getResponse(), status, json(status, detail));
    }

    /** Title and body are our own fixed words, never something a caller sent. */
    static Mono<Void> page(ServerWebExchange exchange, HttpStatus status, String title, String body) {
        HttpHeaders headers = exchange.getResponse().getHeaders();
        headers.setContentType(new MediaType(MediaType.TEXT_HTML, StandardCharsets.UTF_8));
        // With no-referrer, a browser would send the button of the sign-out page with "Origin: null".
        headers.set("Referrer-Policy", "same-origin");
        headers.set("Content-Security-Policy",
                "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'");
        return send(exchange.getResponse(), status, """
                <!doctype html><html lang="en"><head><meta charset="utf-8"><title>%s</title>
                <meta name="viewport" content="width=device-width, initial-scale=1"><style>
                body{font:16px/1.5 system-ui,sans-serif;max-width:30rem;margin:15vh auto;padding:0 1rem;color:#1f2937}
                h1{font-size:1.5rem}button{font:inherit;padding:.5rem 1rem;border:0;border-radius:.4rem;background:#1d4ed8;
                color:#fff;cursor:pointer}a{color:#1d4ed8}
                </style></head><body><main><h1>%s</h1>%s</main></body></html>
                """.formatted(title, title, body));
    }

    private static Mono<Void> send(ServerHttpResponse response, HttpStatus status, String body) {
        response.setStatusCode(status);
        response.getHeaders().setCacheControl("no-store");
        if (status == HttpStatus.SERVICE_UNAVAILABLE) {
            response.getHeaders().set(HttpHeaders.RETRY_AFTER, RETRY_AFTER_SECONDS);
        }
        return response.writeWith(Mono.fromSupplier(
                () -> response.bufferFactory().wrap(body.getBytes(StandardCharsets.UTF_8))));
    }
}
