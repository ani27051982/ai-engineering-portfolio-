// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import java.util.List;
import java.util.Locale;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/**
 * Removes headers that claim to say who the caller is, and tells every caller the trace id of their request. Who the
 * caller is comes from the session or the signed token alone.
 */
@Component
public class IdentityFilter implements WebFilter, Ordered {
    static final String TRACE_HEADER = "X-Trace-Id";
    private static final String STRICT_TRANSPORT = "Strict-Transport-Security";
    private static final String TWO_YEARS = "max-age=63072000; includeSubDomains";
    private static final List<String> CLAIMS = List.of("x-user", "x-role", "x-tenant", "x-merchant", "x-actor",
            "x-auth-request", "x-forwarded-user", "x-forwarded-email", "x-forwarded-groups", "x-remote-user",
            "x-service-token", "x-serverless-authorization", "x-goog-iap", "x-amzn-oidc");
    private final Tracer tracer;
    private final Settings settings;

    public IdentityFilter(Tracer tracer, Settings settings) {
        this.tracer = tracer;
        this.settings = settings;
    }

    /** Before Spring Security, so that a refused request carries a trace id too. */
    @Override
    public int getOrder() {
        return -200;
    }

    static boolean claimsIdentity(String header) {
        String name = header.toLowerCase(Locale.ROOT);
        return CLAIMS.stream().anyMatch(name::startsWith);
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        HttpHeaders answer = exchange.getResponse().getHeaders();
        Span span = tracer.currentSpan();
        if (span != null) {
            answer.set(TRACE_HEADER, span.context().traceId());
        }
        if (settings.secure()) {
            answer.set(STRICT_TRANSPORT, TWO_YEARS);
        }
        ServerHttpRequest request = exchange.getRequest();
        List<String> forged = request.getHeaders().headerNames().stream().filter(IdentityFilter::claimsIdentity).toList();
        return chain.filter(exchange.mutate().request(request.mutate().headers(h -> forged.forEach(h::remove)).build())
                .build());
    }
}
