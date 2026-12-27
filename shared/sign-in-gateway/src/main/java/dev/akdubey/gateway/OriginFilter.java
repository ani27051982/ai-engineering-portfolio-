// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import java.util.Set;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/**
 * Another site's page can make a browser send requests with our cookie. Browsers write the page's address into the
 * Origin header of every change and of every WebSocket, so anything that comes from elsewhere stops here. The
 * anti-forgery header is the second check.
 */
@Component
public class OriginFilter implements WebFilter, Ordered {
    private static final Set<HttpMethod> READS = Set.of(HttpMethod.GET, HttpMethod.HEAD, HttpMethod.OPTIONS);
    private static final String CHUNKED = "chunked";
    private final Settings settings;

    public OriginFilter(Settings settings) {
        this.settings = settings;
    }

    /** After the limit per address and before Spring Security. */
    @Override
    public int getOrder() {
        return -140;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        HttpHeaders headers = request.getHeaders();
        if (headers.getOrEmpty(HttpHeaders.TRANSFER_ENCODING).stream().anyMatch(CHUNKED::equalsIgnoreCase)) {
            // The size limit reads Content-Length, so a body without one could be of any size.
            return Problems.write(exchange, HttpStatus.LENGTH_REQUIRED, "Send the body with a Content-Length header");
        }
        String origin = headers.getOrigin();
        boolean ours = settings.origin().equals(origin);
        boolean socket = "websocket".equalsIgnoreCase(headers.getUpgrade());
        boolean change = !READS.contains(request.getMethod());
        if (socket && !ours || change && origin != null && !ours) {
            return Problems.write(exchange, HttpStatus.FORBIDDEN, "This request comes from another site");
        }
        return chain.filter(exchange);
    }
}
