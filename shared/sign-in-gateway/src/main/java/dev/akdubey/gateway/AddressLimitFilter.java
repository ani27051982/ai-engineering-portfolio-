// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.support.ipresolver.RemoteAddressResolver;
import org.springframework.cloud.gateway.support.ipresolver.XForwardedRemoteAddressResolver;
import org.springframework.context.ApplicationContext;
import org.springframework.core.Ordered;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/**
 * A wide limit per network address, checked before any credentials, so that nobody can try out keys at
 * full speed. It has a limiter of its own: Spring Cloud Gateway keeps one setting per route and limiter,
 * so a second limit on the same route would silently replace the limit per caller.
 */
@Component
public class AddressLimitFilter implements WebFilter, Ordered {
    private final TimedRateLimiter limiter;
    private final RemoteAddressResolver addresses;

    public AddressLimitFilter(ApplicationContext context, @Value("${gateway.address-limit.rate}") int rate,
            @Value("${gateway.address-limit.burst}") int burst, @Value("${gateway.trusted-proxies}") int proxies) {
        limiter = new TimedRateLimiter(rate, burst);
        limiter.setApplicationContext(context);
        addresses = proxies == 0 ? new RemoteAddressResolver() { }
                : XForwardedRemoteAddressResolver.maxTrustedIndex(proxies);
    }

    /** After the trace id is set and before Spring Security. */
    @Override
    public int getOrder() {
        return -150;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String key = "address-" + RateLimitConfig.addressOf(addresses.resolve(exchange));
        return limiter.isAllowed("address", key).flatMap(answer -> answer.isAllowed() ? chain.filter(exchange)
                : Problems.write(exchange, HttpStatus.TOO_MANY_REQUESTS, "Too many requests"));
    }
}
